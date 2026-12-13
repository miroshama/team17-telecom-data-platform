"""Контроль качества текущей поставки. Исходные строки Bronze не изменяются."""

import csv
import json
import logging
import math
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from sqlalchemy import BigInteger, Integer, String, func, select, text
from sqlalchemy.engine import Connection, Engine

from src import extract, generate_sources, weather
from src.source_files import MissingColumns

logger = logging.getLogger("telecom_etl.quality")

SQL_DIR = Path(__file__).resolve().parents[1] / "sql" / "dq"
SQL_FILES = (
    "s1_network.sql",
    "s2_weather.sql",
    "s3_sessions.sql",
    "s4_billing.sql",
    "cross_source.sql",
)


@dataclass(frozen=True)
class CheckResult:
    """Результат одного правила для строки Bronze или технической проверки."""

    run_id: int
    source_name: str
    rule_code: str
    check_type: Literal["technical", "business"]
    outcome: Literal["VALID", "WARNING", "ERROR", "CRITICAL"]
    bronze_id: int | None = None
    reason: str | None = None
    raw_payload: dict[str, Any] | None = None


# Периоды исторических данных задают погодная выгрузка и генератор S3/S4.
PERIODS = (
    (extract.S1_NETWORK.c.timestamp, weather.MONTH_START, weather.MONTH_END),
    (extract.S2_WEATHER.c.timestamp, weather.MONTH_START, weather.MONTH_END),
    (extract.S3_SESSIONS.c.session_start, generate_sources.START, generate_sources.END),
    (extract.S4_BILLING.c.billing_period, generate_sources.START.date(), generate_sources.END.date()),
)
FILE_RULES = ("TECH_01", "TECH_02", "TECH_03", "TECH_04")
DUPLICATE_RULES = {
    extract.S1_NETWORK.name: "S1_02", extract.S2_WEATHER.name: "S2_02",
    extract.S3_SESSIONS.name: "S3_02", extract.S4_BILLING.name: "S4_02",
}


def _validate_types(source: str, rows: list[dict]) -> None:
    """Сверить значения с типами Bronze до первой записи в БД."""
    table = extract.BRONZE_META.tables[f"bronze.{source}"]
    for number, row in enumerate(rows, start=1):
        for name, value in row.items():
            if value is None or name not in table.c:
                continue
            field = table.c[name].type
            if isinstance(field, Integer):
                limit = 2**63 if isinstance(field, BigInteger) else 2**31
                valid = type(value) is int and -limit <= value < limit
            elif isinstance(field, String):
                valid = isinstance(value, str) and "\x00" not in value
                if valid and field.length:
                    valid = len(value) <= field.length
            elif isinstance(value, float):
                valid = math.isfinite(value)
            else:
                continue
            if not valid:
                raise ValueError(f"{source}, запись {number} — поле {name} несовместимо с {field}")


def _file_duplicates(run_id: int, source: str, rows: list[dict]) -> Iterator[CheckResult]:
    """До UPSERT лишние копии ещё не имеют bronze_id. Сохраняем номер записи в файле."""
    seen = set()
    for number, row in enumerate(rows, start=1):
        key = tuple(row[field] for field in extract.UPSERT_KEYS[source])
        duplicate = key in seen
        seen.add(key)
        yield CheckResult(
            run_id, source, DUPLICATE_RULES[source], "business",
            "WARNING" if duplicate else "VALID",
            reason=f"Повтор ключа {key}" if duplicate else None,
            raw_payload={**row, "source_row": number} if duplicate else None,
        )


def check_files(engine: Engine, run_id: int, data_dir: str) -> extract.Sources:
    """Проверить все файлы до Extract и передать ему уже прочитанные строки."""
    sources = {}
    results = []
    for source, (filename, reader) in extract.SOURCE_READERS.items():
        failure = reason = None
        try:
            # Проверяем именно текущую поставку, даже если у загрузчика есть резервный файл.
            if not (Path(data_dir) / filename).is_file():
                raise FileNotFoundError(f"{filename} — файл отсутствует в {data_dir}")
            path, rows = reader(data_dir)
            if not rows:
                raise EOFError(f"{path.name} — нет строк с данными")
            _validate_types(source, rows)
            sources[source] = (path, rows)
        except FileNotFoundError as exc:
            failure, reason = "TECH_01", str(exc)
        except EOFError as exc:
            failure, reason = "TECH_02", str(exc)
        except MissingColumns as exc:
            failure, reason = "TECH_03", str(exc)
        except (ValueError, csv.Error, OverflowError, OSError) as exc:
            failure, reason = "TECH_04", str(exc)

        for code in FILE_RULES:
            if code == failure:
                results.append(CheckResult(run_id, source, code, "technical", "CRITICAL", reason=reason))
                break
            results.append(CheckResult(run_id, source, code, "technical", "VALID"))
        if source in sources and source in extract.UPSERT_KEYS:
            results.extend(_file_duplicates(run_id, source, rows))

    with engine.begin() as conn:
        violations = _record_checks(conn, results)
    _stop_if_critical(violations)
    return sources


def _check_load(conn: Connection, run_id: int) -> list[CheckResult]:
    """Проверить период событий и время загрузки независимо друг от друга."""
    started_at = conn.execute(text("""
        SELECT started_at AT TIME ZONE 'UTC' FROM meta.pipeline_runs WHERE run_id = :run_id
    """), {"run_id": run_id}).scalar_one()
    results = []
    for column, start, end in PERIODS:
        table = column.table
        count, oldest = conn.execute(
            select(
                func.count().filter(column >= start, column < end),
                func.min(table.c._load_dt),
            ).where(table.c.run_id == run_id)
        ).one()
        results.append(CheckResult(
            run_id, table.name, "TECH_05", "technical", "VALID" if count else "CRITICAL",
            reason=None if count else f"Нет событий за период [{start}, {end})",
        ))
        if oldest is not None:
            # Extract сохраняет _load_dt в UTC без часового пояса.
            stale = oldest < started_at
            results.append(CheckResult(
                run_id, table.name, "TECH_06", "technical", "WARNING" if stale else "VALID",
                reason=f"Данные загружены до запуска пайплайна ({oldest} UTC)" if stale else None,
            ))
    return results


def _run_sql_checks(conn: Connection, run_id: int) -> Iterator[CheckResult]:
    """Получить результаты включённых правил для текущей поставки."""
    for filename in SQL_FILES:
        query = (SQL_DIR / filename).read_text(encoding="utf-8")
        rows = conn.execute(text(query), {"run_id": run_id}).mappings()
        for row in rows:
            yield CheckResult(**row)


def _summarize(results: Iterable[CheckResult]) -> tuple[list[dict], list[CheckResult]]:
    """Посчитать статистику по правилам, сохранив построчно только нарушения."""
    counts = defaultdict(Counter)
    violations = []
    for result in results:
        key = (result.run_id, result.source_name, result.rule_code, result.check_type)
        counts[key][result.outcome] += 1
        if result.outcome != "VALID":
            violations.append(result)

    stats = []
    for (run_id, source, code, check_type), outcomes in counts.items():
        status = "PASS"
        if outcomes["CRITICAL"]:
            status = "ERROR"
        elif outcomes["ERROR"]:
            status = "FAIL"
        elif outcomes["WARNING"]:
            status = "WARN"
        stats.append({
            "run_id": run_id,
            "source_name": source,
            "rule_code": code,
            "check_type": check_type,
            "rows_checked": outcomes.total(),
            "rows_failed": outcomes.total() - outcomes["VALID"],
            "status": status,
        })
    return stats, violations


def _save_results(conn: Connection, stats: list[dict]) -> None:
    if not stats:
        return
    conn.execute(
        text("""
            INSERT INTO meta.dq_check_results
                (run_id, source_name, rule_code, check_type, rows_checked, rows_failed, status)
            VALUES
                (:run_id, :source_name, :rule_code, :check_type, :rows_checked, :rows_failed, :status)
            ON CONFLICT (run_id, source_name, rule_code) DO UPDATE SET
                check_type = EXCLUDED.check_type,
                rows_checked = EXCLUDED.rows_checked,
                rows_failed = EXCLUDED.rows_failed,
                status = EXCLUDED.status,
                checked_at = EXCLUDED.checked_at
        """),
        stats,
    )


def _log_violations(conn: Connection, violations: list[CheckResult]) -> None:
    """Зафиксировать каждое нарушенное правило один раз для строки текущего запуска."""
    if not violations:
        return
    entries = []
    for result in violations:
        details = {
            **(result.raw_payload or {}),
            "run_id": result.run_id,
            "source_name": result.source_name,
            "bronze_id": result.bronze_id,
            "failed_rule": result.rule_code,
            "reason": result.reason,
        }
        entries.append({
            "run_id": result.run_id,
            "target_table": f"bronze.{result.source_name}",
            "action": "check_duplicates" if result.rule_code in DUPLICATE_RULES.values() else "check_rule",
            "status": result.outcome.lower(),
            "details": json.dumps(details, ensure_ascii=False, default=str),
            "rule_code": result.rule_code,
            "bronze_id": result.bronze_id,
            "source_row": details.get("source_row"),
        })
    conn.execute(
        text("""
            INSERT INTO meta.pipeline_step_logs
                (run_id, stage, action, target_table, rows_affected, status, details)
            SELECT :run_id, 'quality', :action, :target_table, 1, :status, CAST(:details AS jsonb)
            WHERE NOT EXISTS (
                SELECT 1 FROM meta.pipeline_step_logs
                WHERE run_id = :run_id AND stage = 'quality' AND target_table = :target_table
                  AND details->>'failed_rule' = :rule_code
                  AND details->>'bronze_id' IS NOT DISTINCT FROM CAST(:bronze_id AS text)
                  AND details->>'source_row' IS NOT DISTINCT FROM CAST(:source_row AS text)
            )
        """),
        entries,
    )


def _quarantine(conn: Connection, errors: list[CheckResult]) -> int:
    """В карантине указываем первый код ошибки, в журнале остаются все нарушения."""
    if not errors:
        return 0
    rejected = {}
    for error in sorted(errors, key=lambda r: r.rule_code):
        key = (error.run_id, error.source_name, error.bronze_id)
        rejected.setdefault(key, error)

    conn.execute(
        text("""
            INSERT INTO quarantine.rejected_records
                (run_id, source_name, bronze_id, raw_payload, failed_rule)
            SELECT :run_id, :source_name, :bronze_id, CAST(:raw_payload AS jsonb), :rule_code
            WHERE NOT EXISTS (
                SELECT 1 FROM quarantine.rejected_records
                WHERE run_id = :run_id AND source_name = :source_name AND bronze_id = :bronze_id
            )
        """),
        [
            {
                "run_id": r.run_id,
                "source_name": r.source_name,
                "bronze_id": r.bronze_id,
                "raw_payload": json.dumps(r.raw_payload, ensure_ascii=False),
                "rule_code": r.rule_code,
            }
            for r in rejected.values()
        ],
    )
    return len(rejected)


def _record_checks(conn: Connection, results: Iterable[CheckResult]) -> list[CheckResult]:
    stats, violations = _summarize(results)
    _save_results(conn, stats)
    _log_violations(conn, violations)
    return violations


def _stop_if_critical(violations: list[CheckResult]) -> None:
    # Поднимаем исключение после фиксации статистики и причины остановки в БД.
    failures = [
        f"{r.rule_code} ({r.source_name}) — {r.reason}" for r in violations if r.outcome == "CRITICAL"
    ]
    if failures:
        raise RuntimeError(" | ".join(failures))


def run(engine: Engine, run_id: int) -> int:
    """Проверить Bronze и вернуть в main.py количество строк в карантине."""
    with engine.begin() as conn:
        load_issues = _record_checks(conn, _check_load(conn, run_id))
    _stop_if_critical(load_issues)

    with engine.begin() as conn:
        violations = _record_checks(conn, _run_sql_checks(conn, run_id))
        quarantined = _quarantine(conn, [r for r in violations if r.outcome == "ERROR"])
    _stop_if_critical(violations)

    logger.info("Контроль качества (run_id=%s, карантин=%s)", run_id, quarantined)
    return quarantined
