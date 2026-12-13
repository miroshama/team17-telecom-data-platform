import json
import os
from contextlib import nullcontext
from random import Random

import pytest
from sqlalchemy import text

from src import config, extract, main, quality
from src.main import start_run
from src.config import get_settings
from src.db import create_db_engine
from src.extract import S3_SESSIONS
from src.generate_sources import generate_sessions


def test_summary_keeps_only_violations_and_uses_worst_outcome():
    results = [
        quality.CheckResult(1, "s3_subscriber_sessions", "S3_04", "business", outcome)
        for outcome in ("ERROR", "VALID", "VALID")
    ]
    stats, violations = quality._summarize(results)
    assert violations == results[:1]
    assert stats[0]["rows_checked"] == 3
    assert stats[0]["rows_failed"] == 1
    assert stats[0]["status"] == "FAIL"


@pytest.fixture
def quality_db(monkeypatch):
    """В Docker Compose запускаем проверки PostgreSQL в общей транзакции с откатом."""
    if not os.getenv("DB_HOST"):
        pytest.skip("Для интеграционных тестов нужен PostgreSQL проекта (docker compose run --rm app pytest)")
    engine = create_db_engine(get_settings())
    try:
        with engine.connect() as conn:
            # Закрытие соединения откатит и загрузку, и все вызовы quality.run().
            monkeypatch.setattr(engine, "begin", lambda: nullcontext(conn))
            yield engine, conn
    finally:
        engine.dispose()


@pytest.fixture
def sessions_db(quality_db, monkeypatch):
    """Изолированные сценарии S3 без остальных трёх поставок."""
    monkeypatch.setattr(quality, "PERIODS", [p for p in quality.PERIODS if p[0].table is S3_SESSIONS])
    monkeypatch.setattr(quality, "SQL_FILES", ("s3_sessions.sql",))
    return quality_db


def _load_sessions(conn, sessions):
    run_id = conn.scalar(text("""
        INSERT INTO meta.pipeline_runs (mode, status) VALUES ('full', 'running')
        RETURNING run_id
    """))
    conn.execute(S3_SESSIONS.insert(), [dict(row, run_id=run_id) for row in sessions])
    return run_id


def test_s3_generated_sessions_and_retry(sessions_db):
    engine, conn = sessions_db
    run_id = _load_sessions(conn, generate_sessions(Random(42)))
    assert quality.run(engine, run_id) == 35
    assert quality.run(engine, run_id) == 35

    params = {"run_id": run_id}
    results = conn.execute(text("""
        SELECT rule_code, rows_checked, rows_failed, status
        FROM meta.dq_check_results
        WHERE run_id = :run_id AND source_name = 's3_subscriber_sessions' AND left(rule_code, 2) = 'S3'
        ORDER BY rule_code
    """), params).all()
    assert results == [
        ("S3_01", 4000, 10, "FAIL"),
        ("S3_02", 4000, 8, "WARN"),
        ("S3_03", 4000, 5, "FAIL"),
        ("S3_04", 4000, 5, "FAIL"),
        ("S3_05", 4000, 5, "FAIL"),
        ("S3_06", 4000, 10, "FAIL"),
        ("S3_07", 4000, 0, "PASS"),
    ]
    assert conn.execute(text("""
        SELECT count(*), count(DISTINCT q.bronze_id), bool_and(q.raw_payload = to_jsonb(s))
        FROM quarantine.rejected_records q
        JOIN bronze.s3_subscriber_sessions s USING (run_id, bronze_id)
        WHERE q.run_id = :run_id AND q.source_name = 's3_subscriber_sessions'
    """), params).one() == (35, 35, True)
    assert conn.execute(text("""
        SELECT status, count(*) FROM meta.pipeline_step_logs
        WHERE run_id = :run_id AND stage = 'quality'
        GROUP BY status ORDER BY status
    """), params).all() == [("error", 35), ("warning", 8)]


def test_s3_boundaries_and_multiple_errors(sessions_db):
    engine, conn = sessions_db
    valid = dict(
        session_id=1, subscriber_id=101, tower_id=2, apn=" IMS ",
        session_start="2025-01-01 12:00:00", session_end="2025-01-01 12:00:00",
        bytes_uploaded=2**40, bytes_downloaded=0,
    )
    _load_sessions(conn, [valid])  # Такая же сессия в другой поставке не является дублем.
    run_id = _load_sessions(conn, [
        valid, valid, valid,
        dict(valid, session_id=2, bytes_uploaded=2**40 + 1, bytes_downloaded=-1, apn="bad"),
        dict(valid, session_id=None, apn=None),
        dict(valid, session_id=None, apn="  "),
    ])
    assert quality.run(engine, run_id) == 3
    rows = conn.execute(text("""
        SELECT details->>'failed_rule', (details->>'bronze_id')::bigint
        FROM meta.pipeline_step_logs WHERE run_id = :run_id AND stage = 'quality'
        ORDER BY 1, 2
    """), {"run_id": run_id}).all()
    ids = conn.scalars(text("""
        SELECT bronze_id FROM bronze.s3_subscriber_sessions
        WHERE run_id = :run_id ORDER BY bronze_id
    """), {"run_id": run_id}).all()
    assert rows == [
        ("S3_01", ids[4]), ("S3_01", ids[5]),
        ("S3_02", ids[1]), ("S3_02", ids[2]),
        ("S3_04", ids[3]), ("S3_05", ids[3]),
        ("S3_07", ids[3]), ("S3_07", ids[4]), ("S3_07", ids[5]),
    ]


@pytest.fixture
def delivery(tmp_path):
    """Небольшая поставка для проверки границ диапазонов, дублей и связей."""
    (tmp_path / config.NETWORK_FILE).write_text(
        "timestamp,tower_id,users_connected,download_speed,upload_speed,latency,weather,congestion\n"
        "2025-01-01 00:00:00,1,0,0,0,0,Clear,0\n"
        "2025-01-01 00:00:00,1,1,1,1,1,Clear,1\n"
        "2025-01-01 02:00:00,1,-1,0,-1,-1,Clear,2\n"
        "2025-01-01 03:00:00,1,,0,0,0,Clear,1\n",
        encoding="utf-8",
    )
    (tmp_path / config.WEATHER_FILE).write_text(
        "timestamp,location,temperature,precipitation,pressure,humidity,wind_speed,weather_code\n"
        "2025-01-01 00:00:00,Moscow,0,0,1000,100,0,1\n"
        "2025-01-01 00:00:00,Moscow,0,0,1000,100,0,1\n"
        "2025-01-01 03:00:00,Moscow,0,-1,0,101,-1,1\n"
        "2025-01-01 04:00:00,Moscow,0,,1000,0,0,1\n",
        encoding="utf-8",
    )
    session = dict(
        session_id=1, subscriber_id=1, tower_id=1, apn="internet",
        session_start="2025-01-01 10:00:00", session_end="2025-01-01 11:00:00",
        bytes_uploaded=0, bytes_downloaded=0,
    )
    (tmp_path / config.SESSIONS_FILE).write_text(
        json.dumps([session, dict(session, session_id=2, tower_id=99, subscriber_id=2)]),
        encoding="utf-8",
    )
    (tmp_path / config.BILLING_FILE).write_text(
        ",".join(extract.S4_COLUMNS) + "\n"
        "1,1,2025-01-01,2025-01-01,2025-01-01,100,0,unpaid,RUB\n"
        "1,1,2025-01-01,2025-01-01,2025-01-01,100,0,unpaid,RUB\n"
        "2,3,2025-01-01,2025-01-02,2025-01-03,100,50,partially_paid,RUB\n"
        ",1,2025-01-01,2025-01-02,2025-01-03,100,100,paid,RUB\n"
        "3,1,2025-01-02,2025-01-02,2025-01-01,0,-1,unpaid,USD\n"
        "4,1,2025-01-01,2025-01-01,2025-01-01,100,101,paid,RUB\n"
        "5,1,2025-01-01,2025-01-01,2025-01-01,100,50,paid,RUB\n",
        encoding="utf-8",
    )
    return str(tmp_path)


def _extract_delivery(engine, delivery):
    run_id = start_run(engine, "incremental")
    sources = quality.check_files(engine, run_id, delivery)
    extract.run(engine, run_id, "incremental", delivery, 42, sources=sources)
    return run_id


def test_all_sources_and_cross_checks(quality_db, delivery):
    engine, conn = quality_db
    run_id = _extract_delivery(engine, delivery)
    assert quality.run(engine, run_id) == 8
    assert quality.run(engine, run_id) == 8
    results = conn.execute(text("""
        SELECT rule_code, status, rows_failed FROM meta.dq_check_results WHERE run_id = :run_id
    """), {"run_id": run_id}).all()
    assert len({code for code, _, _ in results}) == 39
    assert all(count == 1 for _, status, count in results if status != "PASS")
    assert {code for code, status, _ in results if status == "FAIL"} == {
        "S1_01", "S1_03", "S1_04", "S1_05", "S1_06",
        "S2_01", "S2_03", "S2_04", "S2_05", "S2_06",
        "S4_01", "S4_03", "S4_04", "S4_05", "S4_06", "S4_07", "S4_08", "S4_09",
    }
    assert sorted(code for code, status, _ in results if status == "WARN") == [
        "CROSS_01", "CROSS_02", "CROSS_02", "CROSS_03", "S1_02", "S1_07", "S2_02", "S2_07", "S4_02",
    ]
    assert conn.scalar(text("""
        SELECT count(*) FROM quarantine.rejected_records WHERE run_id = :run_id
    """), {"run_id": run_id}) == 8
    assert conn.scalar(text("""
        SELECT count(*) FROM meta.pipeline_step_logs WHERE run_id = :run_id AND status = 'warning'
    """), {"run_id": run_id}) == 9


@pytest.mark.parametrize(("content", "rule"), [
    (None, "TECH_01"),
    ("[]", "TECH_02"),
    ('[{"session_id": 9}]', "TECH_03"),
    ("{broken", "TECH_04"),
])
def test_file_failures_are_logged_before_extract(quality_db, delivery, tmp_path, content, rule):
    engine, conn = quality_db
    path = tmp_path / config.SESSIONS_FILE
    if content is None:
        path.unlink()
    else:
        path.write_text(content, encoding="utf-8")
    run_id = start_run(engine, "full")
    with pytest.raises(RuntimeError, match=rule):
        quality.check_files(engine, run_id, delivery)
    assert conn.scalar(text("""
        SELECT details->>'failed_rule' FROM meta.pipeline_step_logs
        WHERE run_id = :run_id AND status = 'critical'
    """), {"run_id": run_id}) == rule
    assert conn.scalar(text("""
        SELECT rule_code FROM meta.dq_check_results WHERE run_id = :run_id AND status = 'ERROR'
    """), {"run_id": run_id}) == rule


def test_load_period_and_freshness(quality_db, delivery):
    engine, conn = quality_db
    run_id = _extract_delivery(engine, delivery)
    params = {"run_id": run_id}
    conn.execute(text("""
        UPDATE bronze.s3_subscriber_sessions SET _load_dt = '2020-01-01' WHERE run_id = :run_id
    """), params)
    quality.run(engine, run_id)
    assert conn.scalar(text("""
        SELECT status FROM meta.dq_check_results
        WHERE run_id = :run_id AND source_name = 's3_subscriber_sessions' AND rule_code = 'TECH_06'
    """), params) == "WARN"
    conn.execute(text("""
        UPDATE bronze.s3_subscriber_sessions SET session_start = '2024-12-31' WHERE run_id = :run_id
    """), params)
    with pytest.raises(RuntimeError, match="TECH_05"):
        quality.run(engine, run_id)


def test_missing_weather_stops_pipeline_before_extract(quality_db, delivery, tmp_path, monkeypatch):
    engine, conn = quality_db
    (tmp_path / config.WEATHER_FILE).unlink()
    monkeypatch.setattr(main, "get_settings", lambda: config.Settings(data_dir=delivery))
    monkeypatch.setattr(main, "create_db_engine", lambda settings: engine)
    with pytest.raises(SystemExit) as stopped:
        main.run_pipeline("full")
    assert stopped.value.code == 1
    row = conn.execute(text("""
        SELECT p.status, p.rows_extracted, l.stage, l.details->>'failed_rule'
        FROM meta.pipeline_runs p JOIN meta.pipeline_step_logs l USING (run_id)
        WHERE p.run_id = currval('meta.pipeline_runs_run_id_seq') AND l.status = 'critical'
          AND NOT EXISTS (
              SELECT 1 FROM meta.pipeline_step_logs e WHERE e.run_id = p.run_id AND e.stage = 'extract'
          )
    """)).one()
    assert row == ("failed", 0, "quality", "TECH_01")


def test_csv_structure_and_json_types(delivery, tmp_path):
    with (tmp_path / config.BILLING_FILE).open("a", encoding="utf-8") as target:
        target.write("100,200,300\n")
    with pytest.raises(ValueError, match="число полей"):
        extract.read_billing(delivery)
    with pytest.raises(ValueError, match="bytes_uploaded"):
        quality._validate_types(extract.S3_SESSIONS.name, [{"bytes_uploaded": "invalid"}])
