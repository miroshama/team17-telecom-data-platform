import json
import logging
from typing import Any
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from src.config import Settings

logger = logging.getLogger("telecom_etl.db")


def create_db_engine(settings: Settings) -> Engine:
    return create_engine(settings.db_url, pool_pre_ping=True)


def execute_sql_file(engine: Engine, path: Path, params: dict[str, Any] | None = None) -> None:
    """ выполняет SQL-скрипт из файла с переданными параметрами """
    if not path.is_file():
        raise FileNotFoundError(f"SQL file not found: {path}")
    sql = path.read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.execute(text(sql), params or {})


def log_data_action(
    engine: Engine,
    run_id: int,
    stage: str,
    action: str,
    target_table: str | None = None,
    rows_affected: int = 0,
    status: str = "success",
    details: dict[str, Any] | None = None,
) -> None:
    """ фиксирует действие с данными в лог-поток и в meta.pipeline_step_logs """
    logger.info(
        "[run_id=%s] stage=%s action=%s target=%s rows=%s status=%s details=%s",
        run_id,
        stage,
        action,
        target_table,
        rows_affected,
        status,
        details,
    )
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO meta.pipeline_step_logs
                    (run_id, stage, action, target_table, rows_affected, status, details)
                VALUES
                    (:run_id, :stage, :action, :target_table, :rows_affected, :status, CAST(:details AS JSONB))
                """
            ),
            {
                "run_id": run_id,
                "stage": stage,
                "action": action,
                "target_table": target_table,
                "rows_affected": rows_affected,
                "status": status,
                "details": (
                    json.dumps(details, ensure_ascii=False, default=str)
                    if details is not None
                    else None
                ),
            },
        )