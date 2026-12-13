import logging
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import Engine

from src.db import log_data_action, execute_sql_file

logger = logging.getLogger("telecom_etl.transform")
SQL_DIR = Path(__file__).resolve().parents[1] / "sql" / "transform"


def _truncate_silver(engine: Engine) -> None:
    """ в режиме full полностью пересобираем silver-слой """
    tables = [
        "silver.s1_network_monitoring",
        "silver.s2_weather_data",
        "silver.s3_subscriber_sessions",
        "silver.s4_billing",
        "silver.s3_subscriber_monthly",
        "silver.s4_billing_monthly"
    ]
    logger.info("Режим full: очистка таблиц Silver...")
    with engine.begin() as conn:
        for t in tables:
            conn.execute(text(f"TRUNCATE TABLE {t}"))

def run(engine: Engine, run_id: int, mode: str) -> int:
    """
    очистка, нормализация типов/дат, дедуплкация и загрузка в серебряный.
    Обеспечиваем идемпотентность.
    """
    logger.info("Запуск Transform (mode=%s, run_id=%s)", mode, run_id)

    if mode == "full":
        _truncate_silver(engine)

    # S1 + S2
    execute_sql_file(engine, SQL_DIR / "s1_s2.sql", {"run_id": run_id})
    log_data_action(
        engine=engine, run_id=run_id, stage="transform", action="load_silver_s1_s2",
        target_table="silver.s1_network_monitoring, silver.s2_weather_data",
        details={"mode": mode, "step": "s1_s2"}
    )

    # S3 + S4 (включая месячные агрегаты)
    execute_sql_file(engine, SQL_DIR / "s3_s4.sql", {"run_id": run_id})
    log_data_action(
        engine=engine, run_id=run_id, stage="transform", action="load_silver_s3_s4",
        target_table="silver.s3_subscriber_sessions, silver.s4_billing, silver.monthly_aggs",
        details={"mode": mode, "step": "s3_s4"}
    )

    # считаем итоговое количество строк
    total_loaded = 0
    with engine.begin() as conn:
        for table in [
            "silver.s1_network_monitoring", "silver.s2_weather_data",
            "silver.s3_subscriber_sessions", "silver.s4_billing"
        ]:
            total_loaded += conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar_one()

    log_data_action(
        engine=engine, run_id=run_id, stage="transform", action="summary",
        rows_affected=total_loaded,
        details={"mode": mode, "total_tables": 6}
    )
    logger.info("Трансформация завершена. Загружено строк: %s", total_loaded)
    return total_loaded
