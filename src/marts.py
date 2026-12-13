import logging
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import Engine

from src.db import log_data_action, execute_sql_file

logger = logging.getLogger("telecom_etl.marts")
SQL_DIR = Path(__file__).resolve().parents[1] / "sql" / "marts"

# скрипты и целевые таблицы для логов
MART_SCRIPTS = (
    ("gold.d1_network_quality_weather", "d1_network_quality_weather.sql"),
    ("gold.d2_subscriber_activity_billing", "d2_subscriber_activity_billing.sql"),
    ("gold.d3_network_traffic_distribution", "d3_network_traffic_distribution.sql"),
)

def _truncate_gold(engine: Engine) -> None:
    """ в режиме full полностью очищаем витрины перед сборкой """
    logger.info("Режим full: очистка витрин Gold...")
    with engine.begin() as conn:
        for table, _ in MART_SCRIPTS:
            conn.execute(text(f"TRUNCATE TABLE {table}"))


def run(engine: Engine, run_id: int, mode: str = "full") -> int:
    """
    строим аналитические витрины D1–D3 в слое gold.
    """
    logger.info("Построение витрин Gold (mode=%s, run_id=%s)", mode, run_id)

    if mode == "full":
        _truncate_gold(engine)

    # последовательно выполняем скрипты для каждой витрины
    for target_table, filename in MART_SCRIPTS:
        sql_path = SQL_DIR / filename
        
        execute_sql_file(engine, sql_path)
        
        # пишем в лог, что витрина собрана (пока без подсчета строк)
        log_data_action(
            engine=engine, 
            run_id=run_id, 
            stage="marts", 
            action="refresh_mart",
            target_table=target_table,
            details={"mode": mode, "sql_file": filename}
        )

    # считаем итоговое количество строк во всех витринах для summary
    total_loaded = 0
    with engine.begin() as conn:
        for target_table, _ in MART_SCRIPTS:
            count = conn.execute(text(f"SELECT COUNT(*) FROM {target_table}")).scalar_one()
            logger.info("Таблица %s: %s строк", target_table, count)
            total_loaded += count

    # общая запись в лог
    log_data_action(
        engine=engine, 
        run_id=run_id, 
        stage="marts", 
        action="summary",
        target_table="gold.*",
        rows_affected=total_loaded,
        details={"mode": mode, "total_tables": len(MART_SCRIPTS)}
    )
    
    logger.info("Сборка Gold завершена. Всего строк в витринах: %s", total_loaded)
    return total_loaded
