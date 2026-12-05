import logging
from sqlalchemy.engine import Engine

logger = logging.getLogger("telecom_etl.transform")


def run(engine: Engine, run_id: int, mode: str) -> int:
    """
    Очистка, нормализация типов/дат, дедупликация и загрузка в слой silver.
    Обеспечивает идемпотентность (повторный запуск без дублей).
    Возвращает количество загруженных в silver строк.
    """
    logger.info("Stub transform: mode=%s (run_id=%s)", mode, run_id)
    return 0
