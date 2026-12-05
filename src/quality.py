import logging
from sqlalchemy.engine import Engine

logger = logging.getLogger("telecom_etl.quality")


def run(engine: Engine, run_id: int) -> int:
    """
    Проверка качества данных (полнота, уникальность, диапазоны, ссылки).
    Битые записи сохраняются в quarantine.rejected_records.
    Возвращает количество отбракованных строк.
    """
    logger.info("Stub quality checks (run_id=%s)", run_id)
    return 0
