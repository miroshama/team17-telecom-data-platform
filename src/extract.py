import logging
from sqlalchemy.engine import Engine

logger = logging.getLogger("telecom_etl.extract")


def run(engine: Engine, run_id: int, mode: str, data_dir: str, seed: int) -> int:
    """
    Загрузка сырых данных (CSV/JSON) в слой bronze.
    Возвращает количество извлечённых строк.
    """
    logger.info(
        "Stub extract: mode=%s, data_dir=%s, seed=%s (run_id=%s)",
        mode,
        data_dir,
        seed,
        run_id,
    )
    return 0
