import logging
from sqlalchemy.engine import Engine

logger = logging.getLogger("telecom_etl.marts")


def run(engine: Engine, run_id: int) -> None:
    """
    Построение аналитических и ML-ready витрин в слое gold.
    """
    logger.info("Stub marts build (run_id=%s)", run_id)
