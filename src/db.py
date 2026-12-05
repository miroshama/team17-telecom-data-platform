from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

from src.config import Settings


def create_db_engine(settings: Settings) -> Engine:
    return create_engine(settings.db_url, pool_pre_ping=True)
