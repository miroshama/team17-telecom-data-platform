import logging

from sqlalchemy import Column, DateTime, Float, Integer, MetaData, Table, Text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine
from sqlalchemy.schema import CreateTable

from src.weather import read_weather

logger = logging.getLogger("telecom_etl.extract")

WEATHER = Table(
    "weather_hourly",
    MetaData(),
    Column("location", Text, primary_key=True),
    Column("timestamp", DateTime, primary_key=True),
    Column("temperature", Float, nullable=False),
    Column("precipitation", Float, nullable=False),
    Column("pressure", Float, nullable=False),
    Column("humidity", Float, nullable=False),
    Column("wind_speed", Float, nullable=False),
    Column("weather_code", Integer, nullable=False),
    schema="bronze",
)


def run(engine: Engine, run_id: int, mode: str, data_dir: str, seed: int) -> int:
    path, rows = read_weather(data_dir)
    statement = insert(WEATHER)
    statement = statement.on_conflict_do_update(
        index_elements=list(WEATHER.primary_key.columns),
        set_={
            column.name: statement.excluded[column.name]
            for column in WEATHER.columns
            if not column.primary_key
        },
    )
    with engine.begin() as connection:
        connection.execute(CreateTable(WEATHER, if_not_exists=True))
        connection.execute(statement, rows)

    logger.info(
        "Loaded %s weather hours from %s into bronze.weather_hourly (run_id=%s)",
        len(rows),
        path,
        run_id,
    )
    return len(rows)
