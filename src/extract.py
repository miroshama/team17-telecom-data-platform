from sqlalchemy import Column, DateTime, Float, Integer, MetaData, Table, Text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine
from sqlalchemy.schema import CreateTable

from src.db import log_data_action
from src.weather import read_weather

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
    log_data_action(
        engine=engine,
        run_id=run_id,
        stage="extract",
        action="read_source",
        rows_affected=len(rows),
        details={"source": "weather_hourly", "path": str(path), "mode": mode},
    )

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

    log_data_action(
        engine=engine,
        run_id=run_id,
        stage="extract",
        action="upsert_bronze",
        target_table="bronze.weather_hourly",
        rows_affected=len(rows),
        details={"mode": mode, "seed": seed},
    )
    return len(rows)