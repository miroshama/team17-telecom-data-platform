import csv
import logging
from datetime import datetime
from pathlib import Path
from typing import Any

from sqlalchemy import Column, DateTime, Float, Integer, MetaData, Table, Text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine
from sqlalchemy.schema import CreateTable

from src.db import log_data_action
from src.weather import read_weather
from src.config import NETWORK_FILE

logger = logging.getLogger("telecom_etl.extract")

BRONZE_META = MetaData(schema="bronze")

S1_NETWORK = Table(
    "s1_network_monitoring",
    BRONZE_META,
    Column("timestamp", DateTime, primary_key=True, nullable=False),
    Column("tower_id", Integer, primary_key=True, nullable=False),
    Column("users_connected", Integer),
    Column("download_speed", Float),
    Column("upload_speed", Float),
    Column("latency", Float),
    Column("weather", Text),
    Column("congestion", Integer),
    Column("_load_dt", DateTime, nullable=False),
    Column("_source_file", Text),
)

S1_COLUMNS = (
    "timestamp", "tower_id", "users_connected", "download_speed",
    "upload_speed", "latency", "weather", "congestion",
)

S2_WEATHER = Table(
    "s2_weather_data",
    BRONZE_META,
    Column("timestamp", DateTime, primary_key=True, nullable=False),
    Column("temperature", Float),
    Column("precipitation", Float),
    Column("pressure", Float),
    Column("humidity", Float),
    Column("wind_speed", Float),
    Column("weather_code", Integer),
    Column("_load_dt", DateTime, nullable=False),
    Column("_source_file", Text),
)

# S1 чтение/загрузка

def _parse_s1_ts(value: str) -> datetime:
    value = value.strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return datetime.strptime(value, fmt)
        except ValueError:
            continue
    raise ValueError(f"unrecognized S1 timestamp: {value!r}")


def read_network(data_dir: str) -> tuple[Path, list[dict[str, Any]]]:
    path = Path(data_dir) / NETWORK_FILE
    if not path.is_file():
        raise FileNotFoundError(f"{path}: network monitoring file not found")

    rows: list[dict[str, Any]] = []
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if tuple(reader.fieldnames or ()) != S1_COLUMNS:
            raise ValueError(
                f"{path}: unexpected header {reader.fieldnames}, "
                f"expected {list(S1_COLUMNS)}"
            )
        for line_no, raw in enumerate(reader, start=2):
            if not raw or not (raw.get("timestamp") or "").strip():
                continue
            try:
                rows.append({
                    "timestamp": _parse_s1_ts(raw["timestamp"]),
                    "tower_id": int(raw["tower_id"]),
                    "users_connected": int(raw["users_connected"]) if raw["users_connected"].strip() else None,
                    "download_speed": float(raw["download_speed"]) if raw["download_speed"].strip() else None,
                    "upload_speed": float(raw["upload_speed"]) if raw["upload_speed"].strip() else None,
                    "latency": float(raw["latency"]) if raw["latency"].strip() else None,
                    "weather": raw["weather"].strip() or None,
                    "congestion": int(raw["congestion"]) if raw["congestion"].strip() else None,
                })
            except (ValueError, KeyError) as exc:
                raise ValueError(f"{path}:{line_no}: bad row: {raw!r} ({exc})") from exc

    rows.sort(key=lambda r: (r["tower_id"], r["timestamp"]))
    return path, rows


def _upsert_s1(
    engine: Engine,
    rows: list[dict[str, Any]],
    load_dt: datetime,
    source_file: str,
) -> int:
    if not rows:
        return 0
    prepared = [
        {**row, "_load_dt": load_dt, "_source_file": source_file}
        for row in rows
    ]
    statement = insert(S1_NETWORK)
    statement = statement.on_conflict_do_update(
        index_elements=["tower_id", "timestamp"],
        set_={
            column.name: statement.excluded[column.name]
            for column in S1_NETWORK.columns
            if column.name not in ("tower_id", "timestamp", "_load_dt", "_source_file")
        },
    )
    with engine.begin() as connection:
        connection.execute(statement, prepared)
    return len(prepared)

# S2 чтение/загрузка
def _upsert_s2(engine: Engine, rows, load_dt, source_file) -> int:
    if not rows:
        return 0
    prepared = [
        {
            "timestamp": row["timestamp"],
            "temperature": row["temperature"],
            "precipitation": row["precipitation"],
            "pressure": row["pressure"],
            "humidity": row["humidity"],
            "wind_speed": row["wind_speed"],
            "weather_code": row["weather_code"],
            "_load_dt": load_dt,
            "_source_file": source_file,
        }
        for row in rows
    ]
    statement = insert(S2_WEATHER)
    statement = statement.on_conflict_do_update(
        index_elements=["timestamp"],
        set_={
            column.name: statement.excluded[column.name]
            for column in S2_WEATHER.columns
            if column.name not in ("timestamp", "_load_dt", "_source_file")
        },
    )
    with engine.begin() as connection:
        connection.execute(statement, prepared)
    return len(prepared)

#run

def run(engine: Engine, run_id: int, mode: str, data_dir: str, seed: int) -> int:
    total = 0

    # S1 (CSV)
    s1_path, s1_rows = read_network(data_dir)
    log_data_action(engine, run_id, "extract", "read_source",
                    target_table="bronze.s1_network_monitoring",
                    rows_affected=len(s1_rows),
                    details={"source": "s1_network_monitoring", "path": str(s1_path), "mode": mode})
    s1_loaded = _upsert_s1(engine, s1_rows, datetime.utcnow(), s1_path.name)
    log_data_action(engine, run_id, "extract", "upsert_bronze",
                    target_table="bronze.s1_network_monitoring",
                    rows_affected=s1_loaded,
                    details={"mode": mode, "seed": seed})
    total += s1_loaded

    # S2 (CSV)
    s2_path, s2_rows = read_weather(data_dir)
    log_data_action(engine, run_id, "extract", "read_source",
                    target_table="bronze.s2_weather_data",
                    rows_affected=len(s2_rows),
                    details={"source": "s2_weather_data", "path": str(s2_path), "mode": mode})
    s2_loaded = _upsert_s2(engine, s2_rows, datetime.utcnow(), s2_path.name)
    log_data_action(engine, run_id, "extract", "upsert_bronze",
                    target_table="bronze.s2_weather_data",
                    rows_affected=s2_loaded,
                    details={"mode": mode, "seed": seed})
    total += s2_loaded

    return total