import csv
import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Any

from sqlalchemy import Column, DateTime, Float, Integer, MetaData, Table, Text, BigInteger, Date, Numeric, Identity
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine
from decimal import Decimal, InvalidOperation

from src.db import log_data_action
from src.weather import read_weather
from src.config import NETWORK_FILE
from src.config import SESSIONS_FILE
from src.config import BILLING_FILE

logger = logging.getLogger("telecom_etl.extract")

BRONZE_META = MetaData(schema="bronze")

S1_NETWORK = Table(
    "s1_network_monitoring",
    BRONZE_META,
    Column("bronze_id", BigInteger, Identity(always=True), unique=True, nullable=False),
    Column("run_id", Integer, nullable=False),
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
    Column("bronze_id", BigInteger, Identity(always=True), unique=True, nullable=False),
    Column("run_id", Integer, nullable=False),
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

S3_SESSIONS = Table(
    "s3_subscriber_sessions", BRONZE_META,
    Column("bronze_id", BigInteger, Identity(always=True), primary_key=True),
    Column("run_id", Integer, nullable=False),
    Column("session_id", BigInteger),
    Column("subscriber_id", BigInteger),
    Column("session_start", DateTime),
    Column("session_end", DateTime),
    Column("bytes_uploaded", BigInteger),
    Column("bytes_downloaded", BigInteger),
    Column("apn", Text),
    Column("tower_id", Integer),
    Column("_load_dt", DateTime, nullable=False),
    Column("_source_file", Text),
)

S4_BILLING = Table(
    "s4_billing", BRONZE_META,
    Column("bronze_id", BigInteger, Identity(always=True), primary_key=True),
    Column("run_id", Integer, nullable=False),
    Column("invoice_id", BigInteger),
    Column("subscriber_id", BigInteger),
    Column("billing_period", Date),
    Column("issue_date", Date),
    Column("due_date", Date),
    Column("invoice_amount", Numeric(12, 2)),
    Column("paid_amount", Numeric(12, 2)),
    Column("payment_status", Text),
    Column("currency", Text),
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
    run_id: int,
) -> int:
    if not rows:
        return 0
    prepared = [
        {**row, "_load_dt": load_dt, "_source_file": source_file, "run_id": run_id}
        for row in rows
    ]
    statement = insert(S1_NETWORK)
    statement = statement.on_conflict_do_update(
        index_elements=["tower_id", "timestamp"],
        set_={
            column.name: statement.excluded[column.name]
            for column in S1_NETWORK.columns
            if column.name not in ("tower_id", "timestamp", "bronze_id")
        },
    )
    with engine.begin() as connection:
        connection.execute(statement, prepared)
    return len(prepared)

# S2 чтение/загрузка
def _upsert_s2(engine: Engine, rows, load_dt, source_file, run_id: int) -> int:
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
            "run_id": run_id,
        }
        for row in rows
    ]
    statement = insert(S2_WEATHER)
    statement = statement.on_conflict_do_update(
        index_elements=["timestamp"],
        set_={
            column.name: statement.excluded[column.name]
            for column in S2_WEATHER.columns
            if column.name not in ("timestamp", "bronze_id")
        },
    )
    with engine.begin() as connection:
        connection.execute(statement, prepared)
    return len(prepared)

# S3 чтение/вставка

def _parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    return datetime.fromisoformat(value.strip())


def read_sessions(data_dir: str) -> tuple[Path, list[dict[str, Any]]]:
    path = Path(data_dir) / SESSIONS_FILE
    if not path.is_file():
        raise FileNotFoundError(f"{path}: sessions file not found")
    with path.open(encoding="utf-8") as source:
        raw = json.load(source)
    if not isinstance(raw, list):
        raise ValueError(f"{path}: expected JSON array of sessions")

    rows: list[dict[str, Any]] = []
    for i, item in enumerate(raw, start=1):
        try:
            rows.append({
                "session_id": item.get("session_id"),
                "subscriber_id": item.get("subscriber_id"),
                "session_start": _parse_dt(item.get("session_start")),
                "session_end": _parse_dt(item.get("session_end")),
                "bytes_uploaded": item.get("bytes_uploaded"),
                "bytes_downloaded": item.get("bytes_downloaded"),
                "apn": (item.get("apn") or None),
                "tower_id": item.get("tower_id"),
            })
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{path}:{i}: bad session row: {item!r} ({exc})") from exc
    return path, rows


def _insert_raw(engine: Engine, table: Table, rows, load_dt, source_file, run_id: int) -> int:
    if not rows:
        return 0
    prepared = [{**r, "_load_dt": load_dt, "_source_file": source_file, "run_id": run_id} for r in rows]
    with engine.begin() as conn:
        conn.execute(insert(table), prepared)
    return len(prepared)

# S4 чтение/вставка

def _parse_date(value: str | None):
    if not value:
        return None
    return datetime.fromisoformat(value.strip()).date()


def _parse_decimal(value: str | None):
    if value is None or value == "":
        return None
    try:
        return Decimal(value)
    except InvalidOperation:
        return None


def read_billing(data_dir: str) -> tuple[Path, list[dict[str, Any]]]:
    path = Path(data_dir) / BILLING_FILE
    if not path.is_file():
        raise FileNotFoundError(f"{path}: billing file not found")
    rows: list[dict[str, Any]] = []
    with path.open(encoding="utf-8", newline="") as source:
        reader = csv.DictReader(source)
        expected = {"invoice_id", "subscriber_id", "billing_period", "issue_date",
                    "due_date", "invoice_amount", "paid_amount", "payment_status", "currency"}
        if not expected.issubset(reader.fieldnames or ()):
            raise ValueError(f"{path}: expected columns {sorted(expected)}")
        for line_no, raw in enumerate(reader, start=2):
            if not raw or not (raw.get("invoice_id") or "").strip():
                continue
            try:
                rows.append({
                    "invoice_id": int(raw["invoice_id"]),
                    "subscriber_id": int(raw["subscriber_id"]) if raw["subscriber_id"].strip() else None,
                    "billing_period": _parse_date(raw["billing_period"]),
                    "issue_date": _parse_date(raw["issue_date"]),
                    "due_date": _parse_date(raw["due_date"]),
                    "invoice_amount": _parse_decimal(raw["invoice_amount"]),
                    "paid_amount": _parse_decimal(raw["paid_amount"]),
                    "payment_status": raw["payment_status"].strip() or None,
                    "currency": raw["currency"].strip() or None,
                })
            except (TypeError, ValueError, KeyError) as exc:
                raise ValueError(f"{path}:{line_no}: bad billing row: {raw!r} ({exc})") from exc
    return path, rows

#run

def run(engine: Engine, run_id: int, mode: str, data_dir: str, seed: int) -> int:
    total = 0

    # S1
    s1_path, s1_rows = read_network(data_dir)
    log_data_action(engine, run_id, "extract", "read_source",
                    target_table="bronze.s1_network_monitoring",
                    rows_affected=len(s1_rows),
                    details={"source": "s1_network_monitoring", "path": str(s1_path), "mode": mode})
    total += _upsert_s1(engine, s1_rows, datetime.utcnow(), s1_path.name, run_id)
    log_data_action(engine, run_id, "extract", "upsert_bronze",
                    target_table="bronze.s1_network_monitoring",
                    rows_affected=len(s1_rows),
                    details={"mode": mode, "seed": seed})

    # S2
    s2_path, s2_rows = read_weather(data_dir)
    log_data_action(engine, run_id, "extract", "read_source",
                    target_table="bronze.s2_weather_data",
                    rows_affected=len(s2_rows),
                    details={"source": "s2_weather_data", "path": str(s2_path), "mode": mode})
    total += _upsert_s2(engine, s2_rows, datetime.utcnow(), s2_path.name, run_id)
    log_data_action(engine, run_id, "extract", "upsert_bronze",
                    target_table="bronze.s2_weather_data",
                    rows_affected=len(s2_rows),
                    details={"mode": mode, "seed": seed})

    # S3 (raw insert: дубли сохраняются)
    s3_path, s3_rows = read_sessions(data_dir)
    log_data_action(engine, run_id, "extract", "read_source",
                    target_table="bronze.s3_subscriber_sessions",
                    rows_affected=len(s3_rows),
                    details={"source": "s3_subscriber_sessions", "path": str(s3_path), "mode": mode})
    total += _insert_raw(engine, S3_SESSIONS, s3_rows, datetime.utcnow(), s3_path.name, run_id)
    log_data_action(engine, run_id, "extract", "insert_bronze",
                    target_table="bronze.s3_subscriber_sessions",
                    rows_affected=len(s3_rows),
                    details={"mode": mode, "seed": seed})

    # S4 (raw insert: дубли сохраняются)
    s4_path, s4_rows = read_billing(data_dir)
    log_data_action(engine, run_id, "extract", "read_source",
                    target_table="bronze.s4_billing",
                    rows_affected=len(s4_rows),
                    details={"source": "s4_billing", "path": str(s4_path), "mode": mode})
    total += _insert_raw(engine, S4_BILLING, s4_rows, datetime.utcnow(), s4_path.name, run_id)
    log_data_action(engine, run_id, "extract", "insert_bronze",
                    target_table="bronze.s4_billing",
                    rows_affected=len(s4_rows),
                    details={"mode": mode, "seed": seed})

    return total