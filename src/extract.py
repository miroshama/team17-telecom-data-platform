import json
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from sqlalchemy import BigInteger, Column, Date, DateTime, Float, Identity, Integer, MetaData, Numeric, Table, Text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine

from src.config import BILLING_FILE, NETWORK_FILE, SESSIONS_FILE, WEATHER_FILE
from src.db import log_data_action
from src.source_files import csv_rows, require_columns
from src.weather import read_weather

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
    Column("weather", Text(255)),
    Column("congestion", Integer),
    Column("_load_dt", DateTime, nullable=False),
    Column("_source_file", Text),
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
    Column("apn", Text(128)),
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
    Column("payment_status", Text(32)),
    Column("currency", Text(8)),
    Column("_load_dt", DateTime, nullable=False),
    Column("_source_file", Text),
)


def _source_columns(table: Table) -> tuple[str, ...]:
    metadata = {"bronze_id", "run_id", "_load_dt", "_source_file"}
    return tuple(name for name in table.columns.keys() if name not in metadata)


S1_COLUMNS = _source_columns(S1_NETWORK)
S3_COLUMNS = _source_columns(S3_SESSIONS)
S4_COLUMNS = _source_columns(S4_BILLING)
Rows = list[dict[str, Any]]
Sources = dict[str, tuple[Path, Rows]]


def _parse_s1_ts(value: str) -> datetime:
    value = value.strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return datetime.strptime(value, fmt)
        except ValueError:
            continue
    raise ValueError(f"unrecognized S1 timestamp: {value!r}")


def _optional(value: str, parse):
    return parse(value) if value.strip() else None


def read_network(data_dir: str) -> tuple[Path, Rows]:
    path = Path(data_dir) / NETWORK_FILE
    rows = []
    for number, row in enumerate(csv_rows(path, S1_COLUMNS, exact=True), start=2):
        try:
            rows.append({
                "timestamp": _parse_s1_ts(row["timestamp"]),
                "tower_id": int(row["tower_id"]),
                "users_connected": _optional(row["users_connected"], int),
                "download_speed": _optional(row["download_speed"], float),
                "upload_speed": _optional(row["upload_speed"], float),
                "latency": _optional(row["latency"], float),
                "weather": row["weather"].strip() or None,
                "congestion": _optional(row["congestion"], int),
            })
        except ValueError as exc:
            raise ValueError(f"{path.name}, строка {number} — {exc}") from exc
    return path, rows


def read_sessions(data_dir: str) -> tuple[Path, Rows]:
    path = Path(data_dir) / SESSIONS_FILE
    content = path.read_text(encoding="utf-8-sig")
    if not content.strip():
        raise EOFError(f"{path.name} — пустой файл")
    data = json.loads(content)
    if not isinstance(data, list) or not all(isinstance(item, dict) for item in data):
        raise ValueError(f"{path.name} — ожидается массив объектов")
    if data:
        require_columns(path, (key for item in data for key in item), S3_COLUMNS)

    rows = []
    for number, item in enumerate(data, start=1):
        row = {name: item.get(name) for name in S3_COLUMNS}
        for name in ("session_start", "session_end"):
            value = row[name]
            if value is None or value == "":
                row[name] = None
            elif isinstance(value, str):
                row[name] = datetime.fromisoformat(value.strip())
            else:
                raise ValueError(f"{path.name}, запись {number} — неверный тип {name}")
        rows.append(row)
    return path, rows


def _parse_decimal(value: str) -> Decimal:
    try:
        amount = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("Ожидается числовая сумма") from exc
    if not amount.is_finite() or abs(amount) >= 10**10 or amount != amount.quantize(Decimal("0.01")):
        raise ValueError("Ожидается NUMERIC(12, 2)")
    return amount


def _parse_date(value: str):
    return datetime.fromisoformat(value.strip()).date()


def read_billing(data_dir: str) -> tuple[Path, Rows]:
    path = Path(data_dir) / BILLING_FILE
    rows = []
    for number, row in enumerate(csv_rows(path, S4_COLUMNS), start=2):
        try:
            rows.append({
                "invoice_id": _optional(row["invoice_id"], int),
                "subscriber_id": _optional(row["subscriber_id"], int),
                "billing_period": _optional(row["billing_period"], _parse_date),
                "issue_date": _optional(row["issue_date"], _parse_date),
                "due_date": _optional(row["due_date"], _parse_date),
                "invoice_amount": _optional(row["invoice_amount"], _parse_decimal),
                "paid_amount": _optional(row["paid_amount"], _parse_decimal),
                "payment_status": row["payment_status"].strip() or None,
                "currency": row["currency"].strip() or None,
            })
        except ValueError as exc:
            raise ValueError(f"{path.name}, строка {number} — {exc}") from exc
    return path, rows


SOURCE_READERS = {
    S1_NETWORK.name: (NETWORK_FILE, read_network),
    S2_WEATHER.name: (WEATHER_FILE, read_weather),
    S3_SESSIONS.name: (SESSIONS_FILE, read_sessions),
    S4_BILLING.name: (BILLING_FILE, read_billing),
}
UPSERT_KEYS = {S1_NETWORK.name: ("tower_id", "timestamp"), S2_WEATHER.name: ("location", "timestamp")}


def _load(engine: Engine, table: Table, path: Path, rows: Rows, run_id: int) -> int:
    if not rows:
        return 0

    stmt = insert(table)
    if table.name in UPSERT_KEYS:
        unique = {}
        for row in rows:
            key = tuple(row[field] for field in UPSERT_KEYS[table.name])
            unique.setdefault(key, row)
        rows = list(unique.values())
        stmt = stmt.on_conflict_do_update(
            index_elements=table.primary_key.columns.keys(),
            set_={
                c.name: stmt.excluded[c.name]
                for c in table.columns if not c.primary_key and c.name != "bronze_id"
            },
        )

    metadata = {"run_id": run_id, "_load_dt": datetime.utcnow(), "_source_file": path.name}
    columns = _source_columns(table)
    prepared = [{name: row[name] for name in columns} | metadata for row in rows]
    with engine.begin() as conn:
        conn.execute(stmt, prepared)
    return len(rows)


def run(
    engine: Engine, run_id: int, mode: str, data_dir: str, seed: int, sources: Sources | None = None,
) -> int:
    if sources is None:
        sources = {name: reader(data_dir) for name, (_, reader) in SOURCE_READERS.items()}

    total = 0
    for name in SOURCE_READERS:
        path, rows = sources[name]
        table = BRONZE_META.tables[f"bronze.{name}"]
        log_data_action(
            engine, run_id, "extract", "read_source", table.fullname, len(rows),
            details={"source": name, "path": str(path), "mode": mode},
        )
        count = _load(engine, table, path, rows, run_id)
        action = "upsert_bronze" if name in UPSERT_KEYS else "insert_bronze"
        log_data_action(
            engine, run_id, "extract", action, table.fullname, count,
            details={"mode": mode, "seed": seed},
        )
        total += count
    return total
