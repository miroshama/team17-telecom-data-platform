import csv
import gzip
import io
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen
from zoneinfo import ZoneInfo

from src.config import (
    METEOSTAT_HOURLY_URL,
    METEOSTAT_MOSCOW_STATION,
    MOSCOW_TIMEZONE,
    WEATHER_FILE,
    WEATHER_SAMPLE_FILE,
    get_settings,
)
from src.source_files import csv_rows

LOCATION = "Moscow"
MONTH_START = datetime(2025, 1, 1)
MONTH_END = datetime(2025, 2, 1)
FIELDS = {
    "temperature": ("temp", float),
    "precipitation": ("prcp", float),
    "pressure": ("pres", float),
    "humidity": ("rhum", float),
    "wind_speed": ("wspd", float),
    "weather_code": ("coco", int),
}
CSV_COLUMNS = ("timestamp", "location", *FIELDS)


def fetch_weather():
    moscow = ZoneInfo(MOSCOW_TIMEZONE)
    first_utc = MONTH_START.replace(tzinfo=moscow).astimezone(timezone.utc)
    last_utc = (MONTH_END - timedelta(hours=1)).replace(tzinfo=moscow).astimezone(
        timezone.utc
    )
    rows = []
    for year in range(first_utc.year, last_utc.year + 1):
        url = METEOSTAT_HOURLY_URL.format(year=year, station=METEOSTAT_MOSCOW_STATION)
        with urlopen(url, timeout=30) as response:
            with gzip.GzipFile(fileobj=response) as archive:
                with io.TextIOWrapper(archive, encoding="utf-8") as source:
                    for row in csv.DictReader(source):
                        utc_hour = datetime(
                            int(row["year"]),
                            int(row["month"]),
                            int(row["day"]),
                            int(row["hour"]),
                            tzinfo=timezone.utc,
                        )
                        if first_utc <= utc_hour <= last_utc:
                            rows.append(
                                {
                                    "timestamp": utc_hour.astimezone(moscow).replace(tzinfo=None),
                                    "location": LOCATION,
                                    **{
                                        name: parse(row[field])
                                        for name, (field, parse) in FIELDS.items()
                                    },
                                }
                            )
    rows.sort(key=lambda row: row["timestamp"])
    expected = [
        MONTH_START + timedelta(hours=hour)
        for hour in range((MONTH_END - MONTH_START) // timedelta(hours=1))
    ]
    if [row["timestamp"] for row in rows] != expected:
        raise ValueError("Meteostat archive does not cover every hour of January 2025 in Moscow")
    return rows


def read_weather(data_dir):
    path = Path(data_dir) / WEATHER_FILE
    if not path.is_file():
        path = WEATHER_SAMPLE_FILE
    rows = []
    for line_no, row in enumerate(csv_rows(path, CSV_COLUMNS), start=2):
        try:
            rows.append({
                "timestamp": datetime.fromisoformat(row["timestamp"]),
                "location": row["location"].strip(),
                **{
                    name: parse(row[name]) if row[name].strip() else None
                    for name, (_, parse) in FIELDS.items()
                },
            })
        except ValueError as exc:
            raise ValueError(f"{path.name}, строка {line_no} — {exc}") from exc
    if not rows:
        raise EOFError(f"{path.name} — нет строк с данными")
    locations = {row["location"] for row in rows}
    if "" in locations or len(locations) != 1:
        raise ValueError(f"{path.name} — таблица Bronze рассчитана на одну локацию")
    return path, rows


def main():
    rows = fetch_weather()
    path = Path(get_settings().data_dir) / WEATHER_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as temp_dir:
        staged = Path(temp_dir) / path.name
        with staged.open("w", encoding="utf-8", newline="") as target:
            writer = csv.DictWriter(target, fieldnames=CSV_COLUMNS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        staged.replace(path)
    print(f"Saved {len(rows)} hours from Meteostat to {path}")


if __name__ == "__main__":
    main()
