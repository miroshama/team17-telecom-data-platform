import os
from dataclasses import dataclass
from pathlib import Path


WEATHER_FILE = "weather_hourly.csv"
WEATHER_SAMPLE_FILE = Path("data") / "raw" / WEATHER_FILE
SESSIONS_FILE = "subscriber_sessions.json"
BILLING_FILE = "billing.csv"
NETWORK_FILE = "Telecom_Network_Data_Data_Engineer.csv"
MOSCOW_TIMEZONE = "Europe/Moscow"
METEOSTAT_HOURLY_URL = "https://data.meteostat.net/hourly/{year}/{station}.csv.gz"
METEOSTAT_MOSCOW_STATION = "27612"


@dataclass(frozen=True)
class Settings:
    db_host: str = os.getenv("DB_HOST", "localhost")
    db_port: int = int(os.getenv("DB_PORT", "5439"))
    db_user: str = os.getenv("POSTGRES_USER", "telecom")
    db_password: str = os.getenv("POSTGRES_PASSWORD", "telecom_pass")
    db_name: str = os.getenv("POSTGRES_DB", "telecom_db")
    random_seed: int = int(os.getenv("RANDOM_SEED", "42"))
    data_dir: str = os.getenv("DATA_DIR", "./data/raw")

    @property
    def db_url(self) -> str:
        return (
            f"postgresql+psycopg2://{self.db_user}:{self.db_password}"
            f"@{self.db_host}:{self.db_port}/{self.db_name}"
        )


def get_settings() -> Settings:
    return Settings()
