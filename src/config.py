import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    db_host: str = os.getenv("DB_HOST", "localhost")
    db_port: int = int(os.getenv("DB_PORT", "5432"))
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
