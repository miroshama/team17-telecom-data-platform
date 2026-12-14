import os
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine

DB_URL = os.getenv(
    "DB_URL",
    "postgresql+psycopg2://telecom:telecom_pass@localhost:5439/telecom_db",
)
OUTPUT_DIR = Path(__file__).parent / "output"
OUTPUT_DIR.mkdir(exist_ok=True)


def get_engine():
    return create_engine(DB_URL, pool_pre_ping=True)


def read_view(view: str, columns: list[str]) -> pd.DataFrame:
    engine = get_engine()
    cols = ", ".join(columns)
    return pd.read_sql(f"SELECT {cols} FROM {view}", engine)


def save_fig(fig, name: str) -> None:
    path = OUTPUT_DIR / f"{name}.png"
    fig.savefig(path, dpi=150, bbox_inches="tight")
    print(f"Saved: {path}")