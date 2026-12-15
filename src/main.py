import argparse
import logging
import shutil
import sys
import time
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import Engine

from src import extract, marts, quality, transform
from src.config import (
    BILLING_FILE,
    SESSIONS_FILE,
    WEATHER_FILE,
    WEATHER_SAMPLE_FILE,
    get_settings,
)
from src.db import create_db_engine, log_data_action
from src.generate_sources import INVOICE_ROWS, SESSION_ROWS, write_sources
from src.weather import main as generate_weather

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("telecom_etl")


def start_run(engine: Engine, mode: str) -> int:
    with engine.begin() as conn:
        result = conn.execute(
            text(
                "INSERT INTO meta.pipeline_runs (mode, status) "
                "VALUES (:mode, 'running') RETURNING run_id"
            ),
            {"mode": mode},
        )
        return result.scalar_one()


def finish_run(
    engine: Engine,
    run_id: int,
    status: str,
    extracted: int = 0,
    quarantined: int = 0,
    loaded: int = 0,
    error_message: str | None = None,
) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                UPDATE meta.pipeline_runs
                SET finished_at = NOW(),
                    status = :status,
                    rows_extracted = :extracted,
                    rows_quarantined = :quarantined,
                    rows_loaded = :loaded,
                    error_message = :error_message
                WHERE run_id = :run_id
                """
            ),
            {
                "run_id": run_id,
                "status": status,
                "extracted": extracted,
                "quarantined": quarantined,
                "loaded": loaded,
                "error_message": error_message,
            },
        )


def ensure_raw_sources(engine: Engine, run_id: int, data_dir: str, seed: int) -> None:
    """Генерирует недостающие синтетические и погодные файлы перед запуском пайплайна."""
    target_dir = Path(data_dir)
    target_dir.mkdir(parents=True, exist_ok=True)

    sessions_path = target_dir / SESSIONS_FILE
    billing_path = target_dir / BILLING_FILE
    if not sessions_path.is_file() or not billing_path.is_file():
        logger.info("Generating synthetic sources (S3, S4) into %s...", data_dir)
        write_sources(data_dir, seed)
        log_data_action(
            engine=engine,
            run_id=run_id,
            stage="prepare",
            action="generate_sources",
            rows_affected=SESSION_ROWS + INVOICE_ROWS,
            details={"data_dir": data_dir, "seed": seed},
        )

    weather_path = target_dir / WEATHER_FILE
    if not weather_path.is_file():
        if WEATHER_SAMPLE_FILE.is_file():
            logger.info("Copying weather sample from %s to %s...", WEATHER_SAMPLE_FILE, weather_path)
            shutil.copy2(WEATHER_SAMPLE_FILE, weather_path)
            source_kind = "sample_copy"
        else:
            logger.info("Fetching weather source (S2) from Meteostat...")
            generate_weather()
            source_kind = "meteostat_fetch"

        log_data_action(
            engine=engine,
            run_id=run_id,
            stage="prepare",
            action="prepare_weather",
            details={"path": str(weather_path), "source": source_kind},
        )


def run_pipeline(mode: str) -> None:
    started = time.time()
    settings = get_settings()
    engine = create_db_engine(settings)

    run_id = start_run(engine, mode)
    logger.info("Pipeline started: run_id=%s, mode=%s", run_id, mode)

    extracted_count = quarantined_count = loaded_silver = loaded_gold = 0

    try:
        logger.info("[0/4] Подготовка и проверка исходных файлов")
        ensure_raw_sources(engine, run_id, settings.data_dir, settings.random_seed)
        sources = quality.check_files(engine, run_id, settings.data_dir)

        logger.info("[1/4] Extract -> bronze")
        extracted_count = extract.run(
            engine=engine,
            run_id=run_id,
            mode=mode,
            data_dir=settings.data_dir,
            seed=settings.random_seed,
            sources=sources,
        )

        logger.info("[2/4] Data Quality -> quarantine")
        quarantined_count = quality.run(engine=engine, run_id=run_id)

        logger.info("[3/4] Transform -> silver")
        loaded_silver = transform.run(engine=engine, run_id=run_id, mode=mode)

        logger.info("[4/4] Marts -> gold")
        loaded_gold = marts.run(engine=engine, run_id=run_id, mode=mode)

        total_loaded = loaded_silver + loaded_gold

        finish_run(
            engine=engine,
            run_id=run_id,
            status="success",
            extracted=extracted_count,
            quarantined=quarantined_count,
            loaded=total_loaded,
        )

        elapsed = time.time() - started
        logger.info(
            "Pipeline finished in %.2fs (extracted=%s, quarantined=%s, loaded_silver=%s, loaded_gold=%s)",
            elapsed,
            extracted_count,
            quarantined_count,
            loaded_silver,
            loaded_gold,
        )
    except Exception as exc:
        logger.exception("Pipeline failed (run_id=%s): %s", run_id, exc)
        finish_run(
            engine=engine,
            run_id=run_id,
            status="failed",
            extracted=extracted_count,
            quarantined=quarantined_count,
            loaded=loaded_silver,
            error_message=str(exc),
        )
        sys.exit(1)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Telecom Data ETL Pipeline")
    parser.add_argument(
        "--mode",
        choices=["full", "incremental"],
        default="full",
        help="Pipeline execution mode",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_pipeline(args.mode)