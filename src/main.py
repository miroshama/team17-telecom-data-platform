import argparse
import logging
import sys
import time

from sqlalchemy import text
from sqlalchemy.engine import Engine

from src import extract, marts, quality, transform
from src.config import get_settings
from src.db import create_db_engine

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


def run_pipeline(mode: str) -> None:
    started = time.time()
    settings = get_settings()
    engine = create_db_engine(settings)

    run_id = start_run(engine, mode)
    logger.info("Pipeline started: run_id=%s, mode=%s", run_id, mode)

    extracted_count = quarantined_count = loaded_silver = loaded_gold = 0
    
    try:
        logger.info("Проверка исходных файлов")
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
        # Только один вызов, с передачей mode!
        loaded_gold = marts.run(engine=engine, run_id=run_id, mode=mode)

        # Складываем строки Silver и Gold для общей статистики
        total_loaded = loaded_silver + loaded_gold

        finish_run(
            engine=engine,
            run_id=run_id,
            status="success",
            extracted=extracted_count,
            quarantined=quarantined_count,
            loaded=total_loaded,  # <--- Пишем сумму (Silver + Gold)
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
            loaded=loaded_silver, # При падении пишем хотя бы то, что успело загрузиться в Silver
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
