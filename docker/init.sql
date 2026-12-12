CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS quarantine;
CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    run_id           SERIAL PRIMARY KEY,
    started_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at      TIMESTAMPTZ,
    mode             VARCHAR(32) NOT NULL,
    status           VARCHAR(32) NOT NULL,
    rows_extracted   INTEGER NOT NULL DEFAULT 0,
    rows_quarantined INTEGER NOT NULL DEFAULT 0,
    rows_loaded      INTEGER NOT NULL DEFAULT 0,
    error_message    TEXT
);

CREATE TABLE IF NOT EXISTS quarantine.rejected_records (
    id           SERIAL PRIMARY KEY,
    run_id       INTEGER NOT NULL REFERENCES meta.pipeline_runs(run_id),
    source_name  VARCHAR(64) NOT NULL,
    raw_payload  JSONB NOT NULL,
    failed_rule  VARCHAR(128) NOT NULL,
    rejected_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS meta.pipeline_step_logs (
    step_id       SERIAL PRIMARY KEY,
    run_id        INTEGER NOT NULL REFERENCES meta.pipeline_runs(run_id),
    logged_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    stage         VARCHAR(32) NOT NULL,   -- 'extract', 'quality', 'transform', 'marts'
    action        VARCHAR(64) NOT NULL,   -- 'read_file', 'upsert_bronze', 'reject_rows', 'merge_silver', 'refresh_mart'
    target_table  VARCHAR(128),           -- например 'bronze.weather_hourly'
    rows_affected INTEGER NOT NULL DEFAULT 0,
    status        VARCHAR(32) NOT NULL DEFAULT 'success',
    details       JSONB                   -- любые доп. детали: путь к файлу, правило DQ и т.д.
);
