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

CREATE TABLE IF NOT EXISTS bronze.s1_network_monitoring (
	"timestamp" timestamp NOT NULL,
	tower_id int4 NULL,
	users_connected int4 NULL,
	download_speed float8 NULL,
	upload_speed float8 NULL,
	latency float8 NULL,
	weather varchar(255) NULL,
	congestion int4 NULL,
	_load_dt timestamp DEFAULT now() NOT NULL,
	_source_file varchar(512) NULL
);
CREATE INDEX idx_b1_tower_ts ON bronze.s1_network_monitoring USING btree (tower_id, "timestamp");

CREATE TABLE IF NOT EXISTS bronze.s2_weather_data (
    timestamp     TIMESTAMP       NOT NULL,
    temperature   DOUBLE PRECISION,
    precipitation DOUBLE PRECISION,
    pressure      DOUBLE PRECISION,
    humidity      DOUBLE PRECISION,
    wind_speed    DOUBLE PRECISION,
    -- предлагаю не использовать weather_code и location, т.к. по условиям мы в Москве, а код погоды нигде ни используется
    -- weather_code  INTEGER,
    -- location      VARCHAR(128),
    _load_dt      TIMESTAMP       NOT NULL DEFAULT now(),
    _source_file  VARCHAR(512)
);

CREATE INDEX idx_b2_ts ON bronze.s2_weather_data (timestamp);

CREATE TABLE IF NOT EXISTS bronze.s3_subscriber_sessions (
	session_id int8 NULL,
	subscriber_id int8 NULL,
	session_start timestamp NULL,
	session_end timestamp NULL,
	bytes_uploaded int8 NULL,
	bytes_downloaded int8 NULL,
	apn varchar(128) NULL,
	tower_id int4 NULL,
	_load_dt timestamp DEFAULT now() NOT NULL,
	_source_file varchar(512) NULL
);
CREATE INDEX idx_b3_session ON bronze.s3_subscriber_sessions USING btree (session_id);
CREATE INDEX idx_b3_subscriber ON bronze.s3_subscriber_sessions USING btree (subscriber_id);

CREATE TABLE IF NOT EXISTS bronze.s4_billing (
	invoice_id int8 NULL,
	subscriber_id int8 NULL,
	billing_period date NULL,
	issue_date date NULL,
	due_date date NULL,
	invoice_amount numeric(12, 2) NULL,
	paid_amount numeric(12, 2) NULL,
	payment_status varchar(32) NULL,
	currency varchar(8) NULL,
	_load_dt timestamp DEFAULT now() NOT NULL,
	_source_file varchar(512) NULL
);
CREATE INDEX idx_b4_invoice ON bronze.s4_billing USING btree (invoice_id);
CREATE INDEX idx_b4_subscriber ON bronze.s4_billing USING btree (subscriber_id);