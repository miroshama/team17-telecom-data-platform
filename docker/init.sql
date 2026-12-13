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

CREATE TABLE IF NOT EXISTS meta.dq_check_results (
    run_id        INTEGER NOT NULL REFERENCES meta.pipeline_runs(run_id),
    source_name   VARCHAR(64) NOT NULL,
    rule_code     VARCHAR(128) NOT NULL,
    check_type    VARCHAR(16) NOT NULL CHECK (check_type IN ('technical', 'business')),
    rows_checked  BIGINT NOT NULL CHECK (rows_checked >= 0),
    rows_failed   BIGINT NOT NULL CHECK (rows_failed BETWEEN 0 AND rows_checked),
    status        VARCHAR(16) NOT NULL CHECK (status IN ('PASS', 'FAIL', 'WARN', 'ERROR')),
    checked_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, source_name, rule_code)
);

CREATE TABLE IF NOT EXISTS quarantine.rejected_records (
    id           SERIAL PRIMARY KEY,
    run_id       INTEGER NOT NULL REFERENCES meta.pipeline_runs(run_id),
    source_name  VARCHAR(64) NOT NULL,
    bronze_id    BIGINT,
    raw_payload  JSONB NOT NULL,
    failed_rule  VARCHAR(128) NOT NULL,
    rejected_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS bronze.s1_network_monitoring (
    bronze_id BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    run_id INTEGER NOT NULL REFERENCES meta.pipeline_runs(run_id),
	"timestamp" timestamp NOT NULL,
	tower_id int4 NOT NULL,
	users_connected int4 NULL,
	download_speed float8 NULL,
	upload_speed float8 NULL,
	latency float8 NULL,
	weather varchar(255) NULL,
	congestion int4 NULL,
	_load_dt timestamp DEFAULT now() NOT NULL,
	_source_file varchar(512) NULL,
    CONSTRAINT pk_b1_network PRIMARY KEY (tower_id,"timestamp")
);
CREATE INDEX idx_b1_tower_ts ON bronze.s1_network_monitoring USING btree (tower_id, "timestamp");

CREATE TABLE IF NOT EXISTS bronze.s2_weather_data (
    bronze_id BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    run_id INTEGER NOT NULL REFERENCES meta.pipeline_runs(run_id),
    timestamp     TIMESTAMP       NOT NULL,
    temperature   DOUBLE PRECISION,
    precipitation DOUBLE PRECISION,
    pressure      DOUBLE PRECISION,
    humidity      DOUBLE PRECISION,
    wind_speed    DOUBLE PRECISION,
    weather_code  INTEGER,
    -- location      VARCHAR(128),
    _load_dt      TIMESTAMP       NOT NULL DEFAULT now(),
    _source_file  VARCHAR(512),
    CONSTRAINT pk_b2_weather PRIMARY KEY ("timestamp")
);

CREATE INDEX idx_b2_ts ON bronze.s2_weather_data (timestamp);

CREATE TABLE IF NOT EXISTS bronze.s3_subscriber_sessions (
    bronze_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES meta.pipeline_runs(run_id),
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
    bronze_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES meta.pipeline_runs(run_id),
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

CREATE TABLE IF NOT EXISTS gold.d1_network_quality_weather (
	"timestamp" timestamp NOT NULL,
	tower_id int4 NOT NULL,
	users_connected int4 NOT NULL,
	download_speed float8 NULL,
	upload_speed float8 NULL,
	latency float8 NULL,
	congestion int4 NOT NULL,
	temperature float8 NULL,
	precipitation float8 NULL,
	pressure float8 NULL,
	humidity float8 NULL,
	_load_dt timestamp DEFAULT now() NOT NULL,
	CONSTRAINT chk_d1_cong CHECK ((congestion = ANY (ARRAY[0, 1]))),
	CONSTRAINT chk_d1_hum CHECK (((humidity IS NULL) OR ((humidity >= (0)::double precision) AND (humidity <= (100)::double precision)))),
	CONSTRAINT pk_d1 PRIMARY KEY (tower_id, "timestamp")
);
CREATE INDEX idx_d1_ts ON gold.d1_network_quality_weather USING btree ("timestamp");

CREATE TABLE IF NOT EXISTS gold.d2_subscriber_activity_billing (
	subscriber_id int8 NOT NULL,
	billing_period date NOT NULL,
	active_days int4 DEFAULT 0 NOT NULL,
	session_count int4 DEFAULT 0 NOT NULL,
	total_traffic_mb numeric(14, 2) DEFAULT 0 NOT NULL,
	avg_daily_traffic_mb numeric(14, 2) DEFAULT 0 NOT NULL,
	invoice_count int4 DEFAULT 0 NOT NULL,
	invoice_amount numeric(12, 2) DEFAULT 0 NOT NULL,
	paid_amount numeric(12, 2) DEFAULT 0 NOT NULL,
	outstanding_amount numeric(12, 2) DEFAULT 0 NOT NULL,
	payment_status varchar(32) NULL,
	_load_dt timestamp DEFAULT now() NOT NULL,
	CONSTRAINT chk_d2_amounts CHECK (((invoice_amount >= (0)::numeric) AND (paid_amount >= (0)::numeric) AND (paid_amount <= invoice_amount))),
	CONSTRAINT chk_d2_status CHECK (((payment_status IS NULL) OR ((payment_status)::text = ANY ((ARRAY['paid'::character varying, 'partially_paid'::character varying, 'unpaid'::character varying])::text[])))),
	CONSTRAINT pk_d2 PRIMARY KEY (subscriber_id, billing_period)
);

CREATE TABLE IF NOT EXISTS gold.d3_network_traffic_distribution (
	activity_date date NOT NULL,
	tower_id int4 NOT NULL,
	apn varchar(128) NOT NULL,
	subscriber_count int4 NOT NULL,
	session_count int4 NOT NULL,
	total_uploaded_mb numeric(14, 2) NOT NULL,
	total_downloaded_mb numeric(14, 2) NOT NULL,
	total_traffic_mb numeric(14, 2) NOT NULL,
	_load_dt timestamp DEFAULT now() NOT NULL,
	CONSTRAINT chk_d3_counts CHECK (((subscriber_count >= 0) AND (session_count >= 0))),
	CONSTRAINT pk_d3 PRIMARY KEY (activity_date, tower_id, apn)
);
CREATE INDEX idx_d3_apn ON gold.d3_network_traffic_distribution USING btree (apn);
CREATE INDEX idx_d3_tower ON gold.d3_network_traffic_distribution USING btree (tower_id);

CREATE TABLE IF NOT EXISTS silver.s1_network_monitoring (
	"timestamp" timestamp NOT NULL,
	tower_id int4 NOT NULL,
	users_connected int4 NOT NULL,
	download_speed float8 NULL,
	upload_speed float8 NULL,
	latency float8 NULL,
	weather varchar(255) NULL,
	congestion int4 NOT NULL,
	_load_dt timestamp DEFAULT now() NOT NULL,
	CONSTRAINT chk_s1_cong CHECK ((congestion = ANY (ARRAY[0, 1]))),
	CONSTRAINT chk_s1_users CHECK ((users_connected >= 0)),
	CONSTRAINT pk_s1_silver PRIMARY KEY (tower_id, "timestamp")
);

CREATE TABLE IF NOT EXISTS silver.s2_weather_data (
    timestamp     TIMESTAMP       NOT NULL,   -- MSK, один час
    temperature   DOUBLE PRECISION,
    precipitation DOUBLE PRECISION NOT NULL DEFAULT 0,   -- нет осадков = 0
    pressure      DOUBLE PRECISION,                       -- hPa, заведомо корректное
    humidity      DOUBLE PRECISION,
    wind_speed    DOUBLE PRECISION,
    _load_dt      TIMESTAMP       NOT NULL DEFAULT now(),
    CONSTRAINT pk_s2_silver PRIMARY KEY (timestamp),
    CONSTRAINT chk_s2_hum    CHECK (humidity IS NULL OR (humidity BETWEEN 0 AND 100)),
    CONSTRAINT chk_s2_precip CHECK (precipitation >= 0)
);

CREATE TABLE IF NOT EXISTS silver.s3_subscriber_sessions (
	session_id int8 NOT NULL,
	subscriber_id int8 NOT NULL,
	session_start timestamp NOT NULL,
	session_end timestamp NOT NULL,
	bytes_uploaded int8 NOT NULL,
	bytes_downloaded int8 NOT NULL,
	apn varchar(128) NOT NULL,
	tower_id int4 NOT NULL,
	_load_dt timestamp DEFAULT now() NOT NULL,
	CONSTRAINT chk_s3_bytes CHECK (((bytes_uploaded >= 0) AND (bytes_uploaded <= '1099511627776'::bigint) AND (bytes_downloaded >= 0) AND (bytes_downloaded <= '1099511627776'::bigint))),
	CONSTRAINT chk_s3_time CHECK ((session_end >= session_start)),
	CONSTRAINT pk_s3_silver PRIMARY KEY (session_id)
);

CREATE TABLE IF NOT EXISTS silver.s4_billing (
	invoice_id int8 NOT NULL,
	subscriber_id int8 NOT NULL,
	billing_period date NOT NULL,
	issue_date date NOT NULL,
	due_date date NOT NULL,
	invoice_amount numeric(12, 2) NOT NULL,
	paid_amount numeric(12, 2) NOT NULL,
	payment_status varchar(32) NOT NULL,
	currency varchar(8) DEFAULT 'RUB'::character varying NOT NULL,
	_load_dt timestamp DEFAULT now() NOT NULL,
	CONSTRAINT chk_s4_amounts CHECK (((invoice_amount > (0)::numeric) AND (paid_amount >= (0)::numeric) AND (paid_amount <= invoice_amount))),
	CONSTRAINT chk_s4_currency CHECK (((currency)::text = 'RUB'::text)),
	CONSTRAINT chk_s4_dates CHECK ((due_date >= issue_date)),
	CONSTRAINT chk_s4_period CHECK ((billing_period = (date_trunc('month'::text, (billing_period)::timestamp with time zone))::date)),
	CONSTRAINT chk_s4_status CHECK (((payment_status)::text = ANY ((ARRAY['paid'::character varying, 'partially_paid'::character varying, 'unpaid'::character varying])::text[]))),
	CONSTRAINT pk_s4_silver PRIMARY KEY (invoice_id)
);

CREATE TABLE IF NOT EXISTS silver.s3_subscriber_monthly (
	subscriber_id int8 NOT NULL,
	billing_period date NOT NULL,
	active_days int4 NOT NULL,
	session_count int4 NOT NULL,
	total_traffic_mb numeric(14, 2) NOT NULL,
	avg_daily_traffic_mb numeric(14, 2) NOT NULL,
	_load_dt timestamp DEFAULT now() NOT NULL,
	CONSTRAINT chk_s3m_avg CHECK ((avg_daily_traffic_mb >= (0)::numeric)),
	CONSTRAINT chk_s3m_days CHECK ((active_days >= 0)),
	CONSTRAINT chk_s3m_period CHECK ((billing_period = (date_trunc('month'::text, (billing_period)::timestamp with time zone))::date)),
	CONSTRAINT chk_s3m_sess CHECK ((session_count >= 0)),
	CONSTRAINT pk_s3_monthly PRIMARY KEY (subscriber_id, billing_period)
);

CREATE TABLE IF NOT EXISTS silver.s4_billing_monthly (
	subscriber_id int8 NOT NULL,
	billing_period date NOT NULL,
	invoice_count int4 NOT NULL,
	invoice_amount numeric(12, 2) NOT NULL,
	paid_amount numeric(12, 2) NOT NULL,
	outstanding_amount numeric(12, 2) NOT NULL,
	payment_status varchar(32) NOT NULL,
	_load_dt timestamp DEFAULT now() NOT NULL,
	CONSTRAINT chk_s4m_amounts CHECK (((invoice_amount >= (0)::numeric) AND (paid_amount >= (0)::numeric) AND (paid_amount <= invoice_amount))),
	CONSTRAINT chk_s4m_period CHECK ((billing_period = (date_trunc('month'::text, (billing_period)::timestamp with time zone))::date)),
	CONSTRAINT chk_s4m_status CHECK (((payment_status)::text = ANY ((ARRAY['paid'::character varying, 'partially_paid'::character varying, 'unpaid'::character varying])::text[]))),
	CONSTRAINT pk_s4_monthly PRIMARY KEY (subscriber_id, billing_period)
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
