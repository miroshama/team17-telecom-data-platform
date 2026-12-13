-- S3 очистка, дедупликация и нормализация APN
INSERT INTO silver.s3_subscriber_sessions (
    session_id, subscriber_id, session_start, session_end, bytes_uploaded, bytes_downloaded, apn, tower_id, _load_dt
)
SELECT DISTINCT ON (session_id)
    session_id, subscriber_id, session_start, session_end, bytes_uploaded, bytes_downloaded, 
    UPPER(TRIM(apn)) AS apn, tower_id, NOW()
FROM bronze.s3_subscriber_sessions
WHERE run_id = :run_id
  AND bronze_id NOT IN (
      SELECT bronze_id FROM quarantine.rejected_records 
      WHERE run_id = :run_id AND source_name = 's3_subscriber_sessions'
  )
ORDER BY session_id, bronze_id DESC
ON CONFLICT (session_id) DO UPDATE SET
    session_end = EXCLUDED.session_end, bytes_uploaded = EXCLUDED.bytes_uploaded,
    bytes_downloaded = EXCLUDED.bytes_downloaded, apn = EXCLUDED.apn, _load_dt = NOW();

-- S4 очистка, дедупликация и приведение billing_period к 1-му числу
INSERT INTO silver.s4_billing (
    invoice_id, subscriber_id, billing_period, issue_date, due_date, invoice_amount, paid_amount, payment_status, currency, _load_dt
)
SELECT DISTINCT ON (invoice_id)
    invoice_id, subscriber_id, date_trunc('month', billing_period)::date, issue_date, due_date, 
    invoice_amount, paid_amount, payment_status, currency, NOW()
FROM bronze.s4_billing
WHERE run_id = :run_id
  AND bronze_id NOT IN (
      SELECT bronze_id FROM quarantine.rejected_records 
      WHERE run_id = :run_id AND source_name = 's4_billing'
  )
ORDER BY invoice_id, bronze_id DESC
ON CONFLICT (invoice_id) DO UPDATE SET
    paid_amount = EXCLUDED.paid_amount, payment_status = EXCLUDED.payment_status, _load_dt = NOW();

-- аАгрегат для S3 (Subscriber Monthly)
INSERT INTO silver.s3_subscriber_monthly (
    subscriber_id, billing_period, active_days, session_count, total_traffic_mb, avg_daily_traffic_mb, _load_dt
)
SELECT 
    subscriber_id,
    date_trunc('month', session_start)::date,
    COUNT(DISTINCT session_start::date),
    COUNT(DISTINCT session_id),
    ROUND(SUM(bytes_uploaded + bytes_downloaded)::numeric / 1048576, 2),
    CASE 
        WHEN COUNT(DISTINCT session_start::date) = 0 THEN 0
        ELSE ROUND((SUM(bytes_uploaded + bytes_downloaded)::numeric / 1048576) / COUNT(DISTINCT session_start::date), 2)
    END,
    NOW()
FROM silver.s3_subscriber_sessions
GROUP BY subscriber_id, date_trunc('month', session_start)::date
ON CONFLICT (subscriber_id, billing_period) DO UPDATE SET
    active_days = EXCLUDED.active_days, session_count = EXCLUDED.session_count,
    total_traffic_mb = EXCLUDED.total_traffic_mb, avg_daily_traffic_mb = EXCLUDED.avg_daily_traffic_mb, _load_dt = NOW();

-- агрегат для S4 (Billing Monthly)
INSERT INTO silver.s4_billing_monthly (
    subscriber_id, billing_period, invoice_count, invoice_amount, paid_amount, outstanding_amount, payment_status, _load_dt
)
SELECT 
    subscriber_id, billing_period,
    COUNT(DISTINCT invoice_id),
    SUM(invoice_amount),
    SUM(paid_amount),
    SUM(invoice_amount - paid_amount),
    CASE 
        WHEN SUM(paid_amount) = SUM(invoice_amount) AND SUM(invoice_amount) > 0 THEN 'paid'
        WHEN SUM(paid_amount) > 0 AND SUM(paid_amount) < SUM(invoice_amount) THEN 'partially_paid'
        WHEN SUM(paid_amount) = 0 AND SUM(invoice_amount) > 0 THEN 'unpaid'
        ELSE NULL
    END,
    NOW()
FROM silver.s4_billing
GROUP BY subscriber_id, billing_period
ON CONFLICT (subscriber_id, billing_period) DO UPDATE SET
    invoice_count = EXCLUDED.invoice_count, invoice_amount = EXCLUDED.invoice_amount,
    paid_amount = EXCLUDED.paid_amount, outstanding_amount = EXCLUDED.outstanding_amount,
    payment_status = EXCLUDED.payment_status, _load_dt = NOW();