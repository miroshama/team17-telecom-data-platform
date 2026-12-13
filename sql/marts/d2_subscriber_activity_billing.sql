INSERT INTO gold.d2_subscriber_activity_billing (
    subscriber_id, billing_period,
    active_days, session_count, total_traffic_mb, avg_daily_traffic_mb,
    invoice_count, invoice_amount, paid_amount, outstanding_amount,
    payment_status, _load_dt
)
SELECT 
    s4.subscriber_id,
    s4.billing_period,
    COALESCE(s3.active_days, 0),
    COALESCE(s3.session_count, 0),
    COALESCE(s3.total_traffic_mb, 0),
    COALESCE(s3.avg_daily_traffic_mb, 0),
    s4.invoice_count,
    s4.invoice_amount,
    s4.paid_amount,
    s4.outstanding_amount,
    s4.payment_status,
    NOW()
FROM silver.s4_billing_monthly s4
LEFT JOIN silver.s3_subscriber_monthly s3 
       ON s4.subscriber_id = s3.subscriber_id 
      AND s4.billing_period = s3.billing_period
ON CONFLICT (subscriber_id, billing_period) DO UPDATE SET
    active_days = EXCLUDED.active_days,
    session_count = EXCLUDED.session_count,
    total_traffic_mb = EXCLUDED.total_traffic_mb,
    avg_daily_traffic_mb = EXCLUDED.avg_daily_traffic_mb,
    invoice_count = EXCLUDED.invoice_count,
    invoice_amount = EXCLUDED.invoice_amount,
    paid_amount = EXCLUDED.paid_amount,
    outstanding_amount = EXCLUDED.outstanding_amount,
    payment_status = EXCLUDED.payment_status,
    _load_dt = NOW();