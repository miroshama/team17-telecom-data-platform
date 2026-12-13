INSERT INTO gold.d3_network_traffic_distribution (
    activity_date, tower_id, apn,
    subscriber_count, session_count,
    total_uploaded_mb, total_downloaded_mb, total_traffic_mb,
    _load_dt
)
SELECT 
    session_start::date AS activity_date,
    tower_id,
    apn,
    COUNT(DISTINCT subscriber_id) AS subscriber_count,
    COUNT(DISTINCT session_id) AS session_count,
    ROUND(SUM(bytes_uploaded)::numeric / 1048576, 2) AS total_uploaded_mb,
    ROUND(SUM(bytes_downloaded)::numeric / 1048576, 2) AS total_downloaded_mb,
    ROUND(SUM(bytes_uploaded + bytes_downloaded)::numeric / 1048576, 2) AS total_traffic_mb,
    NOW()
FROM silver.s3_subscriber_sessions
GROUP BY session_start::date, tower_id, apn
ON CONFLICT (activity_date, tower_id, apn) DO UPDATE SET
    subscriber_count = EXCLUDED.subscriber_count,
    session_count = EXCLUDED.session_count,
    total_uploaded_mb = EXCLUDED.total_uploaded_mb,
    total_downloaded_mb = EXCLUDED.total_downloaded_mb,
    total_traffic_mb = EXCLUDED.total_traffic_mb,
    _load_dt = NOW();