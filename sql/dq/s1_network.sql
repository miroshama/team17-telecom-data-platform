-- S1_02 выполняется по исходным строкам до UPSERT.
WITH measurements AS (
    SELECT s.*,
           lag(timestamp) OVER tower AS previous_ts,
           lead(timestamp) OVER tower AS next_ts,
           min(timestamp) OVER () AS first_ts,
           max(timestamp) OVER () AS last_ts
    FROM bronze.s1_network_monitoring AS s
    WHERE s.run_id = :run_id
    WINDOW tower AS (PARTITION BY tower_id ORDER BY timestamp)
)
SELECT
    b.run_id,
    's1_network_monitoring' AS source_name,
    b.bronze_id,
    rule.rule_code,
    'business' AS check_type,
    CASE WHEN rule.failed THEN rule.severity ELSE 'VALID' END AS outcome,
    CASE WHEN rule.failed THEN rule.reason END AS reason,
    CASE WHEN rule.failed THEN to_jsonb(b) - ARRAY['previous_ts', 'next_ts', 'first_ts', 'last_ts'] END AS raw_payload
FROM measurements AS b
CROSS JOIN LATERAL (
    VALUES
        ('S1_01', 'ERROR', 'NULL в обязательном поле',
            b.tower_id IS NULL OR b.timestamp IS NULL OR b.users_connected IS NULL OR b.congestion IS NULL),
        ('S1_03', 'ERROR', 'Отрицательное число пользователей', b.users_connected < 0),
        ('S1_04', 'ERROR', 'Отрицательная скорость загрузки или отправки',
            b.download_speed < 0 OR b.upload_speed < 0),
        ('S1_05', 'ERROR', 'Отрицательная задержка', b.latency < 0),
        ('S1_06', 'ERROR', 'Значение congestion вне множества 0 и 1', b.congestion NOT IN (0, 1)),
        ('S1_07', 'WARNING', 'Пропущен час наблюдений по вышке',
            b.timestamp - b.previous_ts > interval '1 hour'
            OR (b.previous_ts IS NULL AND b.timestamp > b.first_ts)
            OR (b.next_ts IS NULL AND b.timestamp < b.last_ts))
) AS rule(rule_code, severity, reason, failed);
