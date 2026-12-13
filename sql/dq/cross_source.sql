-- Межтабличные проверки. При несовпадении сохраняем исходную строку для предупреждения.
-- Пропуски идентификаторов учитываются правилами S3_06 и S4_01.
WITH checks AS (
    SELECT
        s.run_id,
        's3_subscriber_sessions' AS source_name,
        s.bronze_id,
        rule.rule_code,
        rule.reason,
        rule.failed,
        to_jsonb(s) AS raw_payload
    FROM bronze.s3_subscriber_sessions AS s
    CROSS JOIN LATERAL (
        VALUES
            ('CROSS_01', 'Вышка из S3 отсутствует в S1', s.tower_id IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM bronze.s1_network_monitoring n
                WHERE n.run_id = s.run_id AND n.tower_id = s.tower_id
            )),
            ('CROSS_02', 'Абонент из S3 отсутствует в S4', s.subscriber_id IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM bronze.s4_billing b
                WHERE b.run_id = s.run_id AND b.subscriber_id = s.subscriber_id
            ))
    ) AS rule(rule_code, reason, failed)
    WHERE s.run_id = :run_id

    UNION ALL

    SELECT
        b.run_id, 's4_billing', b.bronze_id,
        'CROSS_02', 'Абонент из S4 отсутствует в S3',
        b.subscriber_id IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM bronze.s3_subscriber_sessions s
            WHERE s.run_id = b.run_id AND s.subscriber_id = b.subscriber_id
        ), to_jsonb(b)
    FROM bronze.s4_billing AS b
    WHERE b.run_id = :run_id

    UNION ALL

    SELECT
        n.run_id, 's1_network_monitoring', n.bronze_id,
        'CROSS_03', 'Для измерения S1 нет погоды в S2',
        NOT EXISTS (
            SELECT 1 FROM bronze.s2_weather_data w
            WHERE w.run_id = n.run_id AND w.timestamp = date_trunc('hour', n.timestamp)
        ), to_jsonb(n)
    FROM bronze.s1_network_monitoring AS n
    WHERE n.run_id = :run_id
)
SELECT
    run_id,
    source_name,
    bronze_id,
    rule_code,
    'business' AS check_type,
    CASE WHEN failed THEN 'WARNING' ELSE 'VALID' END AS outcome,
    CASE WHEN failed THEN reason END AS reason,
    CASE WHEN failed THEN raw_payload END AS raw_payload
FROM checks;
