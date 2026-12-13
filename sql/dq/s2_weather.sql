-- S2_02 выполняется по локации и времени до UPSERT. В Bronze одна локация.
WITH hours AS (
    SELECT s.*,
           lag(timestamp) OVER (ORDER BY timestamp) AS previous_ts,
           lead(timestamp) OVER (ORDER BY timestamp) AS next_ts
    FROM bronze.s2_weather_data AS s
    WHERE s.run_id = :run_id
)
SELECT
    b.run_id,
    's2_weather_data' AS source_name,
    b.bronze_id,
    rule.rule_code,
    'business' AS check_type,
    CASE WHEN rule.failed THEN rule.severity ELSE 'VALID' END AS outcome,
    CASE WHEN rule.failed THEN rule.reason END AS reason,
    CASE WHEN rule.failed THEN to_jsonb(b) - ARRAY['previous_ts', 'next_ts'] END AS raw_payload
FROM hours AS b
JOIN meta.pipeline_runs AS p ON p.run_id = b.run_id
CROSS JOIN LATERAL (
    VALUES
        ('S2_01', 'ERROR', 'Отсутствует обязательное значение',
            b.timestamp IS NULL OR b.precipitation IS NULL),
        ('S2_03', 'ERROR', 'Влажность вне диапазона от 0 до 100 процентов',
            b.humidity NOT BETWEEN 0 AND 100),
        ('S2_04', 'ERROR', 'Отрицательные осадки', b.precipitation < 0),
        ('S2_05', 'ERROR', 'Отрицательная скорость ветра', b.wind_speed < 0),
        ('S2_06', 'ERROR', 'Давление меньше или равно нулю', b.pressure <= 0),
        ('S2_07', 'WARNING', 'Нарушена полнота почасового ряда погоды',
            b.timestamp <> date_trunc('hour', b.timestamp)
            OR b.timestamp - b.previous_ts > interval '1 hour'
            OR (p.mode = 'full' AND b.previous_ts IS NULL AND b.timestamp > date_trunc('month', b.timestamp))
            OR (p.mode = 'full' AND b.next_ts IS NULL
                AND b.timestamp + interval '1 hour' < date_trunc('month', b.timestamp) + interval '1 month'))
) AS rule(rule_code, severity, reason, failed);
