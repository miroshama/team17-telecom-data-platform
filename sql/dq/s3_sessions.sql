-- Нумеруем копии только внутри текущей поставки.
WITH sessions AS (
    SELECT
        s.*,
        row_number() OVER (PARTITION BY s.session_id ORDER BY s.bronze_id) AS copy_no
    FROM bronze.s3_subscriber_sessions AS s
    WHERE s.run_id = :run_id
)
SELECT
    b.run_id,
    's3_subscriber_sessions' AS source_name,
    b.bronze_id,
    rule.rule_code,
    'business' AS check_type,
    CASE WHEN rule.failed THEN rule.severity ELSE 'VALID' END AS outcome,
    CASE WHEN rule.failed THEN rule.reason END AS reason,
    CASE WHEN rule.failed THEN to_jsonb(b) - 'copy_no' END AS raw_payload
FROM sessions AS b
CROSS JOIN LATERAL (
    VALUES
        -- Пропуски идентификаторов абонента, вышки и APN проверяют S3_06 и S3_07.
        ('S3_01', 'ERROR', 'NULL в обязательном поле сессии',
            b.session_id IS NULL OR b.session_start IS NULL OR b.session_end IS NULL
            OR b.bytes_uploaded IS NULL OR b.bytes_downloaded IS NULL),
        ('S3_02', 'WARNING', 'Дубликат session_id',
            b.session_id IS NOT NULL AND b.copy_no > 1),
        ('S3_03', 'ERROR', 'Сессия завершилась раньше начала',
            b.session_end < b.session_start),
        ('S3_04', 'ERROR', 'Отрицательный входящий или исходящий трафик',
            b.bytes_uploaded < 0 OR b.bytes_downloaded < 0),
        ('S3_05', 'ERROR', 'Трафик в одном направлении превышает 1 ТиБ',
            b.bytes_uploaded > 1099511627776 OR b.bytes_downloaded > 1099511627776),
        ('S3_06', 'ERROR', 'Отсутствует subscriber_id или tower_id',
            b.subscriber_id IS NULL OR b.tower_id IS NULL),
        ('S3_07', 'ERROR', 'Некорректный APN',
            b.apn IS NULL OR lower(btrim(b.apn)) NOT IN ('internet', 'ims', 'corporate'))
) AS rule(rule_code, severity, reason, failed);
