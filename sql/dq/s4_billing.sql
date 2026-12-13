WITH invoices AS (
    SELECT s.*, row_number() OVER (PARTITION BY invoice_id ORDER BY bronze_id) AS copy_no
    FROM bronze.s4_billing AS s
    WHERE s.run_id = :run_id
)
SELECT
    b.run_id,
    's4_billing' AS source_name,
    b.bronze_id,
    rule.rule_code,
    'business' AS check_type,
    CASE WHEN rule.failed THEN rule.severity ELSE 'VALID' END AS outcome,
    CASE WHEN rule.failed THEN rule.reason END AS reason,
    CASE WHEN rule.failed THEN to_jsonb(b) - 'copy_no' END AS raw_payload
FROM invoices AS b
CROSS JOIN LATERAL (
    VALUES
        ('S4_01', 'ERROR', 'NULL в обязательном поле счёта',
            b.invoice_id IS NULL OR b.subscriber_id IS NULL OR b.billing_period IS NULL
            OR b.issue_date IS NULL OR b.due_date IS NULL OR b.invoice_amount IS NULL
            OR b.paid_amount IS NULL OR b.payment_status IS NULL OR b.currency IS NULL),
        ('S4_02', 'WARNING', 'Дубликат invoice_id', b.invoice_id IS NOT NULL AND b.copy_no > 1),
        ('S4_03', 'ERROR', 'Сумма счёта меньше или равна нулю', b.invoice_amount <= 0),
        ('S4_04', 'ERROR', 'Отрицательная сумма оплаты', b.paid_amount < 0),
        ('S4_05', 'ERROR', 'Оплата превышает сумму счёта',
            b.invoice_amount > 0 AND b.paid_amount > b.invoice_amount),
        ('S4_06', 'ERROR', 'Срок оплаты раньше даты выставления', b.due_date < b.issue_date),
        ('S4_07', 'ERROR', 'Расчётный период начинается не с первого числа месяца',
            extract(day FROM b.billing_period) <> 1),
        ('S4_08', 'ERROR', 'Статус оплаты не соответствует суммам',
            b.invoice_amount > 0 AND b.paid_amount BETWEEN 0 AND b.invoice_amount
            AND b.payment_status <> CASE
                WHEN b.paid_amount = 0 THEN 'unpaid'
                WHEN b.paid_amount = b.invoice_amount THEN 'paid'
                ELSE 'partially_paid'
            END),
        ('S4_09', 'ERROR', 'Валюта счёта отличается от RUB', b.currency <> 'RUB')
) AS rule(rule_code, severity, reason, failed);
