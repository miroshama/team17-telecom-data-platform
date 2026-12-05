-- Проверка истории запусков пайплайна
SELECT
    run_id,
    started_at,
    finished_at,
    mode,
    status,
    rows_extracted,
    rows_quarantined,
    rows_loaded
FROM meta.pipeline_runs
ORDER BY run_id DESC
LIMIT 10;
