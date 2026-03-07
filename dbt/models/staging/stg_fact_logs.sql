SELECT
    elasticsearch_id                            AS log_id,
    contract_id,
    mac_address,
    total_duration_sec,
    ROUND(total_duration_sec / 3600.0, 4)       AS total_duration_hrs,
    UPPER(app_name)                             AS app_name,
    event_date,
    source_file,
    run_id,
    loaded_at
FROM dm.fact_logs
WHERE contract_id IS NOT NULL
  AND total_duration_sec BETWEEN 1 AND 86400