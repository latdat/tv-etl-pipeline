{{ config(materialized='view') }}

SELECT
    event_date,
    UPPER(app_name)                                         AS app_name,
    session_count,
    unique_contracts,
    total_duration_sec,
    ROUND(avg_duration_sec, 2)                              AS avg_duration_sec,
    max_duration_sec,
    ROUND(total_duration_sec / 3600.0, 2)                  AS total_duration_hrs,
    ROUND(total_duration_sec::FLOAT / NULLIF(session_count, 0), 2) AS avg_sec_per_session
FROM dm.daily_summary
WHERE event_date IS NOT NULL