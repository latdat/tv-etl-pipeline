{{ config(
    materialized = 'table',
    dist         = 'even',
    sort         = ['event_date', 'app_name']
) }}

SELECT
    event_date,
    app_name,
    session_count,
    unique_contracts,
    total_duration_sec,
    total_duration_hrs,
    avg_duration_sec,
    avg_sec_per_session,
    max_duration_sec,
    -- % share of daily total watch time
    ROUND(
        total_duration_sec * 100.0
        / NULLIF(SUM(total_duration_sec) OVER (PARTITION BY event_date), 0),
        2
    )                                           AS pct_daily_duration
FROM {{ ref('stg_daily_summary') }}