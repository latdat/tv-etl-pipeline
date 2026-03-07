{{ config(
    materialized = 'table',
    dist         = 'contract_id',
    sort         = ['event_date']
) }}

SELECT
    f.event_date,
    f.contract_id,
    f.app_name,
    f.total_duration_sec,
    f.total_duration_hrs,
    r.recency,
    r.frequency,
    r.monetary,
    r.segment,
    r.segment_label
FROM {{ ref('stg_fact_logs') }}    f
LEFT JOIN {{ ref('stg_rfm_segments') }} r
    ON f.contract_id = r.contract_id