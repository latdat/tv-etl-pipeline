SELECT
    contract_id,
    recency,
    frequency,
    monetary,
    UPPER(segment)                              AS segment,
    -- Label thân thiện cho Power BI
        CASE UPPER(segment)
            WHEN 'CHAMPION'  THEN '🏆 Champion'
            WHEN 'LOYAL'     THEN '⭐ Loyal'
            WHEN 'AT RISK'   THEN '⚠️ At Risk'
            WHEN 'NEW USER'  THEN '🆕 New User'
            WHEN 'OTHERS'    THEN '👤 Others'
            ELSE segment
        END AS segment_label
FROM dm.rfm_segments
WHERE contract_id IS NOT NULL