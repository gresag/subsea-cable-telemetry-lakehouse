{{
    config(
        post_hook="COPY (SELECT * FROM {{ this }}) TO 'az://gold/mart_quarantine_summary' (FORMAT DELTA, OVERWRITE_OR_IGNORE true)"
    )
}}

SELECT
    event_date,
    source_topic,
    error_code,
    COUNT(*) AS rejected_count,
    MIN(rejected_ts) AS first_rejected_ts,
    MAX(rejected_ts) AS last_rejected_ts
FROM {{ ref('stg_quarantine_events') }}
GROUP BY event_date, source_topic, error_code
