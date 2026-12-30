{{
    config(
        post_hook="COPY (SELECT * FROM {{ this }}) TO 'az://gold/mart_vessel_traffic' (FORMAT DELTA, OVERWRITE_OR_IGNORE true)"
    )
}}

SELECT
    mmsi,
    ANY_VALUE(vessel_name) AS vessel_name,
    ANY_VALUE(vessel_type) AS vessel_type,
    event_date,
    COUNT(*) AS total_ais_pings,
    ROUND(MIN(sog_knots), 2) AS min_sog_knots,
    ROUND(AVG(sog_knots), 2) AS avg_sog_knots,
    ROUND(MAX(sog_knots), 2) AS max_sog_knots,
    MIN(event_timestamp) AS first_seen_ts,
    MAX(event_timestamp) AS last_seen_ts
FROM {{ ref('stg_ais_positions') }}
GROUP BY mmsi, event_date
