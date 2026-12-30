{{
    config(
        post_hook="COPY (SELECT * FROM {{ this }}) TO 'az://gold/mart_cable_threat_alerts' (FORMAT DELTA, OVERWRITE_OR_IGNORE true)"
    )
}}

SELECT
    crossing_id AS alert_id,
    'CABLE_DRAG_THREAT' AS alert_type,
    CASE
        WHEN max_z_das >= 5.0 AND distance_m <= 250.0 THEN 'CRITICAL'
        ELSE 'HIGH'
    END AS severity,
    window_start,
    window_end,
    cable_segment_id,
    cable_km,
    cable_lat,
    cable_lon,
    mmsi,
    vessel_name,
    vessel_type,
    distance_m,
    avg_sog_knots,
    max_z_das,
    peak_rms_energy,
    correlated_frames,
    event_date
FROM {{ ref('int_corridor_crossings') }}
WHERE is_drag_threat = TRUE
