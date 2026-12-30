SELECT
    alert_id,
    cable_segment_id,
    mmsi,
    distance_m
FROM {{ ref('mart_cable_threat_alerts') }}
WHERE
    distance_m > 500.0
    OR distance_m < 0.0
    OR distance_m IS NULL
