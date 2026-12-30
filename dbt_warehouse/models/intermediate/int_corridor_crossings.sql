WITH windowed_matches AS (
    SELECT
        time_bucket(INTERVAL '10 seconds', das_event_ts) AS window_start,
        cable_segment_id,
        cable_km,
        ANY_VALUE(cable_lat) AS cable_lat,
        ANY_VALUE(cable_lon) AS cable_lon,
        mmsi,
        ANY_VALUE(vessel_name) AS vessel_name,
        ANY_VALUE(vessel_type) AS vessel_type,
        MIN(distance_m) AS min_distance_m,
        AVG(sog_knots) AS avg_sog_knots,
        MAX(z_das) AS max_z_das,
        MAX(rms_energy) AS peak_rms_energy,
        COUNT(*) AS correlated_frames,
        ANY_VALUE(event_date) AS event_date
    FROM {{ ref('stg_corridor_matches') }}
    GROUP BY 1, 2, 3, 6
)

SELECT
    md5(
        CONCAT_WS(
            '|',
            CAST(window_start AS VARCHAR),
            cable_segment_id,
            CAST(cable_km AS VARCHAR),
            mmsi
        )
    ) AS crossing_id,
    window_start,
    window_start + INTERVAL '10 seconds' AS window_end,
    cable_segment_id,
    cable_km,
    cable_lat,
    cable_lon,
    mmsi,
    vessel_name,
    vessel_type,
    ROUND(min_distance_m, 2) AS distance_m,
    ROUND(avg_sog_knots, 2) AS avg_sog_knots,
    ROUND(max_z_das, 4) AS max_z_das,
    ROUND(peak_rms_energy, 4) AS peak_rms_energy,
    correlated_frames,
    (max_z_das > 3.5 AND avg_sog_knots < 3.5 AND min_distance_m <= 500.0) AS is_drag_threat,
    event_date
FROM windowed_matches
