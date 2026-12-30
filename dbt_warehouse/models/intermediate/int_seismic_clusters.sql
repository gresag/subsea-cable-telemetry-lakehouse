WITH high_energy_das AS (
    SELECT
        time_bucket(INTERVAL '15 seconds', event_timestamp) AS window_start,
        cable_segment_id,
        MAX(z_das) AS segment_max_z_das,
        MAX(rms_energy) AS segment_peak_energy,
        AVG(dominant_freq_hz) AS avg_dominant_freq_hz,
        ANY_VALUE(event_date) AS event_date
    FROM {{ ref('stg_das_windows') }}
    WHERE z_das > 4.0
    GROUP BY 1, 2
),

multi_segment_spikes AS (
    SELECT
        window_start,
        COUNT(DISTINCT cable_segment_id) AS affected_segments,
        STRING_AGG(DISTINCT cable_segment_id, ', ' ORDER BY cable_segment_id) AS segment_list,
        ROUND(MAX(segment_max_z_das), 4) AS peak_z_das,
        ROUND(MAX(segment_peak_energy), 4) AS peak_rms_energy,
        ROUND(AVG(avg_dominant_freq_hz), 2) AS mean_freq_hz,
        ANY_VALUE(event_date) AS event_date
    FROM high_energy_das
    GROUP BY 1
    HAVING COUNT(DISTINCT cable_segment_id) >= 3
),

slow_vessels_in_corridor AS (
    SELECT DISTINCT time_bucket(INTERVAL '15 seconds', das_event_ts) AS window_start
    FROM {{ ref('stg_corridor_matches') }}
    WHERE
        distance_m <= 500.0
        AND sog_knots < 3.5
)

SELECT
    md5(CAST(m.window_start AS VARCHAR)) AS seismic_event_id,
    m.window_start,
    m.window_start + INTERVAL '15 seconds' AS window_end,
    m.affected_segments,
    m.segment_list,
    m.peak_z_das,
    m.peak_rms_energy,
    m.mean_freq_hz,
    m.event_date
FROM multi_segment_spikes AS m
LEFT JOIN slow_vessels_in_corridor AS v
    ON m.window_start = v.window_start
WHERE v.window_start IS NULL
