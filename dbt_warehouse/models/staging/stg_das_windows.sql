SELECT
    event_id,
    cable_segment_id,
    CAST(cable_km AS DOUBLE) AS cable_km,
    CAST(cable_lat AS DOUBLE) AS cable_lat,
    CAST(cable_lon AS DOUBLE) AS cable_lon,
    CAST(sampling_hz AS INTEGER) AS sampling_hz,
    CAST(rms_energy AS DOUBLE) AS rms_energy,
    CAST(baseline_mean AS DOUBLE) AS baseline_mean,
    CAST(baseline_std AS DOUBLE) AS baseline_std,
    CAST(z_das AS DOUBLE) AS z_das,
    CAST(dominant_freq_hz AS DOUBLE) AS dominant_freq_hz,
    CAST(event_timestamp AS TIMESTAMP) AS event_timestamp,
    CAST(event_date AS DATE) AS event_date
FROM delta_scan('az://silver/das_normalized')
