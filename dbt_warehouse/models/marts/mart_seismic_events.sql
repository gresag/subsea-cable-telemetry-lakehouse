{{
    config(
        post_hook="COPY (SELECT * FROM {{ this }}) TO 'az://gold/mart_seismic_events' (FORMAT DELTA, OVERWRITE_OR_IGNORE true)"
    )
}}

SELECT
    seismic_event_id,
    'SEISMIC_EVENT' AS alert_type,
    window_start,
    window_end,
    affected_segments,
    segment_list,
    peak_z_das,
    peak_rms_energy,
    mean_freq_hz,
    event_date
FROM {{ ref('int_seismic_clusters') }}
