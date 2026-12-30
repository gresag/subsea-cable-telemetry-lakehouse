SELECT
    quarantine_id,
    source_topic,
    error_code,
    error_detail,
    raw_payload,
    CAST(rejected_ts AS TIMESTAMP) AS rejected_ts,
    CAST(event_date AS DATE) AS event_date
FROM delta_scan('az://quarantine/invalid_telemetry')
