SELECT
    event_id,
    mmsi,
    vessel_name,
    vessel_type,
    CAST(lat AS DOUBLE) AS lat,
    CAST(lon AS DOUBLE) AS lon,
    CAST(sog_knots AS DOUBLE) AS sog_knots,
    CAST(cog AS DOUBLE) AS cog,
    CAST(event_timestamp AS TIMESTAMP) AS event_timestamp,
    CAST(event_date AS DATE) AS event_date
FROM delta_scan('az://silver/ais_deduped')
