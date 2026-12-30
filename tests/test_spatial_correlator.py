import math
from datetime import UTC, datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.spark_jobs.bronze_stream_ingest import validate_ais_batch, validate_das_batch
from src.spark_jobs.silver_spatial_correlator import haversine_distance_m


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.appName("SubseaUnitTests")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_haversine_distance_precision(spark: SparkSession) -> None:
    # ~111.19 meters north along meridian at 53.7N, 6.65E
    df = spark.createDataFrame(
        [(53.7000, 6.6500, 53.7010, 6.6500)], ["lat1", "lon1", "lat2", "lon2"]
    )
    dist = df.select(
        haversine_distance_m(
            F.col("lat1"), F.col("lon1"), F.col("lat2"), F.col("lon2")
        ).alias("d")
    ).collect()[0]["d"]
    assert math.isclose(dist, 111.19, rel_tol=0.01)


def test_bronze_quarantine_rules_reject_invalid_ais(spark: SparkSession) -> None:
    now_iso = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    rows = [
        # Valid row
        (
            f'{{"event_id":"ais-1","mmsi":"211458900","vessel_name":"A","vessel_type":"Cargo","lat":53.7,"lon":6.6,"sog_knots":2.1,"cog":90.0,"event_ts":"{now_iso}"}}',
        ),
        # Invalid MMSI
        (
            f'{{"event_id":"ais-2","mmsi":"123","vessel_name":"B","vessel_type":"Cargo","lat":53.7,"lon":6.6,"sog_knots":2.1,"cog":90.0,"event_ts":"{now_iso}"}}',
        ),
        # Null Island (0,0)
        (
            f'{{"event_id":"ais-3","mmsi":"211458900","vessel_name":"C","vessel_type":"Cargo","lat":0.0,"lon":0.0,"sog_knots":2.1,"cog":90.0,"event_ts":"{now_iso}"}}',
        ),
        # Negative speed
        (
            f'{{"event_id":"ais-4","mmsi":"211458900","vessel_name":"D","vessel_type":"Cargo","lat":53.7,"lon":6.6,"sog_knots":-1.0,"cog":90.0,"event_ts":"{now_iso}"}}',
        ),
        # Malformed JSON
        ('{"event_id":"ais-5", broken',),
    ]
    raw_df = spark.createDataFrame(rows, ["raw_payload"])
    valid_df, invalid_df = validate_ais_batch(raw_df)

    assert valid_df.count() == 1
    codes = {r["error_code"] for r in invalid_df.select("error_code").collect()}
    assert codes == {
        "INVALID_MMSI_FORMAT",
        "INVALID_WGS84_BOUNDS",
        "NEGATIVE_SPEED_OR_ENERGY",
        "MALFORMED_JSON",
    }


def test_bronze_quarantine_rules_reject_invalid_das(spark: SparkSession) -> None:
    now_iso = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    rows = [
        (
            f'{{"event_id":"das-1","cable_segment_id":"NORNED-SEG-01","cable_km":10.0,"cable_lat":53.5,"cable_lon":6.7,"event_ts":"{now_iso}","sampling_hz":500,"rms_energy":1.2,"baseline_mean":1.15,"baseline_std":0.45,"dominant_freq_hz":20.0}}',
        ),
        (
            f'{{"event_id":"das-2","cable_segment_id":"NORNED-SEG-01","cable_km":10.0,"cable_lat":53.5,"cable_lon":6.7,"event_ts":"{now_iso}","sampling_hz":500,"rms_energy":-0.5,"baseline_mean":1.15,"baseline_std":0.45,"dominant_freq_hz":20.0}}',
        ),
    ]
    raw_df = spark.createDataFrame(rows, ["raw_payload"])
    valid_df, invalid_df = validate_das_batch(raw_df)

    assert valid_df.count() == 1
    assert invalid_df.count() == 1
    assert invalid_df.collect()[0]["error_code"] == "NEGATIVE_SPEED_OR_ENERGY"
