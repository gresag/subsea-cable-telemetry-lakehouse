import os
import sys
import time
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from dotenv import load_dotenv
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.storage_config import StorageConfig

load_dotenv()

EARTH_RADIUS_M = 6371000.0


def build_spark_session(app_name: str, cfg: StorageConfig) -> SparkSession:
    extra_packages = [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
        "org.apache.hadoop:hadoop-azure:3.3.4",
    ]
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
    )
    for key, val in cfg.spark_hadoop_conf().items():
        builder = builder.config(f"spark.hadoop.{key}", val)

    return configure_spark_with_delta_pip(
        builder, extra_packages=extra_packages
    ).getOrCreate()


def haversine_distance_m(
    lat1: Column, lon1: Column, lat2: Column, lon2: Column
) -> Column:
    """Compute great-circle distance in meters using PySpark native trig functions."""
    phi1 = F.radians(lat1)
    phi2 = F.radians(lat2)
    dphi = F.radians(lat2 - lat1)
    dlambda = F.radians(lon2 - lon1)

    a = F.pow(F.sin(dphi / 2.0), 2) + (
        F.cos(phi1) * F.cos(phi2) * F.pow(F.sin(dlambda / 2.0), 2)
    )
    c = 2.0 * F.asin(F.sqrt(F.least(F.lit(1.0), a)))
    return F.lit(EARTH_RADIUS_M) * c


def upsert_delta(
    spark: SparkSession,
    df: DataFrame,
    target_uri: str,
    merge_condition: str,
    partition_cols: list[str],
) -> None:
    """Perform ACID Delta MERGE, creating the target table on the first batch."""
    if df.isEmpty():
        return

    if not DeltaTable.isDeltaTable(spark, target_uri):
        (
            df.write.format("delta")
            .mode("overwrite")
            .partitionBy(*partition_cols)
            .save(target_uri)
        )
        return

    delta_tbl = DeltaTable.forPath(spark, target_uri)
    (
        delta_tbl.alias("target")
        .merge(df.alias("source"), merge_condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def wait_for_bronze_tables(
    spark: SparkSession, das_uri: str, ais_uri: str, timeout_sec: int = 30
) -> bool:
    """Wait until Bronze ingest writes the initial Delta logs before starting Silver streams."""
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if DeltaTable.isDeltaTable(spark, das_uri) and DeltaTable.isDeltaTable(
            spark, ais_uri
        ):
            return True
        time.sleep(1.5)
    return False


def run_silver_correlator() -> None:
    cfg = StorageConfig.from_env()
    run_duration = int(os.getenv("SIMULATION_DURATION_SEC", "60")) + 25

    das_bronze_uri = cfg.get_table_uri("bronze", "das_raw")
    ais_bronze_uri = cfg.get_table_uri("bronze", "ais_raw")

    das_silver_uri = cfg.get_table_uri("silver", "das_normalized")
    ais_silver_uri = cfg.get_table_uri("silver", "ais_deduped")
    matches_silver_uri = cfg.get_table_uri("silver", "corridor_matches")
    chk_base = cfg.get_table_uri("silver", "_checkpoints")

    spark = build_spark_session("SubseaSilverSpatialCorrelator", cfg)

    if not wait_for_bronze_tables(spark, das_bronze_uri, ais_bronze_uri):
        print("[SILVER CORRELATOR] Timed out waiting for Bronze Delta tables.")
        spark.stop()
        return

    das_raw = (
        spark.readStream.format("delta")
        .load(das_bronze_uri)
        .withWatermark("event_timestamp", "15 seconds")
        .dropDuplicates(["event_id"])
    )

    ais_raw = (
        spark.readStream.format("delta")
        .load(ais_bronze_uri)
        .withWatermark("event_timestamp", "15 seconds")
        .dropDuplicates(["event_id"])
    )

    das_norm = das_raw.withColumn(
        "z_das",
        F.round(
            (F.col("rms_energy") - F.col("baseline_mean")) / F.col("baseline_std"),
            4,
        ),
    )

    ais_dedup = ais_raw.select(
        "event_id",
        "mmsi",
        "vessel_name",
        "vessel_type",
        "lat",
        "lon",
        "sog_knots",
        "cog",
        "event_ts",
        "event_timestamp",
        "event_date",
    )

    d = das_norm.alias("d")
    a = ais_dedup.alias("a")

    joined = d.join(
        a,
        on=(
            (F.col("d.event_date") == F.col("a.event_date"))
            & (
                F.col("a.event_timestamp")
                >= F.col("d.event_timestamp") - F.expr("INTERVAL 30 SECONDS")
            )
            & (
                F.col("a.event_timestamp")
                <= F.col("d.event_timestamp") + F.expr("INTERVAL 30 SECONDS")
            )
        ),
        how="inner",
    )

    corridor_matches = (
        joined.withColumn(
            "distance_m",
            F.round(
                haversine_distance_m(
                    F.col("d.cable_lat"),
                    F.col("d.cable_lon"),
                    F.col("a.lat"),
                    F.col("a.lon"),
                ),
                2,
            ),
        )
        .filter(F.col("distance_m") <= 500.0)
        .select(
            F.concat_ws("_", F.col("d.event_id"), F.col("a.event_id")).alias(
                "match_id"
            ),
            F.col("d.event_id").alias("das_event_id"),
            F.col("a.event_id").alias("ais_event_id"),
            F.col("d.cable_segment_id"),
            F.col("d.cable_km"),
            F.col("d.cable_lat"),
            F.col("d.cable_lon"),
            F.col("d.rms_energy"),
            F.col("d.z_das"),
            F.col("d.dominant_freq_hz"),
            F.col("a.mmsi"),
            F.col("a.vessel_name"),
            F.col("a.vessel_type"),
            F.col("a.lat").alias("vessel_lat"),
            F.col("a.lon").alias("vessel_lon"),
            F.col("a.sog_knots"),
            F.col("a.cog"),
            F.col("distance_m"),
            F.col("d.event_timestamp").alias("das_event_ts"),
            F.col("a.event_timestamp").alias("ais_event_ts"),
            F.col("d.event_date"),
        )
    )

    q_das_silver = (
        das_norm.writeStream.foreachBatch(
            lambda df, _: upsert_delta(
                spark,
                df,
                das_silver_uri,
                "target.event_id = source.event_id",
                ["event_date", "cable_segment_id"],
            )
        )
        .option("checkpointLocation", f"{chk_base}/das_normalized")
        .trigger(processingTime="3 seconds")
        .start()
    )

    q_ais_silver = (
        ais_dedup.writeStream.foreachBatch(
            lambda df, _: upsert_delta(
                spark,
                df,
                ais_silver_uri,
                "target.event_id = source.event_id",
                ["event_date"],
            )
        )
        .option("checkpointLocation", f"{chk_base}/ais_deduped")
        .trigger(processingTime="3 seconds")
        .start()
    )

    q_matches = (
        corridor_matches.writeStream.foreachBatch(
            lambda df, _: upsert_delta(
                spark,
                df,
                matches_silver_uri,
                "target.match_id = source.match_id",
                ["event_date", "cable_segment_id"],
            )
        )
        .option("checkpointLocation", f"{chk_base}/corridor_matches")
        .trigger(processingTime="3 seconds")
        .start()
    )

    print(f"[SILVER CORRELATOR] Streaming for {run_duration}s...")
    time.sleep(run_duration)

    q_das_silver.stop()
    q_ais_silver.stop()
    q_matches.stop()
    spark.stop()
    print("[SILVER CORRELATOR] Completed cleanly.")


if __name__ == "__main__":
    run_silver_correlator()
