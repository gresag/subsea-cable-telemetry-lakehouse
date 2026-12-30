import os
import sys
import time
from pathlib import Path

from delta import configure_spark_with_delta_pip
from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.storage_config import StorageConfig  # noqa: E402

load_dotenv()

DAS_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("cable_segment_id", StringType(), True),
        StructField("cable_km", DoubleType(), True),
        StructField("cable_lat", DoubleType(), True),
        StructField("cable_lon", DoubleType(), True),
        StructField("event_ts", StringType(), True),
        StructField("sampling_hz", IntegerType(), True),
        StructField("rms_energy", DoubleType(), True),
        StructField("baseline_mean", DoubleType(), True),
        StructField("baseline_std", DoubleType(), True),
        StructField("dominant_freq_hz", DoubleType(), True),
        StructField("producer_version", StringType(), True),
    ]
)

AIS_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("mmsi", StringType(), True),
        StructField("vessel_name", StringType(), True),
        StructField("vessel_type", StringType(), True),
        StructField("lat", DoubleType(), True),
        StructField("lon", DoubleType(), True),
        StructField("sog_knots", DoubleType(), True),
        StructField("cog", DoubleType(), True),
        StructField("event_ts", StringType(), True),
        StructField("producer_version", StringType(), True),
    ]
)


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


def validate_das_batch(raw_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split raw Kafka DAS frames into valid records and quarantine records."""
    parsed = raw_df.withColumn("data", F.from_json(F.col("raw_payload"), DAS_SCHEMA))
    parsed = parsed.withColumn("parsed_ts", F.to_timestamp(F.col("data.event_ts")))

    error_code = (
        F.when(
            F.col("data").isNull()
            | F.col("data.event_id").isNull()
            | F.col("data.cable_segment_id").isNull()
            | F.col("parsed_ts").isNull(),
            F.lit("MALFORMED_JSON"),
        )
        .when(
            F.col("data.cable_lat").isNull()
            | F.col("data.cable_lon").isNull()
            | (F.col("data.cable_lat") < -90.0)
            | (F.col("data.cable_lat") > 90.0)
            | (F.col("data.cable_lon") < -180.0)
            | (F.col("data.cable_lon") > 180.0)
            | ((F.col("data.cable_lat") == 0.0) & (F.col("data.cable_lon") == 0.0)),
            F.lit("INVALID_WGS84_BOUNDS"),
        )
        .when(
            F.col("data.rms_energy").isNull() | (F.col("data.rms_energy") <= 0.0),
            F.lit("NEGATIVE_SPEED_OR_ENERGY"),
        )
        .when(
            F.col("parsed_ts") > F.current_timestamp() + F.expr("INTERVAL 5 SECONDS"),
            F.lit("FUTURE_EVENT_TIMESTAMP"),
        )
    )

    classified = parsed.withColumn("error_code", error_code)

    valid_df = classified.filter(F.col("error_code").isNull()).select(
        "data.*",
        F.col("parsed_ts").alias("event_timestamp"),
        F.to_date(F.col("parsed_ts")).alias("event_date"),
        F.current_timestamp().alias("ingested_ts"),
    )

    invalid_df = classified.filter(F.col("error_code").isNotNull()).select(
        F.concat(F.lit("qrt-"), F.expr("uuid()")).alias("quarantine_id"),
        F.lit("telemetry.raw.das").alias("source_topic"),
        F.col("error_code"),
        F.concat(F.lit("DAS validation failed: "), F.col("error_code")).alias(
            "error_detail"
        ),
        F.col("raw_payload"),
        F.current_timestamp().alias("rejected_ts"),
        F.to_date(F.current_timestamp()).alias("event_date"),
    )
    return valid_df, invalid_df


def validate_ais_batch(raw_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split raw Kafka AIS frames into valid records and quarantine records."""
    parsed = raw_df.withColumn("data", F.from_json(F.col("raw_payload"), AIS_SCHEMA))
    parsed = parsed.withColumn("parsed_ts", F.to_timestamp(F.col("data.event_ts")))

    error_code = (
        F.when(
            F.col("data").isNull()
            | F.col("data.event_id").isNull()
            | F.col("parsed_ts").isNull(),
            F.lit("MALFORMED_JSON"),
        )
        .when(
            F.col("data.mmsi").isNull() | (~F.col("data.mmsi").rlike("^[0-9]{9}$")),
            F.lit("INVALID_MMSI_FORMAT"),
        )
        .when(
            F.col("data.lat").isNull()
            | F.col("data.lon").isNull()
            | (F.col("data.lat") < -90.0)
            | (F.col("data.lat") > 90.0)
            | (F.col("data.lon") < -180.0)
            | (F.col("data.lon") > 180.0)
            | ((F.col("data.lat") == 0.0) & (F.col("data.lon") == 0.0)),
            F.lit("INVALID_WGS84_BOUNDS"),
        )
        .when(
            F.col("data.sog_knots").isNull() | (F.col("data.sog_knots") < 0.0),
            F.lit("NEGATIVE_SPEED_OR_ENERGY"),
        )
        .when(
            F.col("parsed_ts") > F.current_timestamp() + F.expr("INTERVAL 5 SECONDS"),
            F.lit("FUTURE_EVENT_TIMESTAMP"),
        )
    )

    classified = parsed.withColumn("error_code", error_code)

    valid_df = classified.filter(F.col("error_code").isNull()).select(
        "data.*",
        F.col("parsed_ts").alias("event_timestamp"),
        F.to_date(F.col("parsed_ts")).alias("event_date"),
        F.current_timestamp().alias("ingested_ts"),
    )

    invalid_df = classified.filter(F.col("error_code").isNotNull()).select(
        F.concat(F.lit("qrt-"), F.expr("uuid()")).alias("quarantine_id"),
        F.lit("telemetry.raw.ais").alias("source_topic"),
        F.col("error_code"),
        F.concat(F.lit("AIS validation failed: "), F.col("error_code")).alias(
            "error_detail"
        ),
        F.col("raw_payload"),
        F.current_timestamp().alias("rejected_ts"),
        F.to_date(F.current_timestamp()).alias("event_date"),
    )
    return valid_df, invalid_df


def write_quarantine_and_dlq(
    invalid_df: DataFrame, quarantine_uri: str, bootstrap: str, dlq_topic: str
) -> None:
    if invalid_df.isEmpty():
        return

    invalid_df.write.format("delta").mode("append").partitionBy(
        "event_date", "error_code"
    ).save(quarantine_uri)

    dlq_records = invalid_df.select(
        F.col("source_topic").alias("key"),
        F.to_json(
            F.struct(
                "quarantine_id",
                "source_topic",
                "error_code",
                "error_detail",
                "raw_payload",
                F.date_format("rejected_ts", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias(
                    "rejected_ts"
                ),
            )
        ).alias("value"),
    )

    (
        dlq_records.write.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("topic", dlq_topic)
        .save()
    )


def run_bronze_ingest() -> None:
    cfg = StorageConfig.from_env()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    das_topic = os.getenv("KAFKA_TOPIC_DAS", "telemetry.raw.das")
    ais_topic = os.getenv("KAFKA_TOPIC_AIS", "telemetry.raw.ais")
    dlq_topic = os.getenv("KAFKA_TOPIC_DLQ", "dlq.telemetry.invalid")
    run_duration = int(os.getenv("SIMULATION_DURATION_SEC", "60")) + 15

    das_bronze_uri = cfg.get_table_uri("bronze", "das_raw")
    ais_bronze_uri = cfg.get_table_uri("bronze", "ais_raw")
    quarantine_uri = cfg.get_table_uri("quarantine", "invalid_telemetry")
    chk_base = cfg.get_table_uri("bronze", "_checkpoints")

    spark = build_spark_session("SubseaBronzeStreamIngest", cfg)

    das_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", das_topic)
        .option("startingOffsets", "earliest")
        .load()
        .select(F.col("value").cast("string").alias("raw_payload"))
    )

    ais_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", ais_topic)
        .option("startingOffsets", "earliest")
        .load()
        .select(F.col("value").cast("string").alias("raw_payload"))
    )

    def process_das_microbatch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        valid_df, invalid_df = validate_das_batch(batch_df)
        if not valid_df.isEmpty():
            valid_df.write.format("delta").mode("append").partitionBy(
                "event_date", "cable_segment_id"
            ).save(das_bronze_uri)
        write_quarantine_and_dlq(invalid_df, quarantine_uri, bootstrap, dlq_topic)

    def process_ais_microbatch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        valid_df, invalid_df = validate_ais_batch(batch_df)
        if not valid_df.isEmpty():
            valid_df.write.format("delta").mode("append").partitionBy(
                "event_date"
            ).save(ais_bronze_uri)
        write_quarantine_and_dlq(invalid_df, quarantine_uri, bootstrap, dlq_topic)

    q_das = (
        das_stream.writeStream.foreachBatch(process_das_microbatch)
        .option("checkpointLocation", f"{chk_base}/das_raw")
        .trigger(processingTime="2 seconds")
        .start()
    )

    q_ais = (
        ais_stream.writeStream.foreachBatch(process_ais_microbatch)
        .option("checkpointLocation", f"{chk_base}/ais_raw")
        .trigger(processingTime="2 seconds")
        .start()
    )

    print(f"[BRONZE INGEST] Streaming for {run_duration}s...")
    time.sleep(run_duration)

    q_das.stop()
    q_ais.stop()
    spark.stop()
    print("[BRONZE INGEST] Completed cleanly.")


if __name__ == "__main__":
    run_bronze_ingest()
