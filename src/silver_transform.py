"""
Silver layer: cleansed, validated, deduplicated, conformed data.

Applies data-quality gates (null checks, enum checks), deduplicates on event_id using
`dropDuplicatesWithinWatermark`, and quarantines bad records to a separate table rather than
silently dropping them -- so downstream teams can audit data quality over time.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, when

VALID_STATUSES = ["ok", "degraded", "offline"]


def apply_quality_gates(bronze_df: DataFrame):
    """Splits the incoming stream into (clean, quarantined) based on quality rules."""
    quality_checked = bronze_df.withColumn(
        "_quality_flag",
        when(col("device_id") == "", "missing_device_id")
        .when(col("latency_ms").isNull(), "missing_latency")
        .when(~col("status").isin(VALID_STATUSES), "invalid_status")
        .otherwise("ok"),
    )

    clean = quality_checked.filter(col("_quality_flag") == "ok").drop("_quality_flag")
    quarantined = quality_checked.filter(col("_quality_flag") != "ok")
    return clean, quarantined


def run_silver_stream(
    spark: SparkSession,
    bronze_table_path: str = "./data/bronze/events",
    silver_table_path: str = "./data/silver/events",
    quarantine_table_path: str = "./data/silver/_quarantine",
    checkpoint_path: str = "./data/_checkpoints/silver",
):
    bronze_stream = (
        spark.readStream.format("delta")
        .load(bronze_table_path)
        .withWatermark("event_time", "10 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )

    clean, quarantined = apply_quality_gates(bronze_stream)

    clean_query = (
        clean.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="5 seconds")
        .start(silver_table_path)
    )

    quarantine_query = (
        quarantined.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path + "_quarantine")
        .trigger(processingTime="5 seconds")
        .start(quarantine_table_path)
    )

    return clean_query, quarantine_query


if __name__ == "__main__":
    from bronze_ingest import get_spark

    spark = get_spark("silver-transform")
    clean_q, quarantine_q = run_silver_stream(spark)
    clean_q.awaitTermination(timeout=30)
    print("[silver_transform] stream stopped after demo window")
