"""
Gold layer: windowed, business-ready aggregates for BI (e.g. Power BI) and alerting.

Computes rolling per-region, per-device-type KPIs: average latency, packet loss, and an
offline-device count, in 1-minute tumbling windows -- the kind of feed that powers an
operations dashboard or feeds an anomaly-detection model.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, when, window


def run_gold_stream(
    spark: SparkSession,
    silver_table_path: str = "./data/silver/events",
    gold_table_path: str = "./data/gold/device_health_1min",
    checkpoint_path: str = "./data/_checkpoints/gold",
):
    silver_stream = spark.readStream.format("delta").load(silver_table_path).withWatermark(
        "event_time", "10 minutes"
    )

    gold_agg = silver_stream.groupBy(
        window(col("event_time"), "1 minute"),
        col("region"),
        col("device_type"),
    ).agg(
        avg("latency_ms").alias("avg_latency_ms"),
        avg("packet_loss_pct").alias("avg_packet_loss_pct"),
        count(when(col("status") == "offline", True)).alias("offline_device_count"),
        count("*").alias("total_events"),
    )

    query = (
        gold_agg.writeStream.format("delta")
        .outputMode("update")
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="10 seconds")
        .start(gold_table_path)
    )
    return query


if __name__ == "__main__":
    from bronze_ingest import get_spark

    spark = get_spark("gold-aggregate")
    q = run_gold_stream(spark)
    q.awaitTermination(timeout=30)
    print("[gold_aggregate] stream stopped after demo window")
