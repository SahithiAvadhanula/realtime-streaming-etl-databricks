"""
Bronze layer: raw, append-only ingestion from the source into a Delta table.

No transformation happens here beyond capturing metadata (ingestion timestamp, source file) --
Bronze is the immutable system of record for exactly what was received.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("region", StringType(), True),
    StructField("status", StringType(), True),
    StructField("latency_ms", DoubleType(), True),
    StructField("packet_loss_pct", DoubleType(), True),
    StructField("event_time", StringType(), True),
])


def get_spark(app_name: str = "bronze-ingest") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def run_bronze_stream(
    spark: SparkSession,
    source_path: str = "./data/landing",
    bronze_table_path: str = "./data/bronze/events",
    checkpoint_path: str = "./data/_checkpoints/bronze",
):
    """Reads newly-arrived JSON files as a stream and appends them to the Bronze Delta table.

    On Databricks, swap `.format("json")` for `.format("cloudFiles")` with
    `cloudFiles.format = json` to get Auto Loader's schema inference + evolution and
    exactly-once file tracking against Azure Blob Storage / S3.
    """
    raw_stream = (
        spark.readStream.format("json")
        .schema(EVENT_SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .load(source_path)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", input_file_name())
    )

    query = (
        raw_stream.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="5 seconds")
        .start(bronze_table_path)
    )
    return query


if __name__ == "__main__":
    spark = get_spark()
    q = run_bronze_stream(spark)
    q.awaitTermination(timeout=30)
    print("[bronze_ingest] stream stopped after demo window")
