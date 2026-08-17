"""
Local end-to-end demo: generates synthetic events, then runs Bronze -> Silver -> Gold
as concurrent streaming queries against local Delta tables under ./data/.

Usage:
    pip install -r requirements.txt
    python src/run_pipeline.py
"""
import threading
import time

from bronze_ingest import get_spark, run_bronze_stream
from data_generator import stream_to_directory
from gold_aggregate import run_gold_stream
from silver_transform import run_silver_stream


def main():
    # Start the synthetic event generator in the background so files land while streams run
    gen_thread = threading.Thread(
        target=stream_to_directory,
        kwargs={"output_dir": "./data/landing", "num_batches": 24, "batch_size": 50, "delay_sec": 1.0},
        daemon=True,
    )
    gen_thread.start()
    time.sleep(2)  # let the first batch land before streams start

    spark = get_spark("full-pipeline-demo")

    bronze_q = run_bronze_stream(spark)
    time.sleep(5)
    silver_q, quarantine_q = run_silver_stream(spark)
    time.sleep(5)
    gold_q = run_gold_stream(spark)

    print("[run_pipeline] all three stages running. Streaming for 40s demo window...")
    time.sleep(40)

    for q in (bronze_q, silver_q, quarantine_q, gold_q):
        q.stop()

    print("\n[run_pipeline] demo complete. Inspect results:")
    print("  spark.read.format('delta').load('./data/bronze/events').show()")
    print("  spark.read.format('delta').load('./data/silver/events').show()")
    print("  spark.read.format('delta').load('./data/gold/device_health_1min').show()")


if __name__ == "__main__":
    main()
