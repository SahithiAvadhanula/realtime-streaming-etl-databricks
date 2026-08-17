# Real-Time Streaming ETL Pipeline (Databricks + Spark Structured Streaming + Delta Lake)

Near-real-time ingestion pipeline that reads semi-structured event data (JSON), cleanses and enriches it
with Spark Structured Streaming, and writes it into a Delta Lake medallion architecture
(Bronze → Silver → Gold) for downstream analytics and BI.

Built to reflect a production telecom/event-analytics pattern: continuous ingestion, schema
enforcement, deduplication, watermarking for late data, and incremental aggregation — the same
shape of pipeline used for real-time KPI and anomaly-detection feeds.

## Architecture

```
REST API / Event Source (simulated by data_generator.py)
        │  JSON events
        ▼
 ┌────────────────┐   raw, append-only     ┌────────────────┐   cleansed, typed      ┌────────────────┐
 │  BRONZE (Delta) │ ─────────────────────► │  SILVER (Delta) │ ──────────────────────►│  GOLD (Delta)  │
 │  raw landing    │   validation, dedup     │  conformed data │   business aggregates   │  BI-ready      │
 └────────────────┘                        └────────────────┘                        └────────────────┘
                                                                                              │
                                                                                              ▼
                                                                                         Power BI / SQL
```

## What it demonstrates

- **Spark Structured Streaming** with `readStream`/`writeStream`, checkpointing, and trigger intervals
- **Delta Lake** medallion architecture (Bronze/Silver/Gold), schema enforcement, and `MERGE INTO` upserts
- **Watermarking** to handle late-arriving events without unbounded state growth
- **Data quality gates** (null checks, range checks, schema drift detection) between layers
- **Incremental aggregation** for near-real-time KPIs (Gold layer)
- Designed to run unmodified on **Azure Databricks**, reading from **Azure Blob Storage / Event Hubs**
  or **AWS S3 / Kinesis** by swapping the source connector only

## Repo layout

```
src/
  data_generator.py   # simulates a REST API emitting device telemetry events (for local/demo runs)
  bronze_ingest.py     # streaming ingestion: source -> Bronze Delta table
  silver_transform.py  # validation, dedup, watermarking: Bronze -> Silver
  gold_aggregate.py    # windowed aggregation: Silver -> Gold
  run_pipeline.py       # orchestrates all three stages for a local demo run
requirements.txt
```

## Running locally (demo mode, no cloud account needed)

```bash
pip install -r requirements.txt
python src/run_pipeline.py
```

This runs all three stages against local Delta tables under `./data/`, using synthetic telemetry
events, so you can see the medallion architecture end-to-end without any cloud credentials.

## Running on Databricks

1. Import `src/*.py` as notebooks or `%run` them from a Databricks notebook.
2. Replace `data_generator.py` with an Auto Loader source (`cloudFiles`) pointed at your
   Azure Blob Storage / S3 landing container.
3. Point checkpoint locations at DBFS or a mounted cloud path.
4. Schedule `run_pipeline.py`'s stages as tasks in a Databricks Workflow, orchestrated via
   Azure DevOps CI/CD (see the `05-cicd-analytics-dashboard` project in this profile for the
   pipeline-as-code pattern).

## Tech
Python, PySpark (Structured Streaming), Delta Lake, PyDeequ-style data quality checks
