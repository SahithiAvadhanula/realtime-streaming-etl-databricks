"""
Simulates a REST API / event source emitting semi-structured telecom device telemetry.

In production this stage is replaced entirely: Spark Structured Streaming reads directly
from Azure Event Hubs, AWS Kinesis, or an Auto Loader `cloudFiles` source pointed at
Azure Blob Storage / S3. This generator exists only so the pipeline can be demoed locally
without any cloud account.
"""
import json
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from faker import Faker

fake = Faker()

DEVICE_TYPES = ["router", "modem", "cell_tower", "set_top_box"]
STATUSES = ["ok", "degraded", "offline"]


def generate_event() -> dict:
    """Generate a single semi-structured telemetry event with occasional bad data,
    to exercise the data-quality gates in silver_transform.py."""
    is_dirty = random.random() < 0.08  # ~8% of events are intentionally malformed

    event = {
        "event_id": str(uuid.uuid4()),
        "device_id": f"DEV-{random.randint(1000, 9999)}",
        "device_type": random.choice(DEVICE_TYPES),
        "region": fake.state_abbr(),
        "status": random.choice(STATUSES),
        "latency_ms": round(random.uniform(5, 250), 2),
        "packet_loss_pct": round(random.uniform(0, 5), 3),
        "event_time": datetime.now(timezone.utc).isoformat(),
    }

    if is_dirty:
        # simulate the kind of malformed/late/null data real pipelines have to handle
        dirty_field = random.choice(["latency_ms", "device_id", "status"])
        if dirty_field == "latency_ms":
            event["latency_ms"] = None
        elif dirty_field == "device_id":
            event["device_id"] = ""
        else:
            event["status"] = "UNKNOWN_STATE"

    return event


def stream_to_directory(output_dir: str, num_batches: int = 20, batch_size: int = 50, delay_sec: float = 0.5):
    """Writes batches of JSON-lines files to a directory, simulating a streaming landing zone
    that Spark's `readStream` (or Auto Loader) picks up incrementally."""
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)

    for batch_num in range(num_batches):
        batch_path = out / f"batch_{batch_num:04d}.json"
        with open(batch_path, "w") as f:
            for _ in range(batch_size):
                f.write(json.dumps(generate_event()) + "\n")
        print(f"[data_generator] wrote {batch_path} ({batch_size} events)")
        time.sleep(delay_sec)


if __name__ == "__main__":
    stream_to_directory("./data/landing")
