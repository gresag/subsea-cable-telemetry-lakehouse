import json
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
from confluent_kafka import Producer
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv()

CORRIDOR_GEOJSON = PROJECT_ROOT / "config" / "cable_corridors.geojson"

def load_cable_markers() -> list[dict]:
    """Load cable segments and compute midpoint coordinates and kilometer markers."""
    with CORRIDOR_GEOJSON.open("r", encoding="utf-8") as f:
        geojson = json.load(f)

    markers = []
    for feature in geojson["features"]:
        props = feature["properties"]
        coords = feature["geometry"]["coordinates"]
        start_lon, start_lat = coords[0]
        end_lon, end_lat = coords[-1]
        markers.append(
            {
                "cable_segment_id": props["cable_segment_id"],
                "cable_km": round((props["start_km"] + props["end_km"]) / 2.0, 1),
                "cable_lat": round((start_lat + end_lat) / 2.0, 6),
                "cable_lon": round((start_lon + end_lon) / 2.0, 6),
            }
        )
    return markers

def inject_malformed_das(payload: dict, rng: random.Random) -> str:
    """Return a deliberately corrupted JSON string or out-of-bounds DAS frame."""
    defect = rng.choice(
        [
            "MALFORMED_JSON",
            "INVALID_WGS84_BOUNDS",
            "NEGATIVE_ENERGY",
            "FUTURE_EVENT_TIMESTAMP",
        ]
    )
    if defect == "MALFORMED_JSON":
        return '{"event_id": "das-corrupt", "cable_segment_id": "NORNED-SEG-01", broken_json'

    corrupted = dict(payload)
    if defect == "INVALID_WGS84_BOUNDS":
        corrupted["cable_lat"] = 95.42
    elif defect == "NEGATIVE_ENERGY":
        corrupted["rms_energy"] = -3.75
    elif defect == "FUTURE_EVENT_TIMESTAMP":
        future_ts = datetime.now(timezone.utc) + timedelta(minutes=10)
        corrupted["event_ts"] = future_ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    return json.dumps(corrupted)

def generate_das_frame(
    marker: dict,
    elapsed_sec: int,
    np_rng: np.random.Generator,
    now_utc: datetime | None = None,
) -> dict:
    """Generate a single 1s DAS telemetry frame with realistic noise, drag spikes, or seismic tremors."""
    ts = now_utc or datetime.now(timezone.utc)
    baseline_mean = 1.15
    baseline_std = 0.45

    rms_energy = float(max(0.1, np_rng.normal(baseline_mean, baseline_std * 0.6)))
    dominant_freq_hz = float(np_rng.uniform(12.0, 35.0))

    # Scenario A (t=15..35s): Anchor drag spike localized on NORNED-SEG-02 (z_das > 4.5)
    if 15 <= elapsed_sec <= 35 and marker["cable_segment_id"] == "NORNED-SEG-02":
        rms_energy = float(np_rng.normal(3.6, 0.35))
        dominant_freq_hz = float(np_rng.uniform(45.0, 95.0))

    # Scenario B (t=45..52s): Regional seismic tremor across 4 segments (z_das > 5.0)
    elif 45 <= elapsed_sec <= 52 and marker["cable_segment_id"] in {
        "NORNED-SEG-01",
        "NORNED-SEG-02",
        "NORNED-SEG-03",
        "NORNED-SEG-04",
    }:
        rms_energy = float(np_rng.normal(4.1, 0.4))
        dominant_freq_hz = float(np_rng.uniform(4.0, 14.0))

    return {
        "event_id": f"das-{uuid.uuid4()}",
        "cable_segment_id": marker["cable_segment_id"],
        "cable_km": marker["cable_km"],
        "cable_lat": marker["cable_lat"],
        "cable_lon": marker["cable_lon"],
        "event_ts": ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "sampling_hz": 500,
        "rms_energy": round(rms_energy, 4),
        "baseline_mean": baseline_mean,
        "baseline_std": baseline_std,
        "dominant_freq_hz": round(dominant_freq_hz, 2),
        "producer_version": "1.0.0",
    }

def run_producer() -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC_DAS", "telemetry.raw.das")
    duration_sec = int(os.getenv("SIMULATION_DURATION_SEC", "60"))
    malformed_rate = float(os.getenv("MALFORMED_ROW_RATE", "0.02"))

    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 50})
    markers = load_cable_markers()
    rng = random.Random(42)
    np_rng = np.random.default_rng(42)

    print(f"[DAS PRODUCER] Streaming to '{topic}' for {duration_sec}s...")
    sent_count = 0

    for elapsed in range(duration_sec):
        tick_start = time.monotonic()
        now_utc = datetime.now(timezone.utc)

        for marker in markers:
            frame = generate_das_frame(marker, elapsed, np_rng, now_utc=now_utc)
            key = marker["cable_segment_id"].encode("utf-8")

            if rng.random() < malformed_rate:
                raw_value = inject_malformed_das(frame, rng).encode("utf-8")
            else:
                raw_value = json.dumps(frame).encode("utf-8")

            producer.produce(topic=topic, key=key, value=raw_value)
            sent_count += 1

        producer.poll(0)
        sleep_time = max(0.0, 1.0 - (time.monotonic() - tick_start))
        time.sleep(sleep_time)

    producer.flush(10)
    print(f"[DAS PRODUCER] Finished. Published {sent_count} messages.")

if __name__ == "__main__":
    run_producer()
