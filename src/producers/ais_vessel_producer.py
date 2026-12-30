import json
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv()

CORRIDOR_GEOJSON = PROJECT_ROOT / "config" / "cable_corridors.geojson"

def get_seg02_anchor_point() -> tuple[float, float]:
    """Return the midpoint (lat, lon) of NORNED-SEG-02 for anchor-drag simulation."""
    with CORRIDOR_GEOJSON.open("r", encoding="utf-8") as f:
        geojson = json.load(f)

    for feature in geojson["features"]:
        if feature["properties"]["cable_segment_id"] == "NORNED-SEG-02":
            coords = feature["geometry"]["coordinates"]
            lon = (coords[0][0] + coords[-1][0]) / 2.0
            lat = (coords[0][1] + coords[-1][1]) / 2.0
            return lat, lon
    raise ValueError("NORNED-SEG-02 not found in cable_corridors.geojson")

def inject_malformed_ais(payload: dict, rng: random.Random) -> str:
    """Return a deliberately corrupted JSON string or out-of-bounds AIS frame."""
    defect = rng.choice(
        [
            "MALFORMED_JSON",
            "INVALID_WGS84_BOUNDS",
            "INVALID_MMSI_FORMAT",
            "NEGATIVE_SPEED",
            "FUTURE_EVENT_TIMESTAMP",
        ]
    )
    if defect == "MALFORMED_JSON":
        return '{"event_id": "ais-corrupt", "mmsi": "211458900", truncated_json'

    corrupted = dict(payload)
    if defect == "INVALID_WGS84_BOUNDS":
        corrupted["lat"] = 0.0
        corrupted["lon"] = 0.0
    elif defect == "INVALID_MMSI_FORMAT":
        corrupted["mmsi"] = "12345"
    elif defect == "NEGATIVE_SPEED":
        corrupted["sog_knots"] = -2.5
    elif defect == "FUTURE_EVENT_TIMESTAMP":
        future_ts = datetime.now(timezone.utc) + timedelta(minutes=10)
        corrupted["event_ts"] = future_ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    return json.dumps(corrupted)

def generate_ais_frame(
    vessel: dict,
    elapsed_sec: int,
    anchor_lat: float,
    anchor_lon: float,
    now_utc: datetime | None = None,
) -> dict:
    """Generate a single AIS position report for a vessel."""
    ts = now_utc or datetime.now(timezone.utc)

    if vessel["role"] == "DRAG_THREAT":
        lat = anchor_lat + 0.0010 + (elapsed_sec * 0.00001)
        lon = anchor_lon - 0.0005
        sog_knots = 2.1 if 15 <= elapsed_sec <= 35 else 8.4
        cog = 142.5
    elif vessel["role"] == "NORMAL_CROSSING":
        lat = 54.0675 + (elapsed_sec * 0.00015)
        lon = 6.3600 + (elapsed_sec * 0.00010)
        sog_knots = 14.2
        cog = 32.0
    else:
        lat = 53.9000 + (elapsed_sec * 0.00020)
        lon = 6.9500 - (elapsed_sec * 0.00015)
        sog_knots = 11.8
        cog = 285.0

    return {
        "event_id": f"ais-{uuid.uuid4()}",
        "mmsi": vessel["mmsi"],
        "vessel_name": vessel["vessel_name"],
        "vessel_type": vessel["vessel_type"],
        "lat": round(lat, 6),
        "lon": round(lon, 6),
        "sog_knots": round(sog_knots, 2),
        "cog": round(cog, 1),
        "event_ts": ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "producer_version": "1.0.0",
    }

def run_producer() -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC_AIS", "telemetry.raw.ais")
    duration_sec = int(os.getenv("SIMULATION_DURATION_SEC", "60"))
    malformed_rate = float(os.getenv("MALFORMED_ROW_RATE", "0.02"))

    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 50})
    anchor_lat, anchor_lon = get_seg02_anchor_point()
    rng = random.Random(99)

    fleet = [
        {
            "mmsi": "211458900",
            "vessel_name": "MV NORDIC TRADER",
            "vessel_type": "Cargo",
            "role": "DRAG_THREAT",
        },
        {
            "mmsi": "244710320",
            "vessel_name": "NORTH SEA EXPRESS",
            "vessel_type": "Container",
            "role": "NORMAL_CROSSING",
        },
        {
            "mmsi": "257890110",
            "vessel_name": "BERGEN FJORD",
            "vessel_type": "Tanker",
            "role": "OPEN_WATER",
        },
    ]

    delayed_buffer: list[tuple[float, bytes, bytes]] = []
    print(f"[AIS PRODUCER] Streaming to '{topic}' for {duration_sec}s...")
    sent_count = 0

    for elapsed in range(0, duration_sec, 2):
        tick_start = time.monotonic()
        now_utc = datetime.now(timezone.utc)

        still_waiting = []
        for release_at, key, val in delayed_buffer:
            if time.monotonic() >= release_at:
                producer.produce(topic=topic, key=key, value=val)
                sent_count += 1
            else:
                still_waiting.append((release_at, key, val))
        delayed_buffer = still_waiting

        for vessel in fleet:
            frame = generate_ais_frame(
                vessel, elapsed, anchor_lat, anchor_lon, now_utc=now_utc
            )
            key = vessel["mmsi"].encode("utf-8")

            if rng.random() < malformed_rate:
                raw_value = inject_malformed_ais(frame, rng).encode("utf-8")
            else:
                raw_value = json.dumps(frame).encode("utf-8")

            if rng.random() < 0.10 and elapsed < (duration_sec - 14):
                delay_sec = rng.uniform(6.0, 12.0)
                delayed_buffer.append((time.monotonic() + delay_sec, key, raw_value))
            else:
                producer.produce(topic=topic, key=key, value=raw_value)
                sent_count += 1

        producer.poll(0)
        sleep_time = max(0.0, 2.0 - (time.monotonic() - tick_start))
        time.sleep(sleep_time)

    for _, key, val in delayed_buffer:
        producer.produce(topic=topic, key=key, value=val)
        sent_count += 1

    producer.flush(10)
    print(f"[AIS PRODUCER] Finished. Published {sent_count} messages.")

if __name__ == "__main__":
    run_producer()
