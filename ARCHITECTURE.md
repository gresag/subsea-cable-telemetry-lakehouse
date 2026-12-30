# System Architecture & Technical Specifications

This document defines the streaming topology, Kafka event schemas, event-time delay buffer rules, spatial correlation math and Delta Lake storage layout for the **Subsea Cable Telemetry Lakehouse**. 

---

## 1. End-to-End Streaming & Lakehouse Topology

The pipeline follows a **Streaming ELT Medallion Architecture** decoupled from cloud vendor lock-in via a unified storage configuration layer (`config/storage_config.py`):

1. **Telemetry Simulation (`src/producers/`):** Two Python processes generate realistic North Sea subsea cable vibration windows (`telemetry.raw.das`) and maritime vessel GPS updates (`telemetry.raw.ais`), including `~2%` malformed payloads and delayed satellite pings.
2. **Event Ingestion (`Apache Kafka` — KRaft Mode):** Partitions DAS events by `cable_segment_id` and AIS events by `mmsi` to keep events for each cable and ship in strict order.
3. **Bronze Landing & Quarantine Gate (`bronze_stream_ingest.py`):** PySpark Structured Streaming validates incoming JSON payloads against strict coordinate, MMSI, and sensor bounds. Valid records land append-only in `bronze/`; invalid records route to both `quarantine/` and the `dlq.telemetry.invalid` Kafka topic.
4. **Silver Spatial Correlator (`silver_spatial_correlator.py`):** Applies a `15s` event-time delay buffer, deduplicates vessel pings, normalizes acoustic RMS energy against a rolling baseline, and executes a real-time `<= 500m` Haversine distance check between slow moving ships (`SOG < 3.5 knots`) and active cable segments using ACID Delta `MERGE`.
5. **Gold Analytics & Quality Gates (`dbt_warehouse/`):** `dbt-duckdb` scans Silver and Quarantine Delta tables directly via DuckDB's native `delta` extension to materialize `mart_cable_threat_alerts`, `mart_seismic_events`, `mart_vessel_traffic`, and `mart_quarantine_summary`.

---

## 2. Kafka Topic Topology & Event Schemas

### Topic Configuration

| Topic Name | Partition Key | Partitions | Retention | Producer / Consumer |
| :--- | :--- | :--- | :--- | :--- |
| **`telemetry.raw.das`** | `cable_segment_id` | `3` | `24 hours` | `das_telemetry_producer.py` -> `bronze_stream_ingest.py` |
| **`telemetry.raw.ais`** | `mmsi` | `3` | `24 hours` | `ais_vessel_producer.py` -> `bronze_stream_ingest.py` |
| **`dlq.telemetry.invalid`** | `source_topic` | `1` | `7 days` | `bronze_stream_ingest.py` -> Pipeline monitoring |

### DAS Acoustic Telemetry Payload (`telemetry.raw.das`)
Published every `1s` per cable kilometer marker (`cable_km`) along the North Sea corridor (`NORNED-SEG-01` through `NORNED-SEG-05`):

```json
{
  "event_id": "das-9f8c2a1b-4d3e-41a0-8b2c-112233445566",
  "cable_segment_id": "NORNED-SEG-02",
  "cable_km": 42.0,
  "cable_lat": 54.1842,
  "cable_lon": 6.4125,
  "event_ts": "2026-12-30T00:05:10.000Z",
  "sampling_hz": 500,
  "rms_energy": 4.82,
  "baseline_mean": 1.15,
  "baseline_std": 0.45,
  "dominant_freq_hz": 18.4,
  "producer_version": "1.0.0"
}
```

### Maritime AIS Vessel Payload (`telemetry.raw.ais`)
Published every `2s` per tracked North Sea vessel:

```json
{
  "event_id": "ais-7a4b1c9e-2f8d-4e3a-9c1b-667788990011",
  "mmsi": "211458900",
  "vessel_name": "MV NORDIC TRADER",
  "vessel_type": "Cargo",
  "lat": 53.7915,
  "lon": 6.5782,
  "sog_knots": 2.4,
  "cog": 142.5,
  "event_ts": "2026-12-30T00:05:10.000Z",
  "producer_version": "1.0.0"
}

```

### Quarantine / Dead-Letter Payload (`dlq.telemetry.invalid`)
Emitted whenever a raw record fails Bronze validation:

```json
{
  "quarantine_id": "qrt-3b2a1c0d-55e4-4a99-8c11-223344556677",
  "source_topic": "telemetry.raw.ais",
  "error_code": "INVALID_WGS84_BOUNDS",
  "error_detail": "Latitude 94.1200 outside valid range [-90.0, 90.0]",
  "raw_payload": "{\"mmsi\":\"211458900\",\"lat\":94.12,\"lon\":6.41}",
  "rejected_ts": "2026-12-30T00:05:11.120Z"
}
```

## 3. Data Validation & Quarantine Rules (`Bronze` Gate)

All incoming records pass through deterministic validation in `src/spark_jobs/bronze_stream_ingest.py` before reaching `bronze/`:

| Error Code | Stream | Validation Rule | Action |
| :--- | :--- | :--- | :--- |
| **`MALFORMED_JSON`** | Both | Payload fails UTF-8 JSON deserialization or missing required keys | Route to `quarantine/` + `dlq.telemetry.invalid` |
| **`INVALID_WGS84_BOUNDS`** | Both | `lat < -90.0` or `lat > 90.0` or `lon < -180.0` or `lon > 180.0` (or `(0.0, 0.0)` Null Island) | Route to `quarantine/` + `dlq.telemetry.invalid` |
| **`INVALID_MMSI_FORMAT`** | AIS | `mmsi` is null, non-numeric, or length `!= 9` digits | Route to `quarantine/` + `dlq.telemetry.invalid` |
| **`NEGATIVE_SPEED_OR_ENERGY`** | Both | `sog_knots < 0.0` (AIS) or `rms_energy <= 0.0` (DAS) | Route to `quarantine/` + `dlq.telemetry.invalid` |
| **`FUTURE_EVENT_TIMESTAMP`** | Both | `event_ts > current_timestamp() + INTERVAL 5 SECONDS` | Route to `quarantine/` + `dlq.telemetry.invalid` |

---

## 4. Event-Time Delay Buffer & Spatial Correlation (`Silver` Layer)

### Late-Arriving Telemetry Handling
Maritime AIS transponders transmit over satellite and VHF radio links, causing out of order and delayed arrivals relative to fiber-optic DAS readings:
* **Delay Tolerance:** Both streams apply `.withWatermark("event_ts", "15 seconds")`.
* **Deduplication:** `dropDuplicates(["event_id"])` runs within the event-time delay buffer state store to guarantee duplicate-free processing across micro-batches.
* **Stream-to-Stream Join Window:** `silver_spatial_correlator.py` joins `das_stream` and `ais_stream` on `event_date` with an event-time constraint of `ais.event_ts BETWEEN das.event_ts - INTERVAL 30 SECONDS AND das.event_ts + INTERVAL 30 SECONDS`.

### Haversine Corridor Distance Calculation
To determine whether a vessel is inside the `500m` subsea cable protection buffer without heavy external GIS dependencies, PySpark computes great circle distance in meters using the Haversine formula ($R = 6{,}371{,}000\text{ m}$):

$$d = 2R \arcsin\left(\sqrt{\sin^2\left(\frac{\Delta\phi}{2}\right) + \cos(\phi_1)\cos(\phi_2)\sin^2\left(\frac{\Delta\lambda}{2}\right)}\right)$$

Where $\phi_1, \lambda_1$ are the cable kilometer marker coordinates (`cable_lat`, `cable_lon`) and $\phi_2, \lambda_2$ are the vessel GPS coordinates (`lat`, `lon`) in radians.

### Threat Classification Rules (`Silver` -> `Gold`)
1. **Normalized Acoustic Z-Score:**
   `z_das = (rms_energy - baseline_mean) / baseline_std`
2. **Cable Drag Candidate (`alert_type = 'CABLE_DRAG_THREAT'`):**
   * `z_das > 3.5` within a `10s` tumbling window at `cable_km`
   * Vessel Haversine distance `<= 500.0 m`
   * Vessel Speed Over Ground (`SOG`) `< 3.5 knots` (characteristic of anchor drag or bottom trawling)
3. **Seismic Tremor Event (`alert_type = 'SEISMIC_EVENT'`):**
   * `z_das > 4.0` occurring simultaneously across `>= 3` distinct `cable_segment_id` sections within a `15s` window with **no vessel** within `500m` (`SOG < 3.5 knots`).


---

## 5. Azure Storage & Delta Lake Physical Layout

### Dual-Mode URI Resolution (`config/storage_config.py`)
All pipeline jobs resolve storage paths dynamically via `STORAGE_BACKEND`:

| Mode | `STORAGE_BACKEND` | URI Scheme | Target Endpoint |
| :--- | :--- | :--- | :--- |
| **Local / CI (Default)** | `azurite` | `wasbs://<container>@devstoreaccount1.blob.core.windows.net/` | `http://localhost:10000/devstoreaccount1` |
| **Azure Cloud** | `azure` | `abfss://<container>@<account>.dfs.core.windows.net/` | Azure Data Lake Storage Gen2 (HNS enabled) |

### Medallion Table Specifications

| Layer / Container | Table Path | Partition Columns | Write Mode | Maintenance & Quality |
| :--- | :--- | :--- | :--- | :--- |
| **`bronze/`** | `bronze/das_raw`<br/>`bronze/ais_raw` | `event_date`, `cable_segment_id` (DAS)<br/>`event_date` (AIS) | `append` | Raw ELT source of truth; `VACUUM` 7-day retention |
| **`silver/`** | `silver/das_normalized`<br/>`silver/ais_deduped`<br/>`silver/corridor_matches` | `event_date`, `cable_segment_id` | `MERGE` (Upsert on `event_id` / match key) | `OPTIMIZE` + Z-Order on `(cable_segment_id, event_ts)` |
| **`gold/`** | `gold/mart_cable_threat_alerts`<br/>`gold/mart_seismic_events`<br/>`gold/mart_vessel_traffic` | `event_date` | `table` (`dbt-duckdb` Delta export) | Enforced by `assert_alert_spatial_bounds.sql` (`distance_m <= 500`) |
| **`quarantine/`** | `quarantine/invalid_telemetry`<br/>`gold/mart_quarantine_summary` | `event_date`, `error_code` | `append` | Audited continuously in Grafana Pipeline Health panel |

---

## 6. Automated Quality Gates & CI/CD

Every pull request and commit runs two GitHub Actions workflows without external cloud credentials:

1. **`.github/workflows/ci-lint-quality.yml`:**
   * `ruff check` & `ruff format --check` on `src/`, `tests/`, `scripts/`, and `config/`
   * `sqlfluff lint` on `dbt_warehouse/models/` and `dbt_warehouse/tests/` (DuckDB dialect)
2. **`.github/workflows/ci-data-tests.yml`:**
   * `pytest tests/ -v` verifying Haversine distance precision, ~2% malformed injection rates, MMSI/WGS84 boundary rejection and event-time delay buffer deduplication
   * `dbt build` executing staging/intermediate/mart SQL models and failing immediately if `assert_alert_spatial_bounds.sql` detects any alert outside the `500m` buffer
