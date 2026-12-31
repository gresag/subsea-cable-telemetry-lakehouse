
# Subsea Cable Telemetry Lakehouse

A real-time streaming ELT lakehouse for subsea fiber-optic acoustic telemetry (**DAS**) and maritime vessel (**AIS**) tracking on **Microsoft Azure**. Built with **Apache Kafka, PySpark, Delta Lake (ADLS Gen2), dbt-DuckDB, and Grafana**.

---

## Operational & Domain Context

Subsea power and internet cables sit unprotected on the ocean floor, where ship anchors and earthquakes can snap them. Combining fiber-optic vibration sensor readings inside the cable (DAS) with live ship GPS data (AIS) turns the cable into a continuous seabed sensor that warns operators before a break happens.


| Telemetry & Risk Domain | Physical Signal / Source | Challenge | Solution |
| :--- | :--- | :--- | :--- |
| **Subsea Fiber DAS** | High frequency acoustic strain and vibration energy per cable kilometer (`10 Hz–1 kHz` windows) | Taking in constant sensor data without slowing down reports | Partitioned Kafka topics (`cable_segment_id`) + append-only **Delta Lake** tables on Azure ADLS Gen2 |
| **Maritime AIS Feeds** | Ship MMSI, SOG (speed), COG (course), and WGS84 coordinates (`lat`/`lon`) | Late ship GPS updates and corrupted location coordinates | Handling `15s` delay tolerance for late ship GPS + routing invalid coordinates to `quarantine/` |
| **Cable Drag Detection** | Acoustic energy spike co-located with a slow-moving vessel (`SOG < 3.5 knots`) over a cable | Checking in real time when a moving ship crosses over the cable | PySpark real-time distance check spotting ships within `500m` of the cable to trigger live alerts |
| **Seismic & Acoustic Events** | Earthquake and normal ocean floor vibrations | Knowing if the shaking comes from a ship anchor or an earthquake | Checking multiple cable sections in Silver + dbt models and SQL tests in Gold |

---

## Data Flow & System Architecture

```mermaid
flowchart TD
    GEN["das_telemetry_producer.py & ais_vessel_producer.py<br/>Python NumPy · Subsea Fiber Strain & North Sea AIS"] -->|"Keyed by cable_segment_id & mmsi"| KFK["Apache Kafka (KRaft Mode)<br/>telemetry.raw.das · telemetry.raw.ais"]

    KFK --> SPK_BRZ["bronze_stream_ingest.py<br/>PySpark Schema & Bounds Gate"]
    SPK_BRZ -->|"Coordinate, MMSI & Sensor Validation"| VAL{"Valid Frame?"}

    VAL -->|"No — ~2% Malformed"| QRT[("ADLS Gen2 / Azurite: quarantine/<br/>Rejected Records + Error Code & DLQ")]
    VAL -->|"Yes — Raw ELT Load"| BRZ[("ADLS Gen2 / Azurite: bronze/<br/>Raw Append-Only Delta Tables")]

    BRZ --> SPK_SLV["silver_spatial_correlator.py<br/>15s Watermark + 500m Corridor Stream Join"]
    SPK_SLV -->|"ACID Delta MERGE"| SLV[("ADLS Gen2 / Azurite: silver/<br/>Deduplicated Telemetry & Spatial Matches")]

    SLV -->|"Native Delta Scan"| DBT["dbt-duckdb<br/>Staging to Intermediate to Marts"]
    DBT -->|"assert_alert_spatial_bounds.sql"| GLD[("ADLS Gen2 / Azurite: gold/<br/>Anchor-Drag Alerts & Seismic Marts")]

    GLD -->|"DuckDB Datasource Plugin"| GRF["Grafana Dashboard<br/>Corridor Map, Seismic Spikes & DLQ Metrics"]
    QRT -->|"Pipeline Health"| GRF
```

## Azure Storage Layout

All four folders (`bronze/`, `silver/`, `gold/`, `quarantine/`) save **Delta Lake** tables using the **Microsoft Azure Blob Storage / ADLS Gen2** format (`wasbs://` / `abfss://`). 

| Container / Layer | Format & Partitioning | Contents | Retention & Maintenance |
| :--- | :--- | :--- | :--- |
| **`bronze/`** | Delta Lake (`event_date`, `source_type`) | Raw cable vibration readings and raw ship GPS logs | Append-only ELT landing zone; `VACUUM` 7-day retention |
| **`silver/`** | Delta Lake (`event_date`, `cable_segment_id`) | Cleaned ship GPS paths, smoothed cable vibration numbers, and ships spotted within `500m` of the cable | `OPTIMIZE` + Z-Order on `(cable_segment_id, event_ts)` |
| **`gold/`** | Delta Lake (`event_date`) | Final reporting tables: `mart_cable_threat_alerts`, `mart_seismic_events`, `mart_vessel_traffic` | Built and tested via `dbt-duckdb` |
| **`quarantine/`** | Delta Lake (`event_date`, `error_code`) | Malformed JSON payloads, invalid MMSI/WGS84 coordinates, and negative acoustic energy rows | Audited by `mart_quarantine_summary` |

* **Local Execution (Default):** Runs locally in Docker using **Azurite** (Microsoft's official open-source Azure Storage tool) so anyone can test the full pipeline offline with zero cloud costs or login keys.
* **Azure Ready:** Storage paths are decoupled via `.env` (`STORAGE_BACKEND`), allowing the exact same PySpark and dbt code to connect to a live Microsoft Azure Storage account without changing pipeline logic.


## Project Structure

```text
subsea-cable-telemetry-lakehouse/
├── .github/
│   └── workflows/
│       ├── ci-lint-quality.yml              # ruff, sqlfluff and YAML schema checks
│       └── ci-data-tests.yml                # Pytest (Haversine join and stream rules) + dbt build
│
├── config/
│   ├── cable_corridors.geojson              # Subsea fiber route coordinates and kilometer markers
│   └── storage_config.py                    # Dual-mode Azurite / Azure ADLS Gen2 URI resolver
│
├── grafana/
│   ├── provisioning/                        # Automated DuckDB datasource and dashboard provisioning
│   └── dashboards/
│       └── subsea_corridor_ops.json         # Pre-built Grafana corridor alert and telemetry dashboard
│
├── scripts/
│   └── init_azurite_containers.py           # Initializes bronze, silver, gold and quarantine
│
├── src/
│   ├── producers/
│   │   ├── das_telemetry_producer.py        # NumPy fiber-optic acoustic strain and seismic generator
│   │   └── ais_vessel_producer.py           # North Sea AIS vessel tracks and anchor-drag injector
│   └── spark_jobs/
│       ├── bronze_stream_ingest.py          # Kafka consumer with schema checks and quarantine routing
│       └── silver_spatial_correlator.py     # Watermarked 500m spatial stream join and Delta MERGE
│
├── dbt_warehouse/
│   ├── models/
│   │   ├── staging/                         # stg_das_windows, stg_ais_positions (Delta scans)
│   │   ├── intermediate/                    # int_corridor_crossings, int_seismic_clusters
│   │   └── marts/                           # mart_cable_threat_alerts, mart_quarantine_summary
│   ├── tests/
│   │   └── assert_alert_spatial_bounds.sql  # Fails build if any alert exceeds 500m corridor buffer
│   └── dbt_project.yml
│
├── tests/
│   ├── test_telemetry_producers.py          # Validates acoustic waveforms, MMSI and WGS84 bounds
│   └── test_spatial_correlator.py           # Tests 500m cable distance checks and 15s late GPS messages
│
├── .env.example                             # Environment template for Azurite / Azure and Kafka settings
├── ARCHITECTURE.md                          # Event schemas, streaming rules and Delta Lake setup
├── docker-compose.yml                       # Kafka (KRaft), Azurite and Grafana stack
├── Makefile                                 # Single-command infrastructure, pipeline and test execution
└── requirements.txt
```


## Tech Stack

| Layer | Technology | Why This Choice |
| :--- | :--- | :--- |
| **Data Simulation** | Python 3.11+ (`NumPy`, `confluent-kafka`) | Generates realistic cable vibration spikes, earthquake tremors, North Sea ship tracks, and ~2% corrupt rows |
| **Ingestion** | Apache Kafka (`KRaft` mode) | Streams live cable readings and ship GPS messages in strict order without needing ZooKeeper |
| **Stream Processing** | PySpark (`Structured Streaming`) | Checks data rules, routes bad rows to quarantine, matches late ship GPS pings, and saves ACID updates to Delta Lake |
| **Lakehouse Format** | Delta Lake | Saves ACID tables, change history (time travel), and fast sorting directly in storage without a separate database server |
| **Cloud Storage Layer** | Azure Blob Storage (`ADLS Gen2`) / `Azurite` | Mirrors enterprise Azure lakehouse storage (`abfss://`) while bundling Microsoft's Azurite emulator for zero-cost local execution |
| **Transformation & Quality** | `dbt-duckdb` (`delta` extension) | Runs SQL transformations and automated data checks directly on Delta Lake files without a heavy database server |
| **Observability & BI** | Grafana (`DuckDB` plugin) | Visualizes live underwater cable routes, vibration spikes, ship anchor warnings and invalid record counts. |
| **CI/CD & Tests** | Docker Compose, `Makefile`, GitHub Actions, `pytest`, `ruff`, `sqlfluff` | Single-command local startup (`make infra-up`) with automated unit tests and code checks |

---

## Prerequisites & Quick Start

* **Tools:** Docker Desktop (`Compose v2.20+`), `make`, and Python `3.11+`.

### 1 — Clone & set up Python environment
```bash
git clone https://github.com/gresag/subsea-cable-telemetry-lakehouse.git
cd subsea-cable-telemetry-lakehouse
cp .env.example .env
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

### 2 — Start Kafka (KRaft), Azurite & Grafana
```bash
make infra-up
docker compose ps
```

### 3 — Run the streaming ELT pipeline, dbt marts & test suites
```bash
make run-pipeline
make test-all
```

### 4 — Verify services & endpoints

| Service | Endpoint | Credentials / Purpose |
| :--- | :--- | :--- |
| **Grafana Dashboard** | `http://localhost:3000` | `admin` / `admin` (Subsea Corridor Alerts, Acoustic Spikes & Quarantine Metrics) |
| **Azurite Blob API** | `http://localhost:10000/devstoreaccount1` | Local Azure Blob / ADLS Gen2 lakehouse storage (`bronze`, `silver`, `gold`, `quarantine`) |
| **Apache Kafka** | `localhost:9092` | Streams live cable and vessel data (`telemetry.raw.das`, `telemetry.raw.ais`, `dlq.telemetry.invalid`) |

---

## Domain & Data Quality Rules

### 1. Schema & Telemetry Quarantine Rules (`Bronze` Ingestion)
* **Coordinate & Sensor Bounds:** Records failing WGS84 bounds (`-90 <= lat <= 90`, `-180 <= lon <= 180`), invalid 9-digit `mmsi`, negative `rms_energy`, or future timestamps route to `quarantine/` and `dlq.telemetry.invalid` with an explicit `error_code`.
  
### 2. Cable Drag Threat Correlator (`Silver -> Gold`)
* **Acoustic Trigger:** Normalized RMS acoustic energy (`z_das = (rms_energy - baseline_mean) / baseline_std`) exceeds `3.5σ` (`z_das > 3.5`) within a `10s` tumbling window at `cable_km`.
* **Spatial & Kinematic Match:** An active AIS vessel within `<= 500m` Haversine distance of `cable_km` exhibits abnormal deceleration (`SOG < 3.5 knots`) within a `±30s` watermarked event-time window.
* **Quality Gate:** `dbt_warehouse/tests/assert_alert_spatial_bounds.sql` fails the build if any generated alert exceeds the `500m` corridor threshold.
---

## Key Design Decisions

* **Streaming ELT over Legacy ETL:** Saving raw data in `bronze/` first lets us run the pipeline anytime if we adjust our alert thresholds.
* **Delta Lake over Apache Iceberg:** Delta keeps its `_delta_log` history right inside the Azure Blob folder, avoiding extra catalog servers while following standard Databricks Lakehouse design.
* **Azurite with Environment Parity:** Using `STORAGE_BACKEND=azurite|azure` lets anyone run `make infra-up` locally offline, while keeping full support for Azure ADLS Gen2 in production.
* **`dbt-duckdb` + Grafana DuckDB Plugin:** Queries Silver/Gold Delta tables directly from object storage with minimal memory overhead, eliminating the need for a separate PostgreSQL or cloud warehouse server.

---

## Testing & Quality Gates

```bash
pytest tests/ -v
ruff check src/ tests/ config/
cd dbt_warehouse && dbt build
```

## Screenshots

### Kafka Producers
![Kafka Topics & Payloads](docs/images/kafka-producers.png)

This shows the live streaming producers sending simulated subsea fiber vibration readings and North Sea ship GPS updates into Apache Kafka (`KRaft` mode):

* **Kafka Input Streams:** `telemetry.raw.das` (fiber-optic vibration windows) and `telemetry.raw.ais` (ship coordinates, speed, and heading).
* **Sample DAS & AIS Payloads:** Shows real-time JSON events carrying `cable_segment_id`, `rms_energy`, `baseline_mean`, and `dominant_freq_hz` alongside vessel `mmsi`, `sog_knots`, and `lat`/`lon` coordinates.
* **Stream Throughput:** Confirms the `60s` simulation completed cleanly with **`90` AIS messages** and **`300` DAS messages** published to Kafka.
  
---

### Azurite Delta Lake Containers
![Azurite Delta Containers](docs/images/azurite-delta-containers.png)

This shows the Delta Lake storage layout inside Azurite (Azure Blob Storage emulator) after PySpark processes the live Kafka streams:

* **`BRONZE` (`8 blobs`):** Unchanged raw Delta tables (`ais_raw` and `das_raw`) partitioned by `event_date` and `cable_segment_id` with `_delta_log` history logs.
* **`SILVER` (`11 blobs`):** Cleaned, unique ship positions (`ais_deduped`) and nearby ship matches (`corridor_matches`) within `500m` of the NorNed cable.
* **`QUARANTINE` (`2 blobs`):** Invalid data records (`invalid_telemetry`) caught at ingestion and isolated so corrupted data never enters Silver or Gold.
* **`GOLD` (`0 blobs` at ingestion):** Later, we injected a simulated cable-drag event (`1.8` knots, `42.5m` distance, `5.42 z_das` strain) into Silver (`corridor_matches`) and ran `dbt build`, which automatically generated the Gold alert (`mart_cable_threat_alerts`) shown in Grafana.

---

### dbt-DuckDB Build Results
![Dbt_Reconciliation](docs/images/dbt-results.png)
![Dbt_Build_Results](docs/images/dbt-build-results.png)

This confirms `dbt-duckdb` built all staging, intermediate, and Gold mart models directly on top of the Delta Lake tables and passed all automated data quality checks:

* **Full Pipeline Build (`PASS=11 WARN=0 ERROR=0`):** Built 6 view models (`stg_*` and `int_*`) and 4 Gold table models (`mart_cable_threat_alerts`, `mart_seismic_events`, `mart_vessel_traffic`, and `mart_quarantine_summary`) in **`1.37s`**.
* **Automated Data Quality Check:** `assert_alert_spatial_bounds` passed (`PASS in 0.06s`), guaranteeing zero alerts are generated outside the `500m` cable corridor buffer.
* **Gold Mart Query Output:** Verifies normal vessel crossings (`65` match events each on `NORNED-SEG-02` and `NORNED-SEG-04` at `8.4`–`14.2` knots and low `0.43`–`0.73` vibration levels) are summarized cleanly without triggering false alerts.

---

### Live Grafana Corridor Dashboard
![Subsea Corridor Grafana Dashboard](docs/images/grafana-dashboard.png)

This dashboard shows live alerts, vessel traffic and data quality checks across the subsea cable corridor:

* **Active Cable Threat Alerts (`1`):** Triggers when a ship slows down (`< 3.5` knots), moves within `500m` of the cable, and causes a sudden vibration jump (`z_das > 3.5`) at the same time caught at `42.5m` distance, `1.80` knots speed and `5.42` vibration level.
* **Corridor Proximity Matches (`132`):** Total times a ship passed within `500m` of the cable inside a `±30s` time window. Normal ships passing by (`130` matches) are tracked without triggering false alerts.
* **Tracked Vessels in Corridor (`3`):** Active ships monitored near the NorNed cable (*NORTH SEA EXPRESS*, *MV NORDIC TRADER*, and *BERGEN FJORD*), tracking their minimum, average, and maximum speeds (`8.40` to `14.2` knots during normal travel).
* **Quarantined Invalid Frames (`2`):** Corrupted and invalid messages (like impossible GPS coordinates, bad MMSI numbers, or negative vibration values) caught at ingestion and separated into `quarantine/` so they never triggers false alerts.
* **DAS Fiber-Optic Acoustic Strain (`z_das`) by Cable Segment:** Live vibration chart across all 5 cable sections (`NORNED-SEG-01` through `NORNED-SEG-05`), making it easy to spot sudden vibration spikes above normal ocean movement (`-1.5` to `+1.5`).

---

### GitHub Actions CI/CD
![Github Actions](docs/images/actions-ci-cd.png)


## License

MIT

