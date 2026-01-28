# Real-Time Satellite Telemetry Pipeline

A real-time data pipeline that ingests simulated telemetry (signal strength, latency, power levels) from 1,000 satellites across multiple ground stations, processes it with exactly-once semantics, and stores results in PostgreSQL.

## Architecture

```
Satellite Simulator (Python) → Kafka → Spark Structured Streaming → PostgreSQL → Grafana
```

**Key features:**
- **Multi-source fusion** — merges readings from multiple ground stations per satellite
- **Exactly-once semantics** — idempotent Kafka producer + Spark checkpointing + PostgreSQL upserts
- **Anomaly detection** — flags abnormal signal, latency, and power readings in real time
- **Windowed aggregation** — 30-second tumbling windows with min/avg/max per satellite

## Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.11+
- Java 11+ (for Spark)

### 1. Start infrastructure

```bash
docker-compose up -d
```

Services: Kafka (9092), Spark Master (8080), PostgreSQL (5432), Grafana (3000)

### 2. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 3. Run the satellite simulator

```bash
cd simulator
python satellite_producer.py
```

Produces telemetry for 1,000 satellites at 1 msg/sec per satellite.

### 4. Run the stream processor

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.1 processing/stream_processor.py
```

### 5. Monitor

- **Grafana**: http://localhost:3000 (admin/admin)
- **Spark UI**: http://localhost:8080
- **PostgreSQL**: `psql -h localhost -U telemetry -d satellite_telemetry`

## Configuration

All settings are in `config.py` and can be overridden via environment variables:

| Variable | Default | Description |
|---|---|---|
| `NUM_SATELLITES` | 1000 | Number of simulated satellites |
| `NUM_SOURCES` | 3 | Ground stations per satellite |
| `ANOMALY_PROBABILITY` | 0.05 | Chance of anomalous reading |
| `WINDOW_DURATION_SEC` | 30 | Aggregation window size |
| `SIGNAL_LOW_THRESHOLD` | -110.0 | Signal anomaly threshold (dBm) |
| `LATENCY_HIGH_THRESHOLD` | 400.0 | Latency anomaly threshold (ms) |
| `POWER_LOW_THRESHOLD` | 10.0 | Power anomaly threshold (%) |

## Database Schema

- **raw_telemetry** — every reading with dedup key `(satellite_id, source_id, ts)`
- **aggregated_metrics** — windowed stats per satellite
- **anomaly_events** — flagged readings with severity levels
