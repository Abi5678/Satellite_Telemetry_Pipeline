"""Central configuration for the satellite telemetry pipeline."""

import os

# Kafka
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "satellite-telemetry")

# PostgreSQL
PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "satellite_telemetry")
PG_USER = os.getenv("PG_USER", "telemetry")
PG_PASSWORD = os.getenv("PG_PASSWORD", "telemetry_pass")
PG_JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
PG_CONNECTION_PROPS = {"user": PG_USER, "password": PG_PASSWORD, "driver": "org.postgresql.Driver"}

# Simulator
NUM_SATELLITES = int(os.getenv("NUM_SATELLITES", "1000"))
NUM_SOURCES = int(os.getenv("NUM_SOURCES", "3"))  # ground stations per satellite
EMIT_INTERVAL_SEC = float(os.getenv("EMIT_INTERVAL_SEC", "1.0"))
ANOMALY_PROBABILITY = float(os.getenv("ANOMALY_PROBABILITY", "0.05"))

# Stream processing
SPARK_CHECKPOINT_DIR = os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints/telemetry")
WINDOW_DURATION_SEC = int(os.getenv("WINDOW_DURATION_SEC", "30"))
WATERMARK_DELAY_SEC = int(os.getenv("WATERMARK_DELAY_SEC", "10"))

# Anomaly thresholds
SIGNAL_LOW_THRESHOLD = float(os.getenv("SIGNAL_LOW_THRESHOLD", "-110.0"))   # dBm
LATENCY_HIGH_THRESHOLD = float(os.getenv("LATENCY_HIGH_THRESHOLD", "400.0"))  # ms
POWER_LOW_THRESHOLD = float(os.getenv("POWER_LOW_THRESHOLD", "10.0"))       # %
