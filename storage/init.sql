-- Raw telemetry readings from satellites
CREATE TABLE IF NOT EXISTS raw_telemetry (
    id              BIGSERIAL PRIMARY KEY,
    satellite_id    VARCHAR(32)      NOT NULL,
    source_id       VARCHAR(32)      NOT NULL,
    ts              TIMESTAMPTZ      NOT NULL,
    signal_strength DOUBLE PRECISION NOT NULL,
    latency_ms      DOUBLE PRECISION NOT NULL,
    power_level     DOUBLE PRECISION NOT NULL,
    ingested_at     TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    UNIQUE (satellite_id, source_id, ts)
);

CREATE INDEX idx_raw_telemetry_sat_ts ON raw_telemetry (satellite_id, ts);

-- Windowed aggregations per satellite
CREATE TABLE IF NOT EXISTS aggregated_metrics (
    id              BIGSERIAL PRIMARY KEY,
    satellite_id    VARCHAR(32)      NOT NULL,
    window_start    TIMESTAMPTZ      NOT NULL,
    window_end      TIMESTAMPTZ      NOT NULL,
    avg_signal      DOUBLE PRECISION,
    min_signal      DOUBLE PRECISION,
    max_signal      DOUBLE PRECISION,
    avg_latency     DOUBLE PRECISION,
    min_latency     DOUBLE PRECISION,
    max_latency     DOUBLE PRECISION,
    avg_power       DOUBLE PRECISION,
    min_power       DOUBLE PRECISION,
    max_power       DOUBLE PRECISION,
    reading_count   INTEGER,
    UNIQUE (satellite_id, window_start, window_end)
);

CREATE INDEX idx_agg_metrics_sat_window ON aggregated_metrics (satellite_id, window_start);

-- Anomaly events flagged by the stream processor
CREATE TABLE IF NOT EXISTS anomaly_events (
    id              BIGSERIAL PRIMARY KEY,
    satellite_id    VARCHAR(32)      NOT NULL,
    ts              TIMESTAMPTZ      NOT NULL,
    metric_name     VARCHAR(32)      NOT NULL,
    metric_value    DOUBLE PRECISION NOT NULL,
    threshold       DOUBLE PRECISION NOT NULL,
    severity        VARCHAR(16)      NOT NULL DEFAULT 'WARNING',
    detected_at     TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_anomaly_sat_ts ON anomaly_events (satellite_id, ts);
CREATE INDEX idx_anomaly_severity ON anomaly_events (severity);
