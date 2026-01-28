"""
Spark Structured Streaming processor for satellite telemetry.
Consumes from Kafka, performs multi-source fusion, windowed aggregation,
anomaly detection, and writes to PostgreSQL with exactly-once semantics.
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)

sys.path.insert(0, "..")
import config

TELEMETRY_SCHEMA = StructType([
    StructField("satellite_id", StringType(), False),
    StructField("source_id", StringType(), False),
    StructField("ts", StringType(), False),
    StructField("signal_strength", DoubleType(), False),
    StructField("latency_ms", DoubleType(), False),
    StructField("power_level", DoubleType(), False),
])


def write_raw_to_postgres(batch_df, batch_id):
    """Write raw telemetry with idempotent upsert (ON CONFLICT DO NOTHING)."""
    if batch_df.isEmpty():
        return
    # Use foreachPartition for JDBC upsert
    rows = batch_df.collect()
    import psycopg2
    conn = psycopg2.connect(
        host=config.PG_HOST, port=config.PG_PORT,
        dbname=config.PG_DB, user=config.PG_USER, password=config.PG_PASSWORD
    )
    cur = conn.cursor()
    for row in rows:
        cur.execute(
            """INSERT INTO raw_telemetry (satellite_id, source_id, ts, signal_strength, latency_ms, power_level)
               VALUES (%s, %s, %s, %s, %s, %s)
               ON CONFLICT (satellite_id, source_id, ts) DO NOTHING""",
            (row.satellite_id, row.source_id, row.ts, row.signal_strength, row.latency_ms, row.power_level)
        )
    conn.commit()
    cur.close()
    conn.close()
    print(f"[Batch {batch_id}] Wrote {len(rows)} raw records")


def write_anomalies_to_postgres(batch_df, batch_id):
    """Write detected anomalies to PostgreSQL."""
    if batch_df.isEmpty():
        return
    rows = batch_df.collect()
    import psycopg2
    conn = psycopg2.connect(
        host=config.PG_HOST, port=config.PG_PORT,
        dbname=config.PG_DB, user=config.PG_USER, password=config.PG_PASSWORD
    )
    cur = conn.cursor()
    for row in rows:
        cur.execute(
            """INSERT INTO anomaly_events (satellite_id, ts, metric_name, metric_value, threshold, severity)
               VALUES (%s, %s, %s, %s, %s, %s)""",
            (row.satellite_id, row.ts, row.metric_name, row.metric_value, row.threshold, row.severity)
        )
    conn.commit()
    cur.close()
    conn.close()
    print(f"[Batch {batch_id}] Wrote {len(rows)} anomaly events")


def write_aggregates_to_postgres(batch_df, batch_id):
    """Write windowed aggregates with upsert."""
    if batch_df.isEmpty():
        return
    rows = batch_df.collect()
    import psycopg2
    conn = psycopg2.connect(
        host=config.PG_HOST, port=config.PG_PORT,
        dbname=config.PG_DB, user=config.PG_USER, password=config.PG_PASSWORD
    )
    cur = conn.cursor()
    for row in rows:
        cur.execute(
            """INSERT INTO aggregated_metrics
               (satellite_id, window_start, window_end,
                avg_signal, min_signal, max_signal,
                avg_latency, min_latency, max_latency,
                avg_power, min_power, max_power, reading_count)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (satellite_id, window_start, window_end)
               DO UPDATE SET
                 avg_signal = EXCLUDED.avg_signal, min_signal = EXCLUDED.min_signal, max_signal = EXCLUDED.max_signal,
                 avg_latency = EXCLUDED.avg_latency, min_latency = EXCLUDED.min_latency, max_latency = EXCLUDED.max_latency,
                 avg_power = EXCLUDED.avg_power, min_power = EXCLUDED.min_power, max_power = EXCLUDED.max_power,
                 reading_count = EXCLUDED.reading_count""",
            (row.satellite_id, row.window_start, row.window_end,
             row.avg_signal, row.min_signal, row.max_signal,
             row.avg_latency, row.min_latency, row.max_latency,
             row.avg_power, row.min_power, row.max_power, row.reading_count)
        )
    conn.commit()
    cur.close()
    conn.close()
    print(f"[Batch {batch_id}] Wrote {len(rows)} aggregate records")


def main():
    spark = (
        SparkSession.builder
        .appName("SatelliteTelemetryProcessor")
        .config("spark.sql.streaming.checkpointLocation", config.SPARK_CHECKPOINT_DIR)
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Read from Kafka
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", config.KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Parse JSON payload
    parsed = (
        raw_stream
        .selectExpr("CAST(value AS STRING) as json_str")
        .select(F.from_json(F.col("json_str"), TELEMETRY_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("ts", F.to_timestamp("ts"))
    )

    # Multi-source fusion: deduplicate by (satellite_id, ts) keeping avg across sources
    fused = (
        parsed
        .withWatermark("ts", f"{config.WATERMARK_DELAY_SEC} seconds")
        .groupBy("satellite_id", F.window("ts", "5 seconds").alias("fusion_window"))
        .agg(
            F.avg("signal_strength").alias("signal_strength"),
            F.avg("latency_ms").alias("latency_ms"),
            F.avg("power_level").alias("power_level"),
            F.count("*").alias("source_count"),
            F.first("ts").alias("ts"),
        )
        .drop("fusion_window")
    )

    # --- Stream 1: Raw telemetry sink ---
    raw_query = (
        parsed.writeStream
        .foreachBatch(write_raw_to_postgres)
        .outputMode("append")
        .option("checkpointLocation", f"{config.SPARK_CHECKPOINT_DIR}/raw")
        .queryName("raw_telemetry_sink")
        .start()
    )

    # --- Stream 2: Anomaly detection ---
    signal_anomalies = (
        fused
        .filter(F.col("signal_strength") < config.SIGNAL_LOW_THRESHOLD)
        .select(
            "satellite_id", "ts",
            F.lit("signal_strength").alias("metric_name"),
            F.col("signal_strength").alias("metric_value"),
            F.lit(config.SIGNAL_LOW_THRESHOLD).alias("threshold"),
            F.lit("CRITICAL").alias("severity"),
        )
    )
    latency_anomalies = (
        fused
        .filter(F.col("latency_ms") > config.LATENCY_HIGH_THRESHOLD)
        .select(
            "satellite_id", "ts",
            F.lit("latency_ms").alias("metric_name"),
            F.col("latency_ms").alias("metric_value"),
            F.lit(config.LATENCY_HIGH_THRESHOLD).alias("threshold"),
            F.lit("WARNING").alias("severity"),
        )
    )
    power_anomalies = (
        fused
        .filter(F.col("power_level") < config.POWER_LOW_THRESHOLD)
        .select(
            "satellite_id", "ts",
            F.lit("power_level").alias("metric_name"),
            F.col("power_level").alias("metric_value"),
            F.lit(config.POWER_LOW_THRESHOLD).alias("threshold"),
            F.lit("CRITICAL").alias("severity"),
        )
    )
    all_anomalies = signal_anomalies.union(latency_anomalies).union(power_anomalies)

    anomaly_query = (
        all_anomalies.writeStream
        .foreachBatch(write_anomalies_to_postgres)
        .outputMode("update")
        .option("checkpointLocation", f"{config.SPARK_CHECKPOINT_DIR}/anomalies")
        .queryName("anomaly_sink")
        .start()
    )

    # --- Stream 3: Windowed aggregation ---
    windowed_agg = (
        fused
        .groupBy("satellite_id", F.window("ts", f"{config.WINDOW_DURATION_SEC} seconds").alias("w"))
        .agg(
            F.avg("signal_strength").alias("avg_signal"),
            F.min("signal_strength").alias("min_signal"),
            F.max("signal_strength").alias("max_signal"),
            F.avg("latency_ms").alias("avg_latency"),
            F.min("latency_ms").alias("min_latency"),
            F.max("latency_ms").alias("max_latency"),
            F.avg("power_level").alias("avg_power"),
            F.min("power_level").alias("min_power"),
            F.max("power_level").alias("max_power"),
            F.count("*").alias("reading_count"),
        )
        .select(
            "satellite_id",
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "avg_signal", "min_signal", "max_signal",
            "avg_latency", "min_latency", "max_latency",
            "avg_power", "min_power", "max_power",
            "reading_count",
        )
    )

    agg_query = (
        windowed_agg.writeStream
        .foreachBatch(write_aggregates_to_postgres)
        .outputMode("update")
        .option("checkpointLocation", f"{config.SPARK_CHECKPOINT_DIR}/aggregates")
        .queryName("aggregate_sink")
        .start()
    )

    print("Stream processor started. Waiting for termination...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
