# spark/streaming_job.py

import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, count, approx_count_distinct,
    sum as spark_sum, to_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, FloatType, TimestampType
)

# ── Schema definition ─────────────────────────────────────────────────────────

EVENT_SCHEMA = StructType([
    StructField("event_id",   StringType(),    True),
    StructField("event_type", StringType(),    True),
    StructField("user_id",    StringType(),    True),
    StructField("product",    StringType(),    True),
    StructField("timestamp",  StringType(),    True),
    StructField("revenue",    FloatType(),     True),
    StructField("session_id", StringType(),    True),
])

# ── Spark session ─────────────────────────────────────────────────────────────

spark = SparkSession.builder \
    .appName("UserEventStreaming") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "org.postgresql:postgresql:42.6.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ── Read from Kafka ───────────────────────────────────────────────────────────

raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "user-events") \
    .option("startingOffsets", "latest") \
    .load()

# ── Parse JSON payload ────────────────────────────────────────────────────────

parsed = raw_stream.select(
    from_json(
        col("value").cast("string"),
        EVENT_SCHEMA
    ).alias("data")
).select("data.*") \
 .withColumn("event_time", to_timestamp(col("timestamp")))

# ── Windowed aggregation ──────────────────────────────────────────────────────
# Tumbling 1-minute windows with a 30-second watermark
# Watermark = how long to wait for late-arriving data before closing the window

aggregated = parsed \
    .withWatermark("event_time", "30 seconds") \
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("event_type")
    ).agg(
        count("event_id").alias("event_count"),
        approx_count_distinct("user_id").alias("unique_users"),
        spark_sum("revenue").alias("total_revenue"),
    ) \
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("event_type"),
        col("event_count"),
        col("unique_users"),
        col("total_revenue"),
    )

# ── Sink 1: Write to Postgres ─────────────────────────────────────────────────

def write_to_postgres(batch_df, batch_id):
    """Write each micro-batch to Postgres using foreachBatch."""
    if batch_df.count() == 0:
        return

    import psycopg2

    rows = batch_df.collect()
    conn = psycopg2.connect(
        host="postgres", port=5432, dbname="events_db",
        user="streaming", password="streaming"
    )
    cur = conn.cursor()

    for row in rows:
        cur.execute("""
            INSERT INTO event_aggregates
                (window_start, window_end, event_type, event_count, unique_users, total_revenue)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (window_start, event_type)
            DO UPDATE SET
                event_count   = EXCLUDED.event_count,
                unique_users  = EXCLUDED.unique_users,
                total_revenue = EXCLUDED.total_revenue,
                processed_at  = NOW();
        """, (
            row["window_start"], row["window_end"], row["event_type"],
            row["event_count"], row["unique_users"], float(row["total_revenue"] or 0)
        ))

    conn.commit()
    cur.close()
    conn.close()
    print(f"Batch {batch_id}: upserted {len(rows)} rows to Postgres")

# ── Sink 2: Write to Redis ────────────────────────────────────────────────────

def write_to_redis(batch_df, batch_id):
    """Write live counts to Redis for real-time dashboards."""
    import redis
    r = redis.Redis(host="redis", port=6379, decode_responses=True)

    rows = batch_df.collect()
    pipe = r.pipeline()

    for row in rows:
        key = f"events:{row['event_type']}:count"
        pipe.incrby(key, row["event_count"])
        pipe.set(f"events:{row['event_type']}:last_window", str(row["window_start"]))

    pipe.execute()
    print(f"Batch {batch_id}: updated Redis counters for {len(rows)} event types")

# ── Combined foreachBatch sink ────────────────────────────────────────────────

def write_batch(batch_df, batch_id):
    batch_df.cache()
    write_to_postgres(batch_df, batch_id)
    write_to_redis(batch_df, batch_id)
    batch_df.unpersist()

# ── Start the stream ──────────────────────────────────────────────────────────

query = aggregated.writeStream \
    .foreachBatch(write_batch) \
    .outputMode("update") \
    .option("checkpointLocation", "/tmp/spark-checkpoint") \
    .trigger(processingTime="30 seconds") \
    .start()

print("Streaming job started. Waiting for events...")
query.awaitTermination()