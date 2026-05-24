# Real-Time Streaming Pipeline

A production-style real-time streaming pipeline that processes e-commerce events as they happen. A Python producer simulates user activity (page views, add-to-carts, purchases) at ~10 events/second, Apache Kafka queues them, and PySpark Structured Streaming aggregates them in 1-minute tumbling windows — writing results to both PostgreSQL (for history) and Redis (for live dashboards).

Built as a data engineering portfolio project demonstrating core streaming DE skills: event-driven architecture, windowed aggregations, watermarking, and dual-sink patterns.

---

## Architecture

![alt text](image.png)

**Data flow:**
1. Producer generates fake e-commerce events (page_view, add_to_cart, purchase) with random user IDs, products, and revenue values
2. Events are keyed by `user_id` so all events from one user land on the same Kafka partition (ordering guarantee)
3. PySpark reads from Kafka, parses JSON, applies a 30-second watermark for late data, and groups into 1-minute tumbling windows
4. Each micro-batch (every 30 seconds) upserts aggregates to Postgres and increments Redis counters

---

## Tech Stack

| Tool | Version | Role |
|---|---|---|
| Apache Kafka | Confluent 7.5.0 | Event streaming, topic partitioning |
| Apache ZooKeeper | Confluent 7.5.0 | Kafka cluster coordination |
| PySpark Structured Streaming | 3.5.6 | Stream processing, windowed aggregations |
| PostgreSQL | 15 | Durable aggregate storage |
| Redis | 7.2 | Low-latency live counters |
| Docker + Compose | latest | Local containerized environment |
| Python | 3.x | Producer, streaming job |
| kafka-python | 2.0.2 | Kafka producer client |
| psycopg2 | 2.9.9 | Python ↔ Postgres driver |

---

## Project Structure

```
kafka-spark-streaming/
├── producer/
│   └── producer.py          # Publishes ~10 fake e-commerce events/sec to Kafka
├── spark/
│   └── streaming_job.py     # PySpark Structured Streaming job
├── sql/
│   └── init.sql             # Postgres schema (event_aggregates table)
├── docker-compose.yml       # All 6 services: Zookeeper, Kafka, Spark, Spark Worker, Postgres, Redis
├── requirements.txt
└── README.md
```

---

## Event Schema

Every event published to Kafka looks like this:

```json
{
  "event_id":   "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "event_type": "purchase",
  "user_id":    "user_0042",
  "product":    "laptop",
  "timestamp":  "2026-05-24T20:04:12.843201",
  "revenue":    349.99,
  "session_id": "a3f8c1d2"
}
```

Event types and their weights:
- `page_view` — 60% (no revenue)
- `add_to_cart` — 20% (no revenue)
- `purchase` — 20% (random revenue $10–$500)

---

## Database Schema

```sql
CREATE TABLE event_aggregates (
    window_start    TIMESTAMP NOT NULL,
    window_end      TIMESTAMP NOT NULL,
    event_type      VARCHAR(50) NOT NULL,
    event_count     INTEGER NOT NULL,
    unique_users    INTEGER NOT NULL,       -- approx_count_distinct (HyperLogLog)
    total_revenue   FLOAT DEFAULT 0.0,
    processed_at    TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (window_start, event_type)  -- enables safe ON CONFLICT upserts
);
```

Spark writes use `ON CONFLICT (window_start, event_type) DO UPDATE` — safe to re-process the same window without duplicates.

---

## How to Run

**Prerequisites:** Docker Desktop installed and running, Python 3.x with pip.

```bash
# 1. Clone the repo
git clone https://github.com/YOUR_USERNAME/kafka-spark-streaming.git
cd kafka-spark-streaming

# 2. Start all infrastructure
docker compose up -d

# 3. Wait ~20 seconds for Kafka to be healthy
docker compose ps   # all 6 services should show running

# 4. Install producer dependencies locally
pip install kafka-python redis
```

**Terminal 1 — Start the Spark streaming job:**
```bash
docker compose exec spark pip install redis psycopg2-binary

docker compose exec spark /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,org.postgresql:postgresql:42.6.0 /opt/spark-apps/streaming_job.py
```

**Terminal 2 — Start the producer:**
```bash
python producer/producer.py
```

You should see `Sent 100 events`, `Sent 200 events`... scrolling every 10 seconds.

**Terminal 3 — Verify data after ~90 seconds:**
```bash
# Postgres aggregates
docker compose exec postgres psql -U streaming -d events_db -c "SELECT event_type, SUM(event_count) as total_events, ROUND(SUM(total_revenue)::numeric, 2) as revenue FROM event_aggregates GROUP BY event_type ORDER BY total_events DESC;"

# Redis live counters
docker compose exec redis redis-cli GET "events:purchase:count"
docker compose exec redis redis-cli GET "events:page_view:count"
docker compose exec redis redis-cli GET "events:add_to_cart:count"
```

**Tear down:**
```bash
docker compose down -v
```

---

## Sample Output

**Postgres after ~5 minutes:**
```
  event_type  | total_events |  revenue
--------------+--------------+-----------
 page_view    |         1840 |      0.00
 add_to_cart  |          612 |      0.00
 purchase     |          307 |  47823.50
(3 rows)
```

**Redis live counters:**
```
127.0.0.1:6379> GET "events:purchase:count"
"307"
127.0.0.1:6379> GET "events:page_view:count"
"1840"
```

---

## Streaming Design Decisions

**Why two sinks?**
Postgres stores the full history of every window — useful for trend analysis, dashboards over time, and auditing. Redis stores running totals that update every 30 seconds — useful for live dashboards that need sub-second reads. Using both is a common real-world pattern.

**Why watermarking?**
Events can arrive late due to network delays. A 30-second watermark tells Spark to wait up to 30 seconds for late events before closing a window. Without it, late events are silently dropped.

**Why `approx_count_distinct` instead of `countDistinct`?**
Exact `countDistinct` is not supported in Spark Structured Streaming. `approx_count_distinct` uses HyperLogLog — ~2% error margin, works in streaming, and is what production pipelines actually use.

**Why key events by `user_id`?**
Kafka guarantees ordering within a partition, not across partitions. Keying by `user_id` ensures all events from one user land on the same partition, preserving per-user event order.

**Why `ON CONFLICT DO UPDATE` in Postgres?**
Spark may re-process a window if the job restarts (via checkpointing). Using upsert semantics means re-processing the same window just overwrites with the same values — no duplicates, no errors.

---

## Key Concepts Demonstrated

- **Kafka topics and partitions** — 2 partitions with user_id as the partition key
- **PySpark Structured Streaming** — reading a Kafka source as an unbounded DataFrame
- **Tumbling windows** — non-overlapping 1-minute windows over event time
- **Watermarking** — handling late-arriving data gracefully
- **foreachBatch** — custom sink logic for upserts and Redis writes
- **Dual sink pattern** — durable store (Postgres) + low-latency store (Redis)
- **Idempotent writes** — `ON CONFLICT DO UPDATE` makes the pipeline safe to re-run
- **Checkpointing** — Spark saves progress so the job can resume after failure

---

## What I Learned

- **Batch vs streaming architecture** — in batch, data waits for the pipeline; in streaming, the pipeline runs forever and waits for data
- **Kafka fundamentals** — topics, partitions, consumer groups, offsets, and why partition keys matter for ordering
- **Windowed aggregations** — the difference between event time and processing time, and why it matters for correctness
- **Watermarking** — how to handle late data without holding windows open forever
- **Debugging PySpark streaming** — reading MicroBatchExecution errors, understanding why countDistinct fails in streaming
- **Dual sink patterns** — designing for both durability and low-latency access depending on the consumer's needs
- **Docker networking** — fixing hostname resolution issues between containers, understanding internal vs external port mapping

---

## Extending This Project

- Add a **Grafana dashboard** reading from Redis for real-time visualisation
- Add a **dead letter queue** Kafka topic for malformed events
- Deploy Kafka to **Confluent Cloud** instead of local Docker
- Add **schema registry** with Avro serialisation instead of raw JSON
- Connect to Project 1's Airflow to trigger daily batch aggregations on top of the streaming layer

---

## License

MIT