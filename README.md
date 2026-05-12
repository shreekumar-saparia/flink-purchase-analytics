# Purchase Analytics — PyFlink end-to-end example

A complete local streaming pipeline:

```
Kafka (purchases topic)
  └── PyFlink job
        ├── Pipeline 1 → country_window_totals  (Postgres)
        ├── Pipeline 2 → category_window_totals (Postgres)
        └── Pipeline 3 → high_value_alerts      (Postgres)
```

## What it demonstrates

| Flink concept           | Where                          |
|-------------------------|--------------------------------|
| Event-time windows      | 1-min tumbling windows by country / category |
| Watermarks              | `WATERMARK FOR event_time AS event_time - INTERVAL '2' MINUTE` |
| Exactly-once semantics  | `EXACTLY_ONCE` checkpointing + JDBC sink |
| Table API / SQL         | All three pipelines use SQL `INSERT INTO … SELECT` |
| Connectors              | Kafka source, JDBC (Postgres) sinks |
| Kafka source offset     | `earliest-offset` — replays from start on restart |
| Late events             | Producer injects 5% late events (up to 3 min delayed) |

---

## Prerequisites

- Docker + Docker Compose
- bash (macOS/Linux) or WSL on Windows
- ~4 GB RAM for the full stack

---

## Step 1 — Download connector JARs

Flink needs three JARs to talk to Kafka and Postgres. Run once:

```bash
chmod +x download_connectors.sh
./download_connectors.sh
```

This downloads ~25 MB to `./connectors/`.

---

## Step 2 — Start the stack

```bash
cd docker/
docker compose up -d
```

This starts:
- Zookeeper + Kafka (1 broker, port 9092)
- Postgres (port 5432, db=analytics, user=flink, password=secret)
- Flink JobManager (Web UI at http://localhost:8081)
- Flink TaskManager × 2 (8 slots total)
- Python producer (5 purchase events/sec)

Wait ~30 seconds for all services to become healthy:

```bash
docker compose ps
```

All services should show `healthy` or `running`.

---

## Step 3 — Submit the PyFlink job
execute below command inside jobmanager container
```bash 
flink run \
  --python /opt/flink/job/consumer.py \
  --jarFile /opt/flink/jars/flink-sql-connector-kafka-1.17.0.jar \
  --jarFile /opt/flink/jars/flink-connector-jdbc-3.1.2-1.18.jar \
  --jarFile /opt/flink/jars/postgresql-42.6.0.jar \
  -Dparallelism.default=3 \
  -Dpython.executable=/usr/bin/python3
```

This submits `consumer.py` to the running Flink cluster. You should see:

```
Job has been submitted with JobID abc123...
```

---

## Step 4 — Watch it run

### Flink Web UI
Open http://localhost:8081 — you'll see:
- **Running Jobs** → 1 job with 3 operator chains
- **Job graph** → source → two window aggregators + one filter
- **Checkpoints** → completing every 30 seconds
- **Metrics** → records in/out per operator

### Query Postgres results
After ~2 minutes (first window closes):

connect directly to postgresql from the container:
```bash
psql -p 5432 -U flink -d analytics
```

```sql
-- See latest country windows
SELECT * FROM recent_country_totals;

-- See which categories are selling most
SELECT category, SUM(total_amount) AS grand_total
FROM category_window_totals
GROUP BY category
ORDER BY grand_total DESC;

-- Check late event handling
-- (events with event_time significantly before window_end arrived late)
SELECT country, window_end, num_purchases
FROM country_window_totals
ORDER BY window_end DESC
LIMIT 20;
```

---

## Step 5 — Simulate a failure and recovery

```bash
# Kill a TaskManager
docker compose stop taskmanager

# Watch Flink Web UI: job goes to RESTARTING
# Then bring it back
docker compose start taskmanager

# Flink restores from last checkpoint automatically
# No data loss — Kafka offsets are replayed from checkpoint position
```

---

## Project structure

```
flink-purchase-analytics/
├── docker/
│   ├── flink/
│   │   └── Dockerfile
│   ├── sql/
│   │   └── init.sql
│   └── docker-compose.yml
├── libs/
│   ├── flink-connector-jdbc-3.1.2-1.18.jar
│   ├── flink-sql-connector-kafka-3.0.2-1.18.jar
│   └── postgresql-42.6.0.jar
├── src/
│   ├── consumer/
│   │   └── consumer.py
│   └── producer/
│       ├── Dockerfile.purchase-producer
│       └── producer.py
├── main.py
├── README.md
└── requirements.txt
```

---

## Key code sections in consumer.py

### Watermark declaration (in DDL)
```sql
event_time TIMESTAMP(3),
WATERMARK FOR event_time AS event_time - INTERVAL '2' MINUTE
```
Flink waits up to 2 minutes for out-of-order events before closing a window.

### Tumbling window aggregation
```sql
GROUP BY
    country,
    TUMBLE(event_time, INTERVAL '1' MINUTE)
```
Each country gets independent 1-minute buckets driven by event timestamps.

### JDBC sink with upsert
```sql
PRIMARY KEY (country, window_end) NOT ENFORCED
```
When `allowed_lateness` causes a window to re-fire, the JDBC sink
does an `INSERT … ON CONFLICT DO UPDATE` (upsert) — corrected results
overwrite the preliminary ones.

---

## Tear down

```bash
docker compose down -v    # -v also removes the checkpoint volume
```

---

## Next steps

- Add `allowed_lateness` to handle late events within a grace period
- Add a side output stream routing very late events to a separate DLQ table
- Switch to `EmbeddedRocksDBStateBackend` for large-state production jobs
- Add a Flink DataStream `ProcessFunction` for stateful fraud detection
- Deploy to a real Flink cluster on Kubernetes using the Flink Kubernetes Operator
