"""
Purchase Analytics — PyFlink job
=================================
Reads a stream of purchase events from Kafka, runs three pipelines:

  Pipeline 1 — Country aggregation
      Tumbling 1-min event-time windows per country.
      Writes: country_window_totals (Postgres)

  Pipeline 2 — Category aggregation
      Tumbling 1-min event-time windows per category.
      Writes: category_window_totals (Postgres)

  Pipeline 3 — High-value alert
      Stateless filter: amount > 500 → alert table.
      Writes: high_value_alerts (Postgres)

Run locally:
    pip install apache-flink==1.18.0
    python job.py

Submit to cluster:
    flink run --python job.py \
      --jarFile connectors/flink-sql-connector-kafka-1.18.0.jar \
      --jarFile connectors/flink-connector-jdbc-3.1.2-1.18.jar \
      --jarFile connectors/postgresql-42.6.0.jar
"""

import os
from pyflink.datastream import StreamExecutionEnvironment, CheckpointingMode
from pyflink.table import StreamTableEnvironment
from pyflink.datastream.state_backend import EmbeddedRocksDBStateBackend
from pyflink.datastream.checkpoint_storage import FileSystemCheckpointStorage

# ── Config (override via environment variables) ────────────────
KAFKA_BROKERS   = os.getenv("KAFKA_BROKERS",   "kafka:29092")
KAFKA_TOPIC     = os.getenv("KAFKA_TOPIC",     "purchases")
KAFKA_GROUP     = os.getenv("KAFKA_GROUP",     "flink-analytics")
POSTGRES_URL    = os.getenv("POSTGRES_URL",    "jdbc:postgresql://postgres:5432/analytics")
POSTGRES_USER   = os.getenv("POSTGRES_USER",   "flink")
POSTGRES_PASS   = os.getenv("POSTGRES_PASS",   "secret")
PARALLELISM     = int(os.getenv("PARALLELISM", "3"))
CHECKPOINT_DIR  = os.getenv("CHECKPOINT_DIR",  "file:///tmp/flink-checkpoints")
CONNECTOR_DIR   = os.getenv("CONNECTOR_DIR",   "/opt/flink/jars")


# ── Environment setup ──────────────────────────────────────────
def build_env():
    env   = StreamExecutionEnvironment.get_execution_environment()
    t_env = StreamTableEnvironment.create(env)

    # Parallelism — should match Kafka partition count
    env.set_parallelism(PARALLELISM)

    # Checkpointing every 30 seconds, exactly-once
    env.enable_checkpointing(30_000)
    env.get_checkpoint_config().set_checkpointing_mode(
        CheckpointingMode.EXACTLY_ONCE
    )
    env.get_checkpoint_config().set_min_pause_between_checkpoints(5_000)
    env.get_checkpoint_config().set_checkpoint_timeout(120_000)

    # State backend: HashMapStateBackend is fine for this demo.
    # Switch to EmbeddedRocksDBStateBackend for large-state production jobs.
    env.set_state_backend(EmbeddedRocksDBStateBackend())
    env.get_checkpoint_config().set_checkpoint_storage(
        FileSystemCheckpointStorage(CHECKPOINT_DIR)
    )

    # Connector JARs (Kafka + JDBC + Postgres driver)
    jars = ";".join([
        f"file://{CONNECTOR_DIR}/flink-sql-connector-kafka-3.0.2-1.18.jar",
        f"file://{CONNECTOR_DIR}/flink-connector-jdbc-3.1.2-1.18.jar",
        f"file://{CONNECTOR_DIR}/postgresql-42.6.0.jar",
    ])
    t_env.get_config().set("pipeline.jars", jars)

    return env, t_env


# ── Table declarations (DDL) ───────────────────────────────────
def register_tables(t_env):

    # ── Kafka source ───────────────────────────────────────
    t_env.execute_sql(f"""
        CREATE TABLE purchases (
            purchase_id  STRING,
            user_id      STRING,
            amount       DOUBLE,
            country      STRING,
            category     STRING,
            event_time   TIMESTAMP(3),
            WATERMARK FOR event_time AS event_time - INTERVAL '2' MINUTE
        ) WITH (
            'connector'                    = 'kafka',
            'topic'                        = '{KAFKA_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BROKERS}',
            'properties.group.id'          = '{KAFKA_GROUP}',
            'scan.startup.mode'            = 'earliest-offset',
            'format'                       = 'json'
        )
    """)

    # ── Postgres sink: country totals ──────────────────────
    t_env.execute_sql(f"""
        CREATE TABLE country_window_totals (
            country       STRING,
            window_start  TIMESTAMP(3),
            window_end    TIMESTAMP(3),
            total_amount  DOUBLE,
            num_purchases BIGINT,
            avg_amount    DOUBLE,
            PRIMARY KEY (country, window_end) NOT ENFORCED
        ) WITH (
            'connector' = 'jdbc',
            'url'       = '{POSTGRES_URL}',
            'table-name'= 'country_window_totals',
            'username'  = '{POSTGRES_USER}',
            'password'  = '{POSTGRES_PASS}',
            'sink.buffer-flush.max-rows' = '100',
            'sink.buffer-flush.interval' = '2s'
        )
    """)

    # ── Postgres sink: category totals ─────────────────────
    t_env.execute_sql(f"""
        CREATE TABLE category_window_totals (
            category      STRING,
            window_start  TIMESTAMP(3),
            window_end    TIMESTAMP(3),
            total_amount  DOUBLE,
            num_purchases BIGINT,
            PRIMARY KEY (category, window_end) NOT ENFORCED
        ) WITH (
            'connector' = 'jdbc',
            'url'       = '{POSTGRES_URL}',
            'table-name'= 'category_window_totals',
            'username'  = '{POSTGRES_USER}',
            'password'  = '{POSTGRES_PASS}',
            'sink.buffer-flush.max-rows' = '100',
            'sink.buffer-flush.interval' = '2s'
        )
    """)

    # ── Postgres sink: high-value alerts ───────────────────
    t_env.execute_sql(f"""
        CREATE TABLE high_value_alerts (
            purchase_id  STRING,
            user_id      STRING,
            amount       DOUBLE,
            country      STRING,
            category     STRING,
            event_time   TIMESTAMP(3),
            alerted_at   TIMESTAMP(3),
            PRIMARY KEY (purchase_id) NOT ENFORCED
        ) WITH (
            'connector' = 'jdbc',
            'url'       = '{POSTGRES_URL}',
            'table-name'= 'high_value_alerts',
            'username'  = '{POSTGRES_USER}',
            'password'  = '{POSTGRES_PASS}'
        )
    """)


# ── Pipelines ──────────────────────────────────────────────────
def run_pipelines(t_env):

    # Pipeline 1: country aggregation (1-minute tumbling window)
    t_env.execute_sql("""
        INSERT INTO country_window_totals
        SELECT
            country,
            TUMBLE_START(event_time, INTERVAL '1' MINUTE)  AS window_start,
            TUMBLE_END  (event_time, INTERVAL '1' MINUTE)  AS window_end,
            SUM(amount)                                     AS total_amount,
            COUNT(*)                                        AS num_purchases,
            AVG(amount)                                     AS avg_amount
        FROM purchases
        GROUP BY
            country,
            TUMBLE(event_time, INTERVAL '1' MINUTE)
    """)

    # Pipeline 2: category aggregation (1-minute tumbling window)
    t_env.execute_sql("""
        INSERT INTO category_window_totals
        SELECT
            category,
            TUMBLE_START(event_time, INTERVAL '1' MINUTE)  AS window_start,
            TUMBLE_END  (event_time, INTERVAL '1' MINUTE)  AS window_end,
            SUM(amount)                                     AS total_amount,
            COUNT(*)                                        AS num_purchases
        FROM purchases
        GROUP BY
            category,
            TUMBLE(event_time, INTERVAL '1' MINUTE)
    """)

    # Pipeline 3: high-value alert (stateless, fires immediately)
    t_env.execute_sql("""
        INSERT INTO high_value_alerts
        SELECT
            purchase_id,
            user_id,
            amount,
            country,
            category,
            event_time,
            CURRENT_TIMESTAMP  AS alerted_at
        FROM purchases
        WHERE amount > 500
    """)


# ── Entry point ────────────────────────────────────────────────
def main():
    print("=== Purchase Analytics — PyFlink Job ===")
    print(f"  Kafka:       {KAFKA_BROKERS} / topic={KAFKA_TOPIC}")
    print(f"  Postgres:    {POSTGRES_URL}")
    print(f"  Parallelism: {PARALLELISM}")
    print(f"  Checkpoint:  {CHECKPOINT_DIR}")
    print()

    env, t_env = build_env()
    register_tables(t_env)
    run_pipelines(t_env)

    # With Table API / SQL, execute_sql submissions run in background threads.
    # The job is already running at this point.
    print("✓ All three pipelines submitted. Check Flink Web UI at http://localhost:8081")


if __name__ == "__main__":
    main()
