"""
Synthetic purchase event producer.

Publishes JSON purchase events to the Kafka topic 'purchases'
at ~5 events/second. Occasionally injects delayed events
(simulating mobile apps syncing late) to demonstrate
Flink's event-time / watermark handling.
"""

import json
import random
import time
import uuid
from datetime import datetime, timezone, timedelta

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

TOPIC         = "purchases"
BROKER        = "kafka:29092"
RATE_PER_SEC  = 5
LATE_PROB     = 0.05   # 5% of events arrive up to 3 minutes late

COUNTRIES     = ["US", "UK", "DE", "FR", "JP", "CA", "AU", "BR", "IN", "MX"]
CATEGORIES    = ["Electronics", "Clothing", "Food", "Books", "Sports",
                 "Home", "Beauty", "Toys", "Automotive", "Garden"]
AMOUNT_RANGES = {
    "Electronics": (50,  1200),
    "Clothing":    (20,  300),
    "Food":        (5,   150),
    "Books":       (8,   80),
    "Sports":      (30,  600),
    "Home":        (15,  800),
    "Beauty":      (10,  200),
    "Toys":        (10,  250),
    "Automotive":  (25,  1500),
    "Garden":      (12,  400),
}


def make_event(late: bool = False) -> dict:
    category = random.choice(CATEGORIES)
    lo, hi   = AMOUNT_RANGES[category]
    amount   = round(random.uniform(lo, hi), 2)

    # Event time: normally now, occasionally a few minutes in the past
    now = datetime.now(timezone.utc)
    if late:
        delay_seconds = random.randint(60, 180)
        event_time = now - timedelta(seconds=delay_seconds)
    else:
        event_time = now - timedelta(seconds=random.randint(0, 5))

    return {
        "purchase_id": str(uuid.uuid4()),
        "user_id":     f"user_{random.randint(1, 500):04d}",
        "amount":      amount,
        "country":     random.choice(COUNTRIES),
        "category":    category,
        # ISO-8601 with milliseconds — matches TIMESTAMP(3) in Flink DDL
        "event_time":  event_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
    }


def wait_for_kafka(broker: str, retries: int = 20) -> KafkaProducer:
    for attempt in range(retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=broker,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                # Tune for throughput / durability balance
                acks="all",
                retries=3,
                batch_size=16_384,
                linger_ms=5,
            )
            print(f"✓ Connected to Kafka at {broker}")
            return producer
        except NoBrokersAvailable:
            print(f"  Kafka not ready (attempt {attempt + 1}/{retries}), retrying in 5s…")
            time.sleep(5)
    raise RuntimeError(f"Could not connect to Kafka at {broker} after {retries} attempts")


def main():
    producer   = wait_for_kafka(BROKER)
    interval   = 1.0 / RATE_PER_SEC
    sent_count = 0

    print(f"Publishing to topic '{TOPIC}' at ~{RATE_PER_SEC} events/sec")
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            is_late = random.random() < LATE_PROB
            event   = make_event(late=is_late)

            producer.send(
                TOPIC,
                key=event["country"],         # partition by country
                value=event,
            )

            sent_count += 1
            if sent_count % 50 == 0:
                tag = " [LATE]" if is_late else ""
                print(f"  [{sent_count:6d}] {event['country']:3s} | "
                      f"{event['category']:12s} | "
                      f"${event['amount']:8.2f}{tag}")

            time.sleep(interval)

    except KeyboardInterrupt:
        print(f"\nStopped. Total events sent: {sent_count}")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
