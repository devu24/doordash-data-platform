
import os
import json
import uuid
import random
import argparse

from datetime import datetime, timezone, timedelta
from decimal import Decimal

import psycopg
from dotenv import load_dotenv
from confluent_kafka import Producer

load_dotenv()

random.seed(int(os.getenv("RANDOM_SEED", "42")))

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "doordash"),
    "user": os.getenv("DB_USER", "doordash_user"),
    "password": os.getenv("DB_PASSWORD"),
}

KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "client.id": "doordash-order-producer",
}

TOPIC = "doordash.order.events"


def get_orders(limit):
    query = """
        SELECT
            order_id,
            customer_id,
            restaurant_id,
            driver_id,
            order_amount,
            order_status,
            created_at
        FROM doordash.orders
        ORDER BY order_id
        LIMIT %s
    """

    with psycopg.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cur:
            cur.execute(query, (limit,))
            return cur.fetchall()


def delivery_statuses():
    if random.random() < 0.08:
        return ["PLACED", "CANCELLED"]

    return [
        "PLACED",
        "ACCEPTED",
        "PICKED_UP",
        "DELIVERED"
    ]


def build_event(order, status, sequence):
    order_id, customer_id, restaurant_id, driver_id, amount, _, created_at = order

    now = datetime.now(timezone.utc)

    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "ORDER_STATUS_CHANGED",
        "schema_version": 1,
        "order_id": order_id,
        "customer_id": customer_id,
        "restaurant_id": restaurant_id,
        "driver_id": driver_id,
        "order_amount": float(amount),
        "order_status": status,
        "sequence_number": sequence,
        "event_timestamp": (
            now + timedelta(seconds=sequence)
        ).isoformat(),
        "source_created_at": created_at.isoformat(),
        "source_system": "doordash-order-service"
    }


def delivery_report(err, msg):
    if err:
        print(f"DELIVERY FAILED: {err}")
    else:
        print(
            f"Delivered topic={msg.topic()} "
            f"partition={msg.partition()} "
            f"offset={msg.offset()}"
        )


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument(
        "--duplicate-rate",
        type=float,
        default=0.05
    )
    parser.add_argument(
        "--out-of-order-rate",
        type=float,
        default=0.05
    )

    args = parser.parse_args()

    if not 0 <= args.duplicate_rate <= 1:
        raise ValueError("duplicate-rate must be between 0 and 1")

    if not 0 <= args.out_of_order_rate <= 1:
        raise ValueError("out-of-order-rate must be between 0 and 1")

    producer = Producer(KAFKA_CONFIG)
    orders = get_orders(args.limit)

    if not orders:
        print("No orders found. Generate source data first.")
        return

    total_events = 0

    for order in orders:
        statuses = delivery_statuses()

        events = [
            build_event(order, status, sequence)
            for sequence, status in enumerate(statuses, start=1)
        ]

        # Intentionally shuffle some order events.
        if random.random() < args.out_of_order_rate:
            random.shuffle(events)

        for event in events:
            key = str(event["order_id"])

            producer.produce(
                topic=TOPIC,
                key=key,
                value=json.dumps(event),
                callback=delivery_report
            )

            producer.poll(0)
            total_events += 1

            # Intentionally send an exact duplicate.
            if random.random() < args.duplicate_rate:
                producer.produce(
                    topic=TOPIC,
                    key=key,
                    value=json.dumps(event),
                    callback=delivery_report
                )

                producer.poll(0)
                total_events += 1

    remaining = producer.flush(30)

    if remaining:
        print(f"WARNING: {remaining} messages were not delivered.")

    print(f"Orders read: {len(orders)}")
    print(f"Messages attempted: {total_events}")
    print("Order event production completed.")


if __name__ == "__main__":
    main()
