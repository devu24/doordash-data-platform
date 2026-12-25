
import json
from confluent_kafka import Consumer, KafkaException

CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "doordash-order-analytics",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
}

TOPIC = "doordash.order.events"

# Learning-only in-memory state.
# Production systems should persist this state.
seen_event_ids = set()
last_sequence_by_order = {}


def validate_event(event):
    required_fields = [
        "event_id",
        "event_type",
        "order_id",
        "order_status",
        "sequence_number",
        "event_timestamp"
    ]

    for field in required_fields:
        if field not in event:
            raise ValueError(f"Missing required field: {field}")


def process_event(event):
    validate_event(event)

    event_id = event["event_id"]
    order_id = event["order_id"]
    sequence = event["sequence_number"]

    if event_id in seen_event_ids:
        print(f"DUPLICATE EVENT: {event_id}")
        return

    previous_sequence = last_sequence_by_order.get(order_id, 0)

    if sequence <= previous_sequence:
        print(
            f"OUT-OF-ORDER OR REPLAY: order={order_id}, "
            f"received={sequence}, last_seen={previous_sequence}"
        )
    else:
        last_sequence_by_order[order_id] = sequence

    seen_event_ids.add(event_id)

    print(
        f"ORDER={order_id} | "
        f"STATUS={event['order_status']} | "
        f"SEQUENCE={sequence} | "
        f"EVENT={event_id}"
    )


def main():
    consumer = Consumer(CONFIG)

    consumer.subscribe([TOPIC])

    print("Listening for DoorDash order events...")

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                raise KafkaException(msg.error())

            try:
                event = json.loads(msg.value().decode("utf-8"))

                process_event(event)

                # Commit only after successful parsing/processing.
                consumer.commit(
                    message=msg,
                    asynchronous=False
                )

            except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                print("INVALID EVENT:", exc)
                # This learning consumer does not commit malformed messages.
                # A production pipeline should route them to a DLQ
                # before deciding whether to commit the source offset.

    except KeyboardInterrupt:
        print("Consumer stopped.")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
