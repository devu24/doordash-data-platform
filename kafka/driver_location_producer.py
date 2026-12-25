
import json
import time
import random
import uuid

from datetime import datetime, timezone
from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "client.id": "doordash-driver-location-producer"
})

TOPIC = "doordash.driver.location"

CITY_COORDINATES = {
    "Hyderabad": (17.3850, 78.4867),
    "Bangalore": (12.9716, 77.5946),
    "Mumbai": (19.0760, 72.8777),
    "Delhi": (28.6139, 77.2090),
    "Pune": (18.5204, 73.8567),
    "Chennai": (13.0827, 80.2707),
    "Lucknow": (26.8467, 80.9462),
    "Jaipur": (26.9124, 75.7873)
}


def delivery_report(err, msg):
    if err:
        print("Delivery error:", err)


def generate_location(driver_id):
    city = random.choice(list(CITY_COORDINATES.keys()))

    latitude, longitude = CITY_COORDINATES[city]

    # Simulate a small location variation.
    latitude += random.uniform(-0.02, 0.02)
    longitude += random.uniform(-0.02, 0.02)

    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "DRIVER_LOCATION_UPDATED",
        "schema_version": 1,
        "driver_id": driver_id,
        "city": city,
        "latitude": round(latitude, 6),
        "longitude": round(longitude, 6),
        "speed_kmph": round(random.uniform(5, 45), 2),
        "event_timestamp": datetime.now(
            timezone.utc
        ).isoformat()
    }


def main():
    print("Starting driver location simulation...")

    try:
        while True:
            driver_id = random.randint(1, 50)
            event = generate_location(driver_id)

            producer.produce(
                topic=TOPIC,
                key=str(driver_id),
                value=json.dumps(event),
                callback=delivery_report
            )

            producer.poll(0)

            print(
                f"Driver {driver_id}: "
                f"{event['latitude']}, {event['longitude']}"
            )

            time.sleep(1)

    except KeyboardInterrupt:
        print("Stopping location producer...")

    finally:
        producer.flush(10)


if __name__ == "__main__":
    main()
