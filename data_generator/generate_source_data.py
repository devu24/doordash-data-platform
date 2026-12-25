
import os
import random
import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import psycopg
from psycopg.rows import tuple_row
from faker import Faker
from dotenv import load_dotenv

load_dotenv()

fake = Faker()
random.seed(int(os.getenv("RANDOM_SEED", 42)))
Faker.seed(int(os.getenv("RANDOM_SEED", 42)))

BATCH_SIZE = int(os.getenv("BATCH_SIZE", 5000))

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", 5432)),
    "dbname": os.getenv("DB_NAME", "doordash"),
    "user": os.getenv("DB_USER", "doordash_user"),
    "password": os.getenv("DB_PASSWORD"),
}

CITIES = [
    ("Hyderabad", "Telangana"),
    ("Bangalore", "Karnataka"),
    ("Mumbai", "Maharashtra"),
    ("Delhi", "Delhi"),
    ("Pune", "Maharashtra"),
    ("Chennai", "Tamil Nadu"),
    ("Lucknow", "Uttar Pradesh"),
    ("Jaipur", "Rajasthan"),
]

CUISINES = [
    "Indian", "Chinese", "Italian",
    "Mexican", "Thai", "American",
    "South Indian", "Bakery"
]

VEHICLES = ["BIKE", "SCOOTER", "CAR"]

ORDER_STATUSES = [
    "DELIVERED",
    "CANCELLED",
    "PLACED",
    "ACCEPTED",
    "PICKED_UP"
]

PAYMENT_METHODS = [
    "CARD", "UPI", "WALLET", "CASH"
]

PAYMENT_STATUSES = [
    "SUCCESS", "FAILED", "REFUNDED"
]


def get_connection():
    return psycopg.connect(**DB_CONFIG)


def insert_batches(cursor, sql, rows):
    """Insert records in manageable batches."""

    for start in range(0, len(rows), BATCH_SIZE):
        batch = rows[start:start + BATCH_SIZE]
        cursor.executemany(sql, batch)

    print(f"Inserted {len(rows):,} records")


def generate_customers(cursor, count):

    rows = []

    sql = """
        INSERT INTO doordash.customers
        (customer_id, first_name, last_name, email,
         phone, city, state, postal_code)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (customer_id) DO NOTHING
    """

    for i in range(1, count + 1):

        first = fake.first_name()
        last = fake.last_name()
        city, state = random.choice(CITIES)

        rows.append((
            i,
            first,
            last,
            f"customer{i}@example.com",
            fake.phone_number()[:30],
            city,
            state,
            fake.postcode()
        ))

        if len(rows) == BATCH_SIZE:
            insert_batches(cursor, sql, rows)
            rows.clear()

    if rows:
        insert_batches(cursor, sql, rows)


def generate_restaurants(cursor, count):

    rows = []

    sql = """
        INSERT INTO doordash.restaurants
        (restaurant_id, restaurant_name, cuisine,
         city, state, rating, is_active)
        VALUES (%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (restaurant_id) DO NOTHING
    """

    for i in range(1, count + 1):

        city, state = random.choice(CITIES)

        rows.append((
            i,
            fake.company() + " Restaurant",
            random.choice(CUISINES),
            city,
            state,
            Decimal(str(round(random.uniform(2.5, 5.0), 2))),
            random.random() > 0.05
        ))

        if len(rows) == BATCH_SIZE:
            insert_batches(cursor, sql, rows)
            rows.clear()

    if rows:
        insert_batches(cursor, sql, rows)


def generate_drivers(cursor, count):

    rows = []

    sql = """
        INSERT INTO doordash.drivers
        (driver_id, driver_name, city,
         vehicle_type, is_available)
        VALUES (%s,%s,%s,%s,%s)
        ON CONFLICT (driver_id) DO NOTHING
    """

    for i in range(1, count + 1):

        city, _ = random.choice(CITIES)

        rows.append((
            i,
            fake.name(),
            city,
            random.choice(VEHICLES),
            random.random() > 0.2
        ))

        if len(rows) == BATCH_SIZE:
            insert_batches(cursor, sql, rows)
            rows.clear()

    if rows:
        insert_batches(cursor, sql, rows)


def generate_orders(cursor, count,
                    customers, restaurants, drivers):

    rows = []

    sql = """
        INSERT INTO doordash.orders
        (order_id, customer_id, restaurant_id,
         driver_id, order_amount, delivery_fee,
         discount, order_status, created_at, updated_at)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (order_id) DO NOTHING
    """

    now = datetime.now(timezone.utc)

    for i in range(1, count + 1):

        created = now - timedelta(
            minutes=random.randint(0, 60 * 24 * 365)
        )

        amount = Decimal(str(round(
            random.uniform(100, 2500), 2
        )))

        delivery_fee = Decimal(str(round(
            random.uniform(10, 100), 2
        )))

        discount = Decimal(str(round(
            random.uniform(0, 150), 2
        )))

        rows.append((
            i,
            random.randint(1, customers),
            random.randint(1, restaurants),
            random.randint(1, drivers),
            amount,
            delivery_fee,
            discount,
            random.choice(ORDER_STATUSES),
            created,
            created
        ))

        if len(rows) == BATCH_SIZE:
            insert_batches(cursor, sql, rows)
            rows.clear()

    if rows:
        insert_batches(cursor, sql, rows)


def generate_payments(cursor, count, orders):

    rows = []

    sql = """
        INSERT INTO doordash.payments
        (payment_id, order_id, payment_method,
         payment_amount, payment_status, transaction_time)
        VALUES (%s,%s,%s,%s,%s,%s)
        ON CONFLICT (payment_id) DO NOTHING
    """

    now = datetime.now(timezone.utc)

    for i in range(1, count + 1):

        amount = Decimal(str(round(
            random.uniform(100, 2500), 2
        )))

        transaction_time = now - timedelta(
            minutes=random.randint(0, 60 * 24 * 365)
        )

        rows.append((
            i,
            random.randint(1, orders),
            random.choice(PAYMENT_METHODS),
            amount,
            random.choices(
                PAYMENT_STATUSES,
                weights=[90, 7, 3]
            )[0],
            transaction_time
        ))

        if len(rows) == BATCH_SIZE:
            insert_batches(cursor, sql, rows)
            rows.clear()

    if rows:
        insert_batches(cursor, sql, rows)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--customers", type=int, default=100000)
    parser.add_argument("--restaurants", type=int, default=10000)
    parser.add_argument("--drivers", type=int, default=5000)
    parser.add_argument("--orders", type=int, default=100000)
    parser.add_argument("--payments", type=int, default=100000)

    args = parser.parse_args()

    with get_connection() as conn:
        with conn.cursor() as cursor:

            print("Generating customers...")
            generate_customers(cursor, args.customers)

            print("Generating restaurants...")
            generate_restaurants(cursor, args.restaurants)

            print("Generating drivers...")
            generate_drivers(cursor, args.drivers)

            print("Generating orders...")
            generate_orders(
                cursor,
                args.orders,
                args.customers,
                args.restaurants,
                args.drivers
            )

            print("Generating payments...")
            generate_payments(
                cursor,
                args.payments,
                args.orders
            )

        conn.commit()

    print("DoorDash source data generation completed!")


if __name__ == "__main__":
    main()
