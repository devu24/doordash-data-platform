
import os
import csv
import psycopg

from dotenv import load_dotenv

load_dotenv()

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": os.getenv("DB_PORT", "5432"),
    "dbname": os.getenv("DB_NAME", "doordash"),
    "user": os.getenv("DB_USER", "doordash_user"),
    "password": os.getenv("DB_PASSWORD", "local_dev_password")
}

EXPORT_DIR = "data_generator/exports"

TABLES = [
    "customers",
    "restaurants",
    "drivers",
    "orders",
    "payments"
]


def export_table(conn, table_name):

    print(f"\nExporting: {table_name}")

    query = f"""
        SELECT *
        FROM doordash.{table_name}
        ORDER BY 1
    """

    output_file = os.path.join(
        EXPORT_DIR,
        f"{table_name}.csv"
    )

    row_count = 0

    with conn.cursor() as cursor:

        cursor.execute(query)

        columns = [
            column.name
            for column in cursor.description
        ]

        with open(
            output_file,
            "w",
            newline="",
            encoding="utf-8"
        ) as file:

            writer = csv.writer(file)

            writer.writerow(columns)

            while True:

                rows = cursor.fetchmany(5000)

                if not rows:
                    break

                writer.writerows(rows)

                row_count += len(rows)

    print(f"File created: {output_file}")
    print(f"Rows exported: {row_count}")

    return row_count


def main():

    os.makedirs(
        EXPORT_DIR,
        exist_ok=True
    )

    print("Connecting to PostgreSQL...")

    with psycopg.connect(**DB_CONFIG) as conn:

        for table in TABLES:

            export_table(
                conn,
                table
            )

    print("\nAll source tables exported successfully.")


if __name__ == "__main__":
    main()
