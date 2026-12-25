import gzip
import os
import shutil
import sys
from pathlib import Path

import requests
from dotenv import load_dotenv

SCRIPT_DIR = Path(__file__).resolve().parent
EXPORT_DIR = SCRIPT_DIR / "exports"
VOLUME_DIR = "/Volumes/workspace/default/doordash_landing/landing"
TABLES = ["drivers", "restaurants", "payments", "orders", "customers"]


def main() -> int:
    load_dotenv(SCRIPT_DIR.parent / ".env")
    host = os.environ["DATABRICKS_HOST"].rstrip("/")
    headers = {"Authorization": f"Bearer {os.environ['DATABRICKS_TOKEN']}"}
    api = f"{host}/api/2.0/fs/files{VOLUME_DIR}"

    failed = []
    for table in TABLES:
        try:
            source = EXPORT_DIR / f"{table}.csv"
            packed = EXPORT_DIR / f"{table}.csv.gz"
            with source.open("rb") as src, gzip.open(packed, "wb") as out:
                shutil.copyfileobj(src, out)

            size = packed.stat().st_size / 1024 / 1024
            print(f"{table}: uploading {size:.1f} MB ...", flush=True)
            with packed.open("rb") as data:
                response = requests.put(
                    f"{api}/{table}/{table}.csv.gz",
                    params={"overwrite": "true"},
                    headers=headers,
                    data=data,
                    timeout=(30, 600),
                )
            response.raise_for_status()
            print(f"{table}: done")

            # remove an earlier uncompressed copy, if any
            old = requests.delete(
                f"{api}/{table}/{table}.csv", headers=headers, timeout=60
            )
            if old.status_code != 404:
                old.raise_for_status()
            packed.unlink()
        except Exception as error:
            print(f"{table}: FAILED - {error}")
            failed.append(table)

    print(f"\nUploaded {len(TABLES) - len(failed)} of {len(TABLES)} files.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())