"""Wait until the newest change in the source has reached the warehouse. Airflow runs this before dbt.

python -m scripts.wait_for_stream
"""
import sys
import time

import psycopg

from source.settings import SOURCE_DSN, WAREHOUSE_DSN

LIMIT = 180      # seconds


def main(limit=LIMIT):
    with psycopg.connect(SOURCE_DSN) as db:
        mark = db.execute("SELECT date_trunc('milliseconds', max(updated_at)) FROM orders").fetchone()[0]
    if mark is None:
        print("The source has no orders yet. Run step 1 first.")
        return 1
    begin = time.time()
    with psycopg.connect(WAREHOUSE_DSN, autocommit=True) as db:
        while True:
            seen = db.execute("SELECT max(source_ts) FROM raw.cdc_events WHERE source_table = 'orders'").fetchone()[0]
            if seen and seen >= mark:
                print(f"Up to date after {time.time() - begin:.0f} s. Newest change in the source: {mark}")
                return 0
            if time.time() - begin > limit:
                print(f"The warehouse is behind. Source: {mark}, warehouse: {seen}. Look at the connector and the loader.")
                return 1
            time.sleep(5)


if __name__ == "__main__":
    sys.exit(main())
