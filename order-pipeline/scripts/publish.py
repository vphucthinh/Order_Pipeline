"""Step 7. Copy the small result tables to the free cloud database, where the dashboard reads them.

python -m scripts.publish
"""
import sys

import psycopg
from psycopg import sql

from source.settings import CLOUD_DSN, WAREHOUSE_DSN

# name in the cloud -> what to send. Only summaries leave this machine
TABLES = {
    "daily_sales": "SELECT * FROM marts.agg_daily_sales",
    "daily_category": "SELECT * FROM marts.agg_daily_category",
    "order_status": "SELECT status, count(*) AS orders FROM marts.fct_orders GROUP BY 1",
    "quarantine": "SELECT problem, count(*) AS orders FROM marts.quarantine_orders GROUP BY 1",
    "pipeline_health": "SELECT * FROM ops.pipeline_health",
    "published": "SELECT now() AS published_at, (SELECT max(loaded_at) FROM raw.cdc_events) AS newest_event",
}


def publish(warehouse, cloud):
    """All tables in one transaction: a visitor sees either the old numbers or the new ones, never a mix."""
    with psycopg.connect(warehouse) as a, psycopg.connect(cloud) as b:
        a.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        b.execute("CREATE SCHEMA IF NOT EXISTS shop")
        for name, query in TABLES.items():
            columns = a.execute(f"SELECT * FROM ({query}) q LIMIT 0").description
            types = [(c.name, a.execute("SELECT format_type(%s, NULL)", (c.type_code,)).fetchone()[0]) for c in columns]
            table = sql.Identifier("shop", name)
            b.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(table))
            b.execute(sql.SQL("CREATE TABLE {} ({})").format(table, sql.SQL(", ").join(
                sql.SQL("{} " + kind).format(sql.Identifier(column)) for column, kind in types)))
            with a.cursor().copy(f"COPY ({query}) TO STDOUT") as out, b.cursor().copy(sql.SQL("COPY {} FROM STDIN").format(table)) as into:
                for part in out:
                    into.write(part)
            print(f"{name}: {b.execute(sql.SQL('SELECT count(*) FROM {}').format(table)).fetchone()[0]} rows")


if __name__ == "__main__":
    if not CLOUD_DSN:
        print("CLOUD_DSN is empty in .env, nothing to publish.")
        sys.exit(0)
    publish(WAREHOUSE_DSN, CLOUD_DSN)
