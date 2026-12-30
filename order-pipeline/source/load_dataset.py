"""Step 1. Download the public Olist dataset and fill the shop's database as it was on one day.

python -m source.load_dataset
"""
import argparse
import csv
import datetime as dt
import urllib.request

import psycopg

from .settings import ROOT, SOURCE_DSN

# Olist's own repository, MIT license, no account needed
URL = "https://raw.githubusercontent.com/olist/work-at-olist-data/master/datasets/"
FILES = ["olist_orders_dataset.csv", "olist_order_items_dataset.csv", "olist_order_payments_dataset.csv", "olist_customers_dataset.csv",
         "olist_sellers_dataset.csv", "olist_products_dataset.csv", "product_category_name_translation.csv"]
SECOND, DAY = dt.timedelta(seconds=1), dt.timedelta(days=1)


def rows(folder, name):
    with open(folder / name, encoding="utf-8-sig", newline="") as f:
        yield from csv.DictReader(f)


def time(text):
    return dt.datetime.fromisoformat(text) if text else None


def life_of(r):
    """One order of the file -> the list of its status changes: [(time, status), ...]. Times always go forward."""
    events = [(time(r["order_purchase_timestamp"]), "created")]

    def then(at, status):
        events.append((max(at, events[-1][0] + SECOND), status))

    final = r["order_status"]
    if r["order_approved_at"] or final in ("approved", "invoiced", "processing"):
        then(time(r["order_approved_at"]) or events[0][0], "approved")
    if r["order_delivered_carrier_date"]:
        then(time(r["order_delivered_carrier_date"]), "shipped")
    if r["order_delivered_customer_date"]:
        then(time(r["order_delivered_customer_date"]), "delivered")
    if final in ("canceled", "unavailable"):
        then(events[-1][0] + DAY, final)          # the file has no time for this. We assume one day after the last step
    return events


def copy(db, table, data):
    with db.cursor().copy(f"COPY {table} FROM STDIN") as c:
        for row in data:
            c.write_row(row)


def load(dsn, folder, first, start):
    """first: ignore older orders. start: the first day the simulator will play."""
    english = {r["product_category_name"]: r["product_category_name_english"] for r in rows(folder, FILES[6])}
    orders = {r["order_id"]: r for r in rows(folder, FILES[0]) if r["order_purchase_timestamp"] >= str(first)}
    customers = {r["customer_id"] for r in orders.values()}
    with psycopg.connect(dsn) as db:
        db.execute("""TRUNCATE order_payments, order_items, orders, customers, products, sellers, shop_clock,
                      replay.orders, replay.customers, replay.items, replay.payments, replay.events""")
        copy(db, "sellers", ((r["seller_id"], r["seller_city"], r["seller_state"]) for r in rows(folder, FILES[4])))
        copy(db, "products", ((r["product_id"], english.get(r["product_category_name"], r["product_category_name"]) or None,
                               r["product_weight_g"] or None) for r in rows(folder, FILES[5])))
        copy(db, "replay.customers", ((r["customer_id"], r["customer_unique_id"], r["customer_city"], r["customer_state"])
                                      for r in rows(folder, FILES[3]) if r["customer_id"] in customers))
        copy(db, "replay.orders", ((r["order_id"], r["customer_id"], r["order_status"], time(r["order_purchase_timestamp"]),
                                    time(r["order_approved_at"]), time(r["order_delivered_carrier_date"]),
                                    time(r["order_delivered_customer_date"]), time(r["order_estimated_delivery_date"]).date(),
                                    time(r["order_purchase_timestamp"]), dt.datetime.now(dt.timezone.utc)) for r in orders.values()))
        copy(db, "replay.items", ((r["order_id"], r["order_item_id"], r["product_id"], r["seller_id"], r["price"], r["freight_value"])
                                  for r in rows(folder, FILES[1]) if r["order_id"] in orders))
        copy(db, "replay.payments", ((r["order_id"], r["payment_sequential"], r["payment_type"], r["payment_installments"], r["payment_value"])
                                     for r in rows(folder, FILES[2]) if r["order_id"] in orders))
        copy(db, "replay.events", ((i, at, status) for i, r in orders.items() for at, status in life_of(r)))
        # What the shop's system showed on the morning of the start day
        day = {"d": start}
        db.execute("INSERT INTO customers SELECT c.* FROM replay.customers c JOIN replay.orders o USING (customer_id) WHERE o.purchased_at < %(d)s", day)
        db.execute("""
            INSERT INTO orders
            SELECT o.order_id, o.customer_id, last.status, o.purchased_at,
                   CASE WHEN 'approved'  = ANY (last.seen) THEN o.approved_at END,
                   CASE WHEN 'shipped'   = ANY (last.seen) THEN o.shipped_at END,
                   CASE WHEN 'delivered' = ANY (last.seen) THEN o.delivered_at END,
                   o.promised_on, last.at
            FROM replay.orders o
            JOIN (SELECT order_id, max(at) AS at, array_agg(status) AS seen, (array_agg(status ORDER BY at DESC))[1] AS status
                  FROM replay.events WHERE at < %(d)s GROUP BY order_id) last USING (order_id)""", day)
        db.execute("INSERT INTO order_items SELECT i.* FROM replay.items i JOIN orders USING (order_id)")
        db.execute("INSERT INTO order_payments SELECT p.* FROM replay.payments p JOIN orders USING (order_id)")
        db.execute("INSERT INTO shop_clock (today) VALUES (%(d)s)", day)
        return db.execute("SELECT (SELECT count(*) FROM replay.orders), (SELECT count(*) FROM orders)").fetchone()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--first", type=dt.date.fromisoformat, default=dt.date(2018, 1, 1), help="ignore orders before this day")
    p.add_argument("--start", type=dt.date.fromisoformat, default=dt.date(2018, 6, 1), help="first day the simulator will play")
    args = p.parse_args()
    data = ROOT / "data"
    data.mkdir(exist_ok=True)
    for name in FILES:
        if not (data / name).exists():
            print("Downloading", name)
            urllib.request.urlretrieve(URL + name, data / "part")
            (data / "part").replace(data / name)            # a half-finished download never gets the real name
    total, now = load(SOURCE_DSN, data, args.first, args.start)
    print(f"Dataset: {total} orders since {args.first}. In the shop's system on the morning of {args.start}: {now}")
