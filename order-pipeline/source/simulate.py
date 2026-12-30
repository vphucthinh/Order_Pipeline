"""Step 2. Play the shop's real history back, one day after another, as live inserts and updates.

python -m source.simulate --days 7 --seconds-per-day 30
"""
import argparse
import time

import psycopg

from .settings import SOURCE_DSN

# a new order touches four tables. They belong together, so they go into one transaction
NEW = ["INSERT INTO customers SELECT c.* FROM replay.customers c JOIN replay.orders o USING (customer_id) WHERE order_id = %(id)s ON CONFLICT DO NOTHING",
       """INSERT INTO orders SELECT order_id, customer_id, 'created', purchased_at, NULL, NULL, NULL, promised_on, purchased_at
          FROM replay.orders WHERE order_id = %(id)s ON CONFLICT DO NOTHING""",
       "INSERT INTO order_items SELECT * FROM replay.items WHERE order_id = %(id)s ON CONFLICT DO NOTHING",
       "INSERT INTO order_payments SELECT * FROM replay.payments WHERE order_id = %(id)s ON CONFLICT DO NOTHING"]
# "changed_at < at" makes it safe to play a day again after a crash
STEP = """UPDATE orders o SET status = %(status)s, changed_at = %(at)s, updated_at = clock_timestamp(){column}
    FROM replay.orders r WHERE o.order_id = %(id)s AND r.order_id = o.order_id AND o.changed_at < %(at)s"""
COLUMN = {"approved": ", approved_at = r.approved_at", "shipped": ", shipped_at = r.shipped_at", "delivered": ", delivered_at = r.delivered_at"}


def apply(db, order, at, status):
    with db.transaction():
        if status == "created":
            for query in NEW:
                db.execute(query, {"id": order})
        else:
            db.execute(STEP.format(column=COLUMN.get(status, "")), {"id": order, "at": at, "status": status})


def play_day(db, day, seconds=0):
    todo = db.execute("SELECT order_id, at, status FROM replay.events WHERE at >= %s AND at < %s::date + 1 ORDER BY at, order_id", (day, day)).fetchall()
    begin = time.time()
    for i, (order, at, status) in enumerate(todo, 1):
        apply(db, order, at, status)
        ahead = begin + seconds * i / len(todo) - time.time()
        if ahead > 0:
            time.sleep(ahead)
    db.execute("UPDATE shop_clock SET today = %s::date + 1", (day,))
    return len(todo)


def play(dsn, days, seconds=0, show=print):
    with psycopg.connect(dsn, autocommit=True) as db:
        end = db.execute("SELECT max(at) FROM replay.events").fetchone()[0]
        for _ in range(days):
            day = db.execute("SELECT today FROM shop_clock").fetchone()[0]
            if day > end.date():
                show("The dataset has been played to the end.")
                return
            show(f"{day}: {play_day(db, day, seconds)} changes")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--days", type=int, default=7)
    p.add_argument("--seconds-per-day", type=float, default=30)
    args = p.parse_args()
    try:
        play(SOURCE_DSN, args.days, args.seconds_per_day)
    except KeyboardInterrupt:
        print("Stopped. Run again to continue from the same day.")
