"""Step 9. Make things go wrong on purpose.

python -m scripts.scenarios late-cancel   an old, delivered order is refunded
python -m scripts.scenarios bad-order     an order that was promised before it was bought
python -m scripts.scenarios new-column    the shop's developers add a column
python -m scripts.scenarios bad-message   something that is not JSON arrives in Kafka
"""
import sys

import psycopg

from source.settings import SOURCE_DSN

TODAY = "(SELECT today FROM shop_clock)"


def late_cancel(db):
    row = db.execute(f"""UPDATE orders SET status = 'canceled', changed_at = {TODAY}, updated_at = clock_timestamp()
        WHERE order_id = (SELECT order_id FROM orders JOIN order_items USING (order_id) WHERE status = 'delivered'
                          AND purchased_at < {TODAY} - 10 ORDER BY purchased_at DESC, order_id LIMIT 1)
        RETURNING order_id, purchased_at::date, (SELECT sum(price) FROM order_items i WHERE i.order_id = orders.order_id)""").fetchone()
    print(f"Order {row[0]} of {row[1]} was refunded. The GMV of {row[1]} must go down by {row[2]} BRL.")


def bad_order(db):
    row = db.execute(f"""INSERT INTO orders (order_id, customer_id, status, purchased_at, promised_on, changed_at)
        SELECT 'bad-' || md5(clock_timestamp()::text), customer_id, 'created', {TODAY}, {TODAY} - 5, {TODAY} FROM customers LIMIT 1
        RETURNING order_id""").fetchone()
    print(f"Order {row[0]} was promised 5 days before it was bought. It must end up in marts.quarantine_orders.")


def new_column(db):
    db.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS coupon text")
    n = db.execute("""UPDATE orders SET coupon = 'TET2027', updated_at = clock_timestamp()
        WHERE order_id IN (SELECT order_id FROM orders WHERE status = 'approved' ORDER BY order_id LIMIT 20)""").rowcount
    print(f"New column coupon, filled for {n} orders. dbt must give a warning, not an error.")


def bad_message(_):
    from confluent_kafka import Producer
    p = Producer({"bootstrap.servers": "localhost:9092"})
    p.produce("shop.public.orders", b"this is not json")
    p.flush(10)
    print("Sent. It must end up in raw.dead_letters, and the loader must keep running.")


SCENARIOS = {"late-cancel": late_cancel, "bad-order": bad_order, "new-column": new_column, "bad-message": bad_message}

if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in SCENARIOS:
        sys.exit(__doc__)
    with psycopg.connect(SOURCE_DSN) as conn:
        SCENARIOS[sys.argv[1]](conn)
