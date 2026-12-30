"""Compare the source with the warehouse: same orders per status, same order lines, same money.

python -m scripts.reconcile            ends with an error when they differ
"""
import sys
import time

import psycopg

from source.settings import SOURCE_DSN, WAREHOUSE_DSN

SOURCE = """SELECT status, count(*), 0 FROM orders GROUP BY 1
            UNION ALL SELECT '(order lines)', count(*), coalesce(sum(price + freight), 0) FROM order_items
            UNION ALL SELECT '(payments)', count(*), coalesce(sum(value), 0) FROM order_payments"""
# Read from the raw messages, so this check does not depend on dbt
LATEST = """SELECT DISTINCT ON ({key}) op, payload -> 'after' AS r FROM raw.cdc_events
            WHERE source_table = '{table}' ORDER BY {key}, source_lsn DESC, event_id DESC"""
KEY = "coalesce(nullif(payload -> 'after', 'null'), payload -> 'before') ->> '{}'"


def latest(table, *key):
    return LATEST.format(table=table, key=", ".join(KEY.format(k) for k in key))


WAREHOUSE = f"""SELECT r ->> 'status', count(*), 0 FROM ({latest('orders', 'order_id')}) o WHERE op <> 'd' GROUP BY 1
    UNION ALL SELECT '(order lines)', count(*), coalesce(sum((r ->> 'price')::numeric + (r ->> 'freight')::numeric), 0)
              FROM ({latest('order_items', 'order_id', 'item_no')}) i WHERE op <> 'd'
    UNION ALL SELECT '(payments)', count(*), coalesce(sum((r ->> 'value')::numeric), 0)
              FROM ({latest('order_payments', 'order_id', 'payment_no')}) p WHERE op <> 'd'"""


def compare():
    with psycopg.connect(SOURCE_DSN) as a, psycopg.connect(WAREHOUSE_DSN) as b:
        left = {r[0]: r[1:] for r in a.execute(SOURCE)}
        right = {r[0]: r[1:] for r in b.execute(WAREHOUSE)}
    return [(s, left.get(s, (0, 0)), right.get(s, (0, 0))) for s in sorted(left.keys() | right.keys())]


def main(tries=6, wait=10):
    for attempt in range(tries):            # changes on their way need a few seconds
        rows = compare()
        if all(l == r for _, l, r in rows):
            break
        if attempt < tries - 1:
            time.sleep(wait)
    print(f"{'':<15}{'source':>9}{'warehouse':>11}{'BRL source':>16}{'BRL warehouse':>16}")
    for s, l, r in rows:
        money = f"{l[1]:>16}{r[1]:>16}" if s.startswith("(") else ""
        print(f"{s:<15}{l[0]:>9}{r[0]:>11}{money}{'' if l == r else '   <-- different'}")
    same = all(l == r for _, l, r in rows)
    print("OK, both sides are the same" if same else "NOT the same")
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main())
