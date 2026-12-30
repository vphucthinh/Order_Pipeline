"""Tests the real code on two small Postgres databases, with a stand-in for Debezium (cdc_trigger.sql).
SOURCE_DSN and WAREHOUSE_DSN must point at EMPTY test databases: everything in them is deleted.
"""
import datetime as dt
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import psycopg
import pytest

if "test" not in os.getenv("SOURCE_DSN", "") or "test" not in os.getenv("WAREHOUSE_DSN", ""):
    pytest.skip("set SOURCE_DSN and WAREHOUSE_DSN to databases with 'test' in the name", allow_module_level=True)

from loader import loader
from scripts import publish, reconcile, scenarios
from source.load_dataset import load
from source.simulate import play

ROOT = Path(__file__).resolve().parent.parent
SOURCE, WAREHOUSE = os.environ["SOURCE_DSN"], os.environ["WAREHOUSE_DSN"]
START = dt.date(2018, 6, 1)


def reset(dsn, *files):
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute("DROP PUBLICATION IF EXISTS dbz_publication")
        for (schema,) in db.execute("SELECT nspname FROM pg_namespace WHERE nspname !~ '^(pg_|information_schema)'").fetchall():
            db.execute(f'DROP SCHEMA "{schema}" CASCADE')
        db.execute("CREATE SCHEMA public")
        for f in files:
            db.execute((ROOT / f).read_text(encoding="utf-8"))


def messages():
    """All changes so far, as Kafka would hand them over."""
    with psycopg.connect(SOURCE) as db:
        return [(topic, 0, n, json.dumps(m).encode()) for n, topic, m in db.execute("SELECT n, topic, message FROM replay.fake_cdc ORDER BY n")]


def dbt(*args):
    r = subprocess.run([str(Path(sys.executable).parent / "dbt"), *args, "--project-dir", "dbt", "--profiles-dir", "dbt"],
                       cwd=ROOT, capture_output=True, text=True)
    return r.returncode, r.stdout


def one(query):
    with psycopg.connect(WAREHOUSE) as db:
        return db.execute(query).fetchone()


@pytest.fixture(scope="module", autouse=True)
def pipeline():
    reset(SOURCE, "source/schema.sql", "tests/cdc_trigger.sql")
    reset(WAREHOUSE, "warehouse/init.sql")
    load(SOURCE, ROOT / "tests" / "sample", dt.date(2018, 1, 1), START)
    play(SOURCE, 10, show=lambda *_: None)


def test_loading_twice_changes_nothing():
    with psycopg.connect(WAREHOUSE, autocommit=True) as db:
        loader.store(db, messages())
        first = db.execute("SELECT count(*) FROM raw.cdc_events").fetchone()
        loader.store(db, messages())                      # the loader died before it told Kafka
        assert db.execute("SELECT count(*) FROM raw.cdc_events").fetchone() == first
    assert reconcile.main(tries=1) == 0


def test_unreadable_message_is_set_aside():
    with psycopg.connect(WAREHOUSE, autocommit=True) as db:
        assert loader.store(db, [("shop.public.orders", 0, 10**9, b"this is not json"), ("shop.public.orders", 0, 10**9 + 1, b'{"op": "u", "after": {}}')]) == (0, 2)
        assert db.execute("SELECT count(*) FROM raw.dead_letters").fetchone() == (2,)


def test_models_build_and_all_checks_pass():
    code, out = dbt("build")
    assert code == 0, out[-3000:]
    assert one("SELECT count(*) > 0 FROM marts.agg_daily_sales WHERE gmv > 0 AND delivered > 0") == (True,)


def refresh():
    with psycopg.connect(WAREHOUSE, autocommit=True) as db:
        loader.store(db, messages())
    code, out = dbt("build")
    assert code == 0, out[-3000:]


def test_playing_a_day_again_changes_nothing():
    """The simulator was stopped in the middle of a day and starts that day again."""
    count = "SELECT count(*) FROM replay.fake_cdc"
    with psycopg.connect(SOURCE, autocommit=True) as db:
        before = db.execute(count).fetchone()
        db.execute("UPDATE shop_clock SET today = today - 1")
        play(SOURCE, 1, show=lambda *_: None)
        assert db.execute(count).fetchone() == before


def test_late_refund_corrects_an_old_day():
    with psycopg.connect(SOURCE) as db:
        db.execute("UPDATE shop_clock SET today = today + 10")       # the sample is short, "old" must be easy to reach
        scenarios.late_cancel(db)
        day, amount = db.execute("""SELECT purchased_at::date, (SELECT sum(price) FROM order_items i WHERE i.order_id = o.order_id)
                                    FROM orders o WHERE status = 'canceled' ORDER BY updated_at DESC LIMIT 1""").fetchone()
    gmv = f"SELECT gmv FROM marts.agg_daily_sales WHERE date_day = '{day}'"
    before = one(gmv)[0]
    refresh()
    assert one(gmv)[0] == before - amount


def test_impossible_order_goes_to_quarantine():
    with psycopg.connect(SOURCE) as db:
        scenarios.bad_order(db)
    refresh()
    assert one("SELECT count(*) FROM marts.quarantine_orders WHERE problem = 'promised before it was bought'") == (1,)
    assert one("SELECT count(*) FROM marts.fct_orders WHERE order_id LIKE 'bad-%'") == (0,)


def test_new_column_does_not_break_anything():
    with psycopg.connect(SOURCE) as db:
        scenarios.new_column(db)
    refresh()


def test_deleted_order_disappears():
    with psycopg.connect(SOURCE) as db:
        db.execute("DELETE FROM orders WHERE order_id LIKE 'bad-%'")
    refresh()
    assert one("SELECT count(*) FROM marts.quarantine_orders WHERE order_id LIKE 'bad-%'") == (0,)
    assert reconcile.main(tries=1) == 0


def test_same_change_sent_again_by_debezium():
    """After a restart Debezium may repeat a change under a new Kafka offset."""
    before = one("SELECT count(*) FROM marts.dim_order_history")
    topic, partition, n, value = [m for m in messages() if m[0].endswith(".orders") and b'"op": "u"' in m[3]][-1]
    with psycopg.connect(WAREHOUSE, autocommit=True) as db:
        loader.store(db, [(topic, partition, n + 10**6, value)])
    assert dbt("build")[0] == 0
    assert one("SELECT count(*) FROM marts.dim_order_history") == before


def test_loader_reads_from_kafka_and_survives_a_crash(monkeypatch):
    from confluent_kafka import Producer
    broker = Producer({"test.mock.num.brokers": 1})       # a small fake Kafka inside this process
    address = ",".join(f"{b.host}:{b.port}" for b in broker.list_topics(timeout=10).brokers.values())
    everything = messages()[:600]
    for _, _, _, value in everything:
        broker.produce("crash-test", value)
    broker.flush(10)
    monkeypatch.setattr(loader, "TOPICS", "^crash-.*")
    monkeypatch.setattr(loader, "BATCH", 250)

    real, calls = loader.store, []

    def store_then_die(db, batch):
        result = real(db, batch)
        calls.append(len(batch))
        if len(calls) == 1:
            raise RuntimeError("power cut: data written, Kafka not told")
        return result

    monkeypatch.setattr(loader, "store", store_then_die)
    with pytest.raises(RuntimeError):
        loader.run(address, WAREHOUSE)
    end = time.time() + 90
    loader.run(address, WAREHOUSE, keep_going=lambda: time.time() < end and sum(calls[1:]) < len(everything))
    assert sum(calls) > len(everything)                    # some messages really were read twice
    assert one("SELECT count(*) FROM raw.cdc_events WHERE topic = 'crash-test'") == (len(everything),)


def test_publish_can_run_twice():
    for _ in range(2):
        publish.publish(WAREHOUSE, SOURCE)                 # the source plays the cloud here: any empty schema will do
    with psycopg.connect(SOURCE) as db:
        assert db.execute("SELECT sum(gmv) FROM shop.daily_sales").fetchone() == one("SELECT sum(gmv) FROM marts.agg_daily_sales")
