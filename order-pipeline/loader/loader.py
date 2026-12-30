"""Step 4. Kafka -> warehouse. Reads messages in batches and stores them exactly as they came.

Order of the two commits is the whole trick: first the database, then Kafka.
A crash in between means the batch is read again, and the primary key ignores what is already stored.
"""
import datetime as dt
import json
import logging
import os
import signal
import time

import psycopg
from confluent_kafka import Consumer, KafkaException

TOPICS = os.getenv("TOPICS", "^shop[.]public[.].*")       # ^ means a pattern: all tables of the shop
BATCH = int(os.getenv("BATCH_SIZE", "1000"))
log = logging.getLogger("loader")

EVENT = """INSERT INTO raw.cdc_events (topic, kafka_partition, kafka_offset, source_table, op, source_lsn, source_ts, payload)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING"""
DEAD = "INSERT INTO raw.dead_letters (topic, kafka_partition, kafka_offset, message, reason) VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING"


def parse(value):
    """A Debezium message -> (table, op, lsn, time, json text). Raises ValueError when it is not one."""
    d = json.loads(value)
    if not isinstance(d, dict) or d.get("op") not in ("r", "c", "u", "d"):
        raise ValueError("not a Debezium change event")
    row = d["before"] if d["op"] == "d" else d["after"]
    if not isinstance(row, dict) or not row:
        raise ValueError("no row inside")
    source = d["source"]
    return source["table"], d["op"], source.get("lsn"), dt.datetime.fromtimestamp(source["ts_ms"] / 1000, dt.timezone.utc), json.dumps(d)


def store(db, messages):
    """Write one batch in one transaction. messages: (topic, partition, offset, value in bytes)"""
    good, bad = [], []
    for topic, partition, offset, value in messages:
        try:
            good.append((topic, partition, offset, *parse(value)))
        except (ValueError, KeyError, TypeError, OverflowError) as e:
            text = (value or b"").decode("utf-8", "replace").replace("\x00", "")
            bad.append((topic, partition, offset, text[:10000], f"{type(e).__name__}: {e}"[:500]))
    with db.transaction(), db.cursor() as cur:
        if good:
            cur.executemany(EVENT, good)
        if bad:
            cur.executemany(DEAD, bad)
    return len(good), len(bad)


def run(bootstrap, dsn, group="warehouse-loader", keep_going=lambda: True):
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": group, "auto.offset.reset": "earliest",
                         "enable.auto.commit": False, "topic.metadata.refresh.interval.ms": 10000})
    consumer.subscribe([TOPICS])
    total = 0
    try:
        with psycopg.connect(dsn, autocommit=True) as db:
            log.info("reading %s", TOPICS)
            while keep_going():
                batch = []
                for m in consumer.consume(BATCH, timeout=1.0):
                    if m.error():
                        if m.error().fatal():
                            raise KafkaException(m.error())
                        log.warning("kafka: %s", m.error())       # for example: the topic does not exist yet
                    elif m.value() is not None:
                        batch.append((m.topic(), m.partition(), m.offset(), m.value()))
                if not batch:
                    continue
                good, bad = store(db, batch)          # 1. the data is safe
                consumer.commit(asynchronous=False)   # 2. only now tell Kafka we are done with it
                total += good
                log.info("stored %d, set aside %d, total %d", good, bad, total)
    finally:
        consumer.close()
    return total


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = []
    signal.signal(signal.SIGTERM, lambda *_: stop.append(1))
    signal.signal(signal.SIGINT, lambda *_: stop.append(1))
    while not stop:
        try:
            run(os.environ["KAFKA_BOOTSTRAP"], os.environ["WAREHOUSE_DSN"], keep_going=lambda: not stop)
        except (psycopg.OperationalError, KafkaException) as e:      # the database or Kafka is down: wait and start again
            log.error("%s. Next try in 5 seconds", str(e).strip())
            time.sleep(5)
