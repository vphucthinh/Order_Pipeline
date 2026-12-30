# Order pipeline: near-real-time CDC for an online shop

Every change in the shop's PostgreSQL database reaches a tested data warehouse within seconds, and a public dashboard every hour. All tools, data and cloud services are free.

**Dashboard:** _add your link_ · **Data:** [Olist](https://github.com/olist/work-at-olist-data), about 54,000 real orders of 2018, replayed day by day

```mermaid
flowchart LR
  A[(PostgreSQL<br/>shop, OLTP)] -->|write-ahead log| B[Debezium<br/>Kafka Connect]
  B --> C[[Kafka]]
  C --> D[Python loader]
  D --> E[(PostgreSQL<br/>warehouse: raw)]
  D -->|unreadable| X[(dead letters)]
  E --> F[dbt<br/>staging, marts, tests]
  F --> G[(Neon<br/>summaries)]
  G --> H[Streamlit]
  I{{Airflow, hourly}} -.-> F
  I -.-> G
```

## What it shows

| Question | Answer in this repo |
|---|---|
| How do you copy data without loading the source? | Change data capture from the log, no `SELECT` polling |
| What if the loader dies between two commits? | Database first, Kafka offset second, primary key on (topic, partition, offset): nothing lost, nothing twice |
| What if an old order changes? | The model rebuilds from the newest version of each order; the GMV of the old day is corrected |
| Where is the history? | `marts.dim_order_history`, a type 2 dimension |
| What about bad data? | Impossible orders go to `quarantine_orders`, unreadable messages to `raw.dead_letters` |
| How do you know it is right? | `scripts/reconcile.py` compares orders, lines and money in the source and the warehouse |

## Run it

Needs Docker Desktop and Python 3.11 to 3.13.

```
cp .env.example .env
python -m venv .venv
.venv/Scripts/activate            # Windows. Linux, macOS: source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --build
python -m source.load_dataset     # 1. the shop on 1 June 2018
python -m scripts.connector       # 3. start Debezium
python -m source.simulate         # 2. seven days of live orders
python -m scripts.dbt build       # 5. tables and tests
python -m scripts.reconcile       #    source = warehouse?
docker compose --profile airflow up -d --build     # 6. http://localhost:8080
```

Break it on purpose: `python -m scripts.scenarios late-cancel` (also `bad-order`, `new-column`, `bad-message`).
Tests: `pytest` needs an empty PostgreSQL, see `.github/workflows/ci.yml`. Start over: `docker compose down -v`.

## Choices and limits

- The warehouse is PostgreSQL because it is free and enough for this size. For billions of rows it would be a column store.
- One Kafka broker without replication: fine on a laptop, not in production.
- The dataset has no time for cancellations. The replay assumes one day after the last known step.
- Only summaries leave the machine.
