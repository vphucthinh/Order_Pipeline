"""Step 3. Create or update the Debezium connector, then show its state.

python -m scripts.connector            create or update
python -m scripts.connector --status   only show the state
"""
import json
import os
import sys
import time

import requests

from source.settings import ROOT

URL = "http://localhost:8083/connectors/orders"


def status():
    r = requests.get(URL + "/status", timeout=10)
    if r.status_code == 404:
        return "no connector yet"
    d = r.json()
    tasks = d.get("tasks", [])
    text = f"connector {d['connector']['state']}, tasks {[t['state'] for t in tasks] or 'starting'}"
    return text + "".join("\n" + t["trace"][:1500] for t in tasks if t.get("trace"))


if __name__ == "__main__":
    if "--status" not in sys.argv:
        config = json.loads((ROOT / "connect" / "orders-connector.json").read_text(encoding="utf-8"))
        config["database.password"] = os.environ["DEBEZIUM_PASSWORD"]
        r = requests.put(URL + "/config", json=config, timeout=30)      # PUT works both the first time and later
        if not r.ok:
            sys.exit(f"Kafka Connect refused the settings: {r.status_code}\n{r.text}")
        time.sleep(5)
    print(status())
