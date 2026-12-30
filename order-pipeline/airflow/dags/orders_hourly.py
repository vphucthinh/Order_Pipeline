"""Step 6. Every hour: is the stream up to date? -> build and test the models -> copy the results to the cloud."""
import datetime as dt
import json
import os
import urllib.request

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG


def alert(context):
    """A Telegram message when a task has failed for good. Does nothing without a token."""
    token, chat = os.getenv("TELEGRAM_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    task = context["task_instance"]
    text = f"Order pipeline: {task.task_id} failed ({context['run_id']})"
    print(text)
    if token and chat:
        body = json.dumps({"chat_id": chat, "text": text}).encode()
        urllib.request.urlopen(urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage", body,
                                                      {"Content-Type": "application/json"}), timeout=15)


def step(name, command):
    return BashOperator(task_id=name, bash_command=command, cwd=os.getenv("PIPELINE_HOME", "/opt/pipeline"), append_env=True)


PYTHON = os.getenv("PIPELINE_BIN", "/opt/dbt/bin")

with DAG(
    dag_id="orders_hourly",
    description="Order changes -> tested tables -> dashboard",
    schedule="@hourly",
    start_date=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
    catchup=False,                 # do not run all the hours that were missed
    max_active_runs=1,             # two dbt runs at once would get in each other's way
    default_args={"retries": 2, "retry_delay": dt.timedelta(minutes=1), "execution_timeout": dt.timedelta(minutes=20),
                  "on_failure_callback": alert},
    tags=["shop"],
) as dag:
    wait = step("wait_for_stream", f"{PYTHON}/python -m scripts.wait_for_stream")
    build = step("dbt_build", f"{PYTHON}/dbt build --project-dir dbt --profiles-dir dbt")
    publish = step("publish", f"{PYTHON}/python -m scripts.publish")
    wait >> build >> publish
