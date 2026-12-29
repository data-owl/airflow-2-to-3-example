"""Daily orders pipeline, written the way many Airflow 2 DAGs still look.

All data is fictitious and generated inside the DAG.
"""
import csv
import random
from pathlib import Path

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

OUT = Path("/opt/airflow/out")
REPORT = Dataset("file:///opt/airflow/out/report")


def extract(**context):
    day = context["execution_date"].strftime("%Y-%m-%d")
    rng = random.Random(day)
    return [
        {"order_id": i, "store": rng.choice(["north", "south"]), "cents": rng.randint(500, 20000)}
        for i in range(1, 51)
    ]


def report(ti, **context):
    day = context["execution_date"].strftime("%Y-%m-%d")
    totals = {}
    for row in ti.xcom_pull(task_ids="extract"):
        totals[row["store"]] = totals.get(row["store"], 0) + row["cents"]
    OUT.mkdir(parents=True, exist_ok=True)
    with open(OUT / f"report_{day}.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["day", "store", "total_cents"])
        for store in sorted(totals):
            writer.writerow([day, store, totals[store]])


with DAG(
    dag_id="orders_daily",
    schedule_interval="@daily",
    start_date=days_ago(2),
    catchup=False,
) as dag:
    start = EmptyOperator(task_id="start")
    extract_task = PythonOperator(task_id="extract", python_callable=extract)
    report_task = PythonOperator(task_id="report", python_callable=report, outlets=[REPORT])
    start >> extract_task >> report_task
