"""The same daily orders pipeline, migrated to Airflow 3.

All data is fictitious and generated inside the DAG.
"""
import csv
import random
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Asset
from airflow.timetables.interval import CronDataIntervalTimetable

OUT = Path("/opt/airflow/out")
REPORT = Asset("file:///opt/airflow/out/report")


def extract(**context):
    day = context["logical_date"].strftime("%Y-%m-%d")
    rng = random.Random(day)
    return [
        {"order_id": i, "store": rng.choice(["north", "south"]), "cents": rng.randint(500, 20000)}
        for i in range(1, 51)
    ]


def report(ti, **context):
    day = context["logical_date"].strftime("%Y-%m-%d")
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
    # "@daily" alone would change which day each scheduled run processes.
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
) as dag:
    start = EmptyOperator(task_id="start")
    extract_task = PythonOperator(task_id="extract", python_callable=extract)
    report_task = PythonOperator(task_id="report", python_callable=report, outlets=[REPORT])
    start >> extract_task >> report_task
