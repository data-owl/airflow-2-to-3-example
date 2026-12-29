# Airflow 2 to 3: a small, runnable migration

The same daily pipeline on Airflow 2.11.2 and Airflow 3.4.0, side by side, with a check that both produce the same report. All data is fictitious.

## Run it
You need Docker and Python 3.9+.

```
python scripts/check.py
```

To open the web interfaces:

```
docker compose -f airflow2/compose.yaml up -d
docker compose -f airflow3/compose.yaml up -d
```

| Version | URL | Admin password |
|---|---|---|
| Airflow 2 | http://localhost:8082 | `docker compose -f airflow2/compose.yaml exec airflow cat standalone_admin_password.txt` |
| Airflow 3 | http://localhost:8083 | `docker compose -f airflow3/compose.yaml exec airflow cat simple_auth_manager_passwords.json.generated` |

The user is `admin`. Stop with `docker compose -f airflow2/compose.yaml down` (same for `airflow3`). This setup is for local demos, not production.

## What changed
| Airflow 2 | Airflow 3 |
|---|---|
| `from airflow import DAG` | `from airflow.sdk import DAG` |
| `airflow.datasets.Dataset` | `airflow.sdk.Asset` |
| `airflow.operators.python` / `.empty` | `airflow.providers.standard.operators.*` |
| `schedule_interval="@daily"` | `schedule=CronDataIntervalTimetable("@daily", timezone="UTC")` |
| `days_ago(2)` | a fixed `start_date` |
| `execution_date` | `logical_date` |

## The change that does not raise an error
Replacing `schedule_interval="@daily"` with `schedule="@daily"` parses fine, but moves the date of every scheduled run. We ran both timetables on 3.4.0 on 2026-12-29:

| Timetable | Logical date of the run started at 2026-12-29 00:00 |
|---|---|
| `CronDataIntervalTimetable` (Airflow 2 behaviour) | 2026-12-28 |
| `CronTriggerTimetable` (Airflow 3 default) | 2026-12-29 |

A DAG that uses the logical date to pick "yesterday's" data would silently process the wrong day. This example sets the timetable explicitly. The global alternative is `[scheduler] create_cron_data_intervals = True`.

## Not covered
Metadata database upgrade, custom plugins, authentication, remote executors, and DAGs that read the metadata database directly.
