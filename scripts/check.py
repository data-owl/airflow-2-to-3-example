"""Run the DAG on both versions and check that the reports are identical."""
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# Yesterday: the Airflow 2 DAG uses days_ago(2), so older dates run no task at all.
DAY = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
# Everything runs inside a throwaway container: no volume, no port.
SCRIPT = (
    "set -e; mkdir -p /tmp/af; airflow db migrate >/tmp/af/db.log 2>&1 || { cat /tmp/af/db.log; exit 1; }; "
    "airflow dags list-import-errors >&2; "
    f"airflow dags test orders_daily {DAY} >/tmp/af/run.log 2>&1 || {{ cat /tmp/af/run.log >&2; exit 1; }}; "
    f"cat /opt/airflow/out/report_{DAY}.csv || {{ cat /tmp/af/run.log >&2; exit 1; }}"
)


def image(version):
    for line in (ROOT / version / "compose.yaml").read_text().splitlines():
        if line.strip().startswith("image:"):
            return line.split("image:")[1].strip()
    raise ValueError(f"no image in {version}/compose.yaml")


def run(version):
    result = subprocess.run(
        ["docker", "run", "--rm", "--memory", "2g",
         "-e", "AIRFLOW__CORE__LOAD_EXAMPLES=false",
         "-v", f"{ROOT / version / 'dags'}:/opt/airflow/dags:ro",
         "--entrypoint", "bash", image(version), "-c", SCRIPT],
        capture_output=True, text=True, timeout=600,
    )
    if result.returncode:
        sys.exit(f"{version} failed:\n{result.stdout}\n{result.stderr}")
    return result.stdout.strip()


if __name__ == "__main__":
    with ThreadPoolExecutor() as pool:
        old, new = pool.map(run, ["airflow2", "airflow3"])
    print(old)
    if old != new or DAY not in old:
        sys.exit(f"Reports differ. Airflow 3 returned:\n{new}")
    print("OK: both versions produced the same report")
