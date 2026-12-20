from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator

JOBS = "/opt/airflow/jobs/bin"
WORKDIR = "/opt/airflow/payment"

with DAG(
    dag_id="payment_reliability",
    schedule="*/5 * * * *",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
):
    BashOperator(
        task_id="archive_receipts",
        bash_command=f"{JOBS}/python -m payment.archive",
        cwd=WORKDIR,
    )
    BashOperator(
        task_id="audit_ledger",
        bash_command=f"{JOBS}/python -m payment.quality",
        cwd=WORKDIR,
    )
