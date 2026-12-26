"""Airflow 3 local executor. Install project dependencies in the task environment."""

from datetime import UTC, datetime

from airflow.sdk import dag, task


@dag(
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
)
def parcel_daily():
    @task(retries=2)
    def run(cmd):
        import os
        import subprocess

        subprocess.run(cmd, cwd=os.environ["PARCEL_HOME"], check=True)

    load = run.override(task_id="load")(["python", "pipeline.py", "load"])
    marts = run.override(task_id="build_marts")(["dbt", "build", "--profiles-dir", "."])
    audit = run.override(task_id="spark_audit")(
        [
            "spark-submit",
            "--master",
            "local[2]",
            "spark_check.py",
            "events.jsonl",
            "audit.parquet",
        ]
    )
    load >> [marts, audit]


parcel_daily()
