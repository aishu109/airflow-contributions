"""Synthetic long-running independent tasks for the isolated HA lab."""
from datetime import datetime, timezone
from airflow.sdk import dag, task


@dag(dag_id="ha_metrics_26601", schedule=None, start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
     catchup=False, max_active_tasks=8, max_active_runs=1)
def ha_metrics():
    @task(retries=0)
    def hold():
        import time
        time.sleep(150)
    for i in range(5):
        hold.override(task_id=f"hold_{i}")()


ha_metrics()
