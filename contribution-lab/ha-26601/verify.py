"""Verify real scheduler ownership, emitted gauges, and exporter samples."""
import json
import os
import re
import subprocess
import time
from urllib.request import urlopen

DAG = "ha_metrics_26601"


def compose(*args):
    return subprocess.check_output(["docker", "compose", *args], text=True, timeout=30).strip()


def sql(query):
    return compose("exec", "-T", "postgres", "psql", "-U", "airflow", "-d", "airflow", "-At", "-c", query)


def wait_for(check, seconds, description):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        try:
            last = check()
            if last:
                return last
        except (OSError, subprocess.SubprocessError, ValueError, KeyError) as exc:
            last = str(exc)
        time.sleep(2)
    raise AssertionError(f"Timed out: {description}; last={last!r}")


def get(url):
    with urlopen(url, timeout=5) as response:
        return response.read().decode()


def snapshot():
    return json.loads(get("http://127.0.0.1:18765/"))


def metrics():
    return get("http://127.0.0.1:19102/metrics")


def values(text, name):
    pattern = re.compile(r"^" + re.escape(name) + r"(?:\{([^}]*)\})?\s+([^\s]+)", re.MULTILINE)
    return {labels: float(value) for labels, value in pattern.findall(text)}


def verify():
    # Cross-check the metadata database, not only the emitted counts.
    owners = sql("SELECT j.hostname, count(*) FROM task_instance ti JOIN job j ON ti.queued_by_job_id=j.id "
                 "WHERE ti.dag_id='ha_metrics_26601' AND ti.state='running' GROUP BY j.hostname ORDER BY j.hostname;")
    current = snapshot()
    text = metrics()
    legacy = values(text, "airflow_executor_running_tasks")
    mirror = values(text, "airflow_repro_running_tasks_by_scheduler")
    if not current:
        return None
    print("Observation:", owners.replace("\n", ";"), current, legacy, mirror, flush=True)
    if owners.splitlines() != ["scheduler-a|2", "scheduler-b|3"]:
        return None
    if set(current) != {"a", "b"} or any(time.time()-v["time"]>10 for v in current.values()):
        return None
    if {k:v["value"] for k,v in current.items()} != {"a":2.0,"b":3.0}:
        return None
    if legacy not in ({"":2.0},{"":3.0}):
        return None
    if mirror != {'scheduler="a"':2.0,'scheduler="b"':3.0}:
        return None
    result = {"db_running_tasks":5,"legacy":legacy,"experimental_series":mirror,"raw":current}
    if os.getenv("VERIFY_CANDIDATE") == "1":
        native = values(text, "airflow_executor_running_tasks_by_scheduler")
        if native != {'executor="LocalExecutor",scheduler="a"':2.0,
                      'executor="LocalExecutor",scheduler="b"':3.0}:
            return None
        result["native_candidate_series"] = native
    return result


if __name__ == "__main__":
    wait_for(lambda: sql("SELECT dag_id FROM dag WHERE dag_id='ha_metrics_26601'") == DAG, 180, "DAG parsed")
    wait_for(lambda: get("http://127.0.0.1:18080/api/v2/monitor/health"), 120, "API healthy")
    print(compose("exec", "-T", "scheduler-a", "airflow", "version"), flush=True)
    print(compose("exec", "-T", "scheduler-a", "airflow", "dags", "unpause", DAG), flush=True)
    print(compose("exec", "-T", "scheduler-a", "airflow", "dags", "trigger", "--run-id", "ha_repro", DAG), flush=True)
    result = wait_for(verify, 150, "five running tasks split across the two real schedulers")
    print("HA_REPRODUCTION_PASS", json.dumps(result, sort_keys=True), flush=True)
    # Stop B and check its experimental series expires while A continues.
    compose("stop", "-t", "1", "scheduler-b")
    def expired():
        rows = values(metrics(), "airflow_repro_running_tasks_by_scheduler")
        return rows if 'scheduler="a"' in rows and 'scheduler="b"' not in rows else None
    remaining = wait_for(expired, 55, "stale B series expires")
    print("EXPERIMENTAL_TTL_PASS", json.dumps(remaining), flush=True)
    if os.getenv("VERIFY_CANDIDATE") == "1":
        def candidate_expired():
            rows = values(metrics(), "airflow_executor_running_tasks_by_scheduler")
            return rows if 'executor="LocalExecutor",scheduler="a"' in rows and 'executor="LocalExecutor",scheduler="b"' not in rows else None
        print("NATIVE_CANDIDATE_TTL_PASS", json.dumps(wait_for(candidate_expired, 30, "stale native series expires")), flush=True)
