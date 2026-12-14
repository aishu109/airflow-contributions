"""Investigation for apache/airflow#26601; not an upstream fix.

Run a disposable exporter (matching Airflow chart at inspected revision):
  docker run --rm --name airflow-26601 -p 127.0.0.1:9125:9125 -p 127.0.0.1:9102:9102 quay.io/prometheus/statsd-exporter:v0.31.0

In another terminal, run this file with Python 3.10+:
  python3 contribution-lab/reproduce_statsd_26601.py

Use a fresh exporter per run. No Airflow installation required for this
wire-protocol experiment. It does NOT reproduce a full Airflow HA deployment.
The tagged example uses a separate metric name to avoid mixing label schemas.
"""
import re
import socket
import time
from urllib.request import urlopen

PLAIN = "airflow.executor.running_tasks"
TAGGED = "airflow.repro.running_tasks_by_scheduler"


def send(message):
    with socket.create_connection(("127.0.0.1", 9125), timeout=3) as client:
        client.sendall((message + "\n").encode("ascii"))


def scrape(name):
    normalized = name.replace(".", "_")
    with urlopen("http://127.0.0.1:9102/metrics", timeout=3) as response:
        text = response.read().decode("utf-8")
    pattern = re.compile(r"^" + re.escape(normalized) + r"(?:\{([^}]*)\})?\s+([^\s]+)", re.MULTILINE)
    return sorted((labels, float(value)) for labels, value in pattern.findall(text))


def wait_for(name, predicate):
    deadline = time.monotonic() + 10
    rows = []
    while time.monotonic() < deadline:
        rows = scrape(name)
        if predicate(rows):
            return rows
        time.sleep(0.2)
    raise AssertionError(f"Unexpected exporter samples for {name}: {rows}")


def main():
    send(PLAIN + ":5|g")
    first = wait_for(PLAIN, lambda rows: rows == [("", 5.0)])
    print("Scheduler A reported 5:", first)
    send(PLAIN + ":3|g")
    second = wait_for(PLAIN, lambda rows: rows == [("", 3.0)])
    print("Scheduler B reported 3:", second)
    print("Untagged exporter sees 3, not the expected sum of 8.")
    send(TAGGED + ":5|g|#scheduler:a")
    wait_for(TAGGED, lambda rows: rows == [('scheduler="a"', 5.0)])
    send(TAGGED + ":3|g|#scheduler:b")
    tagged = wait_for(TAGGED, lambda rows: rows == [('scheduler="a"', 5.0), ('scheduler="b"', 3.0)])
    print("Separate labeled series:", tagged)
    print("Sum across scheduler labels:", sum(value for _, value in tagged))
    print("PASS: exporter-level hypothesis demonstrated; full Airflow reproduction still required.")


if __name__ == "__main__":
    main()
