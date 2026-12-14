# Airflow issue 26601: two-scheduler reproduction

This is a fork-only investigation, not an upstream patch. Airflow 3.4.1 (release image), PostgreSQL 16, LocalExecutor, two independently named schedulers with parallelism 2 and 3, a DAG processor, API server and StatsD exporter v0.31.0. No external infrastructure or credentials. Five synthetic long-running tasks. The relay forwards the original scheduler datagrams to one exporter and separately mirrors the running-task gauge under an experimental distinct name with a scheduler label. It does not modify Airflow code.

## Acceptance criteria

- The database shows five running tasks, queued by the two actual scheduler jobs (2 and 3).
- The relay records recent original gauges from both schedulers.
- The original shared metric is 2 or 3, not 5.
- Experimental per-scheduler series sum to 5.
- Stopping B eventually removes its experimental series, while A remains present.

A failed or timed-out run is inconclusive until diagnosed. The TTL test checks the experimental exporter mapping only; it does not prove scheduler failover correctness. The release baseline is not an execution of the fork's exact upstream revision.

## Run

From this directory, with Docker Compose available:

    docker compose up -d --wait postgres exporter metric-relay
    docker compose run --rm init
    docker compose up -d api-server dag-processor scheduler-a scheduler-b
    python3 -u verify.py
    docker compose down -v

All ports published are loopback-only, and all data is disposable. Use the dedicated CI workflow for reproducible logs.

## Candidate backward-compatible design (not implemented upstream)

Retain executor.running_tasks and existing legacy mappings unchanged. Consider an opt-in additive per-scheduler gauge (distinct metric name, executor class, scheduler instance identity; account for team dimension where relevant). For plain StatsD use a documented metric naming convention and an explicit exporter mapping that expires stale samples; tags alone may be ignored by plain StatsD. For tagged backends use appropriate dimensions. Sum only over live, distinct scheduler series and document that this measures executor-managed workloads, not necessarily all task-instance states.

The experiment uses a short 10-second TTL solely for testing. A production TTL must exceed heartbeat cadence and normal jitter, and needs documentation. Stable identity avoids orphan labels but must be unique among concurrent scheduler instances; restarts, PID/host collisions, shared executors, task adoption, stale metrics, cardinality and mixed-version rollout need tests. Existing dashboards continue to use the existing metric until migrated; do not silently redefine it or add the new series to old totals. Consider an authoritative database-derived metric if the requirement is globally unique task-instance count rather than executor workload count.

Before changing upstream, confirm release evidence and maintainers' preferred semantics. Inspect current metrics registry and legacy compatibility tests, and agree on scope. Add tests for no change with feature disabled, identity separation, multiple executors, empty workloads, stale series and restarts. No upstream PR is authorized yet.

## Candidate source patch

The investigation branch contains a draft additive metric for plain StatsD non-team executors. Configure `AIRFLOW__METRICS__STATSD_SCHEDULER_ID` uniquely for each simultaneous scheduler (stable across replacement of the same scheduler, never shared by live replicas). Disabled by default; invalid IDs are ignored with a warning. Tagged StatsD and multi-team executors are explicitly out of scope. Do not claim globally unique task counts during adoption/failover. The collector must expire the new series; the lab uses 10s for fast testing, not a production recommendation. Example collector mapping is in mappings.yml; adapt TTL above your heartbeat and jitter. Keep original dashboards unchanged and migrate deliberately.

The candidate CI builds a release image applying the exact helper and emission extracted from the fork's source, verifies five running tasks and both native scheduler series, and checks the old gauge and expiry. The release image does not run the entire current main tree; upstream unit and registry checks remain separate gates. No upstream PR has been opened.
