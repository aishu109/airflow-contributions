# Investigation evidence: apache/airflow#26601

Status at candidate integration completion: baseline and candidate integration passed; focused compatibility and full upstream tests are separate gates. No upstream PR.

## Reproducible evidence (2026-12-14 UTC)

- Original baseline: https://github.com/aishu109/airflow-contributions/actions/runs/49226676585
- Repeated baseline: https://github.com/aishu109/airflow-contributions/actions/runs/49227374587
- Native candidate: https://github.com/aishu109/airflow-contributions/actions/runs/49227374664
- Candidate commit: 222e423a2dacc609f3f6dfcdea4533d31031b668

Airflow 3.4.1, LocalExecutor, two schedulers (2 and 3 parallel slots), PostgreSQL 16 and StatsD exporter 0.31.0. Actual task-instance rows confirmed five running tasks split 2+3. Baseline original gauge reported 2 on the first run and 3 on the second. Native candidate emitted distinct scheduler/executor series of 2 and 3 while the original gauge remained 3. After stopping scheduler B, its experimental and native series disappeared under the lab's 10s TTL.

These are observations from the run logs, not a performance benchmark. The candidate CI transplants the exact source helper/emission/config into the release image; it does not execute the entire main tree. The collector mapping is configured in the lab, not deployed as a default Helm mapping. The 10-second TTL is deliberately short for testing. No claim of correct task adoption, unique task count during failover, other StatsD modes, teams, or production readiness.

The new focused compatibility workflow executes actual patched BaseExecutor methods on the same release baseline with a mock metric sink. It checks all three unchanged legacy calls, distinct scheduler IDs, zero counts, invalid/empty IDs, backend and team exclusions, executor-class separation and identity reuse. Upstream test execution and final maintainer-oriented review are still required.
