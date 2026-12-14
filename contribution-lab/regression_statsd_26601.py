"""Focused compatibility tests against the actual patched Airflow release image.

The HA test covers the real exporter and two schedulers. These tests directly
exercise the installed BaseExecutor implementation with a mocked metric sink
to inspect exact calls, including configurations outside the HA experiment.
"""
import os
import unittest
from unittest.mock import Mock, call, patch

from airflow.configuration import conf
from airflow.executors.base_executor import BaseExecutor, ExecutorLoader, stats
from airflow.executors.local_executor import LocalExecutor


class SchedulerMetricRegression(unittest.TestCase):
    def emit(self, identity=None, *, enabled=True, datadog=False, influxdb=False,
             team=None, executor_class=BaseExecutor, multiple=False, running=2):
        env = {
            "AIRFLOW__METRICS__STATSD_ON": str(enabled),
            "AIRFLOW__METRICS__STATSD_DATADOG_ENABLED": str(datadog),
            "AIRFLOW__METRICS__STATSD_INFLUXDB_ENABLED": str(influxdb),
        }
        if identity is not None:
            env["AIRFLOW__METRICS__STATSD_SCHEDULER_ID"] = identity
        executor = object.__new__(executor_class)
        executor.team_name = team
        names = ["BaseExecutor", "LocalExecutor"] if multiple else [executor_class.__name__]
        with patch.dict(os.environ, env, clear=False):
            if identity is None:
                os.environ.pop("AIRFLOW__METRICS__STATSD_SCHEDULER_ID", None)
            with patch.object(ExecutorLoader, "get_executor_names", return_value=names), \
                    patch.object(stats, "gauge") as gauge, patch.object(BaseExecutor, "log", Mock()):
                executor._emit_metrics(4, running, 1)
                return gauge.call_args_list

    def legacy(self, *, executor_class=BaseExecutor, multiple=False, team=None, running=2):
        name = executor_class.__name__
        suffix = "." + name if multiple else ""
        tags = {"executor_class_name": name}
        if team is not None:
            tags["team_name"] = team
        return [
            call("executor.open_slots" + suffix, value=4, tags={**tags, "status": "open"}),
            call("executor.queued_tasks" + suffix, value=1, tags={**tags, "status": "queued"}),
            call("executor.running_tasks" + suffix, value=running, tags={**tags, "status": "running"}),
        ]

    def test_default_is_disabled(self):
        self.assertEqual(self.emit(), self.legacy())

    def test_empty_identity_is_disabled(self):
        self.assertEqual(self.emit(""), self.legacy())

    def test_distinct_scheduler_ids_preserve_all_original_calls(self):
        a, b = self.emit("scheduler-a"), self.emit("scheduler-b")
        self.assertEqual(a[:-1], self.legacy())
        self.assertEqual(b[:-1], self.legacy())
        self.assertEqual(a[-1], call("executor.running_tasks_by_scheduler.scheduler-a.BaseExecutor", value=2))
        self.assertEqual(b[-1], call("executor.running_tasks_by_scheduler.scheduler-b.BaseExecutor", value=2))

    def test_zero_is_reported(self):
        self.assertEqual(
            self.emit("a", running=0),
            self.legacy(running=0) + [call("executor.running_tasks_by_scheduler.a.BaseExecutor", value=0)],
        )

    def test_invalid_id_does_not_alter_legacy(self):
        for identity in ("a.b", "a b", "a:b", "a/b", "x" * 33, "é"):
            with self.subTest(identity=identity):
                self.assertEqual(self.emit(identity), self.legacy())

    def test_maximum_length_and_supported_characters(self):
        identity = "A_0-" + "x" * 28
        self.assertEqual(self.emit(identity)[-1],
                         call(f"executor.running_tasks_by_scheduler.{identity}.BaseExecutor", value=2))

    def test_backend_and_team_exclusions(self):
        for opts in ({"enabled": False}, {"datadog": True}, {"influxdb": True}, {"team": "team-a"}):
            with self.subTest(opts=opts):
                self.assertEqual(self.emit("a", **opts), self.legacy(team=opts.get("team")))

    def test_multiple_executor_names_are_distinct(self):
        for cls in (BaseExecutor, LocalExecutor):
            with self.subTest(executor=cls.__name__):
                calls = self.emit("a", executor_class=cls, multiple=True)
                self.assertEqual(calls[:-1], self.legacy(executor_class=cls, multiple=True))
                self.assertEqual(calls[-1],
                                 call(f"executor.running_tasks_by_scheduler.a.{cls.__name__}", value=2))

    def test_new_instance_same_identity_keeps_series(self):
        self.assertEqual(self.emit("stable"), self.emit("stable"))
        # This checks identity reuse only. It does not prove scheduler failover,
        # concurrent ID uniqueness, or task adoption correctness.


if __name__ == "__main__":
    unittest.main(verbosity=2)
