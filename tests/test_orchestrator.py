import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from orchestrator import OpenDataPipeline, Task, run_tasks, topological_sort  # noqa: E402


class OrchestratorTests(unittest.TestCase):
    def test_dependency_order_and_cycle_detection(self):
        tasks = [
            Task("publish", ("load",), lambda: {}),
            Task("extract", (), lambda: {}),
            Task("load", ("extract",), lambda: {}),
        ]
        self.assertEqual([task.name for task in topological_sort(tasks)], ["extract", "load", "publish"])
        with self.assertRaises(ValueError):
            topological_sort([Task("a", ("b",), lambda: {}), Task("b", ("a",), lambda: {})])

    def test_retry_succeeds(self):
        state = {"calls": 0}

        def flaky():
            state["calls"] += 1
            if state["calls"] < 3:
                raise RuntimeError("transient")
            return {"ok": True}

        result = run_tasks([Task("flaky", (), flaky, retries=3)])
        self.assertEqual(result[0]["attempts"], 3)

    def test_cdc_schema_drift_delete_and_idempotency(self):
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = OpenDataPipeline(Path(tmp) / "open.sqlite")
            first = pipeline.apply_snapshot(ROOT / "data/branches_v1.csv")
            second = pipeline.apply_snapshot(ROOT / "data/branches_v2_cdc.csv")
            replay = pipeline.apply_snapshot(ROOT / "data/branches_v2_cdc.csv")
            mart = pipeline.publish_mart()
        self.assertEqual(first["rows_applied"], 4)
        self.assertIn("wifi_available", second["added_columns"])
        self.assertEqual(replay["status"], "skipped_idempotent")
        self.assertEqual(mart["current_branches"], 4)


if __name__ == "__main__":
    unittest.main()
