import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from src import demo


class DemoTests(unittest.TestCase):
    @patch("src.demo.api")
    @patch("src.demo.health")
    def test_does_not_start_another_run(self, health, api):
        health.return_value = {"active_runs_count": 1}
        with self.assertRaises(SystemExit):
            demo.demo()
        api.assert_not_called()
        health.return_value = {"active_runs_count": 0}
        api.return_value = {"total_entries": 1}
        with self.assertRaises(SystemExit):
            demo.demo()
        api.assert_called_once_with(demo.DAG + "/dagRuns?state=queued&limit=1")

    @patch("src.demo.api")
    @patch("src.demo.health", return_value={"active_runs_count": 0})
    def test_status_uses_returned_run_id(self, health, api):
        api.side_effect = [
            {"total_entries": 0},
            {"dag_run_id": "manual__demo_test", "state": "queued"},
            {"conf": {"date_utc": demo.DAY}, "state": "success"},
            {"task_instances": [{"task_id": "end", "state": "success"}]},
        ]
        with tempfile.TemporaryDirectory() as folder, redirect_stdout(StringIO()) as log:
            with patch.object(demo, "RUN_FILE", Path(folder) / "id"):
                demo.demo()
                demo.status()
        self.assertEqual(api.call_args_list[1].args[1]["conf"], {"date_utc": "2024-01-15"})
        self.assertEqual(api.call_args.args[0], demo.DAG + "/dagRuns/manual__demo_test/taskInstances")
        self.assertIn("success", log.getvalue())
