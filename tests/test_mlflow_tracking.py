import json
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from multiserver.cli import refresh_job, scheduler_loop, sync_mlflow_run
from multiserver.jobs import JobQueue
from multiserver.mlflow_tracking import MlflowClient


class MlflowTrackingTests(unittest.TestCase):
    def test_tracking_uri_rejects_embedded_credentials(self):
        with self.assertRaisesRegex(ValueError, "without credentials"):
            MlflowClient({"tracking_uri": "https://user:secret@example.test"})

    def test_mlflow_uses_direct_network_by_default(self):
        client = MlflowClient({"tracking_uri": "http://10.10.0.45:5000"})
        self.assertFalse(any(
            handler.__class__.__name__ == "ProxyHandler"
            for handler in client.opener.handlers
        ))

    def test_direct_mlflow_request_works_without_auth_header(self):
        client = MlflowClient({"tracking_uri": "http://10.10.0.45:5000"})
        with patch.object(client.opener, "open", return_value=io.BytesIO(b'{"ok":true}')) as request:
            self.assertEqual(client._request("experiments/search", {"max_results": 1}), {"ok": True})
        request.assert_called_once()

    def test_successful_archive_syncs_metadata_and_reuses_job_id(self):
        with tempfile.TemporaryDirectory() as directory:
            queue = JobQueue(Path(directory) / "jobs.sqlite3")
            job = queue.submit({
                "name": "evaluation", "project": "frb", "seed": 11,
                "git_revision": "a" * 40, "command": ["true"],
                "working_directory": "/srv/project", "outputs": [],
            })
            with queue._connect() as connection:
                connection.execute(
                    "UPDATE jobs SET state='succeeded',assigned_node='37' WHERE job_id=?",
                    (job["job_id"],),
                )
            seen = {}

            class FakeMlflow:
                def __init__(self, config):
                    seen["config"] = config

                def ensure_experiment(self):
                    return "4"

                def find_run(self, experiment_id, job_id):
                    seen["lookup"] = (experiment_id, job_id)
                    return "run-existing"

                def create_run(self, *args):
                    self.fail("existing run should be reused")

                def log_run(self, run_id, params, metrics, tags):
                    seen["logged"] = (run_id, params, metrics, tags)

                def finish_run(self, run_id, state):
                    seen["finished"] = (run_id, state)

            config = {"mlflow": {"tracking_uri": "https://mlflow.example"}, "task_database": str(queue.database)}
            with patch("multiserver.cli.MlflowClient", FakeMlflow):
                result = refresh_job(config, queue, queue.get(job["job_id"]))
            self.assertEqual(result["mlflow_status"], "synced")
            self.assertEqual(result["mlflow_run_id"], "run-existing")
            self.assertEqual(seen["lookup"], ("4", job["job_id"]))
            self.assertEqual(seen["logged"][1]["git_revision"], "a" * 40)
            self.assertEqual(seen["finished"], ("run-existing", "succeeded"))

    def test_pending_mlflow_status_does_not_rewrite_job_timestamp_while_archive_waits(self):
        with tempfile.TemporaryDirectory() as directory:
            queue = JobQueue(Path(directory) / "jobs.sqlite3")
            job = queue.submit({"name": "archive-pending", "outputs": ["metrics.json"]})
            with queue._connect() as connection:
                connection.execute("UPDATE jobs SET state='succeeded' WHERE job_id=?", (job["job_id"],))
            queue.set_artifact_archive(job["job_id"], "uploading")
            config = {"mlflow": {"tracking_uri": "https://mlflow.example"}}
            first = sync_mlflow_run(config, queue, queue.get(job["job_id"]))
            updated_at = first["updated_at"]
            second = sync_mlflow_run(config, queue, first)
            self.assertEqual(first["mlflow_status"], "pending")
            self.assertEqual(second["updated_at"], updated_at)

    def test_jobs_before_tracking_cutoff_are_marked_skipped(self):
        with tempfile.TemporaryDirectory() as directory:
            queue = JobQueue(Path(directory) / "jobs.sqlite3")
            job = queue.submit({"name": "historical", "command": ["true"], "working_directory": "/tmp"})
            with queue._connect() as connection:
                connection.execute("UPDATE jobs SET state='succeeded' WHERE job_id=?", (job["job_id"],))
            cutoff = job["created_at"] + 1
            result = refresh_job({"mlflow": {
                "tracking_uri": "https://mlflow.example",
                "sync_jobs_created_after": cutoff,
            }}, queue, queue.get(job["job_id"]))
            self.assertEqual(result["mlflow_status"], "skipped")
            self.assertIsNone(result["mlflow_run_id"])

    def test_scheduler_refreshes_failed_jobs_for_optional_mlflow_sync(self):
        with tempfile.TemporaryDirectory() as directory:
            queue = JobQueue(Path(directory) / "jobs.sqlite3")
            job = queue.submit({"name": "failed-run", "command": ["false"], "working_directory": "/tmp"})
            with queue._connect() as connection:
                connection.execute("UPDATE jobs SET state='failed' WHERE job_id=?", (job["job_id"],))
            config = {"nodes": {}, "mlflow": {"tracking_uri": "https://mlflow.example"}}
            with patch("multiserver.cli.refresh_job", return_value=queue.get(job["job_id"])) as refresh:
                scheduler_loop(config, queue.database, interval=1, stop_when_idle=True)
            self.assertEqual(refresh.call_count, 1)
            self.assertEqual(refresh.call_args.args[2]["state"], "failed")

    def test_tracking_failure_does_not_change_successful_job(self):
        with tempfile.TemporaryDirectory() as directory:
            queue = JobQueue(Path(directory) / "jobs.sqlite3")
            job = queue.submit({"name": "finished", "command": ["true"], "working_directory": "/tmp"})
            with queue._connect() as connection:
                connection.execute("UPDATE jobs SET state='succeeded' WHERE job_id=?", (job["job_id"],))
            with patch("multiserver.cli.MlflowClient", side_effect=RuntimeError("offline")):
                result = refresh_job({"mlflow": {"tracking_uri": "https://mlflow.example"}}, queue, queue.get(job["job_id"]))
            self.assertEqual(result["state"], "succeeded")
            self.assertEqual(result["mlflow_status"], "failed")
            self.assertIn("offline", result["mlflow_error"])


if __name__ == "__main__":
    unittest.main()
