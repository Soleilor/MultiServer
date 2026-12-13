import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from multiserver.cli import refresh_job
from multiserver.jobs import JobQueue


class JobArchiveTests(unittest.TestCase):
    def test_successful_job_outputs_are_transferred_verified_and_published(self):
        content = b'{"metrics":{"ap50":0.82}}'
        checksum = hashlib.sha256(content).hexdigest()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            queue = JobQueue(root / "state.sqlite3")
            job = queue.submit({
                "name": "evaluation", "project": "frb", "git_revision": "a" * 40,
                "seed": 7, "inputs": ["dataset-v1"],
                "working_directory": "/srv/project/run",
                "command": ["python", "evaluate.py"], "outputs": ["metrics.json"],
            })
            with queue._connect() as connection:
                connection.execute(
                    "UPDATE jobs SET state='succeeded',assigned_node='36',execution_working_directory='/srv/snapshot/run' WHERE job_id=?",
                    (job["job_id"],),
                )
            calls = []

            def transfer(source, destination, **kwargs):
                Path(destination).write_bytes(content)

            def publish(config, run_id, source, spec, lock_dir, password=None):
                calls.append({"run_id": run_id, "outputs": spec["outputs"], "metadata": spec["metadata"]})

            with patch("multiserver.cli.call_endpoint", return_value={
                "path": "/srv/project/run/metrics.json", "size_bytes": len(content), "sha256": checksum,
            }) as endpoint, patch("multiserver.cli.transfer", side_effect=transfer), patch(
                "multiserver.cli.publish", side_effect=publish
            ):
                result = refresh_job({
                    "nodes": {"36": {"ssh_host": "worker-36"}},
                    "storage": {"root": "/archive", "ssh_host": "store"},
                }, queue, queue.get(job["job_id"]))
            self.assertEqual(result["artifact_archive_status"], "uploaded")
            self.assertEqual(result["artifact_run_id"], "job-" + job["job_id"])
            self.assertEqual(calls[0]["outputs"], ["metrics.json"])
            self.assertEqual(calls[0]["metadata"]["git_revision"], "a" * 40)
            self.assertEqual(calls[0]["metadata"]["seed"], 7)
            endpoint.assert_called_once()
            self.assertEqual(endpoint.call_args.kwargs["working_directory"], "/srv/snapshot/run")

    def test_success_without_outputs_releases_source_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            queue = JobQueue(root / "state.sqlite3")
            job = queue.submit({
                "name": "source-only", "working_directory": "/srv/project",
                "command": ["true"], "git_revision": "b" * 40,
            })
            with queue._connect() as connection:
                connection.execute(
                    "UPDATE jobs SET state='succeeded',assigned_node='37',remote_state_path='/worker/state/job.json',source_snapshot_path='/worker/state/snapshots/job',source_snapshot_status='ready' WHERE job_id=?",
                    (job["job_id"],),
                )
            with patch("multiserver.cli.call_endpoint", return_value={"cleaned": True}) as endpoint:
                result = refresh_job({"nodes": {"37": {"ssh_host": "worker-37"}}}, queue, queue.get(job["job_id"]))
            self.assertEqual(result["source_snapshot_status"], "cleaned")
            endpoint.assert_called_once_with(
                "worker-37", "cleanup_git_snapshot", password=None,
                job_id=job["job_id"], state_dir="/worker/state",
                state_path="/worker/state/job.json",
            )

    def test_archive_error_is_recorded_for_later_retry(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            queue = JobQueue(root / "state.sqlite3")
            job = queue.submit({
                "name": "evaluation", "working_directory": "/srv/run",
                "command": ["true"], "outputs": ["metrics.json"],
            })
            with queue._connect() as connection:
                connection.execute(
                    "UPDATE jobs SET state='succeeded',assigned_node='36' WHERE job_id=?",
                    (job["job_id"],),
                )
            with patch("multiserver.cli.call_endpoint", side_effect=OSError("worker unavailable")):
                result = refresh_job({"nodes": {"36": {"ssh_host": "worker-36"}}}, queue, queue.get(job["job_id"]))
            self.assertEqual(result["state"], "succeeded")
            self.assertEqual(result["artifact_archive_status"], "failed")
            self.assertIn("worker unavailable", result["artifact_error"])


if __name__ == "__main__":
    unittest.main()
