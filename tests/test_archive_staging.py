import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from multiserver.cli import archive_job_outputs


class FakeQueue:
    def __init__(self, job):
        self.job = job
        self.updates = []

    def claim_artifact_archive(self, job_id):
        return job_id == self.job["job_id"]

    def set_artifact_archive(self, job_id, status, run_id=None, error=None):
        self.updates.append((status, run_id, error))
        self.job["artifact_archive_status"] = status
        return self.job


class ArchiveStagingTests(unittest.TestCase):
    def test_weft_artifacts_stage_under_configured_user_storage(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            staging = root / "archive-staging"
            working = root / "project"
            working.mkdir()
            job = {
                "job_id": "job-1",
                "assigned_node": "37",
                "execution_backend": "weft",
                "backend_job_id": "wj42",
                "spec": {
                    "working_directory": str(working),
                    "outputs": ["result.txt"],
                    "command": ["python3", "run.py"],
                },
            }
            queue = FakeQueue(job)
            config = {
                "artifact_staging_dir": str(staging),
                "nodes": {"37": {"ssh_host": "worker37"}},
                "storage": {"root": str(root / "archive")},
            }

            def fetch_artifact(backend, remote_job_id, relative_path, destination):
                self.assertEqual(remote_job_id, "wj42")
                Path(destination).write_text("verified-smoke-output\n", encoding="utf-8")

            def capture_publish(config, run_id, source, spec, lock_dir, password=None):
                self.assertEqual(run_id, "job-job-1")
                self.assertEqual(
                    (Path(source) / "result.txt").read_text(encoding="utf-8"),
                    "verified-smoke-output\n",
                )
                self.assertEqual(spec["outputs"], ["result.txt"])
                self.assertEqual(Path(source).parent, staging)

            with patch("multiserver.cli.WeftBackend.fetch_artifact", fetch_artifact):
                with patch("multiserver.cli.publish", side_effect=capture_publish):
                    result = archive_job_outputs(config, queue, job)
            self.assertTrue(staging.is_dir())

        self.assertEqual(result["artifact_archive_status"], "uploaded")
        self.assertEqual([row[0] for row in queue.updates], ["uploading", "uploaded"])
