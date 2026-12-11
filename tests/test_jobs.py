import tempfile
import unittest

from multiserver.jobs import JobQueue


class JobQueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.queue = JobQueue(self.temp.name + "/jobs.sqlite3")

    def tearDown(self):
        self.temp.cleanup()

    def test_submit_persists_spec_and_state(self):
        job = self.queue.submit({"name": "pilot", "resources": {"gpu_count": 2}})
        self.assertEqual(job["state"], "queued")
        self.assertEqual(self.queue.get(job["job_id"])["spec"]["name"], "pilot")

    def test_cancel_only_changes_queued_jobs(self):
        job = self.queue.submit({"name": "pilot"})
        self.assertEqual(self.queue.cancel(job["job_id"])["state"], "cancelled")
        with self.assertRaisesRegex(ValueError, "Only queued jobs"):
            self.queue.cancel(job["job_id"])

    def test_retry_links_new_attempt(self):
        job = self.queue.submit({"name": "pilot"})
        with self.queue._connect() as connection:
            connection.execute("UPDATE jobs SET state='failed' WHERE job_id=?", (job["job_id"],))
        retry = self.queue.retry(job["job_id"])
        self.assertEqual(retry["parent_job_id"], job["job_id"])
        self.assertEqual(retry["state"], "queued")

    def test_rejects_invalid_resource_request(self):
        with self.assertRaisesRegex(ValueError, "non-negative integer"):
            self.queue.submit({"name": "pilot", "resources": {"gpu_count": -1}})

    def test_reservation_excludes_external_and_already_reserved_gpus(self):
        cluster = {
            "node-a": {
                "status": "online", "cpu_count": 16,
                "memory": {"MemAvailable": 32 * 1024 ** 3},
                "disks": [{"available_bytes": 100 * 1024 ** 3}],
                "gpus": [
                    {"index": 0, "uuid": "gpu-0", "name": "A100", "memory_total_mib": 40000, "memory_used_mib": 0},
                    {"index": 1, "uuid": "gpu-1", "name": "A100", "memory_total_mib": 40000, "memory_used_mib": 0},
                ],
                "gpu_processes": [{"gpu_uuid": "gpu-0", "pid": 10}],
            }
        }
        self.queue.submit({"name": "first", "resources": {"gpu_count": 1, "gpu_type": "A100"}})
        self.queue.submit({"name": "second", "resources": {"gpu_count": 1, "gpu_type": "A100"}})
        first = self.queue.reserve_next(cluster)
        self.assertEqual(first["reserved_gpu_indices"], [1])
        self.assertIsNone(self.queue.reserve_next(cluster))

    def test_job_schema_has_retriable_artifact_archive_state(self):
        job = self.queue.submit({
            "name": "archive-output", "working_directory": "/tmp",
            "command": ["python", "run.py"], "outputs": ["metrics.json"],
        })
        archived = self.queue.set_artifact_archive(
            job["job_id"], "failed", run_id="job-" + job["job_id"], error="network retry"
        )
        self.assertEqual(archived["artifact_archive_status"], "failed")
        self.assertEqual(archived["artifact_run_id"], "job-" + job["job_id"])
        self.assertEqual(archived["artifact_error"], "network retry")

    def test_rejects_absolute_and_traversing_output_paths(self):
        for output in ("/tmp/result.pt", "../result.pt"):
            with self.assertRaisesRegex(ValueError, "safe relative path"):
                self.queue.submit({
                    "name": "unsafe", "command": ["true"],
                    "working_directory": "/tmp", "outputs": [output],
                })


if __name__ == "__main__":
    unittest.main()
