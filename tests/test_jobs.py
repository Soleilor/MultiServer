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


if __name__ == "__main__":
    unittest.main()
