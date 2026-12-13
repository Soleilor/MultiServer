import tempfile
import unittest
from unittest.mock import patch

from multiserver.jobs import JobQueue
from multiserver.cli import run_next_job, scheduler_loop


class JobQueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.queue = JobQueue(self.temp.name + "/jobs.sqlite3")

    def tearDown(self):
        self.temp.cleanup()

    def test_reserved_gpu_indices_are_visible_until_job_finishes(self):
        cluster = {
            "node-a": {
                "status": "online", "cpu_count": 8,
                "memory": {"MemAvailable": 8 * 1024 ** 3},
                "disks": [{"available_bytes": 20 * 1024 ** 3}],
                "gpus": [{
                    "index": 2, "uuid": "gpu-2", "name": "RTX 3090",
                    "memory_total_mib": 24576, "memory_used_mib": 0,
                }],
                "gpu_processes": [],
            }
        }
        job = self.queue.submit({
            "name": "reserve-one-gpu", "resources": {"gpu_count": 1},
        })

        reserved = self.queue.reserve_next(cluster)
        self.assertEqual(reserved["reserved_gpu_indices"], [2])
        self.assertEqual(self.queue.reservations_by_node(), {"node-a": [2]})

        self.queue.start(job["job_id"], "node-a", 123, "/tmp/state", "/tmp/log")
        self.queue.finish(job["job_id"], "succeeded")
        self.assertEqual(self.queue.reservations_by_node(), {})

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

    @patch("multiserver.cli.call_endpoint")
    @patch("multiserver.cli.cluster_status")
    def test_scheduler_passes_git_revision_to_worker_launch(self, read_cluster, call_worker):
        revision = "b" * 40
        self.queue.submit({
            "name": "pinned-job", "command": ["python", "train.py"],
            "working_directory": "/tmp/project", "git_revision": revision,
        })
        read_cluster.return_value = {"node-a": {
            "status": "online", "cpu_count": 8,
            "memory": {"MemAvailable": 8 * 1024 ** 3},
            "disks": [{"available_bytes": 20 * 1024 ** 3}],
            "gpus": [], "gpu_processes": [],
        }}
        call_worker.return_value = {
            "worker_pid": 321, "state_path": "/tmp/job.json", "log_path": "/tmp/job.log",
        }
        config = {"nodes": {"node-a": {"ssh_host": "node-a"}}}

        started = run_next_job(config, self.queue)

        self.assertEqual(started["state"], "running")
        self.assertEqual(call_worker.call_args.kwargs["git_revision"], revision)

    def test_git_revision_must_be_a_full_commit_id(self):
        with self.assertRaisesRegex(ValueError, "full Git commit ID"):
            self.queue.submit({"name": "bad-source", "git_revision": "abc123"})
        revision = "a" * 40
        job = self.queue.submit({"name": "pinned-source", "git_revision": revision})
        self.assertEqual(job["spec"]["git_revision"], revision)

    def test_rejects_invalid_resource_request(self):
        with self.assertRaisesRegex(ValueError, "non-negative integer"):
            self.queue.submit({"name": "pilot", "resources": {"gpu_count": -1}})

    def test_dependencies_wait_until_every_prerequisite_succeeds(self):
        cluster = {
            "node-a": {
                "status": "online", "cpu_count": 8,
                "memory": {"MemAvailable": 8 * 1024 ** 3},
                "disks": [{"available_bytes": 20 * 1024 ** 3}],
                "gpus": [], "gpu_processes": [],
            }
        }
        prerequisite = self.queue.submit({"name": "prepare-data"})
        dependent = self.queue.submit({
            "name": "train", "depends_on": [prerequisite["job_id"]],
        })

        reserved = self.queue.reserve_next(cluster)
        self.assertEqual(reserved["job_id"], prerequisite["job_id"])
        self.assertEqual(self.queue.get(dependent["job_id"])["dependency_status"], "waiting")
        self.assertIsNone(self.queue.reserve_next(cluster))

        self.queue.start(prerequisite["job_id"], "node-a", 123, "/tmp/state", "/tmp/log")
        self.queue.finish(prerequisite["job_id"], "succeeded")
        self.assertEqual(self.queue.get(dependent["job_id"])["dependency_status"], "ready")
        self.assertEqual(self.queue.reserve_next(cluster)["job_id"], dependent["job_id"])

    def test_dependency_waits_for_required_output_archive(self):
        cluster = {
            "node-a": {
                "status": "online", "cpu_count": 8,
                "memory": {"MemAvailable": 8 * 1024 ** 3},
                "disks": [{"available_bytes": 20 * 1024 ** 3}],
                "gpus": [], "gpu_processes": [],
            }
        }
        prerequisite = self.queue.submit({
            "name": "prepare-data", "outputs": ["prepared/data.bin"],
        })
        dependent = self.queue.submit({
            "name": "train", "depends_on": [prerequisite["job_id"]],
        })
        with self.queue._connect() as connection:
            connection.execute(
                "UPDATE jobs SET state='succeeded' WHERE job_id=?", (prerequisite["job_id"],)
            )
        self.assertEqual(self.queue.get(dependent["job_id"])["dependency_status"], "waiting")
        self.assertIsNone(self.queue.reserve_next(cluster))

        self.queue.set_artifact_archive(prerequisite["job_id"], "uploaded")
        self.assertEqual(self.queue.get(dependent["job_id"])["dependency_status"], "ready")
        self.assertEqual(self.queue.reserve_next(cluster)["job_id"], dependent["job_id"])

    def test_failed_dependency_stays_queued_and_is_reported_as_blocked(self):
        prerequisite = self.queue.submit({"name": "prepare-data"})
        dependent = self.queue.submit({
            "name": "train", "depends_on": [prerequisite["job_id"]],
        })
        with self.queue._connect() as connection:
            connection.execute(
                "UPDATE jobs SET state='failed' WHERE job_id=?", (prerequisite["job_id"],)
            )
        self.assertEqual(self.queue.get(dependent["job_id"])["dependency_status"], "blocked")
        self.assertIsNone(self.queue.reserve_next({}))
        self.assertEqual(self.queue.get(dependent["job_id"])["state"], "queued")

    def test_rejects_unknown_duplicate_and_malformed_dependencies(self):
        for dependencies in (["missing-job"], ["job", "job"], "job"):
            with self.subTest(dependencies=dependencies):
                with self.assertRaises(ValueError):
                    self.queue.submit({"name": "invalid-dependencies", "depends_on": dependencies})
        prerequisite = self.queue.submit({"name": "prerequisite"})
        child = self.queue.submit({"name": "child", "depends_on": [prerequisite["job_id"]]})
        self.assertEqual(child["dependency_status"], "waiting")
        self.assertEqual(child["dependency_states"][0]["job_id"], prerequisite["job_id"])

    def test_local_input_cannot_be_scheduled_on_another_node(self):
        cluster = {"node-a": {"status": "online"}, "node-b": {"status": "offline"}}
        locations = {"raw-dataset": "node-b"}
        job = self.queue.submit({"name": "local-data", "inputs": ["raw-dataset"]})
        self.assertIsNone(self.queue.reserve_next(cluster, locations))
        cluster["node-b"]["status"] = "online"
        result = self.queue.reserve_next(cluster, locations)
        self.assertEqual(result["job_id"], job["job_id"])
        self.assertEqual(result["assigned_node"], "node-b")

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

    def test_reservation_accounts_for_cpu_memory_and_scratch_across_jobs(self):
        cluster = {
            "node-a": {
                "status": "online", "cpu_count": 16, "load_average": [1, 1, 1],
                "memory": {"MemAvailable": 24 * 1024 ** 3},
                "disks": [{"available_bytes": 100 * 1024 ** 3}],
                "gpus": [], "gpu_processes": [],
            }
        }
        request = {"cpu_count": 8, "ram_mib": 12000, "scratch_gib": 60, "gpu_count": 0}
        self.queue.submit({"name": "first", "resources": request})
        self.queue.submit({"name": "second", "resources": request})
        first = self.queue.reserve_next(cluster)
        self.assertEqual(first["reserved_resources"]["cpu_count"], 8)
        self.assertIsNone(self.queue.reserve_next(cluster))
        self.queue.start(first["job_id"], "node-a", 123, "/tmp/state.json", "/tmp/log")
        self.queue.finish(first["job_id"], "failed")
        second = self.queue.reserve_next(cluster)
        self.assertIsNotNone(second)
        self.assertEqual(second["reserved_resources"]["scratch_gib"], 60)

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

    def test_artifact_archive_uses_exclusive_retryable_lease(self):
        job = self.queue.submit({"name": "archive-lease", "outputs": ["metrics.json"]})
        with self.queue._connect() as connection:
            connection.execute("UPDATE jobs SET state='succeeded' WHERE job_id=?", (job["job_id"],))
        self.assertTrue(self.queue.claim_artifact_archive(job["job_id"]))
        self.assertFalse(self.queue.claim_artifact_archive(job["job_id"]))
        self.queue.set_artifact_archive(job["job_id"], "failed", error="retry")
        self.assertTrue(self.queue.claim_artifact_archive(job["job_id"]))

    def test_rejects_absolute_and_traversing_output_paths(self):
        for output in ("/tmp/result.pt", "../result.pt"):
            with self.assertRaisesRegex(ValueError, "safe relative path"):
                self.queue.submit({
                    "name": "unsafe", "command": ["true"],
                    "working_directory": "/tmp", "outputs": [output],
                })

    def test_scheduler_once_returns_when_no_job_is_feasible(self):
        result = scheduler_loop(
            {"nodes": {}}, self.queue.database, interval=1, stop_when_idle=True
        )
        self.assertEqual(result["status"], "no_feasible_job")


if __name__ == "__main__":
    unittest.main()
