import contextlib
import io
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from multiserver.jobs import JobQueue
from multiserver.cli import prepare_worker_inputs, refresh_job, run_next_job, scheduler_loop


class JobQueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.queue = JobQueue(self.temp.name + "/jobs.sqlite3")

    def tearDown(self):
        self.temp.cleanup()

    def test_source_input_cache_cleanup_is_reconciled_after_terminal_state(self):
        job = self.queue.submit({
            "name": "source-backed", "source_inputs": [
                {"name": "events", "node_id": "source", "path": "/data/events.h5"},
            ],
        })
        node = {
            "status": "online", "cpu_count": 4,
            "memory": {"MemAvailable": 4 * 1024 ** 3},
            "disks": [{"available_bytes": 10 * 1024 ** 3}], "gpus": [],
        }
        reserved = self.queue.reserve_next({"worker": node})
        self.queue.start(job["job_id"], "worker", 123, "/tmp/state", "/tmp/log")
        terminal = self.queue.finish(job["job_id"], "succeeded")
        self.assertEqual(terminal["source_input_cleanup_status"], "pending")
        candidates = self.queue.list_reconciliation_candidates()
        self.assertIn(job["job_id"], [item["job_id"] for item in candidates])
        cleaned = self.queue.set_source_input_cleanup(
            job["job_id"], "cleaned", receipt={"deleted": True},
        )
        self.assertEqual(cleaned["source_input_cleanup_receipt"]["deleted"], True)
        self.assertNotIn(job["job_id"], [item["job_id"] for item in self.queue.list_reconciliation_candidates()])

    def test_reserved_gpu_indices_are_visible_until_job_finishes(self):
        cluster = {
            "node-a": {
                "status": "online", "cpu_count": 8,
                "memory": {"MemAvailable": 8 * 1024 ** 3},
                "disks": [{"available_bytes": 20 * 1024 ** 3}],
                "gpus": [{
                    "index": 2, "uuid": "gpu-2", "name": "RTX 3090",
                    "memory_total_mib": 24576, "memory_used_mib": 0,
                    "utilization_percent": 0,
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

    def test_queued_gpu_job_falls_back_when_first_allowed_node_is_offline(self):
        def node(status):
            return {
                "status": status, "cpu_count": 8,
                "memory": {"MemAvailable": 8 * 1024 ** 3},
                "disks": [{"available_bytes": 20 * 1024 ** 3}],
                "gpus": [{
                    "index": 0, "uuid": "gpu-0", "name": "RTX 3090",
                    "memory_total_mib": 24576, "utilization_percent": 0,
                }],
            }

        job = self.queue.submit({
            "name": "fallback-job",
            "resources": {"gpu_count": 1, "gpu_type": "RTX 3090",
                          "node_restrictions": ["36", "43"]},
        })
        reserved = self.queue.reserve_next({"36": node("offline"), "43": node("online")})
        self.assertEqual(reserved["job_id"], job["job_id"])
        self.assertEqual(reserved["assigned_node"], "43")

    def test_scheduler_requires_declared_runtime_environment(self):
        def node():
            return {
                "status": "online", "cpu_count": 8,
                "memory": {"MemAvailable": 8 * 1024 ** 3},
                "disks": [{"available_bytes": 20 * 1024 ** 3}],
                "gpus": [], "gpu_processes": [],
            }

        job = self.queue.submit({
            "name": "environment-bound",
            "required_environment": "frb-py310-cuda12",
        })
        cluster = {"node-a": node(), "node-b": node()}
        self.assertIsNone(self.queue.reserve_next(cluster, environment_launchers={
            "node-a": {"other-environment": ["conda", "run", "-n", "other"]},
        }))
        reserved = self.queue.reserve_next(cluster, environment_launchers={
            "node-a": {"other-environment": ["conda", "run", "-n", "other"]},
            "node-b": {"frb-py310-cuda12": ["conda", "run", "-n", "frb-py310-cuda12"]},
        })
        self.assertEqual(reserved["job_id"], job["job_id"])
        self.assertEqual(reserved["assigned_node"], "node-b")
        self.assertEqual(reserved["environment_command"], [
            "conda", "run", "-n", "frb-py310-cuda12",
        ])
        restarted_queue = JobQueue(self.queue.database)
        persisted = restarted_queue.get(job["job_id"])
        self.assertEqual(persisted["environment_command"], reserved["environment_command"])

    def test_required_runtime_environment_rejects_malformed_id(self):
        with self.assertRaisesRegex(ValueError, "valid environment ID"):
            self.queue.submit({"name": "bad-environment", "required_environment": "CUDA 12"})

    def test_run_next_prepends_the_reserved_environment_for_ssh_workers(self):
        job = self.queue.submit({
            "name": "ssh-environment", "command": ["python", "train.py"],
            "working_directory": "/tmp", "required_environment": "frb-py310",
        })
        cluster = {"node-a": {
            "status": "online", "cpu_count": 8,
            "memory": {"MemAvailable": 8 * 1024 ** 3},
            "disks": [{"available_bytes": 20 * 1024 ** 3}],
            "gpus": [], "gpu_processes": [],
        }}
        config = {"nodes": {"node-a": {
            "ssh_host": "worker-a", "audit_paths": ["/tmp"],
            "environments": {"frb-py310": ["conda", "run", "-n", "frb-py310"]},
        }}}
        with patch("multiserver.cli.cluster_status", return_value=cluster):
            with patch("multiserver.cli.call_endpoint", return_value={
                "worker_pid": 123, "state_path": "/tmp/job.json", "log_path": "/tmp/job.log",
            }) as endpoint:
                result = run_next_job(config, self.queue)
        self.assertEqual(result["job_id"], job["job_id"])
        self.assertEqual(endpoint.call_args.kwargs["command"], [
            "conda", "run", "-n", "frb-py310", "python", "train.py",
        ])
        self.assertEqual(result["spec"]["command"], ["python", "train.py"])
        self.assertEqual(result["environment_command"], ["conda", "run", "-n", "frb-py310"])

    def test_run_next_stages_source_inputs_for_weft_workers(self):
        job = self.queue.submit({
            "name": "weft-source-input", "command": ["python", "train.py"],
            "working_directory": "/tmp", "source_inputs": [
                {"name": "events", "node_id": "source", "path": "/data/events.h5"},
            ],
        })
        cluster = {"node-a": {
            "status": "online", "cpu_count": 8,
            "memory": {"MemAvailable": 8 * 1024 ** 3},
            "disks": [{"available_bytes": 20 * 1024 ** 3}],
            "gpus": [], "gpu_processes": [],
        }}
        config = {
            "scheduler": {"backend": "weft"},
            "nodes": {
                "node-a": {"ssh_host": "worker-a", "weft_host": "worker-a", "audit_paths": ["/tmp"]},
                "source": {"ssh_host": "source-host", "asset_source_roots": ["/data"]},
            },
        }
        with patch("multiserver.cli.cluster_status", return_value=cluster):
            with patch("multiserver.cli.prepare_worker_source_inputs", return_value=(
                {"events": "/cache/job/events.h5"}, [{"name": "events"}],
            )) as prepare:
                with patch("multiserver.cli.WeftBackend") as backend:
                    backend.return_value.submit.return_value = {"job_id": "wj89"}
                    result = run_next_job(config, self.queue)
        self.assertEqual(result["job_id"], job["job_id"])
        prepare.assert_called_once()
        submitted_spec = backend.return_value.submit.call_args.args[0]
        self.assertEqual(json.loads(submitted_spec["env"]["MULTISERVER_INPUTS_JSON"]), {
            "events": "/cache/job/events.h5",
        })
        self.assertEqual(result["source_input_manifest"], [{"name": "events"}])
        self.assertEqual(result["source_input_cleanup_status"], "pending")

    def test_run_next_cleans_staged_weft_inputs_when_submission_fails(self):
        job = self.queue.submit({
            "name": "weft-source-input-submit-failure", "command": ["python", "train.py"],
            "working_directory": "/tmp", "source_inputs": [
                {"name": "events", "node_id": "source", "path": "/data/events.h5"},
            ],
        })
        cluster = {"node-a": {
            "status": "online", "cpu_count": 8,
            "memory": {"MemAvailable": 8 * 1024 ** 3},
            "disks": [{"available_bytes": 20 * 1024 ** 3}],
            "gpus": [], "gpu_processes": [],
        }}
        config = {
            "scheduler": {"backend": "weft"},
            "nodes": {
                "node-a": {"ssh_host": "worker-a", "weft_host": "worker-a", "audit_paths": ["/tmp"]},
                "source": {"ssh_host": "source-host", "asset_source_roots": ["/data"]},
            },
        }
        with patch("multiserver.cli.cluster_status", return_value=cluster):
            with patch("multiserver.cli.prepare_worker_source_inputs", return_value=(
                {"events": "/cache/job/events.h5"}, [{"name": "events"}],
            )):
                with patch("multiserver.cli.cleanup_worker_source_inputs", return_value={
                    "status": "cleaned", "deleted": True,
                }) as cleanup:
                    with patch("multiserver.cli.WeftBackend") as backend:
                        backend.return_value.submit.side_effect = RuntimeError("weft rejected")
                        with self.assertRaisesRegex(RuntimeError, "weft rejected"):
                            run_next_job(config, self.queue)
        cleanup.assert_called_once()
        failed = self.queue.get(job["job_id"])
        self.assertEqual(failed["state"], "failed")
        self.assertEqual(failed["source_input_cleanup_status"], "cleaned")

    def test_retains_staged_inputs_if_accepted_weft_job_cannot_be_recorded(self):
        job = self.queue.submit({
            "name": "weft-source-input-start-failure", "command": ["python", "train.py"],
            "working_directory": "/tmp", "source_inputs": [
                {"name": "events", "node_id": "source", "path": "/data/events.h5"},
            ],
        })
        cluster = {"node-a": {
            "status": "online", "cpu_count": 8,
            "memory": {"MemAvailable": 8 * 1024 ** 3},
            "disks": [{"available_bytes": 20 * 1024 ** 3}],
            "gpus": [], "gpu_processes": [],
        }}
        config = {
            "scheduler": {"backend": "weft"},
            "nodes": {
                "node-a": {"ssh_host": "worker-a", "weft_host": "worker-a", "audit_paths": ["/tmp"]},
                "source": {"ssh_host": "source-host", "asset_source_roots": ["/data"]},
            },
        }
        with patch("multiserver.cli.cluster_status", return_value=cluster):
            with patch("multiserver.cli.prepare_worker_source_inputs", return_value=(
                {"events": "/cache/job/events.h5"}, [{"name": "events"}],
            )):
                with patch("multiserver.cli.cleanup_worker_source_inputs") as cleanup:
                    with patch("multiserver.cli.WeftBackend") as backend:
                        backend.return_value.submit.return_value = {"job_id": "wj90"}
                        with patch.object(self.queue, "start", side_effect=RuntimeError("queue write failed")):
                            with self.assertRaisesRegex(RuntimeError, "queue write failed"):
                                run_next_job(config, self.queue)
        cleanup.assert_not_called()
        failed = self.queue.get(job["job_id"])
        self.assertEqual(failed["state"], "failed")
        self.assertEqual(failed["source_input_cleanup_status"], "not_requested")
        self.assertIn("retain staged inputs", failed["source_input_cleanup_error"])
        backend.return_value.cancel.assert_called_once_with("wj90")

    def test_run_next_prepends_the_reserved_environment_for_weft_workers(self):
        job = self.queue.submit({
            "name": "weft-environment", "command": ["python", "train.py"],
            "working_directory": "/tmp", "required_environment": "frb-py310",
        })
        cluster = {"node-a": {
            "status": "online", "cpu_count": 8,
            "memory": {"MemAvailable": 8 * 1024 ** 3},
            "disks": [{"available_bytes": 20 * 1024 ** 3}],
            "gpus": [], "gpu_processes": [],
        }}
        config = {
            "scheduler": {"backend": "weft"},
            "nodes": {"node-a": {
                "ssh_host": "worker-a", "weft_host": "worker-a", "audit_paths": ["/tmp"],
                "environments": {"frb-py310": ["conda", "run", "-n", "frb-py310"]},
            }},
        }
        with patch("multiserver.cli.cluster_status", return_value=cluster):
            with patch("multiserver.cli.WeftBackend") as backend:
                backend.return_value.submit.return_value = {"job_id": "wj88"}
                result = run_next_job(config, self.queue)
        self.assertEqual(result["job_id"], job["job_id"])
        submitted_spec = backend.return_value.submit.call_args.args[0]
        self.assertEqual(submitted_spec["command"], [
            "conda", "run", "-n", "frb-py310", "python", "train.py",
        ])
        self.assertEqual(result["spec"]["command"], ["python", "train.py"])

    def test_cache_lease_is_released_when_job_finishes(self):
        checksum = "a" * 64
        job = self.queue.submit({"name": "cache-user"})
        with self.queue._connect() as connection:
            connection.execute(
                "UPDATE jobs SET assigned_node='node-a' WHERE job_id=?", (job["job_id"],)
            )
        active = self.queue.acquire_cache_leases(
            job["job_id"], "node-a", {"weights-v1": f"/cache/{checksum}/weights.pt"}
        )
        self.assertEqual(active[0]["state"], "active")
        self.queue.start(job["job_id"], "node-a", 123, "/tmp/state", "/tmp/log")
        released = self.queue.finish(job["job_id"], "succeeded")
        self.assertEqual(released["state"], "succeeded")
        lease = self.queue.cache_leases(job["job_id"])[0]
        self.assertEqual(lease["state"], "released")
        self.assertIsNotNone(lease["released_at"])

    def test_cache_lease_is_released_when_worker_launch_fails(self):
        checksum = "b" * 64
        job = self.queue.submit({"name": "cache-user"})
        with self.queue._connect() as connection:
            connection.execute(
                "UPDATE jobs SET assigned_node='node-a' WHERE job_id=?", (job["job_id"],)
            )
        self.queue.acquire_cache_leases(
            job["job_id"], "node-a", {"weights-v1": f"/cache/{checksum}/weights.pt"}
        )
        failed = self.queue.fail_launch(job["job_id"], "worker unavailable")
        self.assertEqual(failed["state"], "failed")
        self.assertEqual(self.queue.cache_leases(job["job_id"])[0]["state"], "released")

    def test_experiment_search_filters_persisted_configuration_without_wildcards(self):
        revision = "a" * 40
        first = self.queue.submit({
            "name": "FRB baseline_01", "project": "frb",
            "dataset_version": "d442f-v2", "git_revision": revision,
            "seed": 7,
        })
        self.queue.submit({
            "name": "FRB baselineX01", "project": "frb",
            "dataset_version": "d442f-v1", "git_revision": "b" * 40,
            "seed": 8,
        })
        with self.queue._connect() as connection:
            connection.execute(
                "UPDATE jobs SET assigned_node='43' WHERE job_id=?", (first["job_id"],)
            )
        self.queue.start(first["job_id"], "43", 123, "/tmp/state", "/tmp/log")

        found = self.queue.list(
            query="BASELINE_01", project_id="frb", state="running",
            dataset_version="d442f-v2", git_revision=revision, seed=7,
            node_id="43",
        )

        self.assertEqual([job["job_id"] for job in found], [first["job_id"]])
        self.assertEqual(self.queue.list(query="%"), [])
        self.assertEqual(len(self.queue.list(query="   ")), 2)
        with self.assertRaisesRegex(ValueError, "seed must be an integer"):
            self.queue.list(seed=True)

    def test_submit_persists_spec_and_state(self):
        job = self.queue.submit({"name": "pilot", "resources": {"gpu_count": 2}})
        self.assertEqual(job["state"], "queued")
        self.assertEqual(self.queue.get(job["job_id"])["spec"]["name"], "pilot")

    def test_priority_orders_feasible_jobs_and_preserves_fifo_ties(self):
        low = self.queue.submit({"name": "low"})
        high_first = self.queue.submit({"name": "high-first", "priority": 20})
        high_second = self.queue.submit({"name": "high-second", "priority": 20})
        with self.queue._connect() as connection:
            connection.execute("UPDATE jobs SET created_at=1 WHERE job_id=?", (low["job_id"],))
            connection.execute("UPDATE jobs SET created_at=2 WHERE job_id=?", (high_first["job_id"],))
            connection.execute("UPDATE jobs SET created_at=3 WHERE job_id=?", (high_second["job_id"],))
        cluster = {"node-a": {
            "status": "online", "cpu_count": 8,
            "memory": {"MemAvailable": 8 * 1024 ** 3},
            "disks": [{"available_bytes": 20 * 1024 ** 3}],
            "gpus": [], "gpu_processes": [],
        }}
        selected = [self.queue.reserve_next(cluster)["job_id"] for _ in range(3)]
        self.assertEqual(selected, [high_first["job_id"], high_second["job_id"], low["job_id"]])
        self.assertEqual(self.queue.get(low["job_id"])["spec"]["priority"], 0)

    def test_unavailable_high_priority_job_yields_to_feasible_job(self):
        waiting = self.queue.submit({
            "name": "needs-gpu", "priority": 50,
            "resources": {"gpu_count": 1},
        })
        feasible = self.queue.submit({"name": "cpu-only", "priority": 0})
        cluster = {"node-a": {
            "status": "online", "cpu_count": 8,
            "memory": {"MemAvailable": 8 * 1024 ** 3},
            "disks": [{"available_bytes": 20 * 1024 ** 3}],
            "gpus": [], "gpu_processes": [],
        }}
        self.assertEqual(self.queue.reserve_next(cluster)["job_id"], feasible["job_id"])
        self.assertIsNone(self.queue.reserve_next(cluster))
        self.assertEqual(self.queue.get(waiting["job_id"])["state"], "queued")

    def test_priority_migration_defaults_existing_jobs_to_zero(self):
        import json
        import sqlite3
        import time

        database = self.temp.name + "/legacy.sqlite3"
        with sqlite3.connect(database) as connection:
            connection.execute("""CREATE TABLE jobs (
                job_id TEXT PRIMARY KEY, parent_job_id TEXT, name TEXT NOT NULL,
                spec_json TEXT NOT NULL, state TEXT NOT NULL, created_at REAL NOT NULL,
                updated_at REAL NOT NULL, assigned_node TEXT, worker_pid INTEGER, error TEXT
            )""")
            connection.execute(
                "INSERT INTO jobs(job_id,name,spec_json,state,created_at,updated_at) VALUES(?,?,?,?,?,?)",
                ("legacy-job", "legacy", json.dumps({"name": "legacy"}), "queued", time.time(), time.time()),
            )
        migrated = JobQueue(database)
        job = migrated.get("legacy-job")
        self.assertEqual(job["priority"], 0)
        cluster = {"node-a": {
            "status": "online", "cpu_count": 8,
            "memory": {"MemAvailable": 8 * 1024 ** 3},
            "disks": [{"available_bytes": 20 * 1024 ** 3}],
            "gpus": [], "gpu_processes": [],
        }}
        self.assertEqual(migrated.reserve_next(cluster)["job_id"], "legacy-job")

    def test_failed_job_skips_requested_post_archive_cleanup(self):
        job = self.queue.submit({"name": "failed-cleanup", "cleanup_paths": ["tmp/file.out"]})
        with self.queue._connect() as connection:
            connection.execute("UPDATE jobs SET assigned_node='node-a' WHERE job_id=?", (job["job_id"],))
        self.queue.start(
            job["job_id"], "node-a", 123, "/tmp/state", "/tmp/log",
            cleanup_status="pending",
        )
        finished = self.queue.finish(job["job_id"], "failed", error="training failed")
        self.assertEqual(finished["cleanup_status"], "skipped")
        self.assertEqual(finished["cleanup_error"], "job did not succeed")

    def test_cleanup_protects_source_inputs_used_by_active_jobs(self):
        job = self.queue.submit({
            "name": "produce-input", "working_directory": "/srv/project",
            "outputs": ["data/events.h5"],
        })
        consumer = self.queue.submit({
            "name": "consume-input", "source_inputs": [{
                "name": "events", "node_id": "node-a", "path": "/srv/project/data",
            }],
        })
        with self.queue._connect() as connection:
            connection.execute(
                "UPDATE jobs SET state='running',assigned_node='node-a' WHERE job_id=?",
                (consumer["job_id"],),
            )
        references = self.queue.cleanup_references(
            job["job_id"], "node-a", ["/srv/project/data/events.h5"],
        )
        self.assertEqual(references, [{
            "job_id": consumer["job_id"], "reason": "active source input reference",
        }])

    def test_cleanup_paths_must_be_unique_safe_relative_paths(self):
        valid = self.queue.submit({
            "name": "temporary-output", "cleanup_paths": ["tmp/result.json"],
        })
        self.assertEqual(valid["spec"]["cleanup_paths"], ["tmp/result.json"])
        for paths in (["../outside"], ["/tmp/outside"], ["same", "same"], ["."]):
            with self.subTest(paths=paths), self.assertRaisesRegex(ValueError, "cleanup"):
                self.queue.submit({"name": "invalid-cleanup", "cleanup_paths": paths})

    def test_priority_must_be_a_bounded_integer(self):
        for value in (True, 1001, -1001, "high"):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "priority"):
                self.queue.submit({"name": "invalid-priority", "priority": value})

    def test_cancel_only_changes_queued_jobs(self):
        job = self.queue.submit({"name": "pilot"})
        self.assertEqual(self.queue.cancel(job["job_id"])["state"], "cancelled")
        with self.assertRaisesRegex(ValueError, "Only queued jobs"):
            self.queue.cancel(job["job_id"])

    def test_retry_can_override_resource_constraints_and_preserves_attempt_lineage(self):
        job = self.queue.submit({
            "name": "oom-run", "resources": {"gpu_count": 1, "node_restrictions": ["37"]},
        })
        with self.queue._connect() as connection:
            connection.execute("UPDATE jobs SET state='failed' WHERE job_id=?", (job["job_id"],))
        retried = self.queue.retry(job["job_id"], resource_overrides={
            "node_restrictions": ["43", "bed0"], "gpu_type": "RTX 3090",
        })
        self.assertEqual(retried["parent_job_id"], job["job_id"])
        self.assertEqual(retried["spec"]["resources"], {
            "gpu_count": 1, "node_restrictions": ["43", "bed0"], "gpu_type": "RTX 3090",
        })
        self.assertEqual(self.queue.get(job["job_id"])["spec"]["resources"]["node_restrictions"], ["37"])

    def test_retry_links_new_attempt(self):
        job = self.queue.submit({"name": "pilot"})
        with self.queue._connect() as connection:
            connection.execute("UPDATE jobs SET state='failed' WHERE job_id=?", (job["job_id"],))
        retry = self.queue.retry(job["job_id"])
        self.assertEqual(retry["parent_job_id"], job["job_id"])
        self.assertEqual(retry["state"], "queued")

    def test_local_worker_prefetches_assets_without_ssh(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            launcher = root / "fetch_asset.py"
            launcher.write_text(
                "#!" + sys.executable + "\n"
                "import json, pathlib, sys\n"
                "asset_id = sys.argv[1]\n"
                "cache = pathlib.Path(sys.argv[sys.argv.index('--cache') + 1])\n"
                "path = cache / asset_id / 'payload.bin'\n"
                "path.parent.mkdir(parents=True, exist_ok=True)\n"
                "path.write_bytes(b'cached asset')\n"
                "print(json.dumps({'asset_id': asset_id, 'path': str(path)}))\n"
            )
            launcher.chmod(0o755)
            cache = root / "cache"
            node = {
                "worker_fetch_launcher": str(launcher),
                "worker_asset_cache": str(cache),
            }

            paths = prepare_worker_inputs(
                {"input_locations": {}}, node, {"inputs": ["asset-v1"]},
            )

            cached_path = Path(paths["asset-v1"])
            self.assertTrue(cached_path.is_file())
            self.assertEqual(cached_path.read_bytes(), b"cached asset")
            self.assertIn(cache.resolve(), cached_path.parents)

    @patch("multiserver.cli.cluster_status")
    def test_scheduler_runs_local_node_without_ssh_host_key(self, read_cluster):
        with tempfile.TemporaryDirectory() as working_directory:
            state_directory = str(Path(working_directory) / "worker-state")
            job = self.queue.submit({
                "name": "local-control-node-job",
                "command": [sys.executable, "-c", "print('local-worker-ok')"],
                "working_directory": working_directory,
                "resources": {"node_restrictions": ["45"]},
            })
            read_cluster.return_value = {"45": {
                "status": "online", "cpu_count": 8,
                "memory": {"MemAvailable": 8 * 1024 ** 3},
                "disks": [{"available_bytes": 20 * 1024 ** 3}],
                "gpus": [], "gpu_processes": [],
            }}
            config = {"nodes": {"45": {
                "audit_paths": [working_directory], "worker_state_dir": state_directory,
            }}}

            started = run_next_job(config, self.queue)
            state_path = Path(started["remote_state_path"])
            deadline = time.monotonic() + 5
            remote_state = {}
            while time.monotonic() < deadline:
                if state_path.is_file():
                    remote_state = json.loads(state_path.read_text())
                    if remote_state.get("status") in ("succeeded", "failed", "cancelled"):
                        break
                time.sleep(0.02)

            current = refresh_job(config, self.queue, self.queue.get(job["job_id"]))
            self.assertEqual(remote_state.get("status"), "succeeded", remote_state)
            self.assertEqual(current["state"], "succeeded", current)
            self.assertIn("local-worker-ok", Path(started["log_path"]).read_text())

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

    @patch("multiserver.cli.prepare_worker_inputs")
    @patch("multiserver.cli.call_endpoint")
    @patch("multiserver.cli.cluster_status")
    def test_scheduler_creates_cache_lease_before_launch(self, read_cluster, call_worker, prefetch):
        checksum = "c" * 64
        job = self.queue.submit({
            "name": "uses-cache", "inputs": ["weights-v1"],
            "command": ["python", "train.py"], "working_directory": "/tmp/project",
        })
        read_cluster.return_value = {"node-a": {
            "status": "online", "cpu_count": 8,
            "memory": {"MemAvailable": 8 * 1024 ** 3},
            "disks": [{"available_bytes": 20 * 1024 ** 3}],
            "gpus": [], "gpu_processes": [],
        }}
        prefetch.return_value = {"weights-v1": f"/cache/{checksum}/weights.pt"}
        call_worker.return_value = {
            "worker_pid": 321, "state_path": "/tmp/job.json", "log_path": "/tmp/job.log",
        }
        config = {"nodes": {"node-a": {"ssh_host": "node-a", "worker_fetch_launcher": "/opt/fetch"}}}

        started = run_next_job(config, self.queue)

        self.assertEqual(started["state"], "running")
        lease = self.queue.cache_leases(job["job_id"], active_only=True)
        self.assertEqual(len(lease), 1)
        self.assertEqual(lease[0]["node_id"], "node-a")
        self.assertEqual(lease[0]["cache_path"], f"/cache/{checksum}/weights.pt")

    def test_git_revision_must_be_a_full_commit_id(self):
        with self.assertRaisesRegex(ValueError, "full Git commit ID"):
            self.queue.submit({"name": "bad-source", "git_revision": "abc123"})
        revision = "a" * 40
        job = self.queue.submit({"name": "pinned-source", "git_revision": revision})
        self.assertEqual(job["spec"]["git_revision"], revision)

    def test_rejects_invalid_resource_request(self):
        for value in (-1, True):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "non-negative integer"):
                self.queue.submit({"name": "pilot", "resources": {"gpu_count": value}})
        with self.assertRaisesRegex(ValueError, "node_restrictions"):
            self.queue.submit({"name": "pilot", "resources": {"node_restrictions": "43"}})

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
                    {"index": 1, "uuid": "gpu-1", "name": "A100", "memory_total_mib": 40000, "memory_used_mib": 0, "utilization_percent": 0},
                ],
                "gpu_processes": [{"gpu_uuid": "gpu-0", "pid": 10}],
            }
        }
        self.queue.submit({"name": "first", "resources": {"gpu_count": 1, "gpu_type": "A100"}})
        self.queue.submit({"name": "second", "resources": {"gpu_count": 1, "gpu_type": "A100"}})
        first = self.queue.reserve_next(cluster)
        self.assertEqual(first["reserved_gpu_indices"], [1])
        self.assertIsNone(self.queue.reserve_next(cluster))

    def test_low_utilization_external_gpu_can_be_shared_without_memory_requirement(self):
        cluster = {"node-a": {
            "status": "online", "cpu_count": 8,
            "memory": {"MemAvailable": 8 * 1024 ** 3},
            "disks": [{"available_bytes": 20 * 1024 ** 3}],
            "gpus": [{"index": 0, "uuid": "gpu-0", "name": "A100",
                      "memory_total_mib": 40000, "memory_used_mib": 10000,
                      "utilization_percent": 5}],
            "gpu_processes": [],
        }}
        self.queue.submit({"name": "share", "resources": {"gpu_count": 1}})
        result = self.queue.reserve_next(cluster)
        self.assertEqual(result["reserved_gpu_indices"], [0])

    def test_external_gpu_sharing_uses_utilization_without_vram_gate(self):
        def cluster(utilization, used_memory=10000):
            return {"node-a": {
                "status": "online", "cpu_count": 8,
                "memory": {"MemAvailable": 8 * 1024 ** 3},
                "disks": [{"available_bytes": 20 * 1024 ** 3}],
                "gpus": [{"index": 0, "uuid": "gpu-0", "name": "A100",
                          "memory_total_mib": 40000, "memory_used_mib": used_memory,
                          "utilization_percent": utilization}],
                "gpu_processes": [],
            }}
        cases = (
            (50, 10000, False),
            (80, 10000, False),
            (5, 30000, True),
            (5, 10000, True),
        )
        for index, (utilization, used_memory, should_assign) in enumerate(cases):
            with self.subTest(utilization=utilization, used_memory=used_memory):
                queue = JobQueue(self.temp.name + f"/jobs-share-{index}.sqlite3")
                queue.submit({"name": "share", "resources": {"gpu_count": 1}})
                result = queue.reserve_next(cluster(utilization, used_memory))
                self.assertEqual(result is not None, should_assign)

        queue = JobQueue(self.temp.name + "/jobs-high-utilization-no-process.sqlite3")
        queue.submit({"name": "busy-gpu", "resources": {"gpu_count": 1}})
        high_utilization_gpu = cluster(75, 0)
        self.assertIsNone(queue.reserve_next(high_utilization_gpu))

        queue = JobQueue(self.temp.name + "/jobs-missing-utilization.sqlite3")
        queue.submit({"name": "unknown-gpu", "resources": {"gpu_count": 1}})
        unknown_utilization_gpu = cluster(0, 0)
        unknown_utilization_gpu["node-a"]["gpus"][0]["utilization_percent"] = None
        self.assertIsNone(queue.reserve_next(unknown_utilization_gpu))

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

    def test_mlflow_updates_do_not_extend_artifact_archive_lease(self):
        job = self.queue.submit({"name": "archive-lease-mlflow", "outputs": ["metrics.json"]})
        with self.queue._connect() as connection:
            connection.execute("UPDATE jobs SET state='succeeded' WHERE job_id=?", (job["job_id"],))
        self.assertTrue(self.queue.claim_artifact_archive(job["job_id"]))
        uploading = self.queue.set_artifact_archive(job["job_id"], "uploading")
        self.queue.set_mlflow_sync(job["job_id"], "pending")
        self.assertFalse(self.queue.claim_artifact_archive(job["job_id"]))
        with self.queue._connect() as connection:
            connection.execute(
                "UPDATE jobs SET artifact_archive_updated_at=?,updated_at=? WHERE job_id=?",
                (time.time() - 901, time.time(), job["job_id"]),
            )
        self.assertTrue(self.queue.claim_artifact_archive(job["job_id"]))
        self.assertEqual(uploading["artifact_archive_status"], "uploading")

    def test_rejects_absolute_and_traversing_output_paths(self):
        for output in ("/tmp/result.pt", "../result.pt"):
            with self.assertRaisesRegex(ValueError, "safe relative path"):
                self.queue.submit({
                    "name": "unsafe", "command": ["true"],
                    "working_directory": "/tmp", "outputs": [output],
                })

    def test_reconciliation_candidates_filter_terminal_work_and_include_snapshots(self):
        running = self.queue.submit({"name": "running"})
        archived = self.queue.submit({"name": "archive-pending", "outputs": ["metrics.json"]})
        snapshot = self.queue.submit({"name": "snapshot-cleanup"})
        finished = self.queue.submit({"name": "finished-no-followup"})
        failed = self.queue.submit({"name": "failed-mlflow"})
        with self.queue._connect() as connection:
            connection.executemany(
                "UPDATE jobs SET state=? WHERE job_id=?",
                [
                    ("running", running["job_id"]),
                    ("succeeded", archived["job_id"]),
                    ("succeeded", snapshot["job_id"]),
                    ("succeeded", finished["job_id"]),
                    ("failed", failed["job_id"]),
                ],
            )
            connection.execute(
                "UPDATE jobs SET source_snapshot_path=?,source_snapshot_status='ready' WHERE job_id=?",
                ("/worker/snapshots/job", snapshot["job_id"]),
            )
            connection.execute(
                "UPDATE jobs SET mlflow_status='synced' WHERE job_id=?",
                (finished["job_id"],),
            )
        without_mlflow = {
            job["job_id"] for job in self.queue.list_reconciliation_candidates()
        }
        self.assertEqual(without_mlflow, {
            running["job_id"], archived["job_id"], snapshot["job_id"],
        })
        with_mlflow = {
            job["job_id"] for job in self.queue.list_reconciliation_candidates(include_mlflow=True)
        }
        self.assertIn(failed["job_id"], with_mlflow)
        self.assertNotIn(finished["job_id"], with_mlflow)

    def test_reconciliation_checkpoint_rotates_old_running_jobs(self):
        first = self.queue.submit({"name": "first-running"})
        second = self.queue.submit({"name": "second-running"})
        with self.queue._connect() as connection:
            connection.executemany(
                "UPDATE jobs SET state='running' WHERE job_id=?",
                [(first["job_id"],), (second["job_id"],)],
            )
        selected = self.queue.list_reconciliation_candidates(limit=1)[0]
        self.queue.mark_reconciled(selected["job_id"], reconciled_at=9_999_999_999)
        next_selected = self.queue.list_reconciliation_candidates(limit=1)[0]
        self.assertNotEqual(next_selected["job_id"], selected["job_id"])

    def test_scheduler_launches_queued_work_before_terminal_cleanup(self):
        terminal = self.queue.submit({
            "name": "terminal-cleanup", "source_inputs": [{
                "name": "events", "node_id": "source", "path": "/archive/events.h5",
            }],
        })
        self.queue.reserve_next({"worker": {
            "status": "online", "cpu_count": 4,
            "memory": {"MemAvailable": 4096},
            "disks": [{"available_bytes": 4096}], "gpus": [],
        }})
        self.queue.start(terminal["job_id"], "worker", 123, "/tmp/state", "/tmp/log")
        self.queue.finish(terminal["job_id"], "failed")

        class StopScheduler(Exception):
            pass

        with patch("multiserver.cli.run_next_job", side_effect=[
            {"state": "running", "job_id": "new-job", "assigned_node": "worker"},
            StopScheduler(),
        ]):
            with patch("multiserver.cli.refresh_job") as refresh:
                with contextlib.redirect_stdout(io.StringIO()):
                    with self.assertRaises(StopScheduler):
                        scheduler_loop({"nodes": {}}, self.queue.database, interval=1)
        refresh.assert_not_called()
        self.assertEqual(self.queue.get(terminal["job_id"])["source_input_cleanup_status"], "pending")

    def test_scheduler_continues_after_a_worker_reconciliation_error(self):
        jobs = [self.queue.submit({"name": "running-" + str(index)}) for index in range(2)]
        with self.queue._connect() as connection:
            connection.executemany(
                "UPDATE jobs SET state='running' WHERE job_id=?",
                [(job["job_id"],) for job in jobs],
            )
        with contextlib.redirect_stderr(io.StringIO()):
            with patch("multiserver.cli.refresh_job", side_effect=RuntimeError("worker unavailable")) as refresh:
                with patch("multiserver.cli.run_next_job", return_value={"status": "no_feasible_job"}):
                    result = scheduler_loop(
                        {"nodes": {}}, self.queue.database, interval=1, stop_when_idle=True,
                    )
        self.assertEqual(result["status"], "no_feasible_job")
        self.assertEqual(refresh.call_count, 2)
        with self.queue._connect() as connection:
            checkpoints = connection.execute(
                "SELECT last_reconciled_at FROM jobs WHERE job_id IN (?,?)",
                (jobs[0]["job_id"], jobs[1]["job_id"]),
            ).fetchall()
        self.assertTrue(all(row[0] is not None for row in checkpoints))

    def test_weft_status_outage_keeps_running_job_out_of_queue(self):
        cluster = {"node-a": {
            "status": "online", "cpu_count": 8,
            "memory": {"MemAvailable": 8 * 1024 ** 3},
            "disks": [{"available_bytes": 20 * 1024 ** 3}],
            "gpus": [], "gpu_processes": [],
        }}
        job = self.queue.submit({
            "name": "weft-status-outage", "command": ["true"],
            "working_directory": "/tmp",
        })
        reserved = self.queue.reserve_next(cluster)
        self.assertEqual(reserved["job_id"], job["job_id"])
        started = self.queue.start(
            job["job_id"], "node-a", None, "weft:wj71", None,
            execution_backend="weft", backend_job_id="wj71",
        )
        another = self.queue.submit({"name": "independent-task"})

        with patch("multiserver.cli.WeftBackend") as backend:
            backend.return_value.status.side_effect = RuntimeError("worker unavailable")
            with self.assertRaisesRegex(RuntimeError, "worker unavailable"):
                refresh_job(
                    {"nodes": {"node-a": {"ssh_host": "node-a"}}},
                    self.queue, started,
                )

        retained = self.queue.get(job["job_id"])
        self.assertEqual(retained["state"], "running")
        self.assertEqual(retained["backend_job_id"], "wj71")
        self.assertEqual(self.queue.reserve_next(cluster)["job_id"], another["job_id"])
        self.assertEqual(self.queue.get(job["job_id"])["state"], "running")

    def test_weft_dead_status_fails_job_without_automatic_retry(self):
        cluster = {"node-a": {
            "status": "online", "cpu_count": 8,
            "memory": {"MemAvailable": 8 * 1024 ** 3},
            "disks": [{"available_bytes": 20 * 1024 ** 3}],
            "gpus": [], "gpu_processes": [],
        }}
        job = self.queue.submit({
            "name": "weft-dead-status", "command": ["true"],
            "working_directory": "/tmp",
        })
        reserved = self.queue.reserve_next(cluster)
        self.assertEqual(reserved["job_id"], job["job_id"])
        started = self.queue.start(
            job["job_id"], "node-a", None, "weft:wj72", None,
            execution_backend="weft", backend_job_id="wj72",
        )

        with patch("multiserver.cli.WeftBackend") as backend:
            backend.return_value.status.return_value = {
                "job_id": "wj72", "status": "dead",
            }
            result = refresh_job(
                {"nodes": {"node-a": {"ssh_host": "node-a"}}},
                self.queue, started,
            )

        self.assertEqual(result["state"], "failed")
        self.assertEqual(self.queue.reserve_next(cluster), None)
        retried = self.queue.retry(job["job_id"])
        self.assertNotEqual(retried["job_id"], job["job_id"])
        self.assertEqual(retried["parent_job_id"], job["job_id"])

    def test_scheduler_once_returns_when_no_job_is_feasible(self):
        result = scheduler_loop(
            {"nodes": {}}, self.queue.database, interval=1, stop_when_idle=True
        )
        self.assertEqual(result["status"], "no_feasible_job")


if __name__ == "__main__":
    unittest.main()
