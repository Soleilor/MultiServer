import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from multiserver.cli import automatic_output_cleanup_paths, node_for_job, refresh_job
from multiserver.jobs import JobQueue


class JobArchiveTests(unittest.TestCase):
    def test_remote_cleanup_root_does_not_need_to_exist_on_controller(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            queue = JobQueue(root / "state.sqlite3")
            remote_root = "/mnt/remote-only/multiserver-cleanup"
            job = queue.submit({
                "name": "remote-root-cleanup", "working_directory": remote_root + "/run",
                "command": ["true"], "cleanup_paths": ["scratch.tmp"],
            })
            with queue._connect() as connection:
                connection.execute(
                    "UPDATE jobs SET assigned_node='node-a' WHERE job_id=?", (job["job_id"],),
                )
            queue.start(job["job_id"], "node-a", 123, "/state", "/log", cleanup_status="pending")
            manifest = [{
                "relative_path": "scratch.tmp", "path": remote_root + "/run/scratch.tmp",
                "device": 1, "inode": 2, "size_bytes": 4, "mtime_ns": 5, "status": "ready",
            }]
            queue.finish(job["job_id"], "succeeded", cleanup_manifest=manifest)
            config = {"nodes": {"node-a": {
                "ssh_host": "node-a", "managed_temporary_roots": [remote_root],
            }}}
            with patch("multiserver.cli.call_endpoint", return_value={
                "results": [{"path": manifest[0]["path"], "deleted": True}], "deleted_count": 1,
            }) as endpoint:
                result = refresh_job(config, queue, queue.get(job["job_id"]))
            self.assertEqual(result["cleanup_status"], "cleaned")
            self.assertEqual(endpoint.call_args.args[1], "cleanup_job_files")
            self.assertEqual(endpoint.call_args.kwargs["allowed_roots"], [remote_root, remote_root + "/run"])

    def test_weft_cleanup_captures_manifest_after_success_and_cleans(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            queue = JobQueue(root / "state.sqlite3")
            job = queue.submit({
                "name": "weft-cleanup", "working_directory": str(root / "run"),
                "command": ["true"], "cleanup_paths": ["scratch.tmp"],
            })
            with queue._connect() as connection:
                connection.execute(
                    "UPDATE jobs SET state='running',assigned_node='node-a',execution_backend='weft',"
                    "backend_job_id='wj-clean',cleanup_status='pending' WHERE job_id=?", (job["job_id"],),
                )
            manifest = [{"relative_path": "scratch.tmp", "path": str(root / "run" / "scratch.tmp"),
                         "device": 1, "inode": 2, "size_bytes": 4, "mtime_ns": 5, "status": "ready"}]
            with patch("multiserver.cli.WeftBackend") as backend, patch("multiserver.cli.call_endpoint") as endpoint:
                backend.return_value.status.return_value = {"status": "completed"}
                endpoint.side_effect = [
                    {"manifest": manifest},
                    {"results": [{"path": manifest[0]["path"], "deleted": True}], "deleted_count": 1},
                ]
                result = refresh_job({"nodes": {"node-a": {
                    "ssh_host": "node-a", "managed_temporary_roots": [],
                }}}, queue, queue.get(job["job_id"]))
            self.assertEqual(result["cleanup_status"], "cleaned")
            self.assertEqual(endpoint.call_args_list[0].args[1], "capture_job_cleanup_manifest")
            self.assertEqual(endpoint.call_args_list[1].args[1], "cleanup_job_files")

    def test_weft_automatic_outputs_cleanup_without_managed_roots(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            queue = JobQueue(root / "state.sqlite3")
            job = queue.submit({
                "name": "weft-output-cleanup", "working_directory": str(root / "run"),
                "command": ["true"], "outputs": ["result.json"],
            })
            with queue._connect() as connection:
                connection.execute(
                    "UPDATE jobs SET state='running',assigned_node='node-a',execution_backend='weft',"
                    "backend_job_id='wj-output',cleanup_status='pending' WHERE job_id=?", (job["job_id"],),
                )
            manifest = [{"relative_path": "result.json", "path": str(root / "run" / "result.json"),
                         "device": 1, "inode": 2, "size_bytes": 4, "mtime_ns": 5, "status": "ready"}]
            with patch("multiserver.cli.WeftBackend") as backend, patch("multiserver.cli.archive_job_outputs") as archive, patch("multiserver.cli.AssetRegistry") as registry, patch("multiserver.cli.call_endpoint") as endpoint:
                backend.return_value.status.return_value = {"status": "completed"}
                def mark_archive_uploaded(*args, **kwargs):
                    return queue.set_artifact_archive(job["job_id"], "uploaded")
                archive.side_effect = mark_archive_uploaded
                registry.return_value.search.return_value = [{
                    "canonical_path": f"/archive/runs/job-{job['job_id']}/result.json",
                    "sha256": "a" * 64,
                }]
                endpoint.side_effect = [
                    {"manifest": manifest},
                    {"results": [{"path": manifest[0]["path"], "deleted": True}], "deleted_count": 1},
                ]
                with queue._connect() as connection:
                    connection.execute(
                        "UPDATE jobs SET artifact_archive_status='uploaded',artifact_run_id=? WHERE job_id=?",
                        ("job-" + job["job_id"], job["job_id"]),
                    )
                result = refresh_job({"nodes": {"node-a": {
                    "ssh_host": "node-a", "managed_temporary_roots": [],
                }}}, queue, queue.get(job["job_id"]))
            self.assertEqual(result["cleanup_status"], "cleaned", result.get("cleanup_error"))
            self.assertEqual(endpoint.call_args_list[0].kwargs["relative_paths"], ["result.json"])
            self.assertEqual(endpoint.call_args_list[1].kwargs["manifest"][0]["expected_sha256"], "a" * 64)
            self.assertEqual(endpoint.call_args_list[1].kwargs["allowed_roots"], [str(root / "run")])

    def test_declared_outputs_are_eligible_for_cleanup_in_task_working_directory(self):
        node = {"managed_temporary_roots": ["/tmp/multiserver"]}
        spec = {
            "working_directory": "/tmp/multiserver/run-1",
            "outputs": ["metrics.json", "nested/weights.pt"],
        }

        self.assertEqual(
            automatic_output_cleanup_paths(node, spec),
            ["metrics.json", "nested/weights.pt"],
        )
        self.assertEqual(automatic_output_cleanup_paths(node, {
            **spec, "working_directory": "/home/liq/project",
        }), ["metrics.json", "nested/weights.pt"])
        self.assertEqual(automatic_output_cleanup_paths(node, {
            **spec, "git_revision": "a" * 40,
        }), [])

    def test_configured_local_worker_is_valid_for_job_operations(self):
        node = node_for_job({"nodes": {"45": {"ssh_host": None}}}, {"assigned_node": "45"})
        self.assertIsNone(node["ssh_host"])
        with self.assertRaisesRegex(ValueError, "No configuration"):
            node_for_job({"nodes": {}}, {"assigned_node": "45"})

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

    def test_directory_outputs_are_expanded_verified_and_published(self):
        contents = {
            "results/a.json": b'{"ok":true}',
            "results/nested/b.npy": b"array-data",
        }
        remote_files = [
            {
                "relative_path": relative,
                "path": "/srv/snapshot/" + relative,
                "size_bytes": len(content),
                "sha256": hashlib.sha256(content).hexdigest(),
            }
            for relative, content in contents.items()
        ]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            queue = JobQueue(root / "state.sqlite3")
            job = queue.submit({
                "name": "directory-evaluation",
                "working_directory": "/srv/project/run",
                "command": ["python", "evaluate.py"],
                "outputs": ["results/"],
            })
            with queue._connect() as connection:
                connection.execute(
                    "UPDATE jobs SET state='succeeded',assigned_node='43',execution_working_directory='/srv/snapshot' WHERE job_id=?",
                    (job["job_id"],),
                )
            published = []

            def transfer(source, destination, **kwargs):
                Path(destination).write_bytes(contents[Path(source).relative_to("/srv/snapshot").as_posix()])

            def publish(config, run_id, source, spec, lock_dir, password=None):
                published.append(spec["outputs"])
                for relative, content in contents.items():
                    self.assertEqual((Path(source) / relative).read_bytes(), content)

            with patch("multiserver.cli.call_endpoint", return_value={"files": remote_files}), patch(
                "multiserver.cli.transfer", side_effect=transfer
            ), patch("multiserver.cli.publish", side_effect=publish):
                result = refresh_job({
                    "nodes": {"43": {"ssh_host": "worker-43"}},
                    "storage": {"root": "/archive", "ssh_host": "store"},
                }, queue, queue.get(job["job_id"]))

        self.assertEqual(result["artifact_archive_status"], "uploaded")
        self.assertEqual(published, [["results/a.json", "results/nested/b.npy"]])

    def test_publish_retry_reuses_staging_after_interrupted_upload(self):
        from multiserver.cli import publish
        from multiserver.endpoint import dispatch
        from multiserver.assets import AssetRegistry

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            storage = root / "archive"
            first_source = root / "first-attempt"
            second_source = root / "second-attempt"
            first_source.mkdir()
            second_source.mkdir()
            content = b"retryable archive output\n"
            (first_source / "result.txt").write_bytes(content)
            (second_source / "result.txt").write_bytes(content)
            config = {
                "storage": {"root": str(storage)},
                "task_database": str(root / "jobs.sqlite3"),
            }
            spec = {"metadata": {"project_id": "retry-smoke"}, "outputs": ["result.txt"]}
            destinations = []
            attempts = 0

            def transfer(source, destination, **kwargs):
                nonlocal attempts
                attempts += 1
                destinations.append(Path(destination).parent)
                if attempts == 1:
                    raise OSError("injected archive transfer interruption")
                Path(destination).write_bytes(Path(source).read_bytes())

            with patch("multiserver.cli.transfer", side_effect=transfer):
                with self.assertRaisesRegex(OSError, "injected archive transfer interruption"):
                    publish(config, "job-retry", first_source, spec, root / "locks")
                stage_after_failure = destinations[0]
                self.assertTrue((stage_after_failure / ".expected.json").is_file())
                result = publish(config, "job-retry", second_source, spec, root / "locks")

            self.assertEqual(destinations[0], destinations[1])
            self.assertFalse(stage_after_failure.exists())
            self.assertFalse((storage / ".staging" / "job-retry").exists())
            self.assertTrue((storage / "runs" / "job-retry" / "result.txt").is_file())
            self.assertEqual(result["path"], str(storage / "runs" / "job-retry"))
            registered = AssetRegistry(config["task_database"]).search(
                project_id="retry-smoke", experiment_id="job-retry",
            )
            self.assertEqual(len(registered), 1)
            self.assertEqual(registered[0]["verification_status"], "verified")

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

    def test_declared_temporary_file_cleanup_uses_task_working_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            queue = JobQueue(root / "state.sqlite3")
            job = queue.submit({
                "name": "temporary-output", "working_directory": str(root),
                "command": ["true"], "cleanup_paths": ["scratch.tmp"],
            })
            target = root / "scratch.tmp"
            target.write_text("temporary")
            info = target.stat()
            manifest = [{
                "relative_path": "scratch.tmp", "path": str(target),
                "device": info.st_dev, "inode": info.st_ino,
                "size_bytes": info.st_size, "mtime_ns": info.st_mtime_ns,
                "status": "ready",
            }]
            with queue._connect() as connection:
                connection.execute(
                    "UPDATE jobs SET state='succeeded',assigned_node='36',cleanup_status='pending',"
                    "cleanup_manifest_json=? WHERE job_id=?",
                    (__import__("json").dumps(manifest), job["job_id"]),
                )
            with patch("multiserver.cli.call_endpoint", return_value={
                "results": [{"path": str(target), "deleted": True}], "deleted_count": 1,
            }) as endpoint:
                result = refresh_job({
                    "nodes": {"36": {"ssh_host": "worker-36", "managed_temporary_roots": [str(root)]}},
                }, queue, queue.get(job["job_id"]))
            self.assertEqual(result["cleanup_status"], "cleaned")
            endpoint.assert_called_once()
            self.assertEqual(endpoint.call_args.args[1], "cleanup_job_files")
            self.assertEqual(endpoint.call_args.kwargs["allowed_roots"], [str(root)])

    def test_archived_output_cleanup_uses_registered_canonical_hash_without_cleanup_paths(self):
        from multiserver.assets import AssetRegistry

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            queue = JobQueue(root / "state.sqlite3")
            job = queue.submit({
                "name": "archived-temporary-output", "working_directory": str(root),
                "command": ["true"], "outputs": ["output.json"],
            })
            target = root / "output.json"
            target.write_text("{\"metric\":1}")
            info = target.stat()
            run_id = "job-" + job["job_id"]
            expected_hash = "a" * 64
            AssetRegistry(queue.database).register({
                "asset_type": "artifact", "experiment_id": run_id,
                "sha256": expected_hash, "size_bytes": info.st_size,
                "canonical_path": f"/archive/runs/{run_id}/output.json",
            })
            manifest = [{
                "relative_path": "output.json", "path": str(target),
                "device": info.st_dev, "inode": info.st_ino,
                "size_bytes": info.st_size, "mtime_ns": info.st_mtime_ns,
                "status": "ready",
            }]
            with queue._connect() as connection:
                connection.execute(
                    "UPDATE jobs SET state='succeeded',assigned_node='36',artifact_archive_status='uploaded',"
                    "artifact_run_id=?,cleanup_status='pending',cleanup_manifest_json=? WHERE job_id=?",
                    (run_id, __import__("json").dumps(manifest), job["job_id"]),
                )
            with patch("multiserver.cli.call_endpoint", return_value={
                "results": [{"path": str(target), "deleted": True}], "deleted_count": 1,
            }) as endpoint:
                result = refresh_job({
                    "nodes": {"36": {"ssh_host": "worker-36", "managed_temporary_roots": [str(root)]}},
                }, queue, queue.get(job["job_id"]))
            self.assertEqual(result["cleanup_status"], "cleaned")
            sent_manifest = endpoint.call_args.kwargs["manifest"]
            self.assertEqual(sent_manifest[0]["expected_sha256"], expected_hash)

    def _start_assigned_job(self, queue, spec, node_id="36"):
        job = queue.submit(spec)
        with queue._connect() as connection:
            connection.execute(
                "UPDATE jobs SET assigned_node=? WHERE job_id=?",
                (node_id, job["job_id"]),
            )
        started = queue.start(
            job["job_id"], node_id, 321,
            f"/worker/jobs/{job['job_id']}.json",
            f"/worker/jobs/{job['job_id']}.log",
        )
        return job, started

    def test_stale_worker_fails_job_and_releases_resource_and_cache_claims(self):
        with tempfile.TemporaryDirectory() as directory:
            queue = JobQueue(Path(directory) / "state.sqlite3")
            job = queue.submit({"name": "vanished-worker", "inputs": ["weights-v1"]})
            with queue._connect() as connection:
                connection.execute(
                    "UPDATE jobs SET assigned_node='36' WHERE job_id=?", (job["job_id"],)
                )
            checksum = "d" * 64
            queue.acquire_cache_leases(
                job["job_id"], "36", {"weights-v1": f"/cache/{checksum}/weights.pt"},
            )
            queue.start(
                job["job_id"], "36", 321,
                f"/worker/jobs/{job['job_id']}.json",
                f"/worker/jobs/{job['job_id']}.log",
            )
            with queue._connect() as connection:
                connection.execute(
                    "INSERT INTO reservations(job_id,node_id,gpu_indices_json,resources_json,created_at) "
                    "VALUES(?,?,?,?,?)",
                    (job["job_id"], "36", "[0]", "{}", 1.0),
                )
            with patch("multiserver.cli.call_endpoint", return_value={"status": "stale"}):
                result = refresh_job(
                    {"nodes": {"36": {"ssh_host": "worker-36"}}},
                    queue, queue.get(job["job_id"]),
                )
            self.assertEqual(result["state"], "failed")
            self.assertIn("disappeared", result["error"])
            self.assertIsNone(queue.reservation(job["job_id"]))
            self.assertEqual(queue.cache_leases(job["job_id"])[0]["state"], "released")

    def test_orphaned_worker_stays_running_until_process_reconciles(self):
        with tempfile.TemporaryDirectory() as directory:
            queue = JobQueue(Path(directory) / "state.sqlite3")
            job, _ = self._start_assigned_job(queue, {"name": "orphaned-worker"})
            with queue._connect() as connection:
                connection.execute(
                    "INSERT INTO reservations(job_id,node_id,gpu_indices_json,resources_json,created_at) "
                    "VALUES(?,?,?,?,?)",
                    (job["job_id"], "36", "[0]", "{}", 1.0),
                )
            with patch("multiserver.cli.call_endpoint", return_value={"status": "orphaned", "pid": 4321}):
                result = refresh_job(
                    {"nodes": {"36": {"ssh_host": "worker-36"}}},
                    queue, queue.get(job["job_id"]),
                )
            self.assertEqual(result["state"], "running")
            self.assertEqual(result["remote"]["status"], "orphaned")
            self.assertEqual(queue.reservation(job["job_id"])["gpu_indices"], [0])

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
