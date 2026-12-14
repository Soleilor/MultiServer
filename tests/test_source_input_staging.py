import tempfile
import unittest
from pathlib import Path
from unittest.mock import call, patch

from multiserver.cli import cleanup_worker_source_inputs, prepare_worker_source_inputs, refresh_job, stream_remote_input
from multiserver.jobs import JobQueue


class SourceInputStagingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.queue = JobQueue(Path(self.temp.name) / "jobs.sqlite3")
        self.config = {"nodes": {
            "source": {"ssh_host": "source-host", "asset_source_roots": ["/archive"]},
            "worker": {"ssh_host": "worker-host", "worker_asset_cache": "/home/worker/.cache/multiserver/assets"},
        }}

    def tearDown(self):
        self.temp.cleanup()

    def test_stream_transfer_copies_a_small_fixture_without_intermediate_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source" / "events.h5"
            target = root / "target"
            source.parent.mkdir()
            target.mkdir()
            source.write_bytes(b"fixture dataset")
            stream_remote_input(None, str(source), None, str(target))
            self.assertEqual((target / "events.h5").read_bytes(), b"fixture dataset")

    def test_source_input_is_staged_directly_between_nodes_and_mapped_for_worker(self):
        job = {
            "job_id": "job-123", "assigned_node": "worker",
            "spec": {"source_inputs": [{
                "name": "events", "node_id": "source", "path": "/archive/data/events.h5",
            }]},
        }
        metadata = [{"relative_path": "events.h5", "size_bytes": 6, "mtime_ns": 1_700_000_000_000_000_000}]
        prepared = "/home/worker/.cache/multiserver/assets/source-inputs/job-123/events"
        with patch("multiserver.cli.call_endpoint", side_effect=[
            {"kind": "file", "path": "/archive/data/events.h5", "files": metadata},
            {"path": prepared},
            {"kind": "file", "path": prepared + "/events.h5", "files": metadata},
        ]), patch("multiserver.cli.stream_remote_input") as stream:
            paths, manifest = prepare_worker_source_inputs(self.config, job, self.config["nodes"]["worker"])
        self.assertEqual(paths, {"events": prepared + "/events.h5"})
        self.assertEqual(manifest[0]["files"], metadata)
        self.assertEqual(manifest[0]["path"], "/archive/data/events.h5")
        stream.assert_called_once_with(
            "source-host", "/archive/data/events.h5", "worker-host", prepared,
            source_password=None, target_password=None, timeout=86400,
        )

    def test_source_input_staging_supports_weft_workers_over_ssh(self):
        config = dict(self.config, scheduler={"backend": "weft"})
        job = {
            "job_id": "job-weft", "assigned_node": "worker",
            "spec": {"source_inputs": [{
                "name": "events", "node_id": "source", "path": "/archive/data/events.h5",
            }]},
        }
        metadata = [{"relative_path": "events.h5", "size_bytes": 6, "mtime_ns": 1_700_000_000_000_000_000}]
        prepared = "/home/worker/.cache/multiserver/assets/source-inputs/job-weft/events"
        with patch("multiserver.cli.call_endpoint", side_effect=[
            {"kind": "file", "path": "/archive/data/events.h5", "files": metadata},
            {"path": prepared},
            {"kind": "file", "path": prepared + "/events.h5", "files": metadata},
        ]), patch("multiserver.cli.stream_remote_input") as stream:
            paths, manifest = prepare_worker_source_inputs(config, job, self.config["nodes"]["worker"])
        self.assertEqual(paths, {"events": prepared + "/events.h5"})
        self.assertEqual(manifest[0]["path"], "/archive/data/events.h5")
        stream.assert_called_once()

    def test_source_input_cleanup_timeout_can_be_configured(self):
        config = dict(self.config, source_input_cleanup_timeout_seconds=123)
        job = {
            "job_id": "job-custom-timeout", "assigned_node": "worker",
            "spec": {"source_inputs": [{
                "name": "events", "node_id": "source", "path": "/archive/events.h5",
            }]},
        }
        with patch("multiserver.cli.call_endpoint", return_value={"deleted": True}) as endpoint:
            cleanup_worker_source_inputs(config, job, config["nodes"]["worker"])
        self.assertEqual(endpoint.call_args.kwargs["timeout"], 123)

    def test_terminal_job_reconciles_exact_job_cache_cleanup(self):
        job = self.queue.submit({
            "name": "cleanup-input", "source_inputs": [
                {"name": "events", "node_id": "source", "path": "/archive/events.h5"},
            ],
        })
        self.queue.reserve_next({"worker": {
            "status": "online", "cpu_count": 4,
            "memory": {"MemAvailable": 4096},
            "disks": [{"available_bytes": 4096}], "gpus": [],
        }})
        self.queue.start(job["job_id"], "worker", 123, "/tmp/state", "/tmp/log")
        self.queue.finish(job["job_id"], "succeeded")
        terminal = self.queue.get(job["job_id"])
        with patch("multiserver.cli.call_endpoint", return_value={"deleted": True, "path": "/cache/source-inputs/job"}) as endpoint:
            result = refresh_job(self.config, self.queue, terminal)
        self.assertEqual(result["source_input_cleanup_status"], "cleaned")
        endpoint.assert_called_once_with(
            "worker-host", "cleanup_source_cache", password=None,
            root=self.config["nodes"]["worker"]["worker_asset_cache"],
            job_id=job["job_id"], timeout=60,
        )


if __name__ == "__main__":
    unittest.main()
