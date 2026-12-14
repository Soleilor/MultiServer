import subprocess
import sys
import time
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from multiserver.api import create_app
from multiserver.cli import prepare_worker_source_workspace
from multiserver.endpoint import (
    cleanup_workspace_export,
    inspect_workspace_snapshot,
    job_status,
    launch_job,
    prepare_workspace_export,
)
from multiserver.jobs import JobQueue
from multiserver.mcp_server import Gateway, TOOLS
from multiserver.source_workspace import resolve_source_workspace, validate_source_workspace


class SourceWorkspaceResolutionTests(unittest.TestCase):
    def setUp(self):
        self.config = {"nodes": {
            "37": {"enabled": True, "ssh_host": "node37", "asset_source_roots": ["/home/liq/projects"]},
            "43": {"enabled": True, "ssh_host": "node43", "asset_source_roots": ["/data/projects"]},
        }}
        self.spec = {"name": "train", "command": ["python", "train.py"],
                     "source_workspace": "/home/liq/projects/frb", "git_revision": "a" * 40}

    def test_resolves_exact_clean_commit_and_records_source_node(self):
        calls = []

        def probe(node_id, node, path, revision):
            calls.append((node_id, path, revision))
            if node_id == "37":
                return {"revision": revision}
            raise FileNotFoundError(path)

        resolved = resolve_source_workspace(self.spec, self.config, probe=probe)

        self.assertEqual(resolved["source_workspace"], {
            "path": "/home/liq/projects/frb", "node_id": "37",
        })
        self.assertEqual(len(calls), 1)

    def test_requires_explicit_node_if_same_workspace_exists_on_multiple_nodes(self):
        config = {"nodes": {
            "37": {"enabled": True, "ssh_host": "node37", "asset_source_roots": ["/home/liq"]},
            "43": {"enabled": True, "ssh_host": "node43", "asset_source_roots": ["/home/liq"]},
        }}
        with self.assertRaisesRegex(ValueError, "multiple configured servers"):
            resolve_source_workspace(
                self.spec, config,
                probe=lambda node_id, node, path, revision: {"revision": revision},
            )

    def test_rejects_paths_outside_configured_roots_and_missing_full_revision(self):
        with self.assertRaisesRegex(ValueError, "outside node 37"):
            validate_source_workspace({
                **self.spec, "source_workspace": {"node_id": "37", "path": "/tmp/frb"},
            }, self.config)
        with self.assertRaisesRegex(ValueError, "full git_revision"):
            validate_source_workspace({**self.spec, "git_revision": "abc"}, self.config)

    def test_queue_requires_workspace_to_be_resolved_before_insertion(self):
        with tempfile.TemporaryDirectory() as directory:
            queue = JobQueue(Path(directory) / "jobs.sqlite3")
            with self.assertRaisesRegex(ValueError, "resolved to an absolute path and node_id"):
                queue.submit(self.spec)

    def test_worker_cache_cleanup_is_scheduled_for_cross_node_and_weft_workspaces(self):
        with tempfile.TemporaryDirectory() as directory:
            queue = JobQueue(Path(directory) / "jobs.sqlite3")
            for name, source_node, worker_node, backend in (
                ("cross-node", "37", "43", "ssh"),
                ("same-node-weft", "37", "37", "weft"),
            ):
                job = queue.submit({
                    "name": name, "command": ["python", "train.py"],
                    "source_workspace": {"path": "/home/liq/projects/frb", "node_id": source_node},
                    "git_revision": "a" * 40,
                })
                with queue._connect() as connection:
                    connection.execute(
                        "UPDATE jobs SET assigned_node=? WHERE job_id=?",
                        (worker_node, job["job_id"]),
                    )
                queue.start(
                    job["job_id"], worker_node, None, "backend-job", None,
                    execution_backend=backend, backend_job_id="backend-job",
                )
                finished = queue.finish(job["job_id"], "succeeded")
                self.assertEqual(finished["source_input_cleanup_status"], "pending")
                self.assertIn(job["job_id"], {
                    item["job_id"] for item in queue.list_reconciliation_candidates()
                })


class SourceWorkspaceApiTests(unittest.TestCase):
    def test_cross_node_workspace_is_staged_and_source_export_is_removed(self):
        job_id = "12345678-1234-1234-1234-123456789abc"
        revision = "a" * 40
        export_root = "/cache/workspace-exports/{}/state/snapshots/{}".format(job_id, job_id)
        target_root = "/cache/source-inputs/{}/workspace/{}".format(job_id, job_id)
        manifest = [{
            "relative_path": "train.py", "kind": "file", "size_bytes": 10,
            "mtime_seconds": 100, "executable": False,
        }]
        job = {
            "job_id": job_id, "assigned_node": "43", "execution_backend": "ssh",
            "spec": {
                "source_workspace": {"path": "/projects/frb", "node_id": "37"},
                "git_revision": revision,
            },
        }
        config = {"nodes": {
            "37": {"ssh_host": "source", "worker_asset_cache": "/cache",
                   "asset_source_roots": ["/projects"]},
            "43": {"ssh_host": "worker", "worker_asset_cache": "/cache"},
        }}

        def endpoint(host, operation, **kwargs):
            if operation == "prepare_workspace_export":
                return {"snapshot_root": export_root, "working_directory": export_root}
            if operation == "inspect_workspace_snapshot":
                return {"snapshot_root": kwargs["path"], "working_directory": ".",
                        "revision": revision, "files": manifest, "file_count": 1,
                        "size_bytes": 10}
            if operation == "prepare_source_cache":
                return {"path": "/cache/source-inputs/{}/workspace".format(job_id)}
            if operation == "cleanup_workspace_export":
                return {"cleaned": True}
            raise AssertionError(operation)

        with patch("multiserver.cli.call_endpoint", side_effect=endpoint) as call, \
                patch("multiserver.cli.stream_remote_input") as transfer, \
                patch("multiserver.cli.password_for_node", return_value=None):
            prepared = prepare_worker_source_workspace(config, job, config["nodes"]["43"])

        self.assertEqual(prepared["working_directory"], target_root)
        self.assertTrue(prepared["staged"])
        transfer.assert_called_once_with(
            "source", export_root, "worker", "/cache/source-inputs/{}/workspace".format(job_id),
            source_password=None, target_password=None, timeout=3600,
        )
        self.assertEqual(call.call_args_list[-1].args[1], "cleanup_workspace_export")

    def test_rest_accepts_code_path_and_revision_without_working_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config_path = root / "config.json"
            config_path.write_text(json.dumps({
                "nodes": {}, "assets": {},
                "task_database": str(root / "jobs.sqlite3"),
                "cleanup_plan_dir": str(root / "cleanup-plans"),
            }))
            queue = JobQueue(root / "jobs.sqlite3")
            client = TestClient(create_app(config_path, queue))
            resolved = {
                "name": "workspace-job", "command": ["python", "train.py"],
                "source_workspace": {"path": "/home/liq/project", "node_id": "37"},
                "git_revision": "a" * 40,
            }
            with patch("multiserver.api.resolve_source_workspace", return_value=resolved), \
                    patch("multiserver.api.placement_report", return_value={"status": "possible"}):
                response = client.post("/api/jobs", json={
                    "name": "workspace-job", "command": ["python", "train.py"],
                    "source_workspace": "/home/liq/project", "git_revision": "a" * 40,
                })
            self.assertEqual(response.status_code, 201, response.text)
            self.assertEqual(response.json()["spec"]["source_workspace"], resolved["source_workspace"])

    def test_direct_mcp_accepts_a_source_workspace(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config_path = root / "config.json"
            config_path.write_text(json.dumps({
                "nodes": {}, "assets": {}, "task_database": str(root / "jobs.sqlite3"),
                "managed_cache_roots": [str(root / "cache")],
            }))
            gateway = Gateway(config_path)
            normalized = {
                "name": "mcp-workspace", "command": ["python", "train.py"],
                "source_workspace": {"path": "/home/liq/project", "node_id": "37"},
                "git_revision": "b" * 40,
            }
            with patch("multiserver.mcp_server.resolve_source_workspace", return_value=normalized), \
                    patch("multiserver.mcp_server.live_placement_report", return_value={"status": "possible"}):
                job = gateway.call("submit_experiment", {
                    "name": "mcp-workspace", "command": ["python", "train.py"],
                    "source_workspace": "/home/liq/project", "git_revision": "b" * 40,
                })
            self.assertEqual(job["spec"]["source_workspace"], normalized["source_workspace"])
            tool = next(item for item in TOOLS if item["name"] == "submit_experiment")
            self.assertIn("source_workspace", tool["inputSchema"]["properties"])

    def test_submission_requires_a_working_directory_or_workspace(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config_path = root / "config.json"
            config_path.write_text(json.dumps({
                "nodes": {}, "assets": {},
                "task_database": str(root / "jobs.sqlite3"),
                "cleanup_plan_dir": str(root / "cleanup-plans"),
            }))
            client = TestClient(create_app(config_path))
            response = client.post("/api/jobs", json={
                "name": "missing-location", "command": ["true"],
            })
            self.assertEqual(response.status_code, 422)
            self.assertIn("working_directory or source_workspace", response.text)


class WorkspaceExportTests(unittest.TestCase):
    def _repository(self, root):
        repository = root / "repo"
        repository.mkdir()
        subprocess.run(["git", "init", "-q", str(repository)], check=True)
        subprocess.run(["git", "-C", str(repository), "config", "user.name", "Test"], check=True)
        subprocess.run(["git", "-C", str(repository), "config", "user.email", "test@example.invalid"], check=True)
        (repository / "train.py").write_text("print('fixed commit')\n")
        (repository / "run").mkdir()
        (repository / "run" / "config.yaml").write_text("seed: 7\n")
        subprocess.run(["git", "-C", str(repository), "add", "train.py", "run/config.yaml"], check=True)
        subprocess.run(["git", "-C", str(repository), "commit", "-qm", "source"], check=True)
        revision = subprocess.check_output(
            ["git", "-C", str(repository), "rev-parse", "HEAD"], text=True,
        ).strip()
        return repository, revision

    def test_exports_pinned_workspace_inspects_manifest_and_cleans_exact_job(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            repository, revision = self._repository(root)
            cache = root / "worker-cache"
            job_id = "12345678-1234-1234-1234-123456789abc"
            result = prepare_workspace_export({
                "job_id": job_id, "root": str(cache),
                "working_directory": str(repository), "git_revision": revision,
                "allowed_roots": [str(root)],
            })
            inspection = inspect_workspace_snapshot({
                "job_id": job_id, "root": str(cache), "path": result["snapshot_root"],
                "role": "export", "git_revision": revision,
            })

            self.assertEqual(inspection["revision"], revision)
            self.assertEqual(inspection["working_directory"], ".")
            self.assertIn("train.py", {item["relative_path"] for item in inspection["files"]})
            receipt = cleanup_workspace_export({
                "job_id": job_id, "root": str(cache), "git_revision": revision,
            })
            self.assertTrue(receipt["cleaned"])
            self.assertFalse((cache / "workspace-exports" / job_id).exists())

    def test_worker_launch_uses_the_prepared_pinned_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            job_id = "12345678-1234-1234-1234-123456789abc"
            revision = "c" * 40
            cache = root / "worker-cache"
            snapshot = cache / "source-inputs" / job_id / "workspace" / job_id
            snapshot.mkdir(parents=True)
            (snapshot / ".multiserver-source.json").write_text(json.dumps({"revision": revision}))
            state_dir = root / "worker-state"
            state_dir.mkdir()
            result = launch_job({
                "job_id": job_id, "command": [sys.executable, "-c", "print('snapshot-run')"],
                "working_directory": str(snapshot), "state_dir": str(state_dir),
                "worker_asset_cache": str(cache), "prepared_source_snapshot_path": str(snapshot),
                "git_revision": revision, "env": {}, "gpu_indices": [],
            })
            self.assertEqual(result["execution_working_directory"], str(snapshot))
            self.assertIsNone(result["source_snapshot_path"])
            deadline = time.monotonic() + 3
            status = job_status({"state_path": result["state_path"]})
            while status["status"] not in ("succeeded", "failed", "cancelled") and time.monotonic() < deadline:
                time.sleep(0.01)
                status = job_status({"state_path": result["state_path"]})
            self.assertEqual(status["status"], "succeeded")

    def test_rejects_a_workspace_symlink_that_leaves_the_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            repository, revision = self._repository(root)
            cache = root / "worker-cache"
            job_id = "12345678-1234-1234-1234-123456789abc"
            result = prepare_workspace_export({
                "job_id": job_id, "root": str(cache),
                "working_directory": str(repository), "git_revision": revision,
                "allowed_roots": [str(root)],
            })
            (Path(result["snapshot_root"]) / "outside-link").symlink_to(root / "private")
            with self.assertRaisesRegex(ValueError, "leaves its root"):
                inspect_workspace_snapshot({
                    "job_id": job_id, "root": str(cache), "path": result["snapshot_root"],
                    "role": "export", "git_revision": revision,
                })


if __name__ == "__main__":
    unittest.main()
