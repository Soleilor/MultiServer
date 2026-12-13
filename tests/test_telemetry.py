import unittest
from unittest.mock import patch
import json
import sys
import subprocess
import tempfile
import time
from pathlib import Path

from multiserver.endpoint import (
    _LOCAL_WORKERS, cleanup_git_snapshot, dispatch, inspect_git_snapshot,
    job_status, launch_job, telemetry, verify_git_revision,
)


class TelemetryTests(unittest.TestCase):
    @patch("multiserver.endpoint.inventory", return_value=[{"path": "/tmp"}])
    @patch("multiserver.endpoint.subprocess.check_output")
    def test_reads_gpu_metrics_and_processes(self, check_output, _inventory):
        check_output.side_effect = [
            "0, NVIDIA Test, GPU-abc, 42, 24576, 4096, 61, 150.5\n",
            "GPU-abc, 123, python, 4096\n",
        ]
        result = telemetry(["/tmp"])
        self.assertEqual(result["gpus"][0]["utilization_percent"], 42)
        self.assertEqual(result["gpus"][0]["memory_used_mib"], 4096)
        self.assertEqual(result["gpu_processes"][0]["pid"], 123)

    @patch("multiserver.endpoint.telemetry", return_value={"hostname": "node"})
    def test_dispatches_telemetry_operation(self, read_telemetry):
        result = dispatch("telemetry", {"roots": ["/tmp"]})
        self.assertEqual(result["hostname"], "node")
        read_telemetry.assert_called_once_with(["/tmp"])

    @patch("multiserver.endpoint.inventory", return_value=[])
    @patch(
        "multiserver.endpoint.subprocess.check_output",
        side_effect=[OSError("no GPU"), OSError("no GPU")],
    )
    def test_gpu_unavailable_is_reported_as_empty_list(self, _check_output, _inventory):
        result = telemetry([])
        self.assertEqual(result["gpus"], [])
        self.assertEqual(result["gpu_processes"], [])

    def test_git_revision_verification_requires_matching_clean_commit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.name", "Test"], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.email", "test@example.invalid"], check=True)
            source = root / "train.py"
            source.write_text("print('first')\n")
            subprocess.run(["git", "-C", str(root), "add", "train.py"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-qm", "first"], check=True)
            first = subprocess.check_output(
                ["git", "-C", str(root), "rev-parse", "HEAD"], text=True,
            ).strip()
            source.write_text("print('second')\n")
            subprocess.run(["git", "-C", str(root), "commit", "-qam", "second"], check=True)
            second = subprocess.check_output(
                ["git", "-C", str(root), "rev-parse", "HEAD"], text=True,
            ).strip()
            self.assertEqual(
                verify_git_revision({"working_directory": str(root), "git_revision": second})["revision"],
                second,
            )
            with self.assertRaisesRegex(ValueError, "HEAD does not match"):
                verify_git_revision({"working_directory": str(root), "git_revision": first})
            source.write_text("dirty\n")
            with self.assertRaisesRegex(ValueError, "uncommitted"):
                verify_git_revision({"working_directory": str(root), "git_revision": second})

    def test_launch_job_checks_git_revision_before_starting_worker(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.name", "Test"], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.email", "test@example.invalid"], check=True)
            source = root / "train.py"
            source.write_text("print('clean')\n")
            subprocess.run(["git", "-C", str(root), "add", "train.py"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-qm", "source"], check=True)
            revision = subprocess.check_output(
                ["git", "-C", str(root), "rev-parse", "HEAD"], text=True,
            ).strip()
            source.write_text("print('modified')\n")
            with self.assertRaisesRegex(ValueError, "uncommitted"):
                launch_job({
                    "job_id": "32345678-1234-1234-1234-123456789abc",
                    "command": [sys.executable, "train.py"],
                    "working_directory": str(root),
                    "state_dir": str(root / "state"),
                    "env": {}, "gpu_indices": [], "git_revision": revision,
                })
            self.assertFalse((root / "state").exists())

    def test_git_revision_job_runs_from_isolated_commit_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.name", "Test"], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.email", "test@example.invalid"], check=True)
            source = root / "train.py"
            source.write_text("print('committed-source')\n")
            subprocess.run(["git", "-C", str(root), "add", "train.py"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-qm", "source"], check=True)
            revision = subprocess.check_output(
                ["git", "-C", str(root), "rev-parse", "HEAD"], text=True,
            ).strip()
            nested = root / "experiments" / "trial"
            nested.mkdir(parents=True)
            (nested / "run.py").write_text("pass\n")
            subprocess.run(["git", "-C", str(root), "add", "experiments"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-qm", "add experiment directory"], check=True)
            revision = subprocess.check_output(
                ["git", "-C", str(root), "rev-parse", "HEAD"], text=True,
            ).strip()
            result = launch_job({
                "job_id": "42345678-1234-1234-1234-123456789abc",
                "command": [sys.executable, "-c", "from pathlib import Path; print(Path('../../train.py').read_text())"],
                "working_directory": str(nested),
                "state_dir": str(root / "state"),
                "env": {}, "gpu_indices": [], "git_revision": revision,
            })
            self.assertNotEqual(result["execution_working_directory"], str(nested))
            state = {"status": "starting"}
            for _ in range(100):
                state = job_status({"state_path": result["state_path"]})
                if state.get("status") in ("succeeded", "failed"):
                    break
                time.sleep(0.05)
            self.assertEqual(state["status"], "succeeded")
            self.assertEqual(state["git_revision"], revision)
            self.assertEqual(state["execution_cwd"], result["execution_working_directory"])
            self.assertIn("committed-source", Path(result["log_path"]).read_text())
            cleaned = cleanup_git_snapshot({
                "job_id": "42345678-1234-1234-1234-123456789abc",
                "state_dir": str(root / "state"),
                "state_path": result["state_path"],
            })
            self.assertTrue(cleaned["cleaned"])
            self.assertFalse(Path(result["source_snapshot_path"]).exists())

    def test_git_revision_job_rejects_unexpanded_lfs_pointer(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.name", "Test"], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.email", "test@example.invalid"], check=True)
            (root / "weights.bin").write_text(
                "version https://git-lfs.github.com/spec/v1\n"
                "oid sha256:" + "a" * 64 + "\nsize 100\n"
            )
            subprocess.run(["git", "-C", str(root), "add", "weights.bin"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-qm", "lfs pointer"], check=True)
            revision = subprocess.check_output(
                ["git", "-C", str(root), "rev-parse", "HEAD"], text=True,
            ).strip()
            with self.assertRaisesRegex(ValueError, "Git LFS"):
                launch_job({
                    "job_id": "52345678-1234-1234-1234-123456789abc",
                    "command": [sys.executable, "-c", "print('must not run')"],
                    "working_directory": str(root),
                    "state_dir": str(root / "state"),
                    "env": {}, "gpu_indices": [], "git_revision": revision,
                })
            self.assertFalse((root / "state" / "snapshots" / "52345678-1234-1234-1234-123456789abc").exists())

    def test_failed_snapshot_is_inspectable_and_retention_gated(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.name", "Test"], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.email", "test@example.invalid"], check=True)
            (root / "train.py").write_text("print('source')\n")
            subprocess.run(["git", "-C", str(root), "add", "train.py"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-qm", "source"], check=True)
            revision = subprocess.check_output(
                ["git", "-C", str(root), "rev-parse", "HEAD"], text=True,
            ).strip()
            job_id = "62345678-1234-1234-1234-123456789abc"
            result = launch_job({
                "job_id": job_id,
                "command": [sys.executable, "-c", "raise SystemExit(3)"],
                "working_directory": str(root),
                "state_dir": str(root / "state"),
                "env": {}, "gpu_indices": [], "git_revision": revision,
            })
            state = {"status": "starting"}
            for _ in range(100):
                state = job_status({"state_path": result["state_path"]})
                if state.get("status") in ("succeeded", "failed"):
                    break
                time.sleep(0.05)
            self.assertEqual(state["status"], "failed")
            inspection = inspect_git_snapshot({
                "job_id": job_id, "state_dir": str(root / "state"),
                "state_path": result["state_path"],
            })
            self.assertTrue(inspection["snapshot_exists"])
            self.assertTrue(inspection["rebuildable"])
            with self.assertRaisesRegex(ValueError, "retention deadline"):
                cleanup_git_snapshot({
                    "job_id": job_id, "state_dir": str(root / "state"),
                    "state_path": result["state_path"],
                    "snapshot_path": result["source_snapshot_path"],
                    "retention_before": state["finished_at"] - 1,
                })
            cleaned = cleanup_git_snapshot({
                "job_id": job_id, "state_dir": str(root / "state"),
                "state_path": result["state_path"],
                "snapshot_path": result["source_snapshot_path"],
                "retention_before": state["finished_at"] + 1,
            })
            self.assertTrue(cleaned["cleaned"])

    def test_remote_runner_records_completion_and_log(self):
        with tempfile.TemporaryDirectory() as directory:
            result = launch_job({
                "job_id": "12345678-1234-1234-1234-123456789abc",
                "command": [sys.executable, "-c", "print('worker-ok')"],
                "working_directory": directory,
                "state_dir": directory + "/state",
                "env": {},
                "gpu_indices": [],
            })
            state = {"status": "starting"}
            for _ in range(100):
                state = job_status({"state_path": result["state_path"]})
                if state.get("status") in ("succeeded", "failed"):
                    break
                time.sleep(0.05)
            self.assertEqual(state["status"], "succeeded")
            self.assertIn("worker-ok", Path(result["log_path"]).read_text())
            for worker in _LOCAL_WORKERS[:]:
                worker.wait(timeout=2)
                _LOCAL_WORKERS.remove(worker)

    def test_remote_runner_records_command_start_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            result = launch_job({
                "job_id": "22345678-1234-1234-1234-123456789abc",
                "command": [directory + "/missing-executable"],
                "working_directory": directory,
                "state_dir": directory + "/state",
                "env": {},
                "gpu_indices": [],
            })
            state = {"status": "starting"}
            for _ in range(100):
                state = job_status({"state_path": result["state_path"]})
                if state.get("status") in ("failed", "succeeded"):
                    break
                time.sleep(0.05)
            self.assertEqual(state["status"], "failed")
            self.assertIn("No such file", state["error"])
            for worker in _LOCAL_WORKERS[:]:
                worker.wait(timeout=2)
                _LOCAL_WORKERS.remove(worker)


if __name__ == "__main__":
    unittest.main()
