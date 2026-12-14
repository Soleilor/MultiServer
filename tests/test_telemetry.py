import unittest
from unittest.mock import patch
import json
import hashlib
import sys
import subprocess
import tempfile
import time
from pathlib import Path

from multiserver.endpoint import (
    _LOCAL_WORKERS, cleanup_git_snapshot, dispatch, inspect_git_snapshot,
    job_logs, job_status, launch_job, telemetry, verify_git_revision,
)


class TelemetryTests(unittest.TestCase):
    def test_job_logs_support_tail_and_incremental_offsets(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "job.log"
            path.write_bytes(b"abcdef")
            initial = job_logs({"log_path": str(path), "max_bytes": 3})
            self.assertEqual(initial["content"], "def")
            self.assertEqual(initial["next_offset"], 6)
            self.assertTrue(initial["truncated"])
            following = job_logs({"log_path": str(path), "offset": 6, "max_bytes": 2})
            self.assertEqual(following["content"], "")
            path.write_bytes(b"abcdefgh")
            following = job_logs({"log_path": str(path), "offset": 6, "max_bytes": 2})
            self.assertEqual(following["content"], "gh")
            self.assertEqual(following["next_offset"], 8)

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

    def test_git_revision_job_stages_initialized_pinned_submodule(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            submodule = root / "submodule-origin"
            submodule.mkdir()
            subprocess.run(["git", "init", "-q", str(submodule)], check=True)
            subprocess.run(["git", "-C", str(submodule), "config", "user.name", "Test"], check=True)
            subprocess.run(["git", "-C", str(submodule), "config", "user.email", "test@example.invalid"], check=True)
            (submodule / "weights.txt").write_text("pinned-submodule-content\n")
            subprocess.run(["git", "-C", str(submodule), "add", "weights.txt"], check=True)
            subprocess.run(["git", "-C", str(submodule), "commit", "-qm", "submodule source"], check=True)
            pinned_submodule_revision = subprocess.check_output(
                ["git", "-C", str(submodule), "rev-parse", "HEAD"], text=True,
            ).strip()
            (submodule / "later.txt").write_text("later commit\n")
            subprocess.run(["git", "-C", str(submodule), "add", "later.txt"], check=True)
            subprocess.run(["git", "-C", str(submodule), "commit", "-qm", "later source"], check=True)
            later_submodule_revision = subprocess.check_output(
                ["git", "-C", str(submodule), "rev-parse", "HEAD"], text=True,
            ).strip()

            repository = root / "project"
            repository.mkdir()
            subprocess.run(["git", "init", "-q", str(repository)], check=True)
            subprocess.run(["git", "-C", str(repository), "config", "user.name", "Test"], check=True)
            subprocess.run(["git", "-C", str(repository), "config", "user.email", "test@example.invalid"], check=True)
            subprocess.run([
                "git", "-C", str(repository), "-c", "protocol.file.allow=always",
                "submodule", "add", str(submodule), "vendor/model",
            ], check=True, stdout=subprocess.DEVNULL)
            subprocess.run(["git", "-C", str(repository), "commit", "-qam", "pin model"], check=True)
            revision = subprocess.check_output(
                ["git", "-C", str(repository), "rev-parse", "HEAD"], text=True,
            ).strip()
            subprocess.run([
                "git", "-C", str(repository / "vendor/model"),
                "checkout", "--detach", pinned_submodule_revision,
            ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            with self.assertRaisesRegex(ValueError, "pinned commit"):
                launch_job({
                    "job_id": "72345678-1234-1234-1234-123456789abd",
                    "command": [sys.executable, "-c", "print('must not run')"],
                    "working_directory": str(repository),
                    "state_dir": str(root / "worker-state"),
                    "env": {}, "gpu_indices": [], "git_revision": revision,
                })
            self.assertFalse((root / "worker-state/snapshots/72345678-1234-1234-1234-123456789abd").exists())
            subprocess.run([
                "git", "-C", str(repository / "vendor/model"),
                "checkout", "--detach", later_submodule_revision,
            ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

            result = launch_job({
                "job_id": "72345678-1234-1234-1234-123456789abc",
                "command": [sys.executable, "-c", "from pathlib import Path; print(Path('vendor/model/weights.txt').read_text())"],
                "working_directory": str(repository),
                "state_dir": str(root / "worker-state"),
                "env": {}, "gpu_indices": [], "git_revision": revision,
            })
            state = {"status": "starting"}
            for _ in range(100):
                state = job_status({"state_path": result["state_path"]})
                if state.get("status") in ("succeeded", "failed"):
                    break
                time.sleep(0.05)
            self.assertEqual(state["status"], "succeeded")
            snapshot = Path(result["source_snapshot_path"])
            self.assertEqual(
                (snapshot / "vendor/model/weights.txt").read_text(),
                "pinned-submodule-content\n",
            )
            self.assertIn("pinned-submodule-content", Path(result["log_path"]).read_text())

    def test_git_revision_job_materializes_verified_lfs_payload(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repository = root / "project"
            repository.mkdir()
            subprocess.run(["git", "init", "-q", str(repository)], check=True)
            subprocess.run(["git", "-C", str(repository), "config", "user.name", "Test"], check=True)
            subprocess.run(["git", "-C", str(repository), "config", "user.email", "test@example.invalid"], check=True)
            payload = b"materialized-lfs-checkpoint\n" * 100
            payload_path = repository / "weights.bin"
            payload_path.write_bytes(payload)
            clean_filter = root / "lfs-clean.py"
            clean_filter.write_text(
                "import hashlib,sys\n"
                "data=sys.stdin.buffer.read()\n"
                "print('version https://git-lfs.github.com/spec/v1')\n"
                "print('oid sha256:' + hashlib.sha256(data).hexdigest())\n"
                "print('size ' + str(len(data)))\n"
            )
            subprocess.run([
                "git", "-C", str(repository), "config", "filter.lfs.clean",
                sys.executable + " " + str(clean_filter),
            ], check=True)
            subprocess.run(["git", "-C", str(repository), "config", "filter.lfs.required", "true"], check=True)
            (repository / ".gitattributes").write_text("weights.bin filter=lfs\n")
            subprocess.run(["git", "-C", str(repository), "add", ".gitattributes", "weights.bin"], check=True)
            subprocess.run(["git", "-C", str(repository), "commit", "-qm", "LFS payload"], check=True)
            revision = subprocess.check_output(
                ["git", "-C", str(repository), "rev-parse", "HEAD"], text=True,
            ).strip()
            checksum = hashlib.sha256(payload).hexdigest()
            command = [
                sys.executable, "-c",
                "import hashlib; from pathlib import Path; assert hashlib.sha256(Path('weights.bin').read_bytes()).hexdigest() == '" + checksum + "'; print('lfs-payload-ok')",
            ]
            result = launch_job({
                "job_id": "82345678-1234-1234-1234-123456789abc",
                "command": command,
                "working_directory": str(repository),
                "state_dir": str(root / "worker-state"),
                "env": {}, "gpu_indices": [], "git_revision": revision,
            })
            state = {"status": "starting"}
            for _ in range(100):
                state = job_status({"state_path": result["state_path"]})
                if state.get("status") in ("succeeded", "failed"):
                    break
                time.sleep(0.05)
            self.assertEqual(state["status"], "succeeded")
            snapshot = Path(result["source_snapshot_path"])
            self.assertEqual((snapshot / "weights.bin").read_bytes(), payload)
            metadata = json.loads((snapshot / ".multiserver-source.json").read_text())
            self.assertEqual(metadata["lfs_files"], [{
                "component_path": ".", "path": "weights.bin",
                "sha256": checksum, "size_bytes": len(payload),
            }])

            failed_job_id = "92345678-1234-1234-1234-123456789abc"
            failed = launch_job({
                "job_id": failed_job_id,
                "command": [sys.executable, "-c", "raise SystemExit(3)"],
                "working_directory": str(repository),
                "state_dir": str(root / "worker-state"),
                "env": {}, "gpu_indices": [], "git_revision": revision,
            })
            failed_state = {"status": "starting"}
            for _ in range(100):
                failed_state = job_status({"state_path": failed["state_path"]})
                if failed_state.get("status") in ("succeeded", "failed"):
                    break
                time.sleep(0.05)
            self.assertEqual(failed_state["status"], "failed")
            snapshot_info = {
                "job_id": failed_job_id,
                "state_dir": str(root / "worker-state"),
                "state_path": failed["state_path"],
            }
            self.assertTrue(inspect_git_snapshot(snapshot_info)["rebuildable"])
            payload_path.write_bytes(b"changed LFS content")
            self.assertFalse(inspect_git_snapshot(snapshot_info)["rebuildable"])
            with self.assertRaisesRegex(ValueError, "unavailable for reconstruction"):
                cleanup_git_snapshot({
                    **snapshot_info,
                    "snapshot_path": failed["source_snapshot_path"],
                    "retention_before": failed_state["finished_at"] + 1,
                })
            payload_path.write_bytes(payload)
            cleaned = cleanup_git_snapshot({
                **snapshot_info,
                "snapshot_path": failed["source_snapshot_path"],
                "retention_before": failed_state["finished_at"] + 1,
            })
            self.assertTrue(cleaned["cleaned"])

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
                "state_dir": str(root.parent / (root.name + "-worker-state")),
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
                "job_id": job_id, "state_dir": str(root.parent / (root.name + "-worker-state")),
                "state_path": result["state_path"],
            })
            self.assertTrue(inspection["snapshot_exists"])
            self.assertTrue(inspection["rebuildable"])
            with self.assertRaisesRegex(ValueError, "retention deadline"):
                cleanup_git_snapshot({
                    "job_id": job_id, "state_dir": str(root.parent / (root.name + "-worker-state")),
                    "state_path": result["state_path"],
                    "snapshot_path": result["source_snapshot_path"],
                    "retention_before": state["finished_at"] - 1,
                })
            cleaned = cleanup_git_snapshot({
                "job_id": job_id, "state_dir": str(root.parent / (root.name + "-worker-state")),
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

    def test_remote_runner_records_only_declared_cleanup_files_at_success(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "temporary.out"
            kept = Path(directory) / "keep.out"
            result = launch_job({
                "job_id": "52345678-1234-1234-1234-123456789abc",
                "command": [sys.executable, "-c",
                            "from pathlib import Path; Path('temporary.out').write_text('x'); Path('keep.out').write_text('y')"],
                "working_directory": directory,
                "state_dir": directory + "/state",
                "env": {}, "gpu_indices": [],
                "cleanup_paths": ["temporary.out"],
            })
            state = {"status": "starting"}
            for _ in range(100):
                state = job_status({"state_path": result["state_path"]})
                if state.get("status") in ("succeeded", "failed"):
                    break
                time.sleep(0.05)
            self.assertEqual(state["status"], "succeeded")
            self.assertEqual([item["relative_path"] for item in state["cleanup_manifest"]], ["temporary.out"])
            self.assertEqual(state["cleanup_manifest"][0]["inode"], target.stat().st_ino)
            self.assertTrue(kept.exists())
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
