import json
import os
from pathlib import Path
import tempfile
import unittest

from multiserver.weft_backend import WeftBackend


class WeftBackendTests(unittest.TestCase):
    def test_submit_uses_pinned_node_and_idempotency_key(self):
        captured = {}

        def runner(arguments, **kwargs):
            captured["arguments"] = arguments
            captured["environment"] = kwargs["env"]
            return type("Result", (), {
                "returncode": 0,
                "stdout": json.dumps({
                    "api_version": "weft.run.receipt.v1",
                    "job_id": "wj42",
                    "accepted_immediately": True,
                }),
                "stderr": "",
            })()

        with tempfile.TemporaryDirectory() as directory:
            backend = WeftBackend({"weft": {
                "binary": "/opt/weft", "asset_names": {"asset-1": "researchhub/model-v1"},
            }}, runner=runner)
            spec = {
                "name": "trial", "command": ["python", "train.py", "--seed", "4"],
                "working_directory": directory,
                "resources": {
                    "gpu_count": 1, "gpu_type": "A100", "min_gpu_memory_mib": 80 * 1024,
                    "cpu_count": 4, "ram_mib": 4097,
                },
                "inputs": ["asset-1"],
                "outputs": ["checkpoints/model.pt"],
                "env": {"OMP_NUM_THREADS": "4", "MODEL_TOKEN": "hidden-value"},
            }
            result = backend.submit(
                spec, "node45", "researchhub-job-1", gpu_indices=[1],
            )

        args = captured["arguments"]
        self.assertEqual(result["job_id"], "wj42")
        self.assertIn("node45", args)
        self.assertIn("multiserver:researchhub-job-1", args)
        self.assertIn("OMP_NUM_THREADS=4", args)
        self.assertIn("CUDA_VISIBLE_DEVICES=1", args)
        self.assertIn("asset:researchhub/model-v1", args)
        self.assertIn("checkpoints/model.pt", args)
        self.assertIn("A100", args)
        self.assertIn("--gpu-mem", args)
        self.assertEqual(args[args.index("--gpu-mem") + 1], "0")
        self.assertIn("MODEL_TOKEN=env:MODEL_TOKEN", args)
        self.assertNotIn("hidden-value", args)
        self.assertEqual(captured["environment"]["MODEL_TOKEN"], "hidden-value")

    def test_gpu_request_disables_weft_default_memory_floor_even_if_spec_has_estimate(self):
        captured = {}

        def runner(arguments, **kwargs):
            captured["arguments"] = arguments
            return type("Result", (), {
                "returncode": 0,
                "stdout": json.dumps({
                    "api_version": "weft.run.receipt.v1",
                    "job_id": "wj44",
                    "accepted_immediately": True,
                }),
                "stderr": "",
            })()

        with tempfile.TemporaryDirectory() as directory:
            backend = WeftBackend({"weft": {}}, runner=runner)
            backend.submit({
                "command": ["python3", "train.py"],
                "working_directory": directory,
                "resources": {"gpu_count": 1},
            }, "node37", "researchhub-job-3", gpu_indices=[0])

        self.assertIn("--gpu-mem", captured["arguments"])
        index = captured["arguments"].index("--gpu-mem")
        self.assertEqual(captured["arguments"][index + 1], "0")

    def test_submit_accepts_a_durable_queued_receipt(self):
        def runner(arguments, **kwargs):
            return type("Result", (), {
                "returncode": 0,
                "stdout": json.dumps({
                    "api_version": "weft.run.receipt.v1",
                    "job_id": "wj43",
                    "placement_decision": "queued",
                    "accepted_immediately": False,
                }),
                "stderr": "",
            })()

        backend = WeftBackend({"weft": {}}, runner=runner)
        result = backend.submit(
            {"command": ["true"], "working_directory": "/tmp"},
            "node37", "researchhub-job-2",
        )
        self.assertEqual(result["job_id"], "wj43")

    def test_cleanup_preview_requires_matching_host_and_retention(self):
        candidate = {"kind": "log", "host": "node37", "path": "/tmp/tmux-a.20261201.log"}

        def runner(arguments, **kwargs):
            self.assertEqual(arguments[1:4], ["researchhub-cleanup", "preview", "node37"])
            return type("Result", (), {
                "returncode": 0,
                "stdout": json.dumps({
                    "api_version": "weft.researchhub.cleanup.v1", "host": "node37",
                    "retention_days": 30, "cutoff_unix": 100,
                    "candidates": [candidate],
                }),
                "stderr": "",
            })()

        manifest = WeftBackend({"weft": {}}, runner=runner).cleanup_preview("node37", 30)
        self.assertEqual(manifest["candidates"], [candidate])

    def test_cleanup_apply_uses_private_temporary_manifest_and_checks_receipt(self):
        candidate = {"kind": "log", "host": "node37", "path": "/tmp/tmux-a.20261201.log"}
        manifest = {
            "api_version": "weft.researchhub.cleanup.v1", "host": "node37",
            "retention_days": 30, "cutoff_unix": 100, "candidates": [candidate],
        }
        captured = {}

        def runner(arguments, **kwargs):
            manifest_path = Path(arguments[-1])
            captured["mode"] = manifest_path.stat().st_mode & 0o777
            captured["manifest"] = json.loads(manifest_path.read_text())
            captured["path"] = manifest_path
            return type("Result", (), {
                "returncode": 0,
                "stdout": json.dumps({
                    "api_version": "weft.researchhub.cleanup.v1", "host": "node37",
                    "results": [{"candidate": candidate, "deleted": True}],
                }),
                "stderr": "",
            })()

        with tempfile.TemporaryDirectory() as directory:
            backend = WeftBackend({"weft": {
                "state_home": directory, "binary": "/opt/weft",
            }}, runner=runner)
            response = backend.cleanup_apply("node37", manifest)
            self.assertFalse(captured["path"].exists())

        self.assertEqual(captured["mode"], 0o600)
        self.assertEqual(captured["manifest"], manifest)
        self.assertTrue(response["results"][0]["deleted"])

    def test_status_requires_matching_versioned_job_record(self):
        def runner(arguments, **kwargs):
            return type("Result", (), {
                "returncode": 0,
                "stdout": json.dumps({"job_id": "wj8", "status": "running", "version": 1}),
                "stderr": "",
            })()

        backend = WeftBackend({"weft": {}}, runner=runner)
        self.assertEqual(backend.status("wj8")["status"], "running")
        with self.assertRaises(ValueError):
            backend.status("../../etc/passwd")

    def test_configured_home_is_passed_to_weft_process(self):
        with tempfile.TemporaryDirectory() as directory:
            backend = WeftBackend({"weft": {"home": directory}})
            self.assertEqual(backend._environment()["HOME"], directory)

    def test_password_mode_requires_installed_wrappers(self):
        with tempfile.TemporaryDirectory() as directory:
            sshpass = Path(directory) / "sshpass"
            sshpass.touch()
            backend = WeftBackend({
                "weft": {"ssh_wrapper_dir": directory, "sshpass_bin": str(sshpass)},
            }, password="from-environment")
            with self.assertRaisesRegex(RuntimeError, "Install the Weft password SSH wrappers"):
                backend._environment()


if __name__ == "__main__":
    unittest.main()
