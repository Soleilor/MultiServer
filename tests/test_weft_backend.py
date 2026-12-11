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
        self.assertIn("80", args)
        self.assertIn("MODEL_TOKEN=env:MODEL_TOKEN", args)
        self.assertNotIn("hidden-value", args)
        self.assertEqual(captured["environment"]["MODEL_TOKEN"], "hidden-value")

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
