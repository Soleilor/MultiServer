import unittest
from unittest.mock import patch
import json
import sys
import tempfile
import time
from pathlib import Path

from multiserver.endpoint import _LOCAL_WORKERS, dispatch, job_status, launch_job, telemetry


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
