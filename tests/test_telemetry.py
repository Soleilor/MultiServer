import unittest
from unittest.mock import patch

from multiserver.endpoint import dispatch, telemetry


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


if __name__ == "__main__":
    unittest.main()
