import tempfile
import unittest
from pathlib import Path

from multiserver.jobs import JobQueue


class TelemetryHistoryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.queue = JobQueue(Path(self.temp.name) / "jobs.sqlite3")

    def tearDown(self):
        self.temp.cleanup()

    @staticmethod
    def node(load, memory_used, gpu, home_used, status="online"):
        return {
            "status": status,
            "cpu_count": 8,
            "load_average": [load, load, load],
            "memory": {"MemTotal": 1000, "MemAvailable": 1000 - memory_used},
            "gpus": [{"utilization_percent": gpu}],
            "disks": [{
                "path": "/home/liq", "capacity_bytes": 1000,
                "available_bytes": 1000 - home_used,
            }],
        }

    def test_samples_are_rate_limited_and_history_is_bucketed_by_node(self):
        start = 1_700_000_040
        self.assertTrue(self.queue.record_cluster_telemetry({
            "node-a": self.node(4, 300, 20, 500),
            "node-b": self.node(2, 500, 60, 700),
        }, now=start))
        self.assertFalse(self.queue.record_cluster_telemetry({
            "node-a": self.node(8, 900, 90, 900),
        }, now=start + 30))
        self.assertTrue(self.queue.record_cluster_telemetry({
            "node-a": self.node(2, 500, 40, 600),
        }, sample_interval_seconds=1, now=start + 10))

        history = self.queue.cluster_telemetry_history(hours=1, now=start + 60)
        self.assertEqual(set(history["nodes"]), {"node-a", "node-b"})
        self.assertEqual(len(history["nodes"]["node-a"]), 1)
        sample = history["nodes"]["node-a"][0]
        self.assertEqual(sample["cpu_load_percent"], 37.5)
        self.assertEqual(sample["memory_used_percent"], 40)
        self.assertEqual(sample["gpu_utilization_percent"], 30)
        self.assertEqual(sample["home_used_percent"], 55)
        filtered = self.queue.cluster_telemetry_history(hours=1, node_id="node-b", now=start + 60)
        self.assertEqual(list(filtered["nodes"]), ["node-b"])

    def test_offline_samples_do_not_create_fake_zero_metrics(self):
        now = 1_700_000_000
        self.queue.record_cluster_telemetry({
            "node-a": self.node(0, 0, 0, 0, status="offline"),
        }, now=now)
        sample = self.queue.cluster_telemetry_history(hours=1, now=now + 1)["nodes"]["node-a"][0]
        self.assertEqual(sample["status"], "offline")
        self.assertIsNone(sample["cpu_load_percent"])
        self.assertIsNone(sample["memory_used_percent"])
        self.assertIsNone(sample["gpu_utilization_percent"])
        self.assertIsNone(sample["home_used_percent"])

    def test_old_samples_are_removed_on_new_samples(self):
        start = 1_700_000_000
        self.queue.record_cluster_telemetry({"node-a": self.node(1, 200, 10, 300)}, now=start)
        self.queue.record_cluster_telemetry(
            {"node-a": self.node(2, 300, 20, 400)},
            sample_interval_seconds=1, retention_days=1, now=start + 86401,
        )
        history = self.queue.cluster_telemetry_history(hours=168, now=start + 86402)
        self.assertEqual(len(history["nodes"]["node-a"]), 1)
        self.assertEqual(history["nodes"]["node-a"][0]["cpu_load_percent"], 25)

    def test_invalid_history_ranges_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "hours"):
            self.queue.cluster_telemetry_history(hours=0)
        with self.assertRaisesRegex(ValueError, "max_points"):
            self.queue.cluster_telemetry_history(max_points=0)


if __name__ == "__main__":
    unittest.main()
