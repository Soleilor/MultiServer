import unittest

from multiserver.oom import analyze_gpu_oom


class OomDiagnosisTests(unittest.TestCase):
    def setUp(self):
        self.job = {
            "job_id": "job-1",
            "assigned_node": "bed0",
            "spec": {"resources": {
                "gpu_count": 8,
                "gpu_type": "RTX 3090",
                "node_restrictions": ["bed0"],
            }},
        }
        self.cluster = {
            "bed0": {"status": "online", "gpus": [
                {"index": index, "name": "NVIDIA GeForce RTX 3090", "memory_total_mib": 24576}
                for index in range(8)
            ]},
            "node43": {"status": "online", "gpus": [
                {"index": index, "name": "NVIDIA GeForce RTX 3090", "memory_total_mib": 24576,
                 "utilization_percent": 0}
                for index in range(8)
            ]},
            "node213": {"status": "online", "gpus": [
                {"index": index, "name": "NVIDIA GeForce RTX 5090", "memory_total_mib": 32607,
                 "utilization_percent": 10}
                for index in range(8)
            ]},
        }

    def test_extracts_pytorch_memory_evidence_and_larger_candidates(self):
        log = (
            "torch.OutOfMemoryError: CUDA out of memory. Tried to allocate 2.00 GiB. "
            "GPU 0 has a total capacity of 24.00 GiB of which 1.00 GiB is free. "
            "This process has 22.50 GiB memory in use."
        )
        result = analyze_gpu_oom(self.job, log, self.cluster)
        self.assertTrue(result["detected"])
        self.assertEqual(result["evidence"]["failed_allocation_mib"], 2048)
        self.assertEqual(result["evidence"]["reported_gpu_capacity_mib"], 24576)
        self.assertEqual(result["evidence"]["reported_free_memory_mib"], 1024)
        self.assertEqual(result["evidence"]["estimated_process_peak_lower_bound_mib"], 25088)
        candidate = next(item for item in result["candidate_nodes"] if item["node_id"] == "node213")
        self.assertEqual(candidate["memory_total_mib"], 32607)
        self.assertEqual(candidate["low_utilization_gpu_count"], 8)
        self.assertEqual(candidate["required_gpu_count"], 8)
        self.assertFalse(candidate["meets_declared_gpu_type"])
        self.assertFalse(candidate["allowed_by_node_restrictions"])
        self.assertEqual(candidate["retry_resource_overrides"], {
            "node_restrictions": ["node213"], "gpu_type": "NVIDIA GeForce RTX 5090",
        })
        self.assertFalse(result["automatic_retry"])

    def test_reports_when_log_does_not_contain_gpu_oom(self):
        result = analyze_gpu_oom(self.job, "training stopped after a data-loader timeout", self.cluster)
        self.assertFalse(result["detected"])
        self.assertEqual(result["candidate_nodes"], [])

    def test_reservations_reduce_candidate_gpu_count(self):
        result = analyze_gpu_oom(
            self.job,
            "CUDA out of memory. total capacity of 24.00 GiB",
            self.cluster,
            reservations={"node213": list(range(4))},
        )
        candidate = next(item for item in result["candidate_nodes"] if item["node_id"] == "node213")
        self.assertEqual(candidate["low_utilization_gpu_count"], 4)
        self.assertFalse(candidate["meets_gpu_count"])
        self.assertIsNone(candidate["retry_resource_overrides"])


if __name__ == "__main__":
    unittest.main()
