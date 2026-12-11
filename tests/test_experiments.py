import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from multiserver.assets import AssetRegistry
from multiserver.experiments import compare_experiments
from multiserver.jobs import JobQueue


class ExperimentComparisonTests(unittest.TestCase):
    def test_compares_registered_metric_json_and_preserves_provenance(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            registry = AssetRegistry(root / "registry.sqlite3")
            queue = JobQueue(root / "registry.sqlite3")
            records = []
            for experiment_id, score in (("run-a", 0.8), ("run-b", 0.9)):
                run_dir = root / "archive" / "runs" / experiment_id
                run_dir.mkdir(parents=True)
                metric_path = run_dir / "metrics.json"
                content = json.dumps({"metrics": {"ap50": score, "count": 10}}).encode()
                metric_path.write_bytes(content)
                records.append(registry.register({
                    "asset_type": "artifact",
                    "experiment_id": experiment_id,
                    "git_revision": "abc123",
                    "sha256": hashlib.sha256(content).hexdigest(),
                    "size_bytes": len(content),
                    "canonical_path": str(metric_path),
                }))
            result = compare_experiments(
                ["run-a", "run-b"],
                {"storage": {"root": str(root / "archive")}}, queue, registry,
            )
            self.assertEqual(result["metric_columns"], ["ap50", "count"])
            self.assertEqual([row["ap50"] for row in result["metric_table"]], [0.8, 0.9])
            self.assertEqual(result["experiments"][0]["git_revision"], "abc123")

    def test_rejects_unknown_experiment(self):
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / "state.sqlite3"
            with self.assertRaisesRegex(ValueError, "Unknown experiment"):
                compare_experiments(["missing", "other"], {}, JobQueue(db), AssetRegistry(db))


if __name__ == "__main__":
    unittest.main()
