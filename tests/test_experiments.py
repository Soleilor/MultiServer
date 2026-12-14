import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from multiserver.assets import AssetRegistry
from multiserver.experiments import MAX_CURVE_POINTS, _curve_points, compare_experiments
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
                content = json.dumps({
                    "metrics": {"ap50": score, "count": 10},
                    "curves": {
                        "loss": [1.5, 0.9, 0.4],
                        "accuracy": {"steps": [0, 2, 4], "values": [0.4, 0.7, score]},
                        "precision": [{"step": 1, "value": score}, {"step": 3, "value": score + 0.01}],
                    },
                }).encode()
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
            curves = result["experiments"][0]["metric_curves"]
            self.assertEqual(curves["loss"], [
                {"step": 0, "value": 1.5},
                {"step": 1, "value": 0.9},
                {"step": 2, "value": 0.4},
            ])
            self.assertEqual(curves["accuracy"][-1], {"step": 4, "value": 0.8})
            self.assertEqual(result["experiments"][0]["git_revision"], "abc123")

    def test_curve_points_filters_invalid_values_and_bounds_long_series(self):
        points = _curve_points([
            {"step": 4, "value": 2.0},
            {"step": 1, "value": 1.0},
            {"step": 2, "value": float("nan")},
            {"step": True, "value": 3.0},
        ])
        self.assertEqual(points, [
            {"step": 1, "value": 1.0},
            {"step": 4, "value": 2.0},
        ])

        long_series = _curve_points(list(range(MAX_CURVE_POINTS + 500)))
        self.assertEqual(len(long_series), MAX_CURVE_POINTS)
        self.assertEqual(long_series[0], {"step": 0, "value": 0})
        self.assertEqual(long_series[-1], {
            "step": MAX_CURVE_POINTS + 499,
            "value": MAX_CURVE_POINTS + 499,
        })

    def test_rejects_unknown_experiment(self):
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / "state.sqlite3"
            with self.assertRaisesRegex(ValueError, "Unknown experiment"):
                compare_experiments(["missing", "other"], {}, JobQueue(db), AssetRegistry(db))


if __name__ == "__main__":
    unittest.main()
