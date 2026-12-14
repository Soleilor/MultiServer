import hashlib
import tempfile
import unittest
from pathlib import Path

from multiserver.assets import AssetRegistry
from multiserver.input_requirements import InputResolutionError, resolve_job_inputs


class InputRequirementTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.registry = AssetRegistry(Path(self.temp.name) / "assets.sqlite3")

    def tearDown(self):
        self.temp.cleanup()

    def register(self, path, content, **metadata):
        return self.registry.register({
            "asset_type": metadata.pop("asset_type", "checkpoint"),
            "canonical_path": path,
            "sha256": hashlib.sha256(content).hexdigest(),
            "size_bytes": len(content),
            "verification_status": metadata.pop("verification_status", "verified"),
            **metadata,
        })

    def test_resolves_one_verified_asset_and_records_provenance(self):
        asset = self.register(
            "/archive/frb/model.pt", b"weights", project_id="frb-v42",
        )
        spec = {
            "name": "train", "inputs": ["already-registered"],
            "input_requirements": [{
                "filename": "model.pt", "asset_type": "checkpoint",
                "project_id": "frb-v42",
            }],
        }

        resolved = resolve_job_inputs(spec, self.registry)

        self.assertEqual(resolved["inputs"], ["already-registered", asset["asset_id"]])
        self.assertNotIn("input_requirements", resolved)
        self.assertEqual(resolved["input_resolution"][0]["sha256"], asset["sha256"])
        self.assertEqual(spec["input_requirements"][0]["filename"], "model.pt")

    def test_missing_or_ambiguous_assets_fail_with_actionable_candidates(self):
        cases = (
            ("missing.pt", [], "missing"),
            ("shared.pt", ["/one/shared.pt", "/two/shared.pt"], "ambiguous"),
        )
        for filename, paths, reason in cases:
            with self.subTest(reason=reason):
                for path in paths:
                    self.register(path, path.encode())
                with self.assertRaises(InputResolutionError) as raised:
                    resolve_job_inputs({
                        "input_requirements": [{"filename": filename}],
                    }, self.registry)
                issue = raised.exception.payload["issues"][0]
                self.assertEqual(issue["reason"], reason)
                if reason == "ambiguous":
                    self.assertEqual(len(issue["candidates"]), 2)
                with self.registry._connect() as connection:
                    self.assertEqual(connection.execute("SELECT COUNT(*) FROM assets").fetchone()[0], len(paths))
                with self.registry._connect() as connection:
                    connection.execute("DELETE FROM assets")

    def test_unverified_asset_does_not_resolve(self):
        self.register("/archive/model.pt", b"weights", verification_status="unverified")
        with self.assertRaises(InputResolutionError) as raised:
            resolve_job_inputs({"input_requirements": [{"filename": "model.pt"}]}, self.registry)
        self.assertEqual(raised.exception.payload["issues"][0]["reason"], "unverified")

    def test_selector_requires_filename_or_digest_and_rejects_paths(self):
        for requirement in ({"asset_type": "checkpoint"}, {"filename": "../model.pt"}, {"sha256": "A" * 64}):
            with self.subTest(requirement=requirement):
                with self.assertRaises(InputResolutionError) as raised:
                    resolve_job_inputs({"input_requirements": [requirement]}, self.registry)
                self.assertEqual(raised.exception.payload["issues"][0]["reason"], "invalid")


if __name__ == "__main__":
    unittest.main()
