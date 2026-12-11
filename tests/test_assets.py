import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from multiserver.assets import AssetRegistry
from multiserver.cli import publish


class AssetRegistryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.registry = AssetRegistry(Path(self.temp.name) / "assets.sqlite3")

    def tearDown(self):
        self.temp.cleanup()

    def record(self, path="/archive/model.pt", content=b"weights"):
        return {
            "asset_type": "checkpoint",
            "project_id": "frb",
            "experiment_id": "run-1",
            "git_revision": "abc123",
            "sha256": hashlib.sha256(content).hexdigest(),
            "size_bytes": len(content),
            "canonical_path": path,
            "dependencies": ["dataset-v1"],
        }

    def test_register_search_and_pin_preserves_provenance(self):
        asset = self.registry.register(self.record())
        self.assertEqual(asset["dependencies"], ["dataset-v1"])
        pinned = self.registry.pin(asset["asset_id"])
        self.assertTrue(pinned["pinned"])
        self.assertEqual(self.registry.search(project_id="frb", pinned=True)[0]["git_revision"], "abc123")

    def test_same_path_and_checksum_is_idempotent(self):
        first = self.registry.register(self.record())
        second = self.registry.register(self.record())
        self.assertEqual(first["asset_id"], second["asset_id"])

    def test_rejects_invalid_checksum(self):
        record = self.record()
        record["sha256"] = "bad"
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            self.registry.register(record)

    def test_publish_registers_only_verified_outputs(self):
        root = Path(self.temp.name)
        source = root / "run"
        source.mkdir()
        (source / "best.pt").write_bytes(b"weights")
        config = {
            "storage": {"root": str(root / "archive")},
            "task_database": str(root / "registry.sqlite3"),
        }
        result = publish(
            config, "run-1", source,
            {"metadata": {"project_id": "frb", "git_revision": "abc123"}, "outputs": ["best.pt"]},
            root / "locks",
        )
        self.assertEqual(result["assets"][0]["verification_status"], "verified")
        registry = AssetRegistry(config["task_database"])
        self.assertEqual(registry.search(project_id="frb")[0]["asset_type"], "checkpoint")

    def test_publish_marks_independent_checkpoint_backup_only_after_verification(self):
        root = Path(self.temp.name)
        source = root / "run"
        source.mkdir()
        (source / "best.pt").write_bytes(b"weights")
        config = {
            "storage": {"root": str(root / "archive")},
            "backup": {"ssh_host": "backup", "root": "/backup"},
            "task_database": str(root / "registry.sqlite3"),
        }
        with patch("multiserver.cli.backup_asset", return_value={"status": "verified", "path": "/backup/model.pt"}) as backup:
            result = publish(
                config, "run-2", source,
                {"metadata": {"project_id": "frb"}, "outputs": ["best.pt"]},
                root / "locks",
            )
        self.assertEqual(result["assets"][0]["backup_status"], "verified")
        backup.assert_called_once()


if __name__ == "__main__":
    unittest.main()
