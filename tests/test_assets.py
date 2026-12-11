import hashlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from multiserver.assets import AssetRegistry
from multiserver.cli import fetch, publish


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

    def test_fetch_registered_asset_and_reuse_verified_cache(self):
        storage = Path(self.temp.name) / "storage"
        storage.mkdir()
        weights = storage / "model.pt"
        weights.write_bytes(b"weights")
        asset = self.registry.register({
            **self.record(str(weights)), "verification_status": "verified",
        })
        config = {"storage": {"root": str(storage)}}
        cache = Path(self.temp.name) / "cache"
        result = fetch(config, asset["asset_id"], cache, registry=self.registry)
        self.assertEqual(Path(result["path"]).read_bytes(), b"weights")
        self.assertFalse(result["cached"])
        self.assertTrue(fetch(config, asset["asset_id"], cache, registry=self.registry)["cached"])

    def test_worker_fetches_centrally_registered_asset_without_local_record(self):
        root = Path(self.temp.name) / "archive"
        root.mkdir()
        model = root / "model.pt"
        model.write_bytes(b"weights")
        record = dict(self.record(str(model)), asset_id="shared-model", verification_status="verified")
        config = {"storage": {"root": str(root)}, "asset_registry_url": "http://lab-control:8766/"}
        cache = Path(self.temp.name) / "cache"
        with patch("multiserver.cli.urlopen", return_value=io.BytesIO(json.dumps(record).encode())) as request:
            result = fetch(config, "shared-model", cache, registry=self.registry)
        request.assert_called_once_with("http://lab-control:8766/api/assets/shared-model", timeout=8)
        self.assertEqual(Path(result["path"]).read_bytes(), b"weights")

    def test_remote_registry_cannot_select_a_path_outside_archive(self):
        root = Path(self.temp.name) / "archive"
        record = dict(self.record(str(root.parent / "outside.pt")), asset_id="outside", verification_status="verified")
        config = {"storage": {"root": str(root)}, "asset_registry_url": "http://lab-control:8766"}
        with patch("multiserver.cli.urlopen", return_value=io.BytesIO(json.dumps(record).encode())):
            with self.assertRaisesRegex(ValueError, "outside the storage root"):
                fetch(config, "outside", root.parent / "cache")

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

    def test_republishing_existing_archive_repairs_registry_and_retries_backup(self):
        root = Path(self.temp.name)
        source = root / "run"
        source.mkdir()
        (source / "best.pt").write_bytes(b"weights")
        database = root / "registry.sqlite3"
        config = {
            "storage": {"root": str(root / "archive")},
            "backup": {"ssh_host": "backup", "root": "/backup"},
            "task_database": str(database),
        }
        metadata = {"retention_class": "critical"}
        spec = {"metadata": metadata, "outputs": ["best.pt"]}
        with patch("multiserver.cli.backup_asset", side_effect=OSError("backup unavailable")):
            first = publish(config, "retry-run", source, spec, root / "locks")
        self.assertTrue(first["assets"])
        self.assertEqual(first["assets"][0]["backup_status"], "failed")

        with patch("multiserver.cli.backup_asset", return_value={
            "path": "/backup/runs/retry-run/best.pt", "status": "verified",
        }) as backup:
            second = publish(config, "retry-run", source, spec, root / "locks")
        self.assertTrue(second["existing"])
        self.assertEqual(second["assets"][0]["backup_status"], "verified")
        backup.assert_called_once()
        self.assertEqual(len(AssetRegistry(database).search(experiment_id="retry-run")), 1)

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
