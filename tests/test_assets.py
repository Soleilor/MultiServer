import hashlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from multiserver.assets import AssetRegistry
from multiserver.cli import fetch, prepare_worker_inputs, publish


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

    def test_storage_summary_groups_verified_duplicate_content_without_counting_unverified(self):
        shared = self.record("/archive/frb/shared-a.pt", b"shared")
        first_asset = self.registry.register({**shared, "verification_status": "verified"})
        self.registry.pin(first_asset["asset_id"])
        self.registry.register({
            **shared, "canonical_path": "/archive/frb/shared-b.pt",
            "verification_status": "verified",
        })
        self.registry.register({
            **self.record("/archive/other/unique.json", b"unique"),
            "project_id": "other", "asset_type": "artifact", "verification_status": "verified",
        })
        self.registry.register({
            **self.record("/archive/frb/unverified.pt", b"pending"),
            "verification_status": "unverified",
        })

        summary = self.registry.storage_summary()

        self.assertEqual(summary["asset_count"], 4)
        self.assertEqual(summary["pinned_asset_count"], 1)
        self.assertEqual(summary["verified_asset_count"], 3)
        self.assertEqual(summary["verified_logical_bytes"], 18)
        self.assertEqual(summary["unique_verified_content_bytes"], 12)
        self.assertEqual(summary["duplicate_verified_content_bytes"], 6)
        self.assertEqual(summary["duplicate_verified_content_groups"], 1)
        self.assertEqual(summary["unverified_asset_count"], 1)
        by_project = {row["project_id"]: row for row in summary["projects"]}
        self.assertEqual(by_project["frb"]["verified_logical_bytes"], 12)
        self.assertEqual(by_project["frb"]["duplicate_verified_content_bytes"], 6)
        self.assertEqual(by_project["other"]["unique_verified_content_bytes"], 6)
        self.assertIn("not measured filesystem allocation", summary["scope"])

    def test_register_search_and_pin_preserves_provenance(self):
        asset = self.registry.register(self.record())
        self.assertEqual(asset["dependencies"], ["dataset-v1"])
        pinned = self.registry.pin(asset["asset_id"])
        self.assertTrue(pinned["pinned"])
        self.assertEqual(self.registry.search(project_id="frb", pinned=True)[0]["git_revision"], "abc123")

    def test_dependency_graph_follows_lineage_and_marks_missing_assets(self):
        source = self.registry.register({
            **self.record("/archive/frb/source.pt", b"source"),
            "asset_id": "source-asset", "dependencies": [],
        })
        model = self.registry.register({
            **self.record("/archive/frb/model.pt", b"model"),
            "asset_id": "model-asset", "dependencies": [source["asset_id"], "legacy-data"],
        })

        graph = self.registry.dependency_graph(model["asset_id"])

        self.assertEqual(graph["root_asset_id"], "model-asset")
        self.assertEqual({node["asset_id"] for node in graph["nodes"]}, {
            "model-asset", "source-asset", "legacy-data",
        })
        missing = next(node for node in graph["nodes"] if node["asset_id"] == "legacy-data")
        self.assertTrue(missing["missing"])
        self.assertEqual(graph["edges"], [
            {"source": "legacy-data", "target": "model-asset"},
            {"source": "source-asset", "target": "model-asset"},
        ])
        limited = self.registry.dependency_graph(model["asset_id"], limit=1)
        self.assertEqual(len(limited["nodes"]), 1)
        self.assertTrue(limited["truncated"])

    def test_search_can_return_filtered_total_for_asset_pagination(self):
        self.registry.register(self.record("/archive/frb/a.pt", b"first"))
        self.registry.register(self.record("/archive/frb/b.pt", b"second"))
        self.registry.register({
            **self.record("/archive/other/c.pt", b"third"), "project_id": "other",
        })

        result = self.registry.search(project_id="frb", limit=1, offset=1, include_total=True)

        self.assertEqual(result["total"], 2)
        self.assertEqual(result["limit"], 1)
        self.assertEqual(result["offset"], 1)
        self.assertEqual(len(result["items"]), 1)
        self.assertEqual(result["items"][0]["project_id"], "frb")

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

    def test_worker_input_prefetch_fails_closed_without_launcher(self):
        with self.assertRaisesRegex(RuntimeError, "worker_fetch_launcher"):
            prepare_worker_inputs({}, {"ssh_host": "worker"}, {"inputs": ["model-v1"]})

    def test_worker_resident_input_does_not_require_cache_launcher(self):
        result = prepare_worker_inputs(
            {"input_locations": {"dataset-v1": "worker-a"}},
            {"ssh_host": "worker", "worker_fetch_launcher": None},
            {"inputs": ["dataset-v1"]},
        )
        self.assertEqual(result, {})

    def test_worker_asset_inputs_are_transferred_to_the_digest_cache(self):
        with patch("multiserver.cli.run_ssh", return_value='{"model-v1":"/cache/model.pt"}') as remote:
            result = prepare_worker_inputs(
                {},
                {"ssh_host": "worker", "worker_fetch_launcher": "/opt/multiserver-fetch"},
                {"inputs": ["model-v1"]},
            )
        self.assertEqual(result, {"model-v1": "/cache/model.pt"})
        self.assertEqual(remote.call_args.kwargs["timeout"], 3600)
        self.assertIn("model-v1", remote.call_args.kwargs["input_data"])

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

    def test_register_rejects_invalid_field_types_before_writing(self):
        invalid_records = [
            (None, "object"),
            ({**self.record(), "sha256": None}, "SHA-256"),
            ({**self.record(), "size_bytes": True}, "non-negative integer"),
            ({**self.record(), "canonical_path": " "}, "canonical_path"),
            ({**self.record(), "dependencies": "dataset-v1"}, "dependencies"),
            ({**self.record(), "dependencies": ["dataset-v1", 2]}, "dependencies"),
            ({**self.record(), "pinned": "false"}, "boolean"),
            ({**self.record(), "project_id": 7}, "project_id"),
        ]
        for record, message in invalid_records:
            with self.subTest(record=record):
                with self.assertRaisesRegex(ValueError, message):
                    self.registry.register(record)
        self.assertEqual(self.registry.search(), [])

    def test_pin_rejects_non_boolean_values(self):
        asset = self.registry.register(self.record())
        with self.assertRaisesRegex(ValueError, "boolean"):
            self.registry.pin(asset["asset_id"], pinned="false")
        self.assertFalse(self.registry.get(asset["asset_id"])["pinned"])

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
