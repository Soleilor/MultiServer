import hashlib
import json
import tempfile
import unittest
import os
from pathlib import Path
from unittest.mock import patch

from multiserver.archive_storage import choose_target, storage_targets, target_for_path
from multiserver.assets import AssetRegistry
from multiserver.cli import fetch, publish


class ArchiveStorageTests(unittest.TestCase):
    def test_selects_first_target_that_preserves_its_reserve(self):
        targets = [
            {"root": "/archive45", "minimum_free_bytes": 300},
            {"root": "/archive37", "minimum_free_bytes": 0},
        ]
        self.assertEqual(choose_target(targets, 100, {"/archive45": 450, "/archive37": 100}), targets[0])
        self.assertEqual(choose_target(targets, 100, {"/archive45": 399, "/archive37": 100}), targets[1])
        with self.assertRaisesRegex(ValueError, "No archive target"):
            choose_target(targets, 101, {"/archive45": 399, "/archive37": 100})

    def test_target_for_path_prefers_longest_configured_root(self):
        targets = [
            {"root": "/data", "node_id": "a"},
            {"root": "/data/archive", "node_id": "b"},
        ]
        target, relative = target_for_path(targets, "/data/archive/runs/run/model.pt")
        self.assertEqual(target["node_id"], "b")
        self.assertEqual(relative.as_posix(), "runs/run/model.pt")

    def test_registered_asset_fetch_routes_to_its_archive_node(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            content = b"checkpoint"
            checksum = hashlib.sha256(content).hexdigest()
            registry = AssetRegistry(root / "assets.sqlite3")
            record = registry.register({
                "asset_type": "checkpoint", "experiment_id": "run-1",
                "canonical_path": "/archive37/runs/run-1/model.pt",
                "sha256": checksum, "size_bytes": len(content),
                "verification_status": "verified",
            })
            config = {
                "storage": {"root": "/archive45", "ssh_host": "store45", "fallbacks": [
                    {"root": "/archive37", "ssh_host": "store37", "node_id": "37"},
                ]},
                "nodes": {"37": {"ssh_password_env": "ARCHIVE37_PASSWORD"}},
            }
            cache = root / "cache"
            with patch.dict(os.environ, {"ARCHIVE37_PASSWORD": "node-password"}), patch(
                "multiserver.cli.call_endpoint", return_value={"sha256": checksum, "path": "/archive37/runs/run-1/model.pt"},
            ) as endpoint, patch(
                "multiserver.cli.transfer", side_effect=lambda source, destination, **kwargs: Path(destination).write_bytes(content),
            ) as transfer:
                result = fetch(config, record["asset_id"], cache, password="default", registry=registry)
            self.assertEqual(Path(result["path"]).read_bytes(), content)
            self.assertEqual(endpoint.call_args.args[:2], ("store37", "inspect_job_output"))
            self.assertEqual(endpoint.call_args.kwargs["password"], "node-password")
            self.assertEqual(transfer.call_args.kwargs["host"], "store37")

    def test_publish_uses_fallback_when_primary_is_below_reserve(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "run"
            source.mkdir()
            (source / "model.pt").write_bytes(b"weights")
            config = {
                "task_database": str(root / "assets.sqlite3"),
                "storage": {
                    "root": "/archive45", "ssh_host": "store45", "minimum_free_bytes": 300,
                    "fallbacks": [{"root": "/archive37", "ssh_host": "store37"}],
                },
            }
            free = {"/archive45": 250, "/archive37": 1000}

            def endpoint(host, operation, **kwargs):
                if operation == "status":
                    return False
                if operation == "archive_staging_status":
                    return {"exists": False, "remaining_bytes": 0}
                if operation == "archive_capacity":
                    return {"available_bytes": free[kwargs["root"]]}
                if operation == "prepare":
                    stage = root / "stage"
                    stage.mkdir(exist_ok=True)
                    (stage / ".expected.json").write_text(json.dumps(kwargs["manifest"], sort_keys=True))
                    return str(stage)
                if operation == "commit":
                    return kwargs["root"] + "/runs/" + kwargs["run_id"]
                raise AssertionError(operation)

            with patch("multiserver.cli.call_endpoint", side_effect=endpoint) as call, patch(
                "multiserver.cli.transfer", return_value=None,
            ):
                result = publish(
                    config, "run-1", source,
                    {"metadata": {}, "outputs": ["model.pt"]}, root / "locks",
                )
            self.assertEqual(result["archive_root"], "/archive37")
            used_capacities = [call_item.args[0] for call_item in call.call_args_list if call_item.args[1] == "archive_capacity"]
            self.assertEqual(used_capacities, ["store45", "store37"])

    def test_storage_targets_keeps_single_root_config_compatible(self):
        self.assertEqual(storage_targets({"storage": {"root": "/archive"}})[0]["root"], "/archive")


if __name__ == "__main__":
    unittest.main()
