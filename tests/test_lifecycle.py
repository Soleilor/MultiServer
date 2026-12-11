import hashlib
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from multiserver.assets import AssetRegistry
from multiserver.jobs import JobQueue
from multiserver.lifecycle import CleanupManager


class CleanupManagerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name).resolve()
        self.db = self.root / "state.sqlite3"
        self.cache = self.root / "managed-cache"
        self.cache.mkdir()
        self.archive = self.root / "archive"
        self.archive.mkdir()
        self.registry = AssetRegistry(self.db)
        self.jobs = JobQueue(self.db)
        self.manager = CleanupManager(self.db, [str(self.cache)], retention_days=30,
                                      plan_dir=self.root / "plans")
        content = b"reconstructible cached model"
        self.cache_file = self.cache / "cached.pt"
        self.cache_file.write_bytes(content)
        self.canonical = self.archive / "model.pt"
        self.canonical.write_bytes(content)
        old = time.time() - 40 * 86400
        os.utime(self.cache_file, (old, old))
        self.asset = self.registry.register({
            "asset_type": "checkpoint", "sha256": hashlib.sha256(content).hexdigest(),
            "size_bytes": len(content), "canonical_path": str(self.canonical),
            "verification_status": "verified", "backup_status": "verified",
        })

    def tearDown(self):
        self.temp.cleanup()

    def test_preview_requires_verified_reconstruction_copy_and_retention_age(self):
        plan = self.manager.preview()
        self.assertEqual([item["path"] for item in plan["candidates"]], [str(self.cache_file)])
        self.assertEqual(plan["status"], "preview")

    def test_preview_does_not_hash_archive_when_no_cache_file_is_eligible(self):
        os.utime(self.cache_file, None)
        with patch.object(self.manager, "_sha256", wraps=self.manager._sha256) as sha:
            self.assertEqual(self.manager.preview()["candidates"], [])
        sha.assert_not_called()

    def test_preview_still_verifies_a_matching_archive_file(self):
        self.canonical.write_bytes(b"x" * self.cache_file.stat().st_size)
        plan = self.manager.preview()
        self.assertEqual(plan["candidates"], [])
        self.assertEqual(plan["skipped"][0]["reason"], "no verified canonical asset found")

    def test_active_job_reference_protects_cache_file(self):
        self.jobs.submit({"name": "active-reference", "inputs": [str(self.cache_file)]})
        plan = self.manager.preview()
        self.assertEqual(plan["candidates"], [])
        self.assertTrue(any(item["reason"] == "referenced by queued or running job" for item in plan["skipped"]))

    def test_apply_requires_exact_confirmation_and_rechecks_file(self):
        plan = self.manager.preview()
        with self.assertRaisesRegex(ValueError, "Confirmation"):
            self.manager.apply(plan["plan_id"], "yes")
        with patch.object(self.manager, "_check_open"):
            applied = self.manager.apply(plan["plan_id"], "DELETE " + plan["plan_id"])
        self.assertEqual(applied["status"], "applied")
        self.assertFalse(self.cache_file.exists())
        self.assertTrue(self.canonical.exists())

    def test_apply_preserves_file_registered_as_canonical_after_preview(self):
        plan = self.manager.preview()
        self.registry.register({
            "asset_type": "checkpoint", "canonical_path": str(self.cache_file),
            "sha256": self.asset["sha256"], "size_bytes": self.asset["size_bytes"],
        })
        with patch.object(self.manager, "_check_open"):
            result = self.manager.apply(plan["plan_id"], "DELETE " + plan["plan_id"])
        self.assertTrue(self.cache_file.is_file())
        self.assertEqual(result["last_failures"][0]["error"], "path is a registered canonical asset")

    def test_apply_rejects_parent_symlink_even_if_file_identity_is_unchanged(self):
        directory = self.cache / "nested"
        directory.mkdir()
        cached = self.cache_file.rename(directory / self.cache_file.name)
        plan = self.manager.preview()
        outside = directory.rename(self.root / "outside")
        directory.symlink_to(outside, target_is_directory=True)
        with patch.object(self.manager, "_check_open"):
            result = self.manager.apply(plan["plan_id"], "DELETE " + plan["plan_id"])
        self.assertTrue((outside / cached.name).is_file())
        self.assertIn("traverses a symlink", result["last_failures"][0]["error"])

    def test_apply_rejects_symlink_above_managed_root(self):
        parent = self.root / "parent"
        parent.mkdir()
        self.cache = self.cache.rename(parent / self.cache.name)
        self.manager.roots = [self.cache]
        plan = self.manager.preview()
        self.assertEqual(len(plan["candidates"]), 1)
        outside = parent.rename(self.root / "outside")
        parent.symlink_to(outside, target_is_directory=True)
        with patch.object(self.manager, "_check_open"):
            result = self.manager.apply(plan["plan_id"], "DELETE " + plan["plan_id"])
        self.assertTrue((outside / self.cache.name / self.cache_file.name).is_file())
        self.assertIn("traverses a symlink", result["last_failures"][0]["error"])

    def test_changed_file_is_not_removed(self):
        plan = self.manager.preview()
        self.cache_file.write_bytes(b"changed after preview")
        with patch.object(self.manager, "_check_open"):
            result = self.manager.apply(plan["plan_id"], "DELETE " + plan["plan_id"])
        self.assertEqual(result["status"], "partially_applied")
        self.assertTrue(self.cache_file.exists())
        self.assertIn("file changed since preview", result["last_failures"][0]["error"])


if __name__ == "__main__":
    unittest.main()
