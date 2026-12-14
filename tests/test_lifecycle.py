import hashlib
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from multiserver.assets import AssetRegistry
from multiserver.jobs import JobQueue
from multiserver.lifecycle import CleanupManager, cleanup_plan_summary


class CleanupPlanSummaryTests(unittest.TestCase):
    def test_summary_counts_control_worker_and_snapshot_candidates(self):
        summary = cleanup_plan_summary({
            "candidates": [{"bytes": 3}, {"bytes": 7}],
            "worker_cache_candidates": [{"bytes": 11}],
            "source_snapshots": [{"bytes": 13}],
            "archive_staging": [{"preview_candidate": True}, {"preview_candidate": False}],
            "skipped": [{}, {}],
        })
        self.assertEqual(summary, {
            "control_cache_candidates": 2,
            "worker_cache_candidates": 1,
            "source_snapshots": 1,
            "weft_sessions": 0,
            "weft_logs": 0,
            "archive_staging_candidates": 1,
            "archive_staging_retained": 1,
            "candidates": 4,
            "candidate_bytes": 34,
            "skipped": 2,
        })

    def test_summary_supports_saved_plans_without_worker_candidates(self):
        summary = cleanup_plan_summary({"candidates": [{"bytes": 5}], "skipped": []})
        self.assertEqual(summary["candidates"], 1)
        self.assertEqual(summary["candidate_bytes"], 5)
        self.assertEqual(summary["worker_cache_candidates"], 0)
        self.assertEqual(summary["source_snapshots"], 0)
        self.assertEqual(summary["weft_sessions"], 0)
        self.assertEqual(summary["weft_logs"], 0)
        self.assertEqual(summary["archive_staging_candidates"], 0)
        self.assertEqual(summary["archive_staging_retained"], 0)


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

    def test_summary_counts_weft_sessions_and_log_bytes(self):
        summary = cleanup_plan_summary({
            "candidates": [], "worker_cache_candidates": [], "source_snapshots": [],
            "weft_cleanup_manifests": [{"manifest": {"candidates": [
                {"kind": "session", "job_id": 12},
                {"kind": "log", "size_bytes": 4096},
            ]}}],
        })
        self.assertEqual(summary["weft_sessions"], 1)
        self.assertEqual(summary["weft_logs"], 1)
        self.assertEqual(summary["candidate_bytes"], 4096)
        self.assertEqual(summary["candidates"], 2)

    def test_weft_cleanup_preview_excludes_active_researchhub_jobs(self):
        job = self.jobs.submit({"name": "active-weft"})
        with self.jobs._connect() as connection:
            connection.execute(
                "UPDATE jobs SET state='running',execution_backend='weft',backend_job_id='wj42' WHERE job_id=?",
                (job["job_id"],),
            )
        manager = CleanupManager(
            self.db, [], retention_days=30, plan_dir=self.root / "weft-plans",
            snapshot_config={"nodes": {"37": {"weft_host": "weft37"}}, "weft": {}},
        )
        source_manifest = {
            "api_version": "weft.researchhub.cleanup.v1", "host": "weft37",
            "retention_days": 30, "cutoff_unix": 1000,
            "candidates": [{
                "kind": "session", "host": "weft37", "session_name": "rj-42",
                "job_id": 42, "finished_at": 1,
            }],
        }
        with patch("multiserver.weft_backend.WeftBackend.cleanup_preview", return_value=source_manifest):
            manifests, skipped = manager._weft_cleanup_manifests(time.time() - 30 * 86400)

        self.assertEqual(manifests[0]["manifest"]["candidates"], [])
        self.assertEqual(skipped[0]["reason"], "referenced by an active ResearchHub Weft job")

    def test_apply_revalidates_and_records_exact_weft_manifest(self):
        candidate = {
            "kind": "log", "host": "weft37", "path": "/tmp/tmux-test.20261201-120000.log",
            "device": 8, "inode": 42, "size_bytes": 4096, "mtime_nanos": 100,
        }
        weft_manifest = {
            "api_version": "weft.researchhub.cleanup.v1", "host": "weft37",
            "retention_days": 30, "cutoff_unix": 200,
            "candidates": [candidate],
        }
        groups = [{"node_id": "37", "host": "weft37", "manifest": weft_manifest}]
        plan = {
            "plan_id": "44444444-4444-4444-8444-444444444444",
            "created_at": 300, "retention_days": 30, "managed_roots": [],
            "candidates": [], "source_snapshots": [], "worker_cache_candidates": [],
            "weft_cleanup_manifests": groups, "weft_cleanup_deleted": [],
            "skipped": [], "status": "preview",
        }
        signature = {
            "candidates": [], "source_snapshots": [], "worker_cache_candidates": [],
            "weft_cleanup_manifests": groups,
        }
        plan["manifest_sha256"] = hashlib.sha256(
            json.dumps(signature, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        self.manager.snapshot_config = {"nodes": {"37": {"weft_host": "weft37"}}, "weft": {}}
        self.manager.plan_dir.mkdir(parents=True)
        self.manager._write_plan(plan)
        response = {
            "api_version": "weft.researchhub.cleanup.v1", "host": "weft37",
            "results": [{"candidate": candidate, "deleted": True}],
        }
        with patch("multiserver.weft_backend.WeftBackend.cleanup_apply", return_value=response) as apply:
            result = self.manager.apply(plan["plan_id"], "DELETE " + plan["plan_id"])

        apply.assert_called_once_with("weft37", weft_manifest)
        self.assertEqual(result["status"], "applied")
        self.assertEqual(result["reclaimed_bytes"], 4096)
        self.assertEqual(result["weft_cleanup_deleted"][0]["candidate"], candidate)

    def test_history_summarizes_reclaimed_bytes_without_returning_paths(self):
        self.manager.plan_dir.mkdir(parents=True)
        self.manager._write_plan({
            "plan_id": "11111111-1111-4111-8111-111111111111",
            "status": "applied", "created_at": 10, "applied_at": 11,
            "candidates": [{"path": "/private/cache.bin", "bytes": 23}],
            "worker_cache_candidates": [], "source_snapshots": [],
            "reclaimed_bytes": 23, "last_failures": [],
        })
        self.manager._write_plan({
            "plan_id": "22222222-2222-4222-8222-222222222222",
            "status": "preview", "created_at": 12,
            "candidates": [{"path": "/private/other.bin", "bytes": 31}],
            "worker_cache_candidates": [], "source_snapshots": [],
        })

        history = self.manager.history(limit=1)

        self.assertEqual(history["plan_count"], 2)
        self.assertEqual(history["total_reclaimed_bytes"], 23)
        self.assertEqual(history["plans"][0]["status"], "preview")
        self.assertEqual(history["plans"][0]["candidate_bytes"], 31)
        self.assertNotIn("path", history["plans"][0])

    def test_history_ignores_malformed_and_symlink_plan_files(self):
        self.manager.plan_dir.mkdir(parents=True)
        (self.manager.plan_dir / "broken.json").write_text("not json")
        target = self.root / "outside-plan.json"
        target.write_text(json.dumps({"plan_id": "33333333-3333-4333-8333-333333333333"}))
        (self.manager.plan_dir / "linked.json").symlink_to(target)

        history = self.manager.history()

        self.assertEqual(history["plans"], [])
        self.assertEqual(history["unreadable_count"], 2)

    def test_history_limit_is_bounded(self):
        with self.assertRaisesRegex(ValueError, "between 1 and 100"):
            self.manager.history(limit=101)

    def test_preview_includes_archive_staging_without_deleting_entries(self):
        stage = self.archive / ".staging" / "interrupted-run" / ("d" * 64)
        stage.mkdir(parents=True)
        old_time = time.time() - 40 * 86400
        os.utime(stage, (old_time, old_time))
        manager = CleanupManager(
            self.db, [str(self.cache)], retention_days=30,
            plan_dir=self.root / "staging-plans",
            snapshot_config={"storage": {"root": str(self.archive)}},
        )

        plan = manager.preview()

        self.assertEqual(len(plan["archive_staging"]), 1)
        self.assertEqual(plan["archive_staging"][0]["status"], "empty")
        self.assertTrue(plan["archive_staging"][0]["preview_candidate"])
        self.assertTrue(stage.is_dir())
        self.assertEqual(cleanup_plan_summary(plan)["archive_staging_candidates"], 1)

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

    def test_persistent_cache_lease_protects_matching_digest(self):
        job = self.jobs.submit({"name": "leased-cache-user"})
        with self.jobs._connect() as connection:
            connection.execute(
                "UPDATE jobs SET assigned_node='node-a' WHERE job_id=?", (job["job_id"],)
            )
        self.jobs.acquire_cache_leases(
            job["job_id"], "node-a",
            {"weights-v1": f"/worker-cache/{self.asset['sha256']}/model.pt"},
        )
        plan = self.manager.preview()
        self.assertEqual(plan["candidates"], [])
        self.assertTrue(any(
            item.get("reason") == "pinned or actively referenced asset"
            for item in plan["skipped"]
        ))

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

    def test_worker_cache_preview_and_apply_use_remote_expanded_root(self):
        os.utime(self.cache_file, None)
        self.manager.snapshot_config = {
            "nodes": {"37": {"ssh_host": "worker-37"}}
        }
        remote_root = "/home/liq/.cache/multiserver/assets"
        remote_path = remote_root + "/" + self.asset["sha256"] + "/model.pt"
        candidate = {
            "path": remote_path,
            "bytes": self.asset["size_bytes"],
            "sha256": self.asset["sha256"],
            "device": 1,
            "inode": 2,
            "mtime_ns": 3,
        }

        def remote_operation(_host, operation, **_data):
            if operation == "preview_asset_cache_cleanup":
                return {
                    "root": remote_root,
                    "status": "scanned",
                    "candidates": [candidate],
                    "skipped": [],
                }
            if operation == "cleanup_asset_cache":
                return {
                    "root": remote_root,
                    "results": [{
                        "path": remote_path,
                        "sha256": self.asset["sha256"],
                        "bytes": self.asset["size_bytes"],
                        "deleted": True,
                    }],
                }
            raise AssertionError("unexpected worker operation: " + operation)

        with patch("multiserver.cli.call_endpoint", side_effect=remote_operation) as endpoint:
            plan = self.manager.preview()
            self.assertEqual(len(plan["worker_cache_candidates"]), 1)
            self.assertEqual(
                plan["worker_cache_candidates"][0]["worker_cache_root"], remote_root
            )
            result = self.manager.apply(
                plan["plan_id"], "DELETE " + plan["plan_id"]
            )

        self.assertEqual(result["status"], "applied")
        self.assertEqual(len(result["worker_cache_deleted"]), 1)
        cleanup_call = next(
            call for call in endpoint.call_args_list
            if call.args[1] == "cleanup_asset_cache"
        )
        self.assertEqual(
            cleanup_call.kwargs["root"], "~/.cache/multiserver/assets"
        )
        self.assertEqual(
            cleanup_call.kwargs["candidates"][0]["path"], remote_path
        )

    def test_worker_cache_preview_and_apply_support_local_control_node(self):
        os.utime(self.cache_file, None)
        self.manager.snapshot_config = {"nodes": {"45": {"ssh_host": None}}}
        local_root = str(self.root / "worker-cache")
        local_path = local_root + "/" + self.asset["sha256"] + "/model.pt"
        candidate = {
            "path": local_path, "bytes": self.asset["size_bytes"],
            "sha256": self.asset["sha256"], "device": 1, "inode": 2, "mtime_ns": 3,
        }

        def local_operation(host, operation, **_data):
            self.assertIsNone(host)
            if operation == "preview_asset_cache_cleanup":
                return {"root": local_root, "status": "scanned", "candidates": [candidate], "skipped": []}
            if operation == "cleanup_asset_cache":
                return {"root": local_root, "results": [{
                    "path": local_path, "sha256": self.asset["sha256"],
                    "bytes": self.asset["size_bytes"], "deleted": True,
                }]}
            raise AssertionError("unexpected operation: " + operation)

        with patch("multiserver.cli.call_endpoint", side_effect=local_operation) as endpoint:
            plan = self.manager.preview()
            self.assertEqual(len(plan["worker_cache_candidates"]), 1)
            result = self.manager.apply(plan["plan_id"], "DELETE " + plan["plan_id"])
        self.assertEqual(result["status"], "applied")
        self.assertEqual(len(result["worker_cache_deleted"]), 1)
        self.assertEqual(endpoint.call_count, 2)

    def test_failed_source_snapshot_requires_manifest_and_rebuildable_revision(self):
        os.utime(self.cache_file, None)
        old = time.time() - 40 * 86400
        job = self.jobs.submit({
            "name": "failed-source", "working_directory": "/srv/project",
            "command": ["python", "train.py"], "git_revision": "c" * 40,
        })
        snapshot_path = "/worker/state/snapshots/" + job["job_id"]
        with self.jobs._connect() as connection:
            connection.execute(
                "UPDATE jobs SET state='failed',assigned_node='37',updated_at=?,remote_state_path=?,source_snapshot_path=?,source_snapshot_status='ready' WHERE job_id=?",
                (old, "/worker/state/" + job["job_id"] + ".json", snapshot_path, job["job_id"]),
            )
        self.manager.snapshot_config = {"nodes": {"37": {"ssh_host": "worker-37"}}}
        finished_at = old
        def remote_operation(_host, operation, **_data):
            if operation == "inspect_git_snapshot":
                return {
                    "job_id": job["job_id"], "status": "failed", "finished_at": finished_at,
                    "snapshot_path": snapshot_path, "revision": "c" * 40,
                    "allocated_bytes": 4096, "rebuildable": True, "snapshot_exists": True,
                }
            return {"cleaned": True, "already_removed": False}

        with patch("multiserver.cli.call_endpoint", side_effect=remote_operation) as endpoint:
            plan = self.manager.preview()
            self.assertEqual(plan["source_snapshots"][0]["path"], snapshot_path)
            endpoint.reset_mock()
            result = self.manager.apply(plan["plan_id"], "DELETE " + plan["plan_id"])
        self.assertEqual(result["status"], "applied")
        self.assertEqual(result["reclaimed_bytes"], 4096)
        self.assertEqual(self.jobs.get(job["job_id"])["source_snapshot_status"], "cleaned")
        self.assertEqual(endpoint.call_args.kwargs["retention_before"], plan["created_at"] - 30 * 86400)

    def test_failed_source_snapshot_without_rebuildable_commit_is_skipped(self):
        os.utime(self.cache_file, None)
        old = time.time() - 40 * 86400
        job = self.jobs.submit({
            "name": "unrecoverable-source", "working_directory": "/srv/project",
            "command": ["python", "train.py"], "git_revision": "d" * 40,
        })
        with self.jobs._connect() as connection:
            connection.execute(
                "UPDATE jobs SET state='failed',assigned_node='37',updated_at=?,remote_state_path=?,source_snapshot_path=?,source_snapshot_status='ready' WHERE job_id=?",
                (old, "/worker/state/" + job["job_id"] + ".json", "/worker/state/snapshots/" + job["job_id"], job["job_id"]),
            )
        self.manager.snapshot_config = {"nodes": {"37": {"ssh_host": "worker-37"}}}
        with patch("multiserver.cli.call_endpoint", return_value={
            "job_id": job["job_id"], "status": "failed", "finished_at": old,
            "snapshot_path": "/worker/state/snapshots/" + job["job_id"],
            "revision": "d" * 40, "allocated_bytes": 4096,
            "rebuildable": False, "snapshot_exists": True,
        }):
            plan = self.manager.preview()
        self.assertEqual(plan["source_snapshots"], [])
        self.assertIn("source revision is unavailable", plan["skipped"][0]["reason"])


if __name__ == "__main__":
    unittest.main()
