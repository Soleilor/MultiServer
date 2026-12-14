import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from multiserver.endpoint import capture_job_cleanup_manifest, cleanup_job_files, dispatch, inspect_job_output, preview_archive_staging


class EndpointCleanupTests(unittest.TestCase):
    def test_archive_staging_status_reports_remaining_upload_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            stage = root / ".staging" / "run-1" / ("a" * 64)
            stage.mkdir(parents=True)
            manifest = {"version": 1, "run_id": "run-1", "metadata": {}, "files": [
                {"path": "weights/model.pt", "bytes": 10, "sha256": "b" * 64},
            ]}
            (stage / ".expected.json").write_text(json.dumps(manifest, sort_keys=True))
            output = stage / "weights" / "model.pt"
            output.parent.mkdir()
            output.write_bytes(b"123")

            result = dispatch("archive_staging_status", {
                "root": str(root), "run_id": "run-1", "stage_key": "a" * 64,
                "manifest": manifest,
            })

        self.assertEqual(result, {"exists": True, "remaining_bytes": 7})

    def test_captures_weft_cleanup_manifest_for_exact_file(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            working = root / "run"
            working.mkdir()
            target = working / "temporary.bin"
            target.write_bytes(b"temporary")
            with patch("multiserver.endpoint._ensure_cache_file_closed"):
                result = capture_job_cleanup_manifest({
                    "working_directory": str(working), "relative_paths": ["temporary.bin"],
                    "allowed_roots": [str(root)],
                })
        item = result["manifest"][0]
        self.assertEqual(item["status"], "ready")
        self.assertEqual(item["relative_path"], "temporary.bin")
        self.assertEqual(item["size_bytes"], 9)
        self.assertIn("inode", item)

    def test_weft_manifest_capture_rejects_path_escape_and_symlink(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as outside:
            root = Path(directory).resolve()
            working = root / "run"
            working.mkdir()
            secret = Path(outside) / "secret"
            secret.write_text("keep")
            (working / "linked").symlink_to(secret)
            with self.assertRaisesRegex(ValueError, "relative"):
                capture_job_cleanup_manifest({
                    "working_directory": str(working), "relative_paths": ["../secret"],
                    "allowed_roots": [str(root)],
                })
            with self.assertRaisesRegex(ValueError, "symbolic link"):
                capture_job_cleanup_manifest({
                    "working_directory": str(working), "relative_paths": ["linked"],
                    "allowed_roots": [str(root)],
                })

    def test_inspects_directory_outputs_as_sorted_regular_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            output = root / "results"
            (output / "nested").mkdir(parents=True)
            (output / "z.json").write_bytes(b"z")
            (output / "nested" / "a.json").write_bytes(b"a")

            result = inspect_job_output({
                "working_directory": str(root),
                "relative_path": "results/",
            })

        self.assertEqual(
            [item["relative_path"] for item in result["files"]],
            ["results/nested/a.json", "results/z.json"],
        )
        self.assertEqual([item["size_bytes"] for item in result["files"]], [1, 1])
        self.assertTrue(all(len(item["sha256"]) == 64 for item in result["files"]))

    def test_rejects_symlink_inside_directory_output(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as outside:
            root = Path(directory).resolve()
            output = root / "results"
            output.mkdir()
            target = Path(outside) / "secret.json"
            target.write_bytes(b"keep private")
            (output / "linked.json").symlink_to(target)

            with self.assertRaisesRegex(ValueError, "Symlinks are unsupported"):
                inspect_job_output({
                    "working_directory": str(root),
                    "relative_path": "results",
                })

    def test_archive_staging_preview_preserves_retryable_and_conflicting_manifests(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            retry_stage = root / ".staging" / "retry-run" / ("a" * 64)
            conflict_stage = root / ".staging" / "conflict-run" / ("b" * 64)
            retry_stage.mkdir(parents=True)
            conflict_stage.mkdir(parents=True)
            retry_manifest = {
                "version": 1, "run_id": "retry-run", "metadata": {},
                "files": [{"path": "out.txt", "bytes": 3, "sha256": "a" * 64}],
            }
            conflict_manifest = dict(retry_manifest, run_id="conflict-run")
            (retry_stage / ".expected.json").write_text(json.dumps(retry_manifest))
            (conflict_stage / ".expected.json").write_text(json.dumps(conflict_manifest))
            final = root / "runs" / "conflict-run"
            final.mkdir(parents=True)
            (final / "manifest.json").write_text(json.dumps(dict(conflict_manifest, metadata={"revision": "other"})))
            old_time = time.time() - 40 * 86400
            os.utime(retry_stage / ".expected.json", (old_time, old_time))
            os.utime(retry_stage, (old_time, old_time))

            result = preview_archive_staging({
                "root": str(root), "cutoff": time.time() - 30 * 86400,
                "active_run_ids": [],
            })

            entries = {item["run_id"]: item for item in result["entries"]}
            self.assertEqual(entries["retry-run"]["status"], "retryable")
            self.assertEqual(entries["conflict-run"]["status"], "manifest_conflict")
            self.assertGreater(entries["conflict-run"]["modified_at"], time.time() - 30 * 86400)
            self.assertFalse(entries["retry-run"]["preview_candidate"])
            self.assertFalse(entries["conflict-run"]["preview_candidate"])
            self.assertTrue((retry_stage / ".expected.json").exists())
            self.assertTrue((conflict_stage / ".expected.json").exists())

    def test_archive_staging_preview_marks_only_stale_empty_directories_as_candidates(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            empty_stage = root / ".staging" / "empty-run" / ("c" * 64)
            empty_stage.mkdir(parents=True)
            old_time = time.time() - 40 * 86400
            os.utime(empty_stage, (old_time, old_time))

            result = preview_archive_staging({
                "root": str(root), "cutoff": time.time() - 30 * 86400,
                "active_run_ids": [],
            })

            self.assertEqual(result["entries"][0]["status"], "empty")
            self.assertTrue(result["entries"][0]["preview_candidate"])
            self.assertTrue(empty_stage.is_dir())

    def test_deletes_unchanged_owned_file_under_allowed_root(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            target = root / "temporary.out"
            target.write_bytes(b"disposable")
            info = target.stat()
            manifest = [{
                "path": str(target), "relative_path": target.name, "status": "ready",
                "device": info.st_dev, "inode": info.st_ino,
                "size_bytes": info.st_size, "mtime_ns": info.st_mtime_ns,
            }]
            with patch("multiserver.endpoint._ensure_cache_file_closed"):
                result = cleanup_job_files({"manifest": manifest, "allowed_roots": [str(root)]})
            self.assertEqual(result["deleted_count"], 1)
            self.assertTrue(result["results"][0]["deleted"])
            self.assertFalse(target.exists())

    def test_preserves_file_that_changed_after_job_completion(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            target = root / "temporary.out"
            target.write_bytes(b"before")
            info = target.stat()
            target.write_bytes(b"after changed")
            manifest = [{
                "path": str(target), "relative_path": target.name, "status": "ready",
                "device": info.st_dev, "inode": info.st_ino,
                "size_bytes": info.st_size, "mtime_ns": info.st_mtime_ns,
            }]
            result = cleanup_job_files({"manifest": manifest, "allowed_roots": [str(root)]})
            self.assertEqual(result["deleted_count"], 0)
            self.assertFalse(result["results"][0]["deleted"])
            self.assertTrue(target.exists())

    def test_preserves_output_that_differs_from_archived_hash(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            target = root / "temporary.out"
            target.write_bytes(b"changed after archive")
            info = target.stat()
            manifest = [{
                "path": str(target), "relative_path": target.name, "status": "ready",
                "device": info.st_dev, "inode": info.st_ino,
                "size_bytes": info.st_size, "mtime_ns": info.st_mtime_ns,
                "expected_sha256": "0" * 64,
            }]
            result = cleanup_job_files({"manifest": manifest, "allowed_roots": [str(root)]})
            self.assertEqual(result["deleted_count"], 0)
            self.assertTrue(target.exists())

    def test_rejects_target_outside_managed_root(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as other:
            root = Path(directory).resolve()
            target = Path(other) / "temporary.out"
            target.write_bytes(b"keep")
            info = target.stat()
            manifest = [{
                "path": str(target), "relative_path": target.name, "status": "ready",
                "device": info.st_dev, "inode": info.st_ino,
                "size_bytes": info.st_size, "mtime_ns": info.st_mtime_ns,
            }]
            result = cleanup_job_files({"manifest": manifest, "allowed_roots": [str(root)]})
            self.assertEqual(result["deleted_count"], 0)
            self.assertTrue(target.exists())


if __name__ == "__main__":
    unittest.main()
