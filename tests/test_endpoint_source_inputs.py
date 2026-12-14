import tempfile
import unittest
from pathlib import Path

from unittest.mock import patch

from multiserver.endpoint import cleanup_source_cache, inspect_source_input, prepare_source_cache, resolve_source_path


class EndpointSourceInputTests(unittest.TestCase):
    def test_inspects_exact_file_and_directory_without_following_symlinks(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            folder = root / "dataset"
            (folder / "nested").mkdir(parents=True)
            (folder / "nested" / "events.bin").write_bytes(b"events")
            inspected = inspect_source_input({"path": str(folder), "allowed_roots": [str(root)]})
            self.assertEqual(inspected["kind"], "directory")
            self.assertEqual(inspected["files"][0]["relative_path"], "nested/events.bin")
            self.assertEqual(inspected["files"][0]["size_bytes"], 6)
            outside_root = root / "other"
            outside_root.mkdir()
            with self.assertRaisesRegex(ValueError, "outside"):
                inspect_source_input({"path": str(folder), "allowed_roots": [str(outside_root)]})
            (folder / "linked").symlink_to(root / "outside")
            with self.assertRaisesRegex(ValueError, "symlink"):
                inspect_source_input({"path": str(folder), "allowed_roots": [str(root)]})

    def test_path_resolution_checks_exact_directory_without_walking_contents(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            source = root / "dataset"
            source.mkdir()
            (source / "large-file.bin").write_bytes(b"payload")
            with patch("multiserver.endpoint.os.walk", side_effect=AssertionError("must not walk")):
                result = resolve_source_path({
                    "path": str(source), "allowed_roots": [str(root)],
                })
            self.assertEqual(result["kind"], "directory")
            self.assertEqual(result["path"], str(source))
            self.assertIsNone(result["size_bytes"])
            self.assertIsInstance(result["mtime_ns"], int)

    def test_job_input_cache_is_scoped_to_job_and_removed_only_afterward(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve() / "cache"
            prepared = prepare_source_cache({
                "root": str(root), "job_id": "job-123", "name": "dataset",
            })
            target = Path(prepared["path"]) / "events.bin"
            target.write_bytes(b"temporary")
            receipt = cleanup_source_cache({"root": str(root), "job_id": "job-123"})
            self.assertTrue(receipt["deleted"])
            self.assertFalse((root / "source-inputs" / "job-123").exists())
            self.assertFalse(target.exists())

    def test_cleanup_rejects_symlink_in_job_cache(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as outside:
            root = Path(directory).resolve() / "cache"
            prepared = prepare_source_cache({
                "root": str(root), "job_id": "job-123", "name": "dataset",
            })
            (Path(prepared["path"]) / "linked").symlink_to(Path(outside))
            with self.assertRaisesRegex(ValueError, "symlink"):
                cleanup_source_cache({"root": str(root), "job_id": "job-123"})


if __name__ == "__main__":
    unittest.main()
