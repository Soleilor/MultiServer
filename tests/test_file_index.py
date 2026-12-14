import tempfile
import unittest
from pathlib import Path

from multiserver.endpoint import walk_tree_batches
from multiserver.file_index import FileIndex, _collapse_nested_roots
from multiserver.file_requirements import resolve_file_requirements


class FileIndexTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.index = FileIndex(Path(self.temp_dir.name) / "index.sqlite3")

    def tearDown(self):
        self.temp_dir.cleanup()

    def entry(self, path, *, name=None, size=10, mtime=100, kind="file"):
        return {
            "path": path,
            "kind": kind,
            "size_bytes": size if kind == "file" else None,
            "mtime_ns": mtime,
            "mode": 0o100644,
        }

    def test_complete_scan_removes_only_unseen_old_entries(self):
        root = "/data"
        scan_id = self.index.begin_scan("37", root)
        self.index.add_scan_batch("37", root, scan_id, [self.entry("/data/kept")])
        self.index.finish_scan("37", root, scan_id, True)
        self.assertEqual([row["path"] for row in self.index.search(node_id="37")["items"]], ["/data/kept"])

        scan_id = self.index.begin_scan("37", root)
        self.index.add_scan_batch("37", root, scan_id, [self.entry("/data/new")])
        self.index.finish_scan("37", root, scan_id, True)
        self.assertEqual([row["path"] for row in self.index.search(node_id="37")["items"]], ["/data/new"])

    def test_partial_scan_preserves_entries_not_seen(self):
        root = "/data"
        scan_id = self.index.begin_scan("37", root)
        self.index.add_scan_batch("37", root, scan_id, [self.entry("/data/old")])
        self.index.finish_scan("37", root, scan_id, True)
        scan_id = self.index.begin_scan("37", root)
        self.index.finish_scan("37", root, scan_id, False, error="permission denied")
        self.assertEqual(self.index.search(node_id="37")["total"], 1)
        self.assertEqual(self.index.root_status("37", root)["scan_status"], "partial")

    def test_full_refresh_collapses_nested_roots_but_keeps_exact_roots_available(self):
        roots = [
            {"node_id": "37", "root_path": "/home/Liq"},
            {"node_id": "37", "root_path": "/home/Liq/archive"},
            {"node_id": "43", "root_path": "/home/Liq"},
        ]
        self.assertEqual(
            _collapse_nested_roots(roots), [roots[0], roots[2]],
        )

    def test_nested_root_reports_covering_scan_status(self):
        parent = "/home/Liq"
        child = "/home/Liq/archive"
        self.index.register_root("37", child)
        scan_id = self.index.begin_scan("37", parent)
        self.index.finish_scan("37", parent, scan_id, True)
        status = self.index.effective_root_status("37", child)
        self.assertEqual(status["scan_status"], "complete")
        self.assertEqual(status["covered_by"], parent)

    def test_task_update_during_scan_survives_scan_pruning(self):
        root = "/data"
        scan_id = self.index.begin_scan("37", root)
        self.index.record_entries("37", root, [self.entry("/data/new-output")])
        self.index.finish_scan("37", root, scan_id, True)
        self.assertEqual(self.index.search(node_id="37")["total"], 1)

    def test_search_filters_and_reports_root_state(self):
        root = "/data"
        scan_id = self.index.begin_scan("37", root)
        self.index.add_scan_batch("37", root, scan_id, [self.entry("/data/model.pt", size=12)])
        self.index.finish_scan("37", root, scan_id, True)
        result = self.index.search(filename="model.pt", min_size=12, max_size=12)
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["root_scan"]["scan_status"], "complete")

    def test_tree_scan_indexes_metadata_without_following_symlinks(self):
        with tempfile.TemporaryDirectory() as directory:
            root = (Path(directory) / "tree").resolve()
            root.mkdir()
            (root / "nested").mkdir()
            (root / "nested" / "weights.bin").write_bytes(b"weights")
            outside = Path(directory) / "outside.txt"
            outside.write_text("outside")
            (root / "outside-link").symlink_to(outside)

            events = list(walk_tree_batches({"root": str(root)}))

        entries = [
            entry for event in events if event["type"] == "batch"
            for entry in event["entries"]
        ]
        completion = events[-1]
        self.assertEqual(completion["type"], "complete")
        self.assertTrue(completion["complete"])
        self.assertEqual(
            {entry["kind"] for entry in entries if entry["path"].endswith("outside-link")},
            {"symlink"},
        )
        self.assertFalse(any(entry["path"] == str(outside) for entry in entries))
        self.assertTrue(any(entry["path"].endswith("weights.bin") for entry in entries))
        self.assertTrue(all("sha256" not in entry for entry in entries))

    def test_rejects_entries_outside_root_and_traversal_paths(self):
        with self.assertRaises(ValueError):
            self.index.record_entries("37", "/data", [self.entry("/other/file")])
        with self.assertRaises(ValueError):
            self.index.record_entries("37", "/data", [self.entry("/data/../secret")])

    def test_same_metadata_replicas_resolve_to_storage_target(self):
        for node_id, root in (("37", "/archive"), ("43", "/datasets")):
            scan_id = self.index.begin_scan(node_id, root)
            self.index.add_scan_batch(node_id, root, scan_id, [self.entry(root + "/model.pt")])
            self.index.finish_scan(node_id, root, scan_id, True)
        config = {
            "nodes": {"37": {}, "43": {}},
            "storage": {"node_id": "37", "root": "/archive"},
        }
        resolved = resolve_file_requirements(
            {"file_requirements": [{"filename": "model.pt"}]}, self.index, config,
        )
        self.assertEqual(resolved["source_inputs"][0]["node_id"], "37")
        self.assertEqual(len(resolved["file_resolution"][0]["replicas"]), 2)

    def test_different_metadata_is_rejected_as_ambiguous(self):
        for node_id, size in (("37", 10), ("43", 11)):
            scan_id = self.index.begin_scan(node_id, "/data")
            self.index.add_scan_batch(node_id, "/data", scan_id, [self.entry("/data/model.pt", size=size)])
            self.index.finish_scan(node_id, "/data", scan_id, True)
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            resolve_file_requirements(
                {"file_requirements": [{"filename": "model.pt"}]},
                self.index, {"nodes": {"37": {}, "43": {}}},
            )


if __name__ == "__main__":
    unittest.main()
