import unittest

from multiserver.source_inputs import resolve_source_inputs, validate_source_inputs


class SourceInputValidationTests(unittest.TestCase):
    def setUp(self):
        self.config = {"nodes": {
            "37": {"asset_source_roots": ["/home/Liq/Code/ResearchHub-archive"]},
            "43": {"asset_source_roots": ["/data/projects"]},
        }}

    def test_accepts_locations_under_registered_source_roots(self):
        spec = {"source_inputs": [
            {"name": "checkpoint", "node_id": "37", "path": "/home/Liq/Code/ResearchHub-archive/model.pt"},
            {"name": "dataset", "node_id": "43", "path": "/data/projects/frb/events"},
        ]}
        self.assertEqual(validate_source_inputs(spec, self.config), spec)

    def test_accepts_declared_paths_when_weft_is_the_execution_backend(self):
        config = dict(self.config, scheduler={"backend": "weft"})
        spec = {"source_inputs": [
            {"name": "checkpoint", "node_id": "37", "path": "/home/Liq/Code/ResearchHub-archive/model.pt"},
        ]}
        self.assertEqual(validate_source_inputs(spec, config), spec)

    def test_rejects_unknown_node_and_unregistered_path(self):
        for source in (
            {"name": "input", "node_id": "99", "path": "/data/model.pt"},
            {"name": "input", "node_id": "37", "path": "/home/Liq/private/model.pt"},
        ):
            with self.subTest(source=source), self.assertRaises(ValueError):
                validate_source_inputs({"source_inputs": [source]}, self.config)

    def test_rejects_unsafe_and_duplicate_names_or_paths(self):
        cases = (
            [{"name": "../x", "node_id": "37", "path": "/home/Liq/Code/ResearchHub-archive/x"}],
            [{"name": "x", "node_id": "37", "path": "/home/Liq/Code/ResearchHub-archive/../private/x"}],
            [
                {"name": "x", "node_id": "37", "path": "/home/Liq/Code/ResearchHub-archive/a"},
                {"name": "x", "node_id": "37", "path": "/home/Liq/Code/ResearchHub-archive/b"},
            ],
        )
        for sources in cases:
            with self.subTest(sources=sources), self.assertRaises(ValueError):
                validate_source_inputs({"source_inputs": sources}, self.config)

    def test_path_only_input_resolves_by_exact_path_without_node_id(self):
        config = {"nodes": {
            "37": {"asset_source_roots": ["/home/Liq/Code/ResearchHub-archive"]},
            "43": {"asset_source_roots": ["/data/projects"]},
        }}
        calls = []

        def probe(node_id, node, path):
            calls.append((node_id, path))
            if node_id == "37":
                return {"kind": "file", "path": path}
            raise FileNotFoundError(path)

        result = resolve_source_inputs(
            {"source_inputs": ["/home/Liq/Code/ResearchHub-archive/model.pt"]},
            config, probe=probe,
        )
        self.assertEqual(result["source_inputs"], [{
            "name": "model.pt", "node_id": "37",
            "path": "/home/Liq/Code/ResearchHub-archive/model.pt",
        }])
        self.assertEqual({node_id for node_id, _ in calls}, {"37"})

    def test_path_only_input_reports_multiple_server_matches(self):
        config = {"nodes": {
            "37": {"asset_source_roots": ["/home/Liq/Code"]},
            "43": {"asset_source_roots": ["/home/Liq/Code"]},
        }}
        with self.assertRaisesRegex(ValueError, "multiple configured servers.*37, 43"):
            resolve_source_inputs(
                {"source_inputs": ["/home/Liq/Code/model.pt"]}, config,
                probe=lambda node_id, node, path: {"kind": "file", "path": path},
            )

    def test_path_only_input_reports_missing_path(self):
        config = {"nodes": {"37": {"asset_source_roots": ["/home/Liq/Code"]}}}
        with self.assertRaisesRegex(ValueError, "No configured server contains source path"):
            resolve_source_inputs(
                {"source_inputs": ["/home/Liq/Code/missing.pt"]}, config,
                probe=lambda node_id, node, path: (_ for _ in ()).throw(FileNotFoundError(path)),
            )

    def test_leaves_existing_spec_and_original_declaration_unchanged(self):
        spec = {"name": "train", "source_inputs": []}
        self.assertEqual(validate_source_inputs(spec, self.config), spec)
        self.assertEqual(spec, {"name": "train", "source_inputs": []})


if __name__ == "__main__":
    unittest.main()
