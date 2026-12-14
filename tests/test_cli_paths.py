import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from multiserver.cli import main, parser


class CliPathCompatibilityTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.config = root / "config.json"
        self.cache = root / "cache"
        self.config.write_text(json.dumps({
            "task_database": str(root / "jobs.sqlite3"),
            "storage": {"root": str(root / "archive")},
        }))

    def tearDown(self):
        self.temp.cleanup()

    def invoke(self, arguments):
        output = io.StringIO()
        with patch("sys.argv", ["multiserver", "--config", str(self.config), *arguments]):
            with redirect_stdout(output):
                self.assertEqual(main(), 0)
        return json.loads(output.getvalue())

    def test_assets_fetch_uses_existing_asset_fetcher(self):
        expected = {"asset_id": "dataset-v1", "path": "/cache/dataset-v1", "cached": True}
        with patch("multiserver.cli.fetch", return_value=expected) as fetch:
            result = self.invoke(["assets", "fetch", "dataset-v1", "--cache", str(self.cache)])
        self.assertEqual(result, expected)
        self.assertEqual(fetch.call_args.args[:3], (unittest.mock.ANY, "dataset-v1", self.cache))

    def test_legacy_top_level_fetch_remains_available(self):
        expected = {"asset_id": "dataset-v1", "path": "/cache/dataset-v1", "cached": False}
        with patch("multiserver.cli.fetch", return_value=expected) as fetch:
            result = self.invoke(["fetch", "dataset-v1", "--cache", str(self.cache)])
        self.assertEqual(result, expected)
        self.assertEqual(fetch.call_args.args[1:3], ("dataset-v1", self.cache))

    def test_archive_verify_uses_existing_archive_verifier(self):
        expected = {"run_id": "run-1", "valid": True}
        with patch("multiserver.cli.call_endpoint", return_value=expected) as endpoint:
            result = self.invoke(["archive", "verify", "run-1"])
        self.assertEqual(result, expected)
        self.assertEqual(endpoint.call_args.args[:2], (None, "verify"))

    def test_legacy_top_level_verify_remains_available(self):
        expected = {"run_id": "run-1", "valid": True}
        with patch("multiserver.cli.call_endpoint", return_value=expected) as endpoint:
            result = self.invoke(["verify", "run-1"])
        self.assertEqual(result, expected)
        self.assertEqual(endpoint.call_args.args[:2], (None, "verify"))

    def test_documented_nested_commands_parse(self):
        base = ["--config", str(self.config)]
        fetch_args = parser().parse_args(base + ["assets", "fetch", "dataset-v1", "--cache", str(self.cache)])
        verify_args = parser().parse_args(base + ["archive", "verify", "run-1"])
        self.assertEqual(fetch_args.assets_command, "fetch")
        self.assertEqual(verify_args.archive_command, "verify")


if __name__ == "__main__":
    unittest.main()
