import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from multiserver.assets import AssetRegistry
from multiserver.jobs import JobQueue
from multiserver.projects import ProjectRegistry, list_projects


class ProjectRegistryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.database = Path(self.temp.name) / "researchhub.sqlite3"
        self.jobs = JobQueue(self.database)
        self.assets = AssetRegistry(self.database)
        self.projects = ProjectRegistry(self.database)

    def tearDown(self):
        self.temp.cleanup()

    def test_registration_metadata_and_project_activity(self):
        project = self.projects.register(
            "frb-search", "FRB Search", "https://example.test/frb-search.git",
            "/srv/research/frb-search/docs",
        )
        self.jobs.submit({"name": "pilot", "project": "frb-search"})
        self.assets.register({
            "asset_type": "checkpoint", "canonical_path": "/archive/model.pt",
            "sha256": "a" * 64, "size_bytes": 12, "project_id": "frb-search",
        })

        detail = self.projects.get("frb-search")
        self.assertTrue(project["registered"])
        self.assertEqual(detail["name"], "FRB Search")
        self.assertEqual(detail["repository"], "https://example.test/frb-search.git")
        self.assertEqual(detail["documentation_path"], "/srv/research/frb-search/docs")
        self.assertEqual(detail["job_count"], 1)
        self.assertEqual(detail["asset_count"], 1)
        self.assertEqual(list_projects(self.jobs, self.assets, self.projects), ["frb-search"])

    def test_existing_job_project_has_a_detail_without_registered_metadata(self):
        self.jobs.submit({"name": "legacy", "project": "legacy-project"})
        detail = self.projects.get(
            "legacy-project", list_projects(self.jobs, self.assets)
        )
        self.assertFalse(detail["registered"])
        self.assertEqual(detail["name"], "legacy-project")
        self.assertEqual(detail["job_count"], 1)
        self.assertEqual(detail["asset_count"], 0)

    def test_registration_rejects_empty_or_oversized_values(self):
        with self.assertRaisesRegex(ValueError, "project_id"):
            self.projects.register(" ")
        with self.assertRaisesRegex(ValueError, "name"):
            self.projects.register("frb", "x" * 201)

    def test_cli_register_get_and_list_emit_json(self):
        from multiserver.cli import main

        config = Path(self.temp.name) / "config.json"
        config.write_text(json.dumps({"task_database": str(self.database)}))

        def invoke(arguments):
            output = io.StringIO()
            with patch("sys.argv", ["researchhub", "--config", str(config), *arguments]):
                with redirect_stdout(output):
                    self.assertEqual(main(), 0)
            return json.loads(output.getvalue())

        registered = invoke([
            "projects", "register", "frb-cli", "--name", "FRB CLI",
            "--repository", "git@example.test:group/frb-cli.git",
        ])
        self.assertEqual(registered["name"], "FRB CLI")
        self.assertEqual(invoke(["projects", "list"]), ["frb-cli"])
        self.assertTrue(invoke(["projects", "get", "frb-cli"])["registered"])

    def test_unknown_project_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "Unknown project ID"):
            self.projects.get("missing")


if __name__ == "__main__":
    unittest.main()
