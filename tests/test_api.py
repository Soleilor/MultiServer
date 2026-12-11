import json
import hashlib
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from multiserver.api import create_app
from multiserver.jobs import JobQueue


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.config = root / "config.json"
        (root / "cache").mkdir()
        self.config.write_text(json.dumps({
            "nodes": {}, "assets": {}, "managed_cache_roots": [str(root / "cache")],
        }))
        self.queue = JobQueue(root / "jobs.sqlite3")
        self.client = TestClient(create_app(self.config, self.queue))
        self.tokens = patch.dict(os.environ, {
            "MULTISERVER_READ_TOKEN": "read-secret",
            "MULTISERVER_WRITE_TOKEN": "write-secret",
        })
        self.tokens.start()

    def tearDown(self):
        self.tokens.stop()
        self.temp.cleanup()

    def test_health_is_public_but_cluster_requires_read_token(self):
        self.assertEqual(self.client.get("/api/health").status_code, 200)
        self.assertIn("科研计算总览", self.client.get("/").text)
        self.assertIn("STORAGE LIFECYCLE", self.client.get("/").text)
        self.assertEqual(self.client.get("/dashboard/app.js").status_code, 200)
        self.assertEqual(self.client.get("/api/cluster").status_code, 401)
        response = self.client.get("/api/cluster", headers={"Authorization": "Bearer read-secret"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {})

    def test_write_token_submits_job_and_read_token_lists_it(self):
        submission = {
            "name": "api-pilot",
            "command": ["python", "run.py"],
            "working_directory": "/tmp",
            "resources": {"gpu_count": 1},
        }
        denied = self.client.post("/api/jobs", json=submission,
                                  headers={"Authorization": "Bearer read-secret"})
        self.assertEqual(denied.status_code, 401)
        created = self.client.post("/api/jobs", json=submission,
                                   headers={"Authorization": "Bearer write-secret"})
        self.assertEqual(created.status_code, 201)
        listed = self.client.get("/api/jobs", headers={"Authorization": "Bearer read-secret"})
        self.assertEqual(listed.json()[0]["job_id"], created.json()["job_id"])

    def test_asset_registration_search_and_pin_use_scoped_tokens(self):
        payload = {
            "asset_type": "checkpoint",
            "sha256": hashlib.sha256(b"weights").hexdigest(),
            "size_bytes": 7,
            "canonical_path": "/archive/model.pt",
            "project_id": "frb",
        }
        headers = {"Authorization": "Bearer write-secret"}
        created = self.client.post("/api/assets", json=payload, headers=headers)
        self.assertEqual(created.status_code, 201)
        asset_id = created.json()["asset_id"]
        listed = self.client.get("/api/assets?project_id=frb",
                                 headers={"Authorization": "Bearer read-secret"})
        self.assertEqual(listed.json()[0]["asset_id"], asset_id)
        pinned = self.client.post("/api/assets/{}/pin".format(asset_id), headers=headers)
        self.assertTrue(pinned.json()["pinned"])

    def test_cleanup_preview_requires_write_scope_and_only_creates_a_plan(self):
        denied = self.client.post("/api/storage/cleanup/preview",
                                  headers={"Authorization": "Bearer read-secret"})
        self.assertEqual(denied.status_code, 401)
        preview = self.client.post("/api/storage/cleanup/preview",
                                   headers={"Authorization": "Bearer write-secret"})
        self.assertEqual(preview.status_code, 200)
        self.assertEqual(preview.json()["candidates"], [])
        self.assertEqual(preview.json()["status"], "preview")


if __name__ == "__main__":
    unittest.main()
