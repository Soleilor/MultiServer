import json
import hashlib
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
            "task_database": str(root / "jobs.sqlite3"),
        }))
        self.queue = JobQueue(root / "jobs.sqlite3")
        self.client = TestClient(create_app(self.config, self.queue))
    def tearDown(self):
        self.temp.cleanup()

    def test_health_dashboard_and_cluster_are_available_without_login(self):
        self.assertEqual(self.client.get("/api/health").status_code, 200)
        self.assertIn("科研计算总览", self.client.get("/").text)
        self.assertIn("STORAGE LIFECYCLE", self.client.get("/").text)
        self.assertIn("添加计算服务器", self.client.get("/").text)
        self.assertEqual(self.client.get("/dashboard/app.js").status_code, 200)
        response = self.client.get("/api/cluster")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {})


    def test_cluster_node_management_persists_and_refreshes_live_config(self):
        created = self.client.post("/api/cluster/nodes", json={
            "node_id": "node-a", "ssh_host": "lab-a", "audit_paths": ["/srv/data"],
        })
        self.assertEqual(created.status_code, 201, created.text)
        self.assertEqual(self.client.get("/api/cluster/nodes").json()[0]["node_id"], "node-a")
        with patch("multiserver.api.cluster_status", return_value={"node-a": {"status": "online"}}):
            cluster = self.client.get("/api/cluster").json()
        self.assertEqual(cluster["node-a"]["status"], "online")
        removed = self.client.delete("/api/cluster/nodes/node-a")
        self.assertEqual(removed.status_code, 200, removed.text)
        self.assertEqual(self.client.get("/api/cluster").json(), {})
        self.assertFalse(self.client.get("/api/cluster/nodes").json()[0]["enabled"])
        enabled = self.client.post("/api/cluster/nodes/node-a/enable")
        self.assertEqual(enabled.status_code, 200, enabled.text)
        self.assertTrue(self.client.get("/api/cluster/nodes").json()[0]["enabled"])

    def test_cluster_node_registration_rejects_credentials_and_duplicate_ids(self):
        credentials = self.client.post("/api/cluster/nodes", json={
            "node_id": "node-a", "ssh_host": "lab-a", "audit_paths": ["/srv/data"],
            "password": "must-not-be-stored",
        })
        self.assertEqual(credentials.status_code, 422)
        registered = self.client.post("/api/cluster/nodes", json={
            "node_id": "node-a", "ssh_host": "lab-a", "audit_paths": ["/srv/data"],
        })
        self.assertEqual(registered.status_code, 201)
        duplicate = self.client.post("/api/cluster/nodes", json={
            "node_id": "node-a", "ssh_host": "other-host", "audit_paths": ["/srv/other"],
        })
        self.assertEqual(duplicate.status_code, 409)
        self.assertEqual(self.client.get("/api/cluster/nodes").json()[0]["ssh_host"], "lab-a")

    def test_cluster_node_removal_returns_conflict_for_active_jobs(self):
        created = self.client.post("/api/cluster/nodes", json={
            "node_id": "node-a", "ssh_host": "lab-a", "audit_paths": ["/srv/data"],
        })
        self.assertEqual(created.status_code, 201, created.text)
        job = self.queue.submit({"name": "waiting", "command": ["true"]})
        import sqlite3
        with sqlite3.connect(self.queue.database) as connection:
            connection.execute("UPDATE jobs SET assigned_node='node-a' WHERE job_id=?", (job["job_id"],))
        response = self.client.delete("/api/cluster/nodes/node-a")
        self.assertEqual(response.status_code, 409)
        self.assertTrue(self.client.get("/api/cluster/nodes").json()[0]["enabled"])

    def test_projects_merges_asset_and_job_ids_beyond_the_recent_job_window(self):
        self.queue.submit({"name": "old", "project": "old-project"})
        self.queue.submit_many([{"name": "new", "project": "shared"}] * 1000)
        self.queue.submit({"name": "unclassified"})
        for project in ("archive-only", "shared"):
            self.client.app.state.assets.register({
                "asset_type": "artifact", "canonical_path": "/archive/" + project,
                "sha256": hashlib.sha256(project.encode()).hexdigest(),
                "size_bytes": 1, "project_id": project,
            })
        self.assertEqual(
            self.client.get("/api/projects").json(),
            ["archive-only", "old-project", "shared"],
        )

    def test_jobs_project_filter_is_applied_before_limit(self):
        old = self.queue.submit({"name": "old", "project": "focused"})
        self.queue.submit({"name": "new", "project": "other"})
        response = self.client.get("/api/jobs", params={"project_id": "focused", "limit": 1})
        self.assertEqual([row["job_id"] for row in response.json()], [old["job_id"]])

    def test_cluster_response_includes_reserved_gpu_indices(self):
        self.queue.submit({
            "name": "reserve-one-gpu", "resources": {"gpu_count": 1},
        })
        cluster = {
            "node-a": {
                "status": "online", "cpu_count": 8,
                "memory": {"MemAvailable": 8 * 1024 ** 3},
                "disks": [{"available_bytes": 20 * 1024 ** 3}],
                "gpus": [{
                    "index": 2, "uuid": "gpu-2", "name": "RTX 3090",
                    "memory_total_mib": 24576, "memory_used_mib": 0,
                }],
                "gpu_processes": [],
            }
        }
        self.queue.reserve_next(cluster)
        with patch("multiserver.api.cluster_status", return_value=cluster):
            response = self.client.get("/api/cluster")
        self.assertEqual(response.json()["node-a"]["reserved_gpu_indices"], [2])

    def test_job_submission_and_listing_need_no_login(self):
        submission = {
            "name": "api-pilot",
            "command": ["python", "run.py"],
            "working_directory": "/tmp",
            "resources": {"gpu_count": 1},
        }
        created = self.client.post("/api/jobs", json=submission)
        self.assertEqual(created.status_code, 201)
        listed = self.client.get("/api/jobs")
        self.assertEqual(listed.json()[0]["job_id"], created.json()["job_id"])

    def test_job_dependency_validation_returns_client_error(self):
        response = self.client.post("/api/jobs", json={
            "name": "dependent",
            "command": ["python", "run.py"],
            "working_directory": "/tmp",
            "depends_on": ["missing-job"],
        })
        self.assertEqual(response.status_code, 422)
        self.assertIn("Unknown dependency", response.json()["detail"])

    def test_parameter_sweep_endpoint_submits_all_combinations(self):
        response = self.client.post("/api/jobs/sweep", json={
            "name": "api-sweep",
            "command": ["python", "run.py", "--seed", "${seed}"],
            "working_directory": "/tmp",
            "parameters": {"seed": [1, 2]},
        })
        self.assertEqual(response.status_code, 201)
        result = response.json()
        self.assertEqual(result["job_count"], 2)
        self.assertEqual(len({job["spec"]["sweep_id"] for job in result["jobs"]}), 1)
        self.assertEqual(result["jobs"][1]["spec"]["command"][-1], "2")

    def test_project_asset_search_and_pagination(self):
        registry = self.client.app.state.assets
        for name, project in (("old.pt", "frb"), ("new.pt", "frb"), ("old.pt", "other")):
            path = f"/archive/{project}/{name}"
            registry.register({
                "asset_type": "checkpoint", "canonical_path": path, "project_id": project,
                "sha256": hashlib.sha256(path.encode()).hexdigest(), "size_bytes": 1,
            })
        params = {"project_id": "frb", "limit": 1}
        first = self.client.get("/api/assets", params=params).json()
        second = self.client.get("/api/assets", params={**params, "offset": 1}).json()
        self.assertEqual(first[0]["canonical_path"], "/archive/frb/new.pt")
        self.assertEqual(second[0]["canonical_path"], "/archive/frb/old.pt")
        found = self.client.get("/api/assets", params={**params, "query": "old.pt"}).json()
        self.assertEqual(found, second)
        self.assertEqual(self.client.get("/api/assets?offset=-1").status_code, 422)

    def test_asset_registration_search_and_pin_need_no_login(self):
        payload = {
            "asset_type": "checkpoint",
            "sha256": hashlib.sha256(b"weights").hexdigest(),
            "size_bytes": 7,
            "canonical_path": "/archive/model.pt",
            "project_id": "frb",
        }
        created = self.client.post("/api/assets", json=payload)
        self.assertEqual(created.status_code, 201)
        asset_id = created.json()["asset_id"]
        listed = self.client.get("/api/assets?project_id=frb")
        self.assertEqual(listed.json()[0]["asset_id"], asset_id)
        pinned = self.client.post("/api/assets/{}/pin".format(asset_id))
        self.assertTrue(pinned.json()["pinned"])

    def test_cleanup_preview_needs_no_login_and_only_creates_a_plan(self):
        preview = self.client.post("/api/storage/cleanup/preview")
        self.assertEqual(preview.status_code, 200)
        self.assertEqual(preview.json()["candidates"], [])
        self.assertEqual(preview.json()["status"], "preview")


if __name__ == "__main__":
    unittest.main()
