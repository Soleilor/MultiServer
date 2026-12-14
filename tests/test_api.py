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
            "cleanup_plan_dir": str(root / "cleanup-plans"),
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
        self.assertIn("项目资产登记汇总", self.client.get("/").text)
        self.assertIn("参数扫描 ID", self.client.get("/").text)
        dashboard_script = self.client.get("/dashboard/app.js")
        self.assertEqual(dashboard_script.status_code, 200)
        self.assertIn("/api/storage/assets-summary", dashboard_script.text)
        self.assertIn("/api/sweeps/", dashboard_script.text)
        self.assertIn("/retry`, {", dashboard_script.text)
        self.assertIn("oom-environment-confirmed", self.client.get("/").text)
        self.assertIn('name="required_environment"', self.client.get("/").text)
        self.assertIn('name="environments"', self.client.get("/").text)
        self.assertIn('id="asset-lineage-dialog"', self.client.get("/").text)
        self.assertIn("/dependencies", dashboard_script.text)
        response = self.client.get("/api/cluster")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {})


    def test_cluster_history_api_returns_persisted_bounded_samples(self):
        self.queue.record_cluster_telemetry({
            "node-a": {
                "status": "online", "cpu_count": 8, "load_average": [4, 3, 2],
                "memory": {"MemTotal": 1000, "MemAvailable": 600},
                "gpus": [{"utilization_percent": 35}],
                "disks": [{"path": "/home/liq", "capacity_bytes": 1000, "available_bytes": 250}],
            },
        })
        response = self.client.get("/api/cluster/history", params={"hours": 24, "node_id": "node-a"})
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertEqual(body["window_hours"], 24)
        sample = body["nodes"]["node-a"][0]
        self.assertEqual(sample["cpu_load_percent"], 50)
        self.assertEqual(sample["memory_used_percent"], 40)
        self.assertEqual(sample["gpu_utilization_percent"], 35)
        self.assertEqual(sample["home_used_percent"], 75)
        self.assertEqual(
            self.client.get("/api/cluster/history", params={"hours": 169}).status_code,
            422,
        )

    def test_file_index_routes_expose_root_status_and_metadata_search(self):
        self.client.app.state.config["nodes"]["37"] = {
            "ssh_host": "ms37", "file_index_roots": ["/data"],
        }
        index = self.client.app.state.file_index
        scan_id = index.begin_scan("37", "/data")
        index.add_scan_batch("37", "/data", scan_id, [{
            "path": "/data/model.pt", "kind": "file", "size_bytes": 12,
            "mtime_ns": 100, "mode": 0o100644,
        }])
        index.finish_scan("37", "/data", scan_id, True)

        roots = self.client.get("/api/storage/index/roots", params={"node_id": "37"})
        search = self.client.get("/api/storage/index/search", params={"filename": "model.pt"})

        self.assertEqual(roots.status_code, 200, roots.text)
        self.assertEqual(roots.json()[0]["scan_status"], "complete")
        self.assertEqual(search.status_code, 200, search.text)
        self.assertEqual(search.json()["items"][0]["path"], "/data/model.pt")
        self.assertEqual(search.json()["items"][0]["size_bytes"], 12)

    def test_registered_asset_storage_summary_api_reports_catalog_scope(self):
        asset = self.client.app.state.assets.register({
            "asset_type": "checkpoint", "project_id": "frb", "canonical_path": "/archive/frb/model.pt",
            "sha256": hashlib.sha256(b"weights").hexdigest(), "size_bytes": 7,
            "verification_status": "verified",
        })
        self.assertEqual(asset["verification_status"], "verified")
        self.client.app.state.assets.pin(asset["asset_id"])
        response = self.client.get("/api/storage/assets-summary")
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertEqual(body["verified_asset_count"], 1)
        self.assertEqual(body["pinned_asset_count"], 1)
        self.assertEqual(body["unique_verified_content_bytes"], 7)
        self.assertEqual(body["projects"][0]["project_id"], "frb")
        self.assertIn("catalog", body["scope"])

    def test_asset_dependency_graph_api_returns_provenance_edges(self):
        source = self.client.app.state.assets.register({
            "asset_id": "dataset-source", "asset_type": "dataset",
            "canonical_path": "/archive/dataset.tar", "sha256": hashlib.sha256(b"data").hexdigest(),
            "size_bytes": 4, "dependencies": [],
        })
        model = self.client.app.state.assets.register({
            "asset_id": "model-output", "asset_type": "checkpoint",
            "canonical_path": "/archive/model.pt", "sha256": hashlib.sha256(b"model").hexdigest(),
            "size_bytes": 5, "dependencies": [source["asset_id"]],
        })

        response = self.client.get(f"/api/assets/{model['asset_id']}/dependencies")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["edges"], [
            {"source": "dataset-source", "target": "model-output"},
        ])
        self.assertEqual(
            self.client.get("/api/assets/missing/dependencies").status_code, 404,
        )

    def test_asset_search_total_is_opt_in_and_respects_filters(self):
        for path, content, project in (
            ("/archive/frb/a.pt", b"first", "frb"),
            ("/archive/frb/b.pt", b"second", "frb"),
            ("/archive/other/c.pt", b"third", "other"),
        ):
            self.client.app.state.assets.register({
                "asset_type": "checkpoint", "project_id": project,
                "canonical_path": path, "sha256": hashlib.sha256(content).hexdigest(),
                "size_bytes": len(content), "verification_status": "verified",
            })

        response = self.client.get(
            "/api/assets", params={"project_id": "frb", "limit": 1, "offset": 1,
                                     "include_total": "true"},
        )

        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["total"], 2)
        self.assertEqual(response.json()["limit"], 1)
        self.assertEqual(response.json()["offset"], 1)
        self.assertEqual(len(response.json()["items"]), 1)
        self.assertEqual(response.json()["items"][0]["project_id"], "frb")
        legacy_response = self.client.get("/api/assets", params={"limit": 1})
        self.assertIsInstance(legacy_response.json(), list)

    def test_experiment_comparison_accepts_ids_from_query_parameters(self):
        with patch("multiserver.api.compare_experiments", return_value={"experiments": []}) as compare:
            response = self.client.get(
                "/api/experiments/compare",
                params=[("experiment_ids", "run-a"), ("experiment_ids", "run-b")],
            )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(compare.call_args.args[0], ["run-a", "run-b"])

    def test_job_priority_is_typed_bounded_and_persisted_by_api(self):
        body = {
            "name": "priority-job", "priority": 12,
            "command": ["python", "run.py"], "working_directory": "/tmp",
        }
        response = self.client.post("/api/jobs", json=body)
        self.assertEqual(response.status_code, 201, response.text)
        self.assertEqual(response.json()["spec"]["priority"], 12)
        body["priority"] = True
        self.assertEqual(self.client.post("/api/jobs", json=body).status_code, 422)
        body["priority"] = 1001
        self.assertEqual(self.client.post("/api/jobs", json=body).status_code, 422)

    def test_job_input_requirement_resolves_registered_asset_before_queueing(self):
        asset = self.client.app.state.assets.register({
            "asset_type": "dataset", "project_id": "frb-v42",
            "canonical_path": "/archive/frb-v42/events.h5",
            "sha256": hashlib.sha256(b"events").hexdigest(), "size_bytes": 6,
            "verification_status": "verified",
        })
        response = self.client.post("/api/jobs", json={
            "name": "asset-backed-job", "command": ["python", "train.py"],
            "working_directory": "/tmp",
            "input_requirements": [{
                "filename": "events.h5", "asset_type": "dataset",
                "project_id": "frb-v42",
            }],
        })
        self.assertEqual(response.status_code, 201, response.text)
        self.assertEqual(response.json()["spec"]["inputs"], [asset["asset_id"]])
        self.assertEqual(response.json()["spec"]["input_resolution"][0]["sha256"], asset["sha256"])

    def test_unresolved_or_ambiguous_job_inputs_are_rejected_before_queueing(self):
        for path in ("/archive/a/shared.pt", "/archive/b/shared.pt"):
            self.client.app.state.assets.register({
                "asset_type": "checkpoint", "canonical_path": path,
                "sha256": hashlib.sha256(path.encode()).hexdigest(), "size_bytes": 1,
                "verification_status": "verified",
            })
        response = self.client.post("/api/jobs", json={
            "name": "ambiguous-job", "command": ["true"], "working_directory": "/tmp",
            "input_requirements": [{"filename": "shared.pt"}],
        })
        self.assertEqual(response.status_code, 422, response.text)
        self.assertEqual(response.json()["detail"]["issues"][0]["reason"], "ambiguous")
        self.assertEqual(self.queue.list(limit=100), [])

    def test_archive_endpoint_retries_only_succeeded_jobs_with_declared_outputs(self):
        job = self.queue.submit({
            "name": "archive-retry", "command": ["python", "run.py"],
            "working_directory": "/tmp", "outputs": ["metrics.json"],
        })
        with self.queue._connect() as connection:
            connection.execute("UPDATE jobs SET state='succeeded' WHERE job_id=?", (job["job_id"],))
        with patch("multiserver.api.refresh_job", return_value={
            "job_id": job["job_id"], "state": "succeeded", "artifact_archive_status": "uploaded",
        }) as refresh:
            response = self.client.post(f"/api/jobs/{job['job_id']}/archive")
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["artifact_archive_status"], "uploaded")
        self.assertEqual(refresh.call_args.args[2]["job_id"], job["job_id"])

    def test_archive_endpoint_rejects_running_or_outputless_jobs(self):
        running = self.queue.submit({
            "name": "still-running", "command": ["python", "run.py"],
            "working_directory": "/tmp", "outputs": ["metrics.json"],
        })
        response = self.client.post(f"/api/jobs/{running['job_id']}/archive")
        self.assertEqual(response.status_code, 409)

        outputless = self.queue.submit({
            "name": "no-outputs", "command": ["python", "run.py"],
            "working_directory": "/tmp",
        })
        with self.queue._connect() as connection:
            connection.execute("UPDATE jobs SET state='succeeded' WHERE job_id=?", (outputless["job_id"],))
        response = self.client.post(f"/api/jobs/{outputless['job_id']}/archive")
        self.assertEqual(response.status_code, 409)

    def test_running_job_on_local_control_node_can_be_cancelled(self):
        job = self.queue.submit({
            "name": "local-node-job", "command": ["python", "run.py"],
            "working_directory": "/tmp",
        })
        with self.queue._connect() as connection:
            connection.execute(
                "UPDATE jobs SET state='running',assigned_node='45',remote_state_path='/tmp/local-job.json' "
                "WHERE job_id=?", (job["job_id"],),
            )
        config_path = Path(self.temp.name) / "config.json"
        config_path.write_text(json.dumps({
            "nodes": {"45": {"audit_paths": ["/tmp"]}},
            "managed_cache_roots": [str(Path(self.temp.name) / "cache")],
            "task_database": str(self.queue.database),
        }))
        client = TestClient(create_app(config_path, self.queue))
        with patch("multiserver.cli.call_endpoint", return_value={"status": "cancelling"}) as worker:
            response = client.post(f"/api/jobs/{job['job_id']}/cancel")
        self.assertEqual(response.status_code, 200, response.text)
        self.assertIsNone(worker.call_args.args[0])
        self.assertEqual(worker.call_args.args[1], "cancel_job")

    def test_job_submission_accepts_explicit_cleanup_paths(self):
        response = self.client.post("/api/jobs", json={
            "name": "cleanup-job", "command": ["python", "run.py"],
            "working_directory": "/tmp", "cleanup_paths": ["result.tmp"],
        })
        self.assertEqual(response.status_code, 201, response.text)
        self.assertEqual(response.json()["spec"]["cleanup_paths"], ["result.tmp"])
        invalid = self.client.post("/api/jobs", json={
            "name": "unsafe-cleanup", "command": ["true"],
            "working_directory": "/tmp", "cleanup_paths": ["../outside"],
        })
        self.assertEqual(invalid.status_code, 422)

    def test_experiment_search_filters_persisted_metadata_without_worker_polling(self):
        revision = "c" * 40
        response = self.client.post("/api/jobs", json={
            "name": "frb-lineage-baseline", "command": ["python", "run.py"],
            "working_directory": "/tmp", "project": "frb",
            "dataset_version": "fast-v2", "git_revision": revision,
            "seed": 17, "parameters": {"dropout": 0.1},
        })
        self.assertEqual(response.status_code, 201, response.text)
        job_id = response.json()["job_id"]
        with self.queue._connect() as connection:
            connection.execute("UPDATE jobs SET assigned_node='43' WHERE job_id=?", (job_id,))
        self.queue.start(job_id, "43", 321, "/tmp/state", "/tmp/log")

        with patch("multiserver.api.refresh_job", side_effect=AssertionError("worker polling is not part of search")):
            result = self.client.get("/api/experiments", params={
                "query": "LINEAGE", "project_id": "frb", "state": "running",
                "dataset_version": "fast-v2", "git_revision": revision,
                "seed": 17, "node_id": "43",
            })

        self.assertEqual(result.status_code, 200, result.text)
        self.assertEqual([job["job_id"] for job in result.json()], [job_id])
        self.assertEqual(result.json()[0]["spec"]["parameters"], {"dropout": 0.1})
        self.assertEqual(self.client.get("/api/experiments", params={"seed": "bad"}).status_code, 422)

    def test_source_input_location_requires_configured_node_root(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            created = self.client.post("/api/cluster/nodes", json={
                "node_id": "source-node", "ssh_host": "source-host",
                "audit_paths": [str(root)], "asset_source_roots": [str(root)],
            })
            self.assertEqual(created.status_code, 201, created.text)
            response = self.client.post("/api/jobs", json={
                "name": "path-input-job", "command": ["python", "train.py"],
                "working_directory": "/tmp",
                "source_inputs": [{"name": "events", "node_id": "source-node", "path": str(root / "events.h5")}],
            })
            self.assertEqual(response.status_code, 201, response.text)
            self.assertEqual(response.json()["spec"]["source_inputs"][0]["node_id"], "source-node")
            rejected = self.client.post("/api/jobs", json={
                "name": "outside-input-job", "command": ["true"],
                "working_directory": "/tmp",
                "source_inputs": [{"name": "secret", "node_id": "source-node", "path": "/etc/passwd"}],
            })
            self.assertEqual(rejected.status_code, 422)
            self.assertEqual(self.queue.list(state="queued", limit=10)[0]["spec"]["name"], "path-input-job")

    def test_path_only_job_submission_resolves_source_server_automatically(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            registered = self.client.post("/api/cluster/nodes", json={
                "node_id": "source-node", "ssh_host": "source-host",
                "audit_paths": [str(root)], "asset_source_roots": [str(root)],
            })
            self.assertEqual(registered.status_code, 201, registered.text)
            with patch("multiserver.cli.call_endpoint", return_value={
                "kind": "file", "path": str(root / "events.h5"),
            }) as source_probe:
                response = self.client.post("/api/jobs", json={
                    "name": "path-only-job", "command": ["python", "train.py"],
                    "working_directory": "/tmp",
                    "source_inputs": [str(root / "events.h5")],
                })
            source_probe.assert_called_once()
            self.assertEqual(response.status_code, 201, response.text)
            self.assertEqual(response.json()["spec"]["source_inputs"], [{
                "name": "events.h5", "node_id": "source-node",
                "path": str(root / "events.h5"),
            }])

    def test_job_submission_accepts_safe_output_allowlist(self):
        response = self.client.post("/api/jobs", json={
            "name": "archive-job", "command": ["python", "run.py"],
            "working_directory": "/tmp",
            "outputs": ["metrics.json", "weights/best.pt"],
        })
        self.assertEqual(response.status_code, 201, response.text)
        self.assertEqual(response.json()["spec"]["outputs"], ["metrics.json", "weights/best.pt"])
        invalid = self.client.post("/api/jobs", json={
            "name": "unsafe-output", "command": ["true"],
            "working_directory": "/tmp", "outputs": ["../outside"],
        })
        self.assertEqual(invalid.status_code, 422)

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
        environment_reference = self.client.post("/api/cluster/nodes", json={
            "node_id": "node-a", "ssh_host": "lab-a", "audit_paths": ["/srv/data"],
            "ssh_password_env": "MULTISERVER_SSH_PASSWORD",
        })
        self.assertEqual(environment_reference.status_code, 422)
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

    def test_project_registry_registers_metadata_and_preserves_legacy_listing(self):
        job = self.queue.submit({"name": "registered-project-job", "project": "frb-search"})
        registered = self.client.post("/api/projects", json={
            "project_id": "frb-search",
            "name": "FRB Search",
            "repository": "https://example.test/frb-search.git",
            "documentation_path": "/srv/research/frb-search/docs",
        })
        self.assertEqual(registered.status_code, 201, registered.text)
        self.assertIn("frb-search", self.client.get("/api/projects").json())
        detail = self.client.get("/api/projects/frb-search")
        self.assertEqual(detail.status_code, 200, detail.text)
        self.assertTrue(detail.json()["registered"])
        self.assertEqual(detail.json()["name"], "FRB Search")
        self.assertEqual(detail.json()["job_count"], 1)
        self.assertEqual(detail.json()["asset_count"], 0)

    def test_project_registry_rejects_credentials_and_unknown_projects(self):
        response = self.client.post("/api/projects", json={
            "project_id": "private-project", "token": "do-not-store",
        })
        self.assertEqual(response.status_code, 422)
        self.assertEqual(self.client.get("/api/projects/missing").status_code, 404)

    def test_job_retry_endpoint_creates_a_linked_attempt(self):
        original = self.queue.submit({"name": "retry-through-api", "priority": 5})
        with self.queue._connect() as connection:
            connection.execute("UPDATE jobs SET state='failed' WHERE job_id=?", (original["job_id"],))
        response = self.client.post(f"/api/jobs/{original['job_id']}/retry")
        self.assertEqual(response.status_code, 201, response.text)
        retry = response.json()
        self.assertEqual(retry["parent_job_id"], original["job_id"])
        self.assertEqual(retry["state"], "queued")
        self.assertEqual(retry["spec"]["priority"], 5)

    def test_failed_gpu_job_oom_diagnostic_is_read_only(self):
        job = self.queue.submit({"name": "failed-gpu", "resources": {"gpu_count": 1}})
        with self.queue._connect() as connection:
            connection.execute(
                "UPDATE jobs SET state='failed',assigned_node=?,execution_backend='ssh',log_path=? WHERE job_id=?",
                ("node-a", "/home/liq/jobs/failed.log", job["job_id"]),
            )
        self.client.app.state.config["nodes"] = {"node-a": {"ssh_host": "lab-a"}}
        report = {"job_id": job["job_id"], "detected": True, "candidate_nodes": []}
        with patch("multiserver.api.diagnose_gpu_oom", return_value=report) as diagnose:
            response = self.client.get(f"/api/jobs/{job['job_id']}/diagnostics/oom")
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json(), report)
        diagnose.assert_called_once()
        self.assertEqual(self.queue.get(job["job_id"])["state"], "failed")

    def test_oom_diagnostic_rejects_jobs_that_are_not_failed(self):
        job = self.queue.submit({"name": "queued-gpu", "resources": {"gpu_count": 1}})
        response = self.client.get(f"/api/jobs/{job['job_id']}/diagnostics/oom")
        self.assertEqual(response.status_code, 409, response.text)

    def test_job_logs_api_forwards_incremental_cursor(self):
        job = self.queue.submit({"name": "log-follow"})
        with self.queue._connect() as connection:
            connection.execute(
                "UPDATE jobs SET state='running',assigned_node=?,log_path=? WHERE job_id=?",
                ("node-a", "/home/liq/jobs/log.txt", job["job_id"]),
            )
        self.client.app.state.config["nodes"] = {"node-a": {"ssh_host": "lab-a"}}
        chunk = {"content": "next", "next_offset": 9, "size_bytes": 9, "truncated": False}
        with patch("multiserver.cli.call_endpoint", return_value=chunk) as remote:
            response = self.client.get(
                f"/api/jobs/{job['job_id']}/logs", params={"offset": 5, "max_bytes": 4},
            )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json(), chunk)
        self.assertEqual(remote.call_args.kwargs["offset"], 5)
        self.assertEqual(remote.call_args.kwargs["max_bytes"], 4)
        self.assertEqual(
            self.client.get(
                f"/api/jobs/{job['job_id']}/logs", params={"max_bytes": 300000},
            ).status_code,
            422,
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
                    "utilization_percent": 0,
                }],
                "gpu_processes": [],
            }
        }
        self.queue.reserve_next(cluster)
        with patch("multiserver.api.cluster_status", return_value=cluster):
            response = self.client.get("/api/cluster")
        self.assertEqual(response.json()["node-a"]["reserved_gpu_indices"], [2])

    def test_environment_requirement_survives_api_submission_and_schedules_by_node_capability(self):
        registered = self.client.post("/api/cluster/nodes", json={
            "node_id": "node-a", "ssh_host": "lab-a", "audit_paths": ["/srv/data"],
            "environments": {
                "frb-py310-cuda12": ["conda", "run", "-n", "frb-py310-cuda12"],
            },
        })
        self.assertEqual(registered.status_code, 201, registered.text)
        self.assertEqual(self.client.get("/api/cluster/nodes").json()[0]["environments"], ["frb-py310-cuda12"])
        created = self.client.post("/api/jobs", json={
            "name": "environment-bound", "command": ["python", "run.py"],
            "working_directory": "/tmp", "required_environment": "frb-py310-cuda12",
        })
        self.assertEqual(created.status_code, 201, created.text)
        self.assertEqual(created.json()["spec"]["required_environment"], "frb-py310-cuda12")
        cluster = {"node-a": {
            "status": "online", "cpu_count": 8,
            "memory": {"MemAvailable": 8 * 1024 ** 3},
            "disks": [{"available_bytes": 20 * 1024 ** 3}],
            "gpus": [], "gpu_processes": [],
        }}
        with patch("multiserver.api.cluster_status", return_value=cluster):
            scheduled = self.client.post("/api/jobs/schedule")
        self.assertEqual(scheduled.status_code, 200, scheduled.text)
        self.assertEqual(scheduled.json()["assigned_node"], "node-a")

    def test_node_registration_accepts_runtime_environment_labels_only(self):
        invalid = self.client.post("/api/cluster/nodes", json={
            "node_id": "node-a", "ssh_host": "lab-a", "audit_paths": ["/srv/data"],
            "environments": {"bad environment name": ["conda", "run"]},
        })
        self.assertEqual(invalid.status_code, 422)
        invalid_type = self.client.post("/api/cluster/nodes", json={
            "node_id": "node-b", "ssh_host": "lab-b", "audit_paths": ["/srv/data"],
            "environments": {"frb-py310": ["conda", 7]},
        })
        self.assertEqual(invalid_type.status_code, 422)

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

    def test_sweep_status_endpoint_returns_group_state_summary(self):
        created = self.client.post("/api/jobs/sweep", json={
            "name": "status-sweep", "command": ["true"],
            "working_directory": "/tmp", "parameters": {"seed": [1, 2]},
        }).json()
        response = self.client.get("/api/sweeps/" + created["sweep_id"])
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["job_count"], 2)
        self.assertEqual(response.json()["state_counts"]["queued"], 2)
        self.assertEqual(response.json()["comparison"], None)
        missing = self.client.get("/api/sweeps/unknown")
        self.assertEqual(missing.status_code, 404)

    def test_job_retry_endpoint_accepts_resource_overrides(self):
        original = self.queue.submit({
            "name": "oom-retry", "resources": {"gpu_count": 1, "node_restrictions": ["37"]},
        })
        with self.queue._connect() as connection:
            connection.execute("UPDATE jobs SET state='failed' WHERE job_id=?", (original["job_id"],))
        response = self.client.post(f"/api/jobs/{original['job_id']}/retry", json={
            "resources": {"node_restrictions": ["43", "bed0"], "gpu_type": "RTX 3090"},
        })
        self.assertEqual(response.status_code, 201, response.text)
        retried = response.json()
        self.assertEqual(retried["parent_job_id"], original["job_id"])
        self.assertEqual(retried["spec"]["resources"]["node_restrictions"], ["43", "bed0"])
        self.assertEqual(retried["spec"]["resources"]["gpu_count"], 1)

    def test_oom_candidate_override_can_be_submitted_as_linked_retry(self):
        failed = self.queue.submit({
            "name": "oom-candidate-retry", "resources": {
                "gpu_count": 1, "node_restrictions": ["37"],
            },
        })
        with self.queue._connect() as connection:
            connection.execute("UPDATE jobs SET state='failed',assigned_node='37' WHERE job_id=?", (failed["job_id"],))
        override = {"node_restrictions": ["43"], "gpu_type": "RTX 3090"}
        diagnosis = {"detected": True, "candidate_nodes": [{
            "node_id": "43", "retry_resource_overrides": override,
        }]}
        with patch("multiserver.api.diagnose_gpu_oom", return_value=diagnosis):
            reported = self.client.get(f"/api/jobs/{failed['job_id']}/diagnostics/oom")
        self.assertEqual(reported.status_code, 200, reported.text)
        retry = self.client.post(
            f"/api/jobs/{failed['job_id']}/retry", json={"resources": reported.json()["candidate_nodes"][0]["retry_resource_overrides"]},
        )
        self.assertEqual(retry.status_code, 201, retry.text)
        self.assertEqual(retry.json()["parent_job_id"], failed["job_id"])
        self.assertEqual(retry.json()["spec"]["resources"]["node_restrictions"], ["43"])
        self.assertEqual(self.queue.get(failed["job_id"])["spec"]["resources"]["node_restrictions"], ["37"])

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

    def test_cleanup_history_api_reports_plan_summaries(self):
        self.client.app.state.cleanup.plan_dir.mkdir(parents=True)
        self.client.app.state.cleanup._write_plan({
            "plan_id": "44444444-4444-4444-8444-444444444444",
            "status": "applied", "created_at": 10, "applied_at": 11,
            "candidates": [{"path": "/private/cache.bin", "bytes": 42}],
            "worker_cache_candidates": [], "source_snapshots": [],
            "reclaimed_bytes": 42, "last_failures": [],
        })

        response = self.client.get("/api/storage/cleanup/history")

        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["total_reclaimed_bytes"], 42)
        self.assertEqual(response.json()["plans"][0]["candidate_count"], 1)
        self.assertNotIn("path", response.json()["plans"][0])
        self.assertEqual(self.client.get("/api/storage/cleanup/history?limit=101").status_code, 422)

    def test_cleanup_preview_needs_no_login_and_only_creates_a_plan(self):
        preview = self.client.post("/api/storage/cleanup/preview")
        self.assertEqual(preview.status_code, 200)
        self.assertEqual(preview.json()["candidates"], [])
        self.assertEqual(preview.json()["archive_staging"], [])
        self.assertEqual(preview.json()["status"], "preview")


if __name__ == "__main__":
    unittest.main()
