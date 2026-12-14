import json
import tempfile
import unittest
from pathlib import Path

from unittest.mock import patch

from multiserver.mcp_server import Gateway, RestGateway, TOOLS, dispatch_message
from multiserver.input_requirements import InputResolutionError


class McpTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        (root / "cache").mkdir()
        self.config = root / "cluster.json"
        self.config.write_text(json.dumps({
            "nodes": {}, "assets": {}, "task_database": str(root / "state.sqlite3"),
            "managed_cache_roots": [str(root / "cache")],
        }))
        self.gateway = Gateway(self.config)

    def tearDown(self):
        self.temp.cleanup()

    def test_required_tools_are_registered_and_write_tools_marked(self):
        by_name = {tool["name"]: tool for tool in TOOLS}
        required = {
            "get_cluster_status", "search_assets", "get_asset_dependency_graph", "list_projects", "search_experiments",
            "submit_experiment", "submit_parameter_sweep", "get_sweep_status", "retry_experiment", "get_experiment_status", "get_experiment_logs",
            "compare_experiments", "archive_experiment", "preview_cleanup", "diagnose_gpu_oom",
            "list_cluster_nodes", "add_cluster_node", "remove_cluster_node", "enable_cluster_node",
        }
        self.assertTrue(required.issubset(by_name))
        self.assertTrue(by_name["search_assets"]["annotations"]["readOnlyHint"])
        self.assertTrue(by_name["diagnose_gpu_oom"]["annotations"]["readOnlyHint"])
        self.assertFalse(by_name["submit_experiment"]["annotations"]["readOnlyHint"])
        self.assertTrue(by_name["archive_experiment"]["annotations"]["idempotentHint"])
        self.assertEqual(len(by_name["archive_experiment"]["inputSchema"]["oneOf"]), 2)
        self.assertIn("required_environment", by_name["submit_experiment"]["inputSchema"]["properties"])
        self.assertIn("required_environment", by_name["submit_parameter_sweep"]["inputSchema"]["properties"])
        self.assertIn("input_requirements", by_name["submit_experiment"]["inputSchema"]["properties"])
        self.assertIn("input_requirements", by_name["submit_parameter_sweep"]["inputSchema"]["properties"])
        self.assertIn("source_inputs", by_name["submit_experiment"]["inputSchema"]["properties"])
        source_schema = by_name["submit_experiment"]["inputSchema"]["properties"]["source_inputs"]["items"]
        self.assertEqual(source_schema["oneOf"][0]["type"], "string")
        self.assertIn("working directory", by_name["submit_experiment"]["description"])
        self.assertIn("job-specific copy", by_name["submit_experiment"]["description"])
        self.assertIn("asset_source_roots", by_name["add_cluster_node"]["inputSchema"]["properties"])
        self.assertNotIn("required_environment", by_name["search_experiments"]["inputSchema"]["properties"])
        self.assertIn("environments", by_name["add_cluster_node"]["inputSchema"]["properties"])

    def test_asset_dependency_graph_is_readable_in_direct_and_rest_modes(self):
        graph = {"root_asset_id": "model-1", "nodes": [], "edges": [], "truncated": False}
        gateway = RestGateway("http://researchhub.test")
        with patch.object(gateway, "request", return_value=graph) as request:
            result = gateway.call("get_asset_dependency_graph", {"asset_id": "model/1"})
        self.assertEqual(result, graph)
        self.assertEqual(
            request.call_args.args,
            ("GET", "/api/assets/model%2F1/dependencies"),
        )
        self.assertEqual(request.call_args.kwargs["query"], {"limit": 500})

        asset = self.gateway.assets.register({
            "asset_id": "model-1", "asset_type": "checkpoint",
            "canonical_path": "/archive/model.pt", "sha256": "a" * 64,
            "size_bytes": 1, "dependencies": ["missing-source"],
        })
        result = self.gateway.call("get_asset_dependency_graph", {"asset_id": asset["asset_id"]})
        self.assertEqual(result["edges"], [
            {"source": "missing-source", "target": "model-1"},
        ])

    def test_rest_experiment_search_forwards_filters_to_read_only_route(self):
        gateway = RestGateway("http://researchhub.test")
        arguments = {
            "query": "burst", "project_id": "frb", "state": "succeeded",
            "dataset_version": "fast-v3", "seed": 4, "node_id": "43",
        }
        with patch.object(gateway, "request", return_value=[]) as request:
            self.assertEqual(gateway.call("search_experiments", arguments), [])
        request.assert_called_once_with("GET", "/api/experiments", query=arguments)

    def test_rest_submit_forwards_required_environment(self):
        gateway = RestGateway("http://researchhub.test")
        specification = {
            "name": "env-bound", "command": ["python", "run.py"],
            "working_directory": "/tmp", "required_environment": "frb-py310-cuda12",
        }
        with patch.object(gateway, "request", return_value={"job_id": "job-1"}) as request:
            result = gateway.call("submit_experiment", specification)
        self.assertEqual(result["job_id"], "job-1")
        request.assert_called_once_with("POST", "/api/jobs", payload=specification)

    def test_rest_sweep_status_forwards_to_encoded_read_only_route(self):
        gateway = RestGateway("http://researchhub.test")
        with patch.object(gateway, "request", return_value={"job_count": 2}) as request:
            result = gateway.call("get_sweep_status", {"sweep_id": "sweep/a"})
        self.assertEqual(result["job_count"], 2)
        request.assert_called_once_with("GET", "/api/sweeps/sweep%2Fa")

    def test_direct_sweep_status_reads_its_persisted_members(self):
        submitted = self.gateway.call("submit_parameter_sweep", {
            "name": "mcp-sweep", "command": ["true"],
            "working_directory": "/tmp", "parameters": {"seed": [1, 2]},
        })
        result = self.gateway.call("get_sweep_status", {"sweep_id": submitted["sweep_id"]})
        self.assertEqual(result["job_count"], 2)
        self.assertEqual(result["state_counts"]["queued"], 2)

    def test_direct_submit_resolves_registered_asset_and_rejects_missing_input(self):
        asset = self.gateway.assets.register({
            "asset_type": "checkpoint", "project_id": "frb-v42",
            "canonical_path": "/archive/frb-v42/model.pt",
            "sha256": "a" * 64, "size_bytes": 7,
            "verification_status": "verified",
        })
        submitted = self.gateway.call("submit_experiment", {
            "name": "asset-input", "command": ["true"], "working_directory": "/tmp",
            "input_requirements": [{"filename": "model.pt", "project_id": "frb-v42"}],
        })
        self.assertEqual(submitted["spec"]["inputs"], [asset["asset_id"]])
        with self.assertRaises(InputResolutionError) as raised:
            self.gateway.call("submit_experiment", {
                "name": "missing-input", "command": ["true"], "working_directory": "/tmp",
                "input_requirements": [{"filename": "missing.pt"}],
            })
        self.assertEqual(raised.exception.payload["issues"][0]["reason"], "missing")
        self.assertEqual(len(self.gateway.jobs.list(limit=100)), 1)

    def test_direct_submit_accepts_an_exact_path_under_a_configured_source_root(self):
        self.gateway.node_registry.add("source", {
            "ssh_host": "source-host", "audit_paths": ["/srv/data"],
            "asset_source_roots": ["/srv/data/archive"],
        })
        self.gateway.config.clear()
        self.gateway.config.update(json.loads(self.gateway.config_path.read_text()))
        job = self.gateway.call("submit_experiment", {
            "name": "path-input", "command": ["true"], "working_directory": "/tmp",
            "source_inputs": [{"name": "events", "node_id": "source", "path": "/srv/data/archive/events.h5"}],
        })
        self.assertEqual(job["spec"]["source_inputs"][0]["name"], "events")
        with self.assertRaisesRegex(ValueError, "outside"):
            self.gateway.call("submit_experiment", {
                "name": "outside-path", "command": ["true"], "working_directory": "/tmp",
                "source_inputs": [{"name": "private", "node_id": "source", "path": "/srv/private/key"}],
            })

    def test_direct_sweep_resolves_inputs_once_for_all_members(self):
        asset = self.gateway.assets.register({
            "asset_type": "dataset", "canonical_path": "/archive/events.h5",
            "sha256": "b" * 64, "size_bytes": 10,
            "verification_status": "verified",
        })
        submitted = self.gateway.call("submit_parameter_sweep", {
            "name": "asset-sweep", "command": ["true"], "working_directory": "/tmp",
            "parameters": {"seed": [1, 2]},
            "input_requirements": [{"filename": "events.h5"}],
        })
        self.assertEqual(submitted["job_count"], 2)
        self.assertTrue(all(job["spec"]["inputs"] == [asset["asset_id"]] for job in submitted["jobs"]))

    def test_mcp_reports_structured_input_resolution_error(self):
        result = dispatch_message({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {
                "name": "submit_experiment",
                "arguments": {
                    "name": "missing-input", "command": ["true"],
                    "working_directory": "/tmp",
                    "input_requirements": [{"filename": "absent.pt"}],
                },
            },
        }, self.gateway, [True])
        content = result["result"]["content"][0]["text"]
        self.assertEqual(json.loads(content)["issues"][0]["reason"], "missing")
        self.assertTrue(result["result"]["isError"])
        self.assertEqual(len(self.gateway.jobs.list(limit=100)), 0)

    def test_rest_retry_forwards_resource_overrides(self):
        gateway = RestGateway("http://researchhub.test")
        resources = {"node_restrictions": ["43", "bed0"], "gpu_type": "RTX 3090"}
        with patch.object(gateway, "request", return_value={"state": "queued"}) as request:
            result = gateway.call("retry_experiment", {"job_id": "job/a", "resources": resources})
        self.assertEqual(result["state"], "queued")
        request.assert_called_once_with(
            "POST", "/api/jobs/job%2Fa/retry", payload={"resources": resources},
        )

    def test_direct_retry_forwards_resource_overrides(self):
        original = self.gateway.call("submit_experiment", {
            "name": "mcp-retry", "command": ["true"], "working_directory": "/tmp",
            "resources": {"node_restrictions": ["37"]},
        })
        with self.gateway.jobs._connect() as connection:
            connection.execute("UPDATE jobs SET state='failed' WHERE job_id=?", (original["job_id"],))
        retried = self.gateway.call("retry_experiment", {
            "job_id": original["job_id"], "resources": {"node_restrictions": ["43"]},
        })
        self.assertEqual(retried["parent_job_id"], original["job_id"])
        self.assertEqual(retried["spec"]["resources"]["node_restrictions"], ["43"])

    def test_rest_cancel_encodes_job_id_as_one_path_segment(self):
        gateway = RestGateway("http://researchhub.test")
        with patch.object(gateway, "request", return_value={"status": "cancelled"}) as request:
            result = gateway.call("cancel_experiment", {"job_id": "job/a b"})
        self.assertEqual(result["status"], "cancelled")
        request.assert_called_once_with("POST", "/api/jobs/job%2Fa%20b/cancel")

    def test_direct_cancel_uses_weft_backend_for_running_weft_job(self):
        job = self.gateway.call("submit_experiment", {
            "name": "running-weft", "command": ["true"], "working_directory": "/tmp",
        })
        with self.gateway.jobs._connect() as connection:
            connection.execute(
                "UPDATE jobs SET state='running',assigned_node='node-a',execution_backend='weft',"
                "backend_job_id='weft-42' WHERE job_id=?", (job["job_id"],),
            )
        with patch("multiserver.weft_backend.WeftBackend") as backend:
            backend.return_value.cancel.return_value = {"status": "cancelled"}
            result = self.gateway.call("cancel_experiment", {"job_id": job["job_id"]})
        self.assertEqual(result["status"], "cancelled")
        backend.assert_called_once_with(self.gateway.config, password=None)
        backend.return_value.cancel.assert_called_once_with("weft-42")

    def test_direct_logs_use_weft_backend_for_running_weft_job(self):
        job = self.gateway.call("submit_experiment", {
            "name": "weft-logs", "command": ["true"], "working_directory": "/tmp",
        })
        with self.gateway.jobs._connect() as connection:
            connection.execute(
                "UPDATE jobs SET state='running',assigned_node='node-a',execution_backend='weft',"
                "backend_job_id='weft-log-9' WHERE job_id=?", (job["job_id"],),
            )
        with patch("multiserver.weft_backend.WeftBackend") as backend:
            backend.return_value.logs.return_value = "training output"
            result = self.gateway.call("get_experiment_logs", {"job_id": job["job_id"]})
        self.assertEqual(result, "training output")
        backend.return_value.logs.assert_called_once_with("weft-log-9")

    def test_direct_cancel_uses_node_specific_ssh_password(self):
        job = self.gateway.call("submit_experiment", {
            "name": "running-ssh", "command": ["true"], "working_directory": "/tmp",
        })
        self.gateway.config["nodes"]["node-a"] = {"ssh_host": "worker-a", "ssh_password_env": "WORKER_A_PASSWORD"}
        with self.gateway.jobs._connect() as connection:
            connection.execute(
                "UPDATE jobs SET state='running',assigned_node='node-a',execution_backend='ssh',"
                "remote_state_path='/worker/job.json' WHERE job_id=?", (job["job_id"],),
            )
        with patch.dict("os.environ", {"WORKER_A_PASSWORD": "node-secret"}), patch("multiserver.cli.call_endpoint", return_value={"status": "cancelled"}) as endpoint:
            result = self.gateway.call("cancel_experiment", {"job_id": job["job_id"]})
        self.assertEqual(result["status"], "cancelled")
        self.assertEqual(endpoint.call_args.args, ("worker-a", "cancel_job"))
        self.assertEqual(endpoint.call_args.kwargs["password"], "node-secret")

    def test_rest_archive_experiment_forwards_completed_job_id_safely(self):
        gateway = RestGateway("http://researchhub.test")
        with patch.object(gateway, "request", return_value={"artifact_archive_status": "uploaded"}) as request:
            result = gateway.call("archive_experiment", {"job_id": "job/with spaces"})
        self.assertEqual(result["artifact_archive_status"], "uploaded")
        request.assert_called_once_with("POST", "/api/jobs/job%2Fwith%20spaces/archive")

    def test_rest_archive_experiment_requires_job_id(self):
        gateway = RestGateway("http://researchhub.test")
        with self.assertRaisesRegex(ValueError, "job_id"):
            gateway.call("archive_experiment", {
                "run_id": "run-a", "source": "/local/results", "outputs": ["weights.pt"],
            })

    def test_direct_archive_experiment_rejects_running_job(self):
        job = self.gateway.call("submit_experiment", {
            "name": "running-archive", "command": ["python", "run.py"],
            "working_directory": "/tmp", "outputs": ["metrics.json"],
        })
        with self.assertRaisesRegex(ValueError, "successfully completed"):
            self.gateway.call("archive_experiment", {"job_id": job["job_id"]})

    def test_node_management_tools_update_registry_and_live_gateway_config(self):
        added = self.gateway.call("add_cluster_node", {
            "node_id": "node-a", "ssh_host": "lab-a", "audit_paths": ["/srv/data"],
            "environments": {
                "frb-py310-cuda12": ["conda", "run", "-n", "frb-py310-cuda12"],
            },
        })
        self.assertEqual(added["enabled"], True)
        self.assertEqual(added["environments"], ["frb-py310-cuda12"])
        self.assertEqual(self.gateway.call("list_cluster_nodes", {})[0]["node_id"], "node-a")
        removed = self.gateway.call("remove_cluster_node", {"node_id": "node-a"})
        self.assertFalse(removed["enabled"])
        enabled = self.gateway.call("enable_cluster_node", {"node_id": "node-a"})
        self.assertTrue(enabled["enabled"])
        self.assertTrue(self.gateway.config["nodes"]["node-a"].get("enabled", True))

    def test_submit_and_search_tools_use_persistent_queue(self):
        submitted = self.gateway.call("submit_experiment", {
            "name": "mcp-pilot", "command": ["python", "run.py"],
            "working_directory": "/tmp", "resources": {"gpu_count": 1}, "priority": 7,
            "required_environment": "frb-py310-cuda12",
        })
        self.assertEqual(submitted["spec"]["required_environment"], "frb-py310-cuda12")
        found = self.gateway.call("search_experiments", {"query": "pilot"})
        self.assertEqual(found[0]["job_id"], submitted["job_id"])
        self.assertEqual(found[0]["state"], "queued")

    def test_experiment_search_filters_metadata_without_refreshing_workers(self):
        job = self.gateway.call("submit_experiment", {
            "name": "frb-search-baseline", "command": ["python", "run.py"],
            "working_directory": "/tmp", "project": "frb",
            "dataset_version": "fast-v3", "git_revision": "d" * 40, "seed": 23,
        })
        with patch("multiserver.mcp_server.refresh_job", side_effect=AssertionError("search must use persisted state")):
            found = self.gateway.call("search_experiments", {
                "query": "baseline", "project_id": "frb", "state": "queued",
                "dataset_version": "fast-v3", "git_revision": "d" * 40, "seed": 23,
            })
        self.assertEqual([item["job_id"] for item in found], [job["job_id"]])

    def test_parameter_sweep_tool_persists_each_combination(self):
        result = self.gateway.call("submit_parameter_sweep", {
            "name": "mcp-sweep", "command": ["python", "run.py", "${seed}"],
            "working_directory": "/tmp", "parameters": {"seed": [1, 2]},
        })
        self.assertEqual(result["job_count"], 2)
        self.assertEqual(len({job["spec"]["sweep_id"] for job in result["jobs"]}), 1)

    def test_cleanup_preview_writes_plan_without_deleting_files(self):
        result = self.gateway.call("preview_cleanup", {})
        self.assertEqual(result["candidates"], [])
        self.assertEqual(result["status"], "preview")

    def test_mcp_initialize_and_tools_list(self):
        init = dispatch_message({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}, self.gateway, [False])
        self.assertEqual(init["result"]["serverInfo"]["name"], "multiserver")
        listing = dispatch_message({"jsonrpc":"2.0","id":2,"method":"tools/list"}, self.gateway, [True])
        self.assertIn("tools", listing["result"])


if __name__ == "__main__":
    unittest.main()
