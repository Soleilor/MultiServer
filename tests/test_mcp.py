import json
import tempfile
import unittest
from pathlib import Path

from multiserver.mcp_server import Gateway, TOOLS, dispatch_message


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
            "get_cluster_status", "search_assets", "list_projects", "search_experiments",
            "submit_experiment", "submit_parameter_sweep", "get_experiment_status", "get_experiment_logs",
            "compare_experiments", "archive_experiment", "preview_cleanup",
            "list_cluster_nodes", "add_cluster_node", "remove_cluster_node", "enable_cluster_node",
        }
        self.assertTrue(required.issubset(by_name))
        self.assertTrue(by_name["search_assets"]["annotations"]["readOnlyHint"])
        self.assertFalse(by_name["submit_experiment"]["annotations"]["readOnlyHint"])

    def test_node_management_tools_update_registry_and_live_gateway_config(self):
        added = self.gateway.call("add_cluster_node", {
            "node_id": "node-a", "ssh_host": "lab-a", "audit_paths": ["/srv/data"],
        })
        self.assertEqual(added["enabled"], True)
        self.assertEqual(self.gateway.call("list_cluster_nodes", {})[0]["node_id"], "node-a")
        removed = self.gateway.call("remove_cluster_node", {"node_id": "node-a"})
        self.assertFalse(removed["enabled"])
        enabled = self.gateway.call("enable_cluster_node", {"node_id": "node-a"})
        self.assertTrue(enabled["enabled"])
        self.assertTrue(self.gateway.config["nodes"]["node-a"].get("enabled", True))

    def test_submit_and_search_tools_use_persistent_queue(self):
        submitted = self.gateway.call("submit_experiment", {
            "name": "mcp-pilot", "command": ["python", "run.py"],
            "working_directory": "/tmp", "resources": {"gpu_count": 1},
        })
        found = self.gateway.call("search_experiments", {"query": "pilot"})
        self.assertEqual(found[0]["job_id"], submitted["job_id"])
        self.assertEqual(found[0]["state"], "queued")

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
