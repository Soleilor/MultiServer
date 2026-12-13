import json
from contextlib import redirect_stdout
from io import StringIO
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from multiserver.jobs import JobQueue
from multiserver.cli import active_nodes, cluster_status, main, scheduler_loop
from multiserver.node_registry import NodeRegistry


class NodeRegistryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.config_path = root / "cluster.json"
        self.database = root / "jobs.sqlite3"
        self.config_path.write_text(json.dumps({
            "nodes": {"node-a": {"ssh_host": "lab-a", "audit_paths": ["/srv/a"]}},
            "task_database": str(self.database), "other_setting": "preserved",
        }))
        self.registry = NodeRegistry(self.config_path, self.database)
        self.queue = JobQueue(self.database)

    def tearDown(self):
        self.temp.cleanup()

    def test_add_disable_enable_preserves_settings_and_tombstone(self):
        self.registry.add("node-b", {
            "ssh_host": "lab-b", "audit_paths": ["/srv/b"], "usage_paths": [],
        })
        self.assertEqual(self.registry.disable("node-b"), {"node_id": "node-b", "enabled": False})
        self.assertEqual(self.registry.list()[1]["enabled"], False)
        self.registry.enable("node-b")
        config = json.loads(self.config_path.read_text())
        self.assertEqual(config["other_setting"], "preserved")
        self.assertEqual(config["nodes"]["node-b"]["ssh_host"], "lab-b")
        self.assertTrue(config["nodes"]["node-b"].get("enabled", True))
        self.assertNotIn("enabled", config["nodes"]["node-b"])

    def test_duplicate_node_requires_explicit_reactivation(self):
        with self.assertRaisesRegex(ValueError, "already exists"):
            self.registry.add("node-a", {"ssh_host": "other-host", "audit_paths": ["/srv/new"]})
        self.assertEqual(json.loads(self.config_path.read_text())["nodes"]["node-a"]["ssh_host"], "lab-a")

    def test_invalid_and_secret_settings_are_rejected_without_write(self):
        original = self.config_path.read_text()
        with self.assertRaises(ValueError):
            self.registry.add("bad id", {"ssh_host": "lab", "audit_paths": ["/srv"]})
        with self.assertRaises(ValueError):
            self.registry.add("node-b", {
                "ssh_host": "lab-b", "audit_paths": ["/srv"], "password": "secret",
            })
        with self.assertRaises(ValueError):
            self.registry.add("node-b", {"ssh_host": "lab-b", "audit_paths": ["relative"]})
        with self.assertRaises(ValueError):
            self.registry.add("node-b", {
                "ssh_host": "lab-b", "audit_paths": ["/srv"], "worker_state_dir": "~/.state",
            })
        self.assertEqual(self.config_path.read_text(), original)

    def test_disable_rejects_queued_job_and_keeps_node_enabled(self):
        job = self.queue.submit({"name": "waiting", "command": ["true"]})
        with sqlite3.connect(self.database) as connection:
            connection.execute(
                "UPDATE jobs SET assigned_node='node-a' WHERE job_id=?", (job["job_id"],)
            )
        with self.assertRaisesRegex(ValueError, "queued or running jobs"):
            self.registry.disable("node-a")
        self.assertTrue(json.loads(self.config_path.read_text())["nodes"]["node-a"].get("enabled", True))

    def test_disabled_nodes_are_excluded_from_live_cluster_operations(self):
        config = {"nodes": {
            "node-a": {"ssh_host": "lab-a", "audit_paths": ["/srv/a"]},
            "node-b": {"ssh_host": "lab-b", "audit_paths": ["/srv/b"], "enabled": False},
        }}
        self.assertEqual(list(active_nodes(config)), ["node-a"])
        from unittest.mock import patch
        with patch("multiserver.cli.call_endpoint", return_value={"hostname": "lab-a"}) as endpoint:
            status = cluster_status(config)
        self.assertEqual(set(status), {"node-a"})
        self.assertEqual(endpoint.call_count, 1)

    def test_scheduler_logs_node_registry_changes(self):
        self.config_path.write_text(json.dumps({
            "nodes": {"node-c": {"ssh_host": "lab-c", "audit_paths": ["/srv/c"]}},
        }))
        calls = []

        class StopScheduler(BaseException):
            pass

        def run_once(config, queue, password=None):
            calls.append(tuple(config["nodes"]))
            if len(calls) == 1:
                self.config_path.write_text(json.dumps({
                    "nodes": {"node-d": {"ssh_host": "lab-d", "audit_paths": ["/srv/d"]}},
                }))
                return {"status": "no_feasible_job"}
            raise StopScheduler()

        output = StringIO()
        with patch("multiserver.cli.run_next_job", side_effect=run_once), redirect_stdout(output):
            with self.assertRaises(StopScheduler):
                scheduler_loop({}, self.database, interval=1, config_path=self.config_path)
        self.assertEqual(calls, [("node-c",), ("node-d",)])
        events = [json.loads(line)["event"] for line in output.getvalue().splitlines()]
        self.assertEqual(events, ["node_registry_loaded", "node_registry_reloaded"])

    def test_scheduler_reloads_node_config_before_scheduling(self):
        self.config_path.write_text(json.dumps({
            "nodes": {"node-c": {"ssh_host": "lab-c", "audit_paths": ["/srv/c"]}},
        }))
        seen = {}
        from unittest.mock import patch
        def run_once(config, queue, password=None):
            seen.update(config)
            return {"status": "no_feasible_job"}
        with patch("multiserver.cli.run_next_job", side_effect=run_once), redirect_stdout(StringIO()):
            scheduler_loop({}, self.database, stop_when_idle=True, config_path=self.config_path)
        self.assertEqual(set(seen["nodes"]), {"node-c"})

    def test_cli_add_list_remove_and_enable(self):
        output = StringIO()
        with patch("sys.argv", [
            "multiserver", "--config", str(self.config_path), "cluster", "add", "node-b",
            "--ssh-host", "lab-b", "--audit-path", "/srv/b",
        ]), redirect_stdout(output):
            self.assertEqual(main(), 0)
        self.assertEqual(json.loads(output.getvalue())[0]["node_id"], "node-a")
        output = StringIO()
        with patch("sys.argv", ["multiserver", "--config", str(self.config_path), "cluster", "remove", "node-b"]), redirect_stdout(output):
            self.assertEqual(main(), 0)
        self.assertFalse(json.loads(self.config_path.read_text())["nodes"]["node-b"].get("enabled", True))
        output = StringIO()
        with patch("sys.argv", ["multiserver", "--config", str(self.config_path), "cluster", "enable", "node-b"]), redirect_stdout(output):
            self.assertEqual(main(), 0)
        self.assertTrue(json.loads(self.config_path.read_text())["nodes"]["node-b"].get("enabled", True))

    def test_unknown_node_cannot_be_enabled_or_disabled(self):
        with self.assertRaisesRegex(ValueError, "Unknown node"):
            self.registry.disable("missing")
        with self.assertRaisesRegex(ValueError, "Unknown node"):
            self.registry.enable("missing")


if __name__ == "__main__":
    unittest.main()
