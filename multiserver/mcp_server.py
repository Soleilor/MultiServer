"""Minimal MCP stdio server exposing MultiServer cluster, job and asset tools."""

import json
import os
from pathlib import Path
import sys

from .assets import AssetRegistry
from .cli import cluster_status, publish, refresh_job, run_next_job
from .jobs import JobQueue
from .experiments import compare_experiments
from .lifecycle import CleanupManager
from .projects import list_projects
from .sweeps import expand_parameter_sweep
from .node_registry import NodeRegistry


TOOLS = [
    {"name":"get_cluster_status","description":"Read live CPU, memory, GPU, disk and process status for registered nodes.","inputSchema":{"type":"object","properties":{},"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"list_cluster_nodes","description":"List enabled and disabled cluster nodes without credentials.","inputSchema":{"type":"object","properties":{},"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"add_cluster_node","description":"Register a new worker node using its SSH alias and absolute managed paths.","inputSchema":{"type":"object","properties":{"node_id":{"type":"string"},"ssh_host":{"type":"string"},"audit_paths":{"type":"array","items":{"type":"string"},"minItems":1},"usage_paths":{"type":"array","items":{"type":"string"}},"worker_state_dir":{"type":"string"},"worker_asset_cache":{"type":"string"},"worker_fetch_launcher":{"type":"string"},"weft_host":{"type":"string"}},"required":["node_id","ssh_host","audit_paths"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False}},
    {"name":"remove_cluster_node","description":"Deactivate a node after its queued and running tasks finish. Historical node details remain available.","inputSchema":{"type":"object","properties":{"node_id":{"type":"string"}},"required":["node_id"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False}},
    {"name":"enable_cluster_node","description":"Reactivate a previously configured cluster node.","inputSchema":{"type":"object","properties":{"node_id":{"type":"string"}},"required":["node_id"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False}},
    {"name":"search_assets","description":"Search registered datasets, checkpoints and experiment artifacts.","inputSchema":{"type":"object","properties":{"query":{"type":"string"},"asset_type":{"type":"string"},"project_id":{"type":"string"},"pinned":{"type":"boolean"},"limit":{"type":"integer","minimum":1,"maximum":1000}},"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"list_projects","description":"List project IDs represented in experiment and asset records.","inputSchema":{"type":"object","properties":{},"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"search_experiments","description":"Search persisted experiments by name, project or status.","inputSchema":{"type":"object","properties":{"query":{"type":"string"},"project_id":{"type":"string"},"state":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":1000}},"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"submit_experiment","description":"Submit an experiment specification to the persistent queue.","inputSchema":{"type":"object","properties":{"name":{"type":"string"},"command":{"type":"array","items":{"type":"string"}},"working_directory":{"type":"string"},"env":{"type":"object","additionalProperties":{"type":"string"}},"resources":{"type":"object"},"project":{"type":"string"},"git_revision":{"type":"string"},"seed":{"type":"integer"},"inputs":{"type":"array","items":{"type":"string"}},"outputs":{"type":"array","items":{"type":"string"}},"depends_on":{"type":"array","items":{"type":"string"}}},"required":["name","command","working_directory"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False,"idempotentHint":False}},
    {"name":"submit_parameter_sweep","description":"Expand a bounded Cartesian parameter grid and atomically submit every experiment job.","inputSchema":{"type":"object","properties":{"name":{"type":"string"},"command":{"type":"array","items":{"type":"string"}},"working_directory":{"type":"string"},"env":{"type":"object","additionalProperties":{"type":"string"}},"resources":{"type":"object"},"project":{"type":"string"},"git_revision":{"type":"string"},"seed":{"type":"integer"},"inputs":{"type":"array","items":{"type":"string"}},"outputs":{"type":"array","items":{"type":"string"}},"depends_on":{"type":"array","items":{"type":"string"}},"parameters":{"type":"object","additionalProperties":{"type":"array"}}},"required":["name","command","working_directory","parameters"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False,"idempotentHint":False}},
    {"name":"get_experiment_status","description":"Read one experiment status and reconcile it with the worker process.","inputSchema":{"type":"object","properties":{"job_id":{"type":"string"}},"required":["job_id"],"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"get_experiment_logs","description":"Read the most recent output from a remote experiment log.","inputSchema":{"type":"object","properties":{"job_id":{"type":"string"}},"required":["job_id"],"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"compare_experiments","description":"Compare recorded configurations and registered outputs for experiment IDs.","inputSchema":{"type":"object","properties":{"experiment_ids":{"type":"array","items":{"type":"string"},"minItems":2}},"required":["experiment_ids"],"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"archive_experiment","description":"Publish an explicit output allowlist and register verified artifacts.","inputSchema":{"type":"object","properties":{"run_id":{"type":"string"},"source":{"type":"string"},"outputs":{"type":"array","items":{"type":"string"},"minItems":1},"metadata":{"type":"object"}},"required":["run_id","source","outputs"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False}},
    {"name":"preview_cleanup","description":"Build and persist an exact cleanup manifest for configured cache roots and eligible expired failed-job source snapshots. This tool does not delete files.","inputSchema":{"type":"object","properties":{},"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False}},
    {"name":"apply_cleanup","description":"Apply a previously previewed exact cleanup manifest after exact plan-ID confirmation.","inputSchema":{"type":"object","properties":{"plan_id":{"type":"string"},"confirmation":{"type":"string"}},"required":["plan_id","confirmation"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":True}},
    {"name":"run_next_experiment","description":"Schedule and start one feasible queued experiment on a registered worker.","inputSchema":{"type":"object","properties":{},"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False}},
    {"name":"cancel_experiment","description":"Explicitly cancel a queued or running experiment.","inputSchema":{"type":"object","properties":{"job_id":{"type":"string"}},"required":["job_id"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":True}},
]


class Gateway:
    def __init__(self, config_path=None):
        config_path = config_path or os.environ.get("MULTISERVER_CONFIG")
        if not config_path:
            raise ValueError("Set MULTISERVER_CONFIG to a private cluster configuration")
        self.config_path = Path(config_path).expanduser().resolve(strict=True)
        self.config = json.loads(self.config_path.read_text())
        self.password = os.environ.get("MULTISERVER_SSH_PASSWORD")
        database = self.config.get("task_database", str(Path.home() / ".local/share/multiserver/jobs.sqlite3"))
        self.jobs = JobQueue(database)
        self.assets = AssetRegistry(database)
        self.node_registry = NodeRegistry(self.config_path, database)
        roots = self.config.get("managed_cache_roots", [])
        self.cleanup = CleanupManager(
            database, roots, self.config.get("cleanup_retention_days", 30),
            self.config.get("cleanup_plan_dir"), snapshot_config=self.config,
            password=self.password,
        ) if roots or self.config.get("nodes") else None

    def call(self, name, arguments):
        if name == "get_cluster_status":
            return cluster_status(self.config, password=self.password)
        if name == "list_cluster_nodes":
            return self.node_registry.list()
        if name == "add_cluster_node":
            node_id = arguments["node_id"]
            values = {key: value for key, value in arguments.items() if key != "node_id"}
            result = self.node_registry.add(node_id, values)
            self.config.clear()
            self.config.update(json.loads(self.config_path.read_text()))
            return result
        if name == "remove_cluster_node":
            result = self.node_registry.disable(arguments["node_id"])
            self.config.clear()
            self.config.update(json.loads(self.config_path.read_text()))
            return result
        if name == "enable_cluster_node":
            result = self.node_registry.enable(arguments["node_id"])
            self.config.clear()
            self.config.update(json.loads(self.config_path.read_text()))
            return result
        if name == "search_assets":
            return self.assets.search(
                query=arguments.get("query"), asset_type=arguments.get("asset_type"),
                project_id=arguments.get("project_id"), pinned=arguments.get("pinned"),
                limit=arguments.get("limit", 100),
            )
        if name == "list_projects":
            return list_projects(self.jobs, self.assets)
        if name == "search_experiments":
            query = arguments.get("query", "").lower()
            project = arguments.get("project_id")
            state = arguments.get("state")
            jobs = [
                refresh_job(self.config, self.jobs, job, password=self.password)
                for job in self.jobs.list(state=state, limit=arguments.get("limit", 100))
            ]
            return [job for job in jobs if (not query or query in job["name"].lower())
                    and (not project or job["spec"].get("project") == project)]
        if name == "submit_experiment":
            return self.jobs.submit(arguments)
        if name == "submit_parameter_sweep":
            sweep_id, specifications = expand_parameter_sweep(arguments)
            jobs = self.jobs.submit_many(specifications)
            return {"sweep_id": sweep_id, "job_count": len(jobs), "jobs": jobs}
        if name == "get_experiment_status":
            return refresh_job(self.config, self.jobs, self.jobs.get(arguments["job_id"]))
        if name == "get_experiment_logs":
            job = self.jobs.get(arguments["job_id"])
            if not job.get("assigned_node") or not job.get("log_path"):
                raise ValueError("Experiment has no remote log yet")
            node = self.config["nodes"][job["assigned_node"]]
            from .cli import call_endpoint
            return call_endpoint(
                node["ssh_host"], "job_logs", password=self.password,
                log_path=job["log_path"],
            )
        if name == "compare_experiments":
            return compare_experiments(
                arguments["experiment_ids"], self.config, self.jobs, self.assets,
                password=self.password,
            )
        if name == "archive_experiment":
            return publish(
                self.config, arguments["run_id"], Path(arguments["source"]),
                {"metadata": arguments.get("metadata", {}), "outputs": arguments["outputs"]},
                Path.home() / ".cache/multiserver/locks",
            )
        if name == "preview_cleanup":
            if self.cleanup is None:
                raise ValueError("Configure managed_cache_roots before previewing cache cleanup")
            return self.cleanup.preview()
        if name == "apply_cleanup":
            if self.cleanup is None:
                raise ValueError("Configure managed_cache_roots before applying cache cleanup")
            return self.cleanup.apply(arguments["plan_id"], arguments["confirmation"])
        if name == "run_next_experiment":
            return run_next_job(self.config, self.jobs, password=self.password)
        if name == "cancel_experiment":
            job = self.jobs.get(arguments["job_id"])
            if job["state"] == "running":
                node = self.config["nodes"][job["assigned_node"]]
                from .cli import call_endpoint
                return call_endpoint(
                    node["ssh_host"], "cancel_job", password=self.password,
                    state_path=job["remote_state_path"],
                )
            return self.jobs.cancel(arguments["job_id"])
        raise ValueError("Unknown MCP tool: " + name)


def response(request_id, result=None, error=None):
    message = {"jsonrpc": "2.0", "id": request_id}
    message["error" if error else "result"] = error if error else result
    return message


def dispatch_message(message, gateway, initialized):
    method = message.get("method")
    request_id = message.get("id")
    params = message.get("params") or {}
    if method == "notifications/initialized":
        initialized[0] = True
        return None
    if method == "initialize":
        return response(request_id, {
            "protocolVersion": params.get("protocolVersion", "2024-11-05"),
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "multiserver", "version": "0.1.0"},
        })
    if method == "ping":
        return response(request_id, {})
    if method == "tools/list":
        return response(request_id, {"tools": TOOLS})
    if method == "tools/call":
        try:
            result = gateway.call(params["name"], params.get("arguments") or {})
            return response(request_id, {"content": [{"type":"text","text":json.dumps(result,ensure_ascii=False,indent=2)}],"isError":False})
        except Exception as exc:
            return response(request_id, {"content": [{"type":"text","text":str(exc)}],"isError":True})
    if request_id is None:
        return None
    return response(request_id, error={"code": -32601, "message": "Method not found"})


def main():
    gateway = Gateway()
    initialized = [False]
    for line in sys.stdin:
        try:
            message = json.loads(line)
            result = dispatch_message(message, gateway, initialized)
            if result is not None:
                sys.stdout.write(json.dumps(result, ensure_ascii=False) + "\n")
                sys.stdout.flush()
        except Exception as exc:
            sys.stderr.write("MCP request error: {}\n".format(exc))
            sys.stderr.flush()


if __name__ == "__main__":
    main()
