"""Minimal MCP stdio server exposing MultiServer cluster, job and asset tools."""

import json
import os
from pathlib import Path
import sys
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from .assets import AssetRegistry
from .cli import cluster_status, diagnose_gpu_oom, publish, refresh_job, run_next_job
from .jobs import JobQueue
from .experiments import compare_experiments
from .input_requirements import InputResolutionError, resolve_job_inputs
from .lifecycle import CleanupManager
from .projects import ProjectRegistry, list_projects
from .sweeps import expand_parameter_sweep, sweep_status
from .node_registry import NodeRegistry
from .source_inputs import resolve_source_inputs
from .placement import live_placement_report
from .source_workspace import resolve_source_workspace
from .file_index import FileIndex, configured_index_roots, scan_configured_roots
from .file_requirements import resolve_file_requirements
import threading


TOOLS = [
    {"name":"get_cluster_status","description":"Read live CPU, memory, GPU, disk and process status for registered nodes.","inputSchema":{"type":"object","properties":{},"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"list_cluster_nodes","description":"List enabled and disabled cluster nodes without credentials.","inputSchema":{"type":"object","properties":{},"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"add_cluster_node","description":"Register a new worker node using its SSH alias, absolute managed paths and optional environment command prefixes.","inputSchema":{"type":"object","properties":{"node_id":{"type":"string"},"ssh_host":{"type":"string"},"audit_paths":{"type":"array","items":{"type":"string"},"minItems":1},"usage_paths":{"type":"array","items":{"type":"string"}},"worker_state_dir":{"type":"string"},"worker_asset_cache":{"type":"string"},"worker_fetch_launcher":{"type":"string"},"weft_host":{"type":"string"},"managed_temporary_roots":{"type":"array","items":{"type":"string"}},"asset_source_roots":{"type":"array","items":{"type":"string"}},"file_index_roots":{"type":"array","items":{"type":"string"}},"environments":{"type":"object","additionalProperties":{"type":"array","minItems":1,"items":{"type":"string"}}}},"required":["node_id","ssh_host","audit_paths"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False}},
    {"name":"remove_cluster_node","description":"Deactivate a node after its queued and running tasks finish. Historical node details remain available.","inputSchema":{"type":"object","properties":{"node_id":{"type":"string"}},"required":["node_id"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False}},
    {"name":"enable_cluster_node","description":"Reactivate a previously configured cluster node.","inputSchema":{"type":"object","properties":{"node_id":{"type":"string"}},"required":["node_id"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False}},
    {"name":"search_assets","description":"Search registered datasets, checkpoints and experiment artifacts.","inputSchema":{"type":"object","properties":{"query":{"type":"string"},"asset_type":{"type":"string"},"project_id":{"type":"string"},"pinned":{"type":"boolean"},"limit":{"type":"integer","minimum":1,"maximum":1000}},"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"search_files","description":"Search the metadata-only index of configured server and archive roots. Results show each indexed location and the freshness of its root scan.","inputSchema":{"type":"object","properties":{"query":{"type":"string"},"filename":{"type":"string"},"path":{"type":"string"},"node_id":{"type":"string"},"kind":{"type":"string","enum":["file","directory","symlink","other"]},"min_size":{"type":"integer","minimum":0},"max_size":{"type":"integer","minimum":0},"limit":{"type":"integer","minimum":1,"maximum":1000},"offset":{"type":"integer","minimum":0}},"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"list_file_index_roots","description":"Show configured roots and their file-index scan status.","inputSchema":{"type":"object","properties":{"node_id":{"type":"string"}},"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"refresh_file_index","description":"Start a metadata-only refresh for configured roots. This updates the central index without reading file contents or computing hashes.","inputSchema":{"type":"object","properties":{"node_id":{"type":"string"},"root_path":{"type":"string"}},"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False}},
    {"name":"get_asset_dependency_graph","description":"Read the dependency lineage of a registered asset, including unresolved dependency IDs.","inputSchema":{"type":"object","properties":{"asset_id":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":5000}},"required":["asset_id"],"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"list_projects","description":"List project IDs represented in experiment and asset records.","inputSchema":{"type":"object","properties":{},"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"search_experiments","description":"Search persisted experiment records by name or ID, project, state, dataset version, Git revision, seed or assigned node. This reads the queue without polling Workers.","inputSchema":{"type":"object","properties":{"query":{"type":"string","maxLength":256},"project_id":{"type":"string"},"state":{"type":"string","enum":["queued","running","succeeded","failed","cancelled"]},"dataset_version":{"type":"string"},"git_revision":{"type":"string"},"seed":{"type":"integer"},"node_id":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":1000}},"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"get_sweep_status","description":"Read a parameter sweep group, count member states and compare archived metrics for successful members.","inputSchema":{"type":"object","properties":{"sweep_id":{"type":"string"}},"required":["sweep_id"],"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"submit_experiment","description":"Submit an experiment specification to the persistent queue. Set required_environment to use the matching registered command prefix. Declare extra disposable relative paths in cleanup_paths. List important result files in outputs. After a successful task, MultiServer archives and registers declared outputs, then removes their Worker copies from that task's working directory after checking the archived hash, file identity, ownership, links, open handles and active source_inputs. Files not declared in outputs or cleanup_paths, and outputs from failed or cancelled tasks, are retained.","inputSchema":{"type":"object","properties":{"name":{"type":"string"},"command":{"type":"array","items":{"type":"string"}},"working_directory":{"type":"string"},"source_workspace":{"oneOf":[{"type":"string","description":"Absolute Git workspace path. MultiServer locates and stages its pinned commit."},{"type":"object","properties":{"path":{"type":"string"},"node_id":{"type":"string"}},"required":["path"],"additionalProperties":False}]},"priority":{"type":"integer","minimum":-1000,"maximum":1000},"env":{"type":"object","additionalProperties":{"type":"string"}},"resources":{"type":"object"},"project":{"type":"string"},"git_revision":{"type":"string"},"required_environment":{"type":"string"},"seed":{"type":"integer"},"inputs":{"type":"array","items":{"type":"string"}},"source_inputs":{"type":"array","items":{"oneOf":[{"type":"string","description":"Absolute server path. MultiServer finds the configured node that contains it."},{"type":"object","properties":{"name":{"type":"string"},"node_id":{"type":"string","description":"Optional when the path resolves to exactly one node."},"path":{"type":"string"}},"required":["path"],"additionalProperties":False}]}},"outputs":{"type":"array","items":{"type":"string"}},"cleanup_paths":{"type":"array","items":{"type":"string"}},"depends_on":{"type":"array","items":{"type":"string"}}},"required":["name","command"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False,"idempotentHint":False}},
    {"name":"submit_parameter_sweep","description":"Expand a bounded Cartesian parameter grid and atomically submit every experiment job. Set required_environment to use the matching registered command prefix. Declare extra disposable relative paths in cleanup_paths. List important result files in outputs. After a successful task, MultiServer archives and registers declared outputs, then removes their Worker copies from that task's working directory after checking the archived hash, file identity, ownership, links, open handles and active source_inputs. Files not declared in outputs or cleanup_paths, and outputs from failed or cancelled tasks, are retained.","inputSchema":{"type":"object","properties":{"name":{"type":"string"},"command":{"type":"array","items":{"type":"string"}},"working_directory":{"type":"string"},"source_workspace":{"oneOf":[{"type":"string","description":"Absolute Git workspace path. MultiServer locates and stages its pinned commit."},{"type":"object","properties":{"path":{"type":"string"},"node_id":{"type":"string"}},"required":["path"],"additionalProperties":False}]},"priority":{"type":"integer","minimum":-1000,"maximum":1000},"env":{"type":"object","additionalProperties":{"type":"string"}},"resources":{"type":"object"},"project":{"type":"string"},"git_revision":{"type":"string"},"required_environment":{"type":"string"},"seed":{"type":"integer"},"inputs":{"type":"array","items":{"type":"string"}},"source_inputs":{"type":"array","items":{"oneOf":[{"type":"string","description":"Absolute server path. MultiServer finds the configured node that contains it."},{"type":"object","properties":{"name":{"type":"string"},"node_id":{"type":"string","description":"Optional when the path resolves to exactly one node."},"path":{"type":"string"}},"required":["path"],"additionalProperties":False}]}},"outputs":{"type":"array","items":{"type":"string"}},"cleanup_paths":{"type":"array","items":{"type":"string"}},"depends_on":{"type":"array","items":{"type":"string"}},"parameters":{"type":"object","additionalProperties":{"type":"array"}}},"required":["name","command","parameters"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False,"idempotentHint":False}},
    {"name":"get_experiment_status","description":"Read one experiment status and reconcile it with the worker process.","inputSchema":{"type":"object","properties":{"job_id":{"type":"string"}},"required":["job_id"],"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"get_experiment_logs","description":"Read the most recent output from a remote experiment log.","inputSchema":{"type":"object","properties":{"job_id":{"type":"string"}},"required":["job_id"],"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"diagnose_gpu_oom","description":"Analyze a failed GPU job log and list larger-VRAM node candidates. This does not retry or change the job.","inputSchema":{"type":"object","properties":{"job_id":{"type":"string"}},"required":["job_id"],"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"compare_experiments","description":"Compare recorded configurations and registered outputs for experiment IDs.","inputSchema":{"type":"object","properties":{"experiment_ids":{"type":"array","items":{"type":"string"},"minItems":2}},"required":["experiment_ids"],"additionalProperties":False},"annotations":{"readOnlyHint":True}},
    {"name":"archive_experiment","description":"Retry archival of a successfully completed queued experiment using only its declared output allowlist, or publish an explicit local output manifest in direct gateway mode.","inputSchema":{"type":"object","properties":{"job_id":{"type":"string"},"run_id":{"type":"string"},"source":{"type":"string"},"outputs":{"type":"array","items":{"type":"string"},"minItems":1},"metadata":{"type":"object"}},"oneOf":[{"required":["job_id"]},{"required":["run_id","source","outputs"]}],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False,"idempotentHint":True}},
    {"name":"preview_cleanup","description":"Build and persist an exact cleanup manifest for control-node caches, eligible worker caches and expired failed-job source snapshots. This tool does not delete files.","inputSchema":{"type":"object","properties":{},"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False}},
    {"name":"apply_cleanup","description":"Apply a previously previewed exact cleanup manifest after exact plan-ID confirmation.","inputSchema":{"type":"object","properties":{"plan_id":{"type":"string"},"confirmation":{"type":"string"}},"required":["plan_id","confirmation"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":True}},
    {"name":"run_next_experiment","description":"Schedule and start one feasible queued experiment on a registered worker.","inputSchema":{"type":"object","properties":{},"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False}},
    {"name":"retry_experiment","description":"Create a linked retry attempt for a failed or cancelled job, optionally overriding GPU type, count or node restrictions after an OOM diagnosis.","inputSchema":{"type":"object","properties":{"job_id":{"type":"string"},"resources":{"type":"object"}},"required":["job_id"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":False,"idempotentHint":False}},
    {"name":"cancel_experiment","description":"Explicitly cancel a queued or running experiment.","inputSchema":{"type":"object","properties":{"job_id":{"type":"string"}},"required":["job_id"],"additionalProperties":False},"annotations":{"readOnlyHint":False,"destructiveHint":True}},
]

_FILE_REQUIREMENT_SCHEMA = {
    "type": "array",
    "description": "Find an input in the configured per-server file index by exact filename or absolute path, optionally constrained by node, size and modification time.",
    "items": {
        "type": "object",
        "properties": {
            "name": {"type": "string"},
            "filename": {"type": "string"},
            "path": {"type": "string"},
            "node_id": {"type": "string"},
            "kind": {"type": "string", "enum": ["file", "directory"]},
            "size_bytes": {"type": "integer", "minimum": 0},
            "mtime_ns": {"type": "integer", "minimum": 0},
        },
        "anyOf": [{"required": ["filename"]}, {"required": ["path"]}],
        "additionalProperties": False,
    },
}

_INPUT_REQUIREMENT_SCHEMA = {
    "type": "array",
    "description": "Exact selectors resolved from the registered asset catalog before queue insertion. Every selector must uniquely identify one verified asset.",
    "items": {
        "type": "object",
        "properties": {
            "filename": {"type": "string"},
            "sha256": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
            "asset_type": {"type": "string"},
            "project_id": {"type": "string"},
            "experiment_id": {"type": "string"},
            "dataset_version": {"type": "string"},
            "git_revision": {"type": "string"},
        },
        "anyOf": [{"required": ["filename"]}, {"required": ["sha256"]}],
        "additionalProperties": False,
    },
}

for _tool in TOOLS:
    if _tool["name"] in {"submit_experiment", "submit_parameter_sweep"}:
        _tool["inputSchema"]["properties"]["input_requirements"] = _INPUT_REQUIREMENT_SCHEMA
        _tool["inputSchema"]["properties"]["file_requirements"] = _FILE_REQUIREMENT_SCHEMA
        _tool["description"] += " Use file_requirements to locate an input by name or path from the central per-server file index. Provide source_workspace as an absolute Git repository path and git_revision to let MultiServer verify the clean commit, create a tracked-file snapshot, and stage it to the selected Worker. The source workspace itself must be under a configured asset_source_roots path. Existing worker-local working_directory jobs remain supported. Declare registered inputs with input_requirements or give source_inputs an absolute server path. MultiServer probes that exact path under configured asset_source_roots, identifies its source node, stages a job-specific copy on the selected worker, exposes the name-to-path map in MULTISERVER_INPUTS_JSON, preserves the original and removes the staged copy after a terminal state. Add node_id only when the same path exists on multiple nodes."


class RestGateway:
    """Forward MCP operations to the central ResearchHub REST API."""

    def __init__(self, base_url):
        self.base_url = base_url.rstrip("/")

    def request(self, method, path, query=None, payload=None):
        url = self.base_url + path
        if query:
            url += "?" + urlencode(query, doseq=True)
        body = None if payload is None else json.dumps(payload).encode("utf-8")
        request = Request(
            url, data=body, method=method,
            headers={"Content-Type": "application/json"},
        )
        try:
            with urlopen(request, timeout=60) as response:
                content = response.read()
        except HTTPError as exc:
            content = exc.read()
            detail = content.decode("utf-8", errors="replace")
            if exc.code == 422:
                try:
                    payload = json.loads(detail).get("detail", {})
                except (AttributeError, json.JSONDecodeError):
                    payload = {}
                if payload.get("code") == "input_resolution_failed":
                    raise InputResolutionError(payload.get("issues", [])) from exc
            raise RuntimeError(f"ResearchHub API returned HTTP {exc.code}: {detail}") from exc
        except (URLError, TimeoutError) as exc:
            raise RuntimeError(f"Could not reach ResearchHub API at {self.base_url}: {exc}") from exc
        if not content:
            return None
        return json.loads(content)

    def call(self, name, arguments):
        if name == "get_cluster_status":
            return self.request("GET", "/api/cluster")
        if name == "list_cluster_nodes":
            return self.request("GET", "/api/cluster/nodes")
        if name == "add_cluster_node":
            return self.request("POST", "/api/cluster/nodes", payload=arguments)
        if name == "remove_cluster_node":
            return self.request("DELETE", "/api/cluster/nodes/" + arguments["node_id"])
        if name == "enable_cluster_node":
            return self.request("POST", "/api/cluster/nodes/" + arguments["node_id"] + "/enable")
        if name == "search_files":
            query = {key: value for key, value in arguments.items() if value is not None}
            return self.request("GET", "/api/storage/index/search", query=query)
        if name == "list_file_index_roots":
            query = {key: value for key, value in arguments.items() if value is not None}
            return self.request("GET", "/api/storage/index/roots", query=query)
        if name == "refresh_file_index":
            query = {key: value for key, value in arguments.items() if value is not None}
            return self.request("POST", "/api/storage/index/scan", query=query)
        if name == "search_assets":
            query = {key: value for key, value in arguments.items() if value is not None}
            return self.request("GET", "/api/assets", query=query)
        if name == "get_asset_dependency_graph":
            query = {"limit": arguments.get("limit", 500)}
            return self.request(
                "GET", "/api/assets/" + quote(arguments["asset_id"], safe="") + "/dependencies",
                query=query,
            )
        if name == "list_projects":
            return self.request("GET", "/api/projects")
        if name == "search_experiments":
            query = {
                key: value for key, value in arguments.items()
                if value is not None
            }
            return self.request("GET", "/api/experiments", query=query)
        if name == "get_sweep_status":
            return self.request("GET", "/api/sweeps/" + quote(arguments["sweep_id"], safe=""))
        if name == "submit_experiment":
            return self.request("POST", "/api/jobs", payload=arguments)
        if name == "submit_parameter_sweep":
            return self.request("POST", "/api/jobs/sweep", payload=arguments)
        if name == "get_experiment_status":
            return self.request("GET", "/api/jobs/" + quote(arguments["job_id"], safe=""))
        if name == "get_experiment_logs":
            return self.request("GET", "/api/jobs/" + quote(arguments["job_id"], safe="") + "/logs")
        if name == "diagnose_gpu_oom":
            return self.request("GET", "/api/jobs/" + quote(arguments["job_id"], safe="") + "/diagnostics/oom")
        if name == "compare_experiments":
            return self.request(
                "GET", "/api/experiments/compare",
                query={"experiment_ids": arguments["experiment_ids"]},
            )
        if name == "preview_cleanup":
            return self.request("POST", "/api/storage/cleanup/preview")
        if name == "apply_cleanup":
            return self.request("POST", "/api/storage/cleanup/apply", payload=arguments)
        if name == "run_next_experiment":
            return self.request("POST", "/api/jobs/run-next")
        if name == "retry_experiment":
            payload = {"resources": arguments["resources"]} if "resources" in arguments else None
            return self.request(
                "POST", "/api/jobs/" + quote(arguments["job_id"], safe="") + "/retry",
                payload=payload,
            )
        if name == "cancel_experiment":
            return self.request(
                "POST", "/api/jobs/" + quote(arguments["job_id"], safe="") + "/cancel",
            )
        if name == "archive_experiment":
            job_id = arguments.get("job_id")
            if not job_id:
                raise ValueError(
                    "REST mode archives outputs from a completed job. "
                    "Use job_id to retry its declared output archive."
                )
            return self.request(
                "POST", "/api/jobs/" + quote(job_id, safe="") + "/archive",
            )
        raise ValueError("Unknown MCP tool: " + name)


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
        self.file_index = FileIndex(database)
        for root in configured_index_roots(self.config):
            self.file_index.register_root(root["node_id"], root["root_path"])
        self.projects = ProjectRegistry(database)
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
        if name == "search_files":
            return self.file_index.search(
                query=arguments.get("query"), filename=arguments.get("filename"),
                path=arguments.get("path"), node_id=arguments.get("node_id"),
                kind=arguments.get("kind"), min_size=arguments.get("min_size"),
                max_size=arguments.get("max_size"), limit=arguments.get("limit", 100),
                offset=arguments.get("offset", 0),
            )
        if name == "list_file_index_roots":
            configured = configured_index_roots(self.config)
            node_id = arguments.get("node_id")
            if node_id is not None:
                configured = [root for root in configured if root["node_id"] == node_id]
            statuses = {
                (item["node_id"], item["root_path"]): item
                for item in self.file_index.roots(node_id=node_id)
            }
            return [{
                "node_id": root["node_id"], "root_path": root["root_path"],
                "source": root["source"],
                **{
                    key: statuses.get((root["node_id"], root["root_path"]), {}).get(key)
                    for key in (
                        "scan_status", "scan_started_at", "scan_completed_at",
                        "last_updated_at", "indexed_entries", "scan_error",
                    )
                },
            } for root in configured]
        if name == "refresh_file_index":
            node_id = arguments.get("node_id")
            root_path = arguments.get("root_path")
            worker = threading.Thread(
                target=scan_configured_roots,
                args=(self.file_index, self.config, node_id, root_path, self.password),
                daemon=True,
            )
            worker.start()
            return {"status": "started", "node_id": node_id, "root_path": root_path}
        if name == "search_assets":
            return self.assets.search(
                query=arguments.get("query"), asset_type=arguments.get("asset_type"),
                project_id=arguments.get("project_id"), pinned=arguments.get("pinned"),
                limit=arguments.get("limit", 100),
            )
        if name == "get_asset_dependency_graph":
            return self.assets.dependency_graph(
                arguments["asset_id"], limit=arguments.get("limit", 500),
            )
        if name == "list_projects":
            return list_projects(self.jobs, self.assets, self.projects)
        if name == "search_experiments":
            return self.jobs.list(
                state=arguments.get("state"), limit=arguments.get("limit", 100),
                project_id=arguments.get("project_id"), query=arguments.get("query"),
                dataset_version=arguments.get("dataset_version"),
                git_revision=arguments.get("git_revision"),
                seed=arguments.get("seed"), node_id=arguments.get("node_id"),
            )
        if name == "get_sweep_status":
            return sweep_status(
                arguments["sweep_id"], self.config, self.jobs, self.assets,
                password=self.password,
            )
        if name == "submit_experiment":
            indexed = resolve_file_requirements(arguments, self.file_index, self.config)
            resolved = resolve_source_inputs(
                resolve_job_inputs(indexed, self.assets), self.config, password=self.password,
            )
            resolved = resolve_source_workspace(resolved, self.config, password=self.password)
            placement = live_placement_report(
                resolved, self.config, self.jobs, password=self.password,
            )
            job = self.jobs.submit(resolved)
            job["placement"] = placement
            return job
        if name == "submit_parameter_sweep":
            indexed = resolve_file_requirements(arguments, self.file_index, self.config)
            resolved = resolve_source_inputs(
                resolve_job_inputs(indexed, self.assets), self.config, password=self.password,
            )
            resolved = resolve_source_workspace(resolved, self.config, password=self.password)
            placement = live_placement_report(
                resolved, self.config, self.jobs, password=self.password,
            )
            sweep_id, specifications = expand_parameter_sweep(resolved)
            jobs = self.jobs.submit_many(specifications)
            for job in jobs:
                job["placement"] = placement
            return {"sweep_id": sweep_id, "job_count": len(jobs), "jobs": jobs,
                    "placement": placement}
        if name == "get_experiment_status":
            return refresh_job(
                self.config, self.jobs, self.jobs.get(arguments["job_id"]),
                password=self.password,
            )
        if name == "get_experiment_logs":
            job = self.jobs.get(arguments["job_id"])
            if job.get("execution_backend") == "weft":
                from .weft_backend import WeftBackend
                return WeftBackend(self.config, password=self.password).logs(job["backend_job_id"])
            if not job.get("assigned_node") or not job.get("log_path"):
                raise ValueError("Experiment has no remote log yet")
            node = self.config["nodes"].get(job["assigned_node"])
            if node is None:
                raise ValueError("Assigned node is not configured")
            from .cli import call_endpoint
            from .credentials import password_for_node
            return call_endpoint(
                node.get("ssh_host"), "job_logs",
                password=password_for_node(self.config, job["assigned_node"], self.password),
                log_path=job["log_path"],
            )
        if name == "diagnose_gpu_oom":
            return diagnose_gpu_oom(
                self.config, self.jobs, self.jobs.get(arguments["job_id"]), password=self.password,
            )
        if name == "compare_experiments":
            return compare_experiments(
                arguments["experiment_ids"], self.config, self.jobs, self.assets,
                password=self.password,
            )
        if name == "archive_experiment":
            if "job_id" in arguments:
                job = self.jobs.get(arguments["job_id"])
                if job["state"] != "succeeded":
                    raise ValueError("Only successfully completed experiments can be archived")
                if not job["spec"].get("outputs"):
                    raise ValueError("Experiment has no declared outputs to archive")
                return refresh_job(self.config, self.jobs, job, password=self.password, force_archive_retry=True)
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
        if name == "retry_experiment":
            return self.jobs.retry(
                arguments["job_id"], resource_overrides=arguments.get("resources"),
            )
        if name == "cancel_experiment":
            job = self.jobs.get(arguments["job_id"])
            if job["state"] == "running" and job.get("execution_backend") == "weft":
                from .weft_backend import WeftBackend
                return WeftBackend(self.config, password=self.password).cancel(job["backend_job_id"])
            if job["state"] == "running":
                node = self.config["nodes"].get(job["assigned_node"])
                if node is None:
                    raise ValueError("Assigned node is not configured")
                from .cli import call_endpoint
                from .credentials import password_for_node
                return call_endpoint(
                    node.get("ssh_host"), "cancel_job",
                    password=password_for_node(self.config, job["assigned_node"], self.password),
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
            text = json.dumps(exc.payload, ensure_ascii=False, indent=2) if isinstance(
                exc, InputResolutionError,
            ) else str(exc)
            return response(request_id, {"content": [{"type":"text","text":text}],"isError":True})
    if request_id is None:
        return None
    return response(request_id, error={"code": -32601, "message": "Method not found"})


def main():
    api_url = os.environ.get("MULTISERVER_API_URL")
    if api_url:
        gateway = RestGateway(api_url)
    else:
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
