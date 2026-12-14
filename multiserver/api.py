"""REST API for cluster telemetry and experiment jobs."""

import json
import os
from pathlib import Path
import threading
import time
from typing import List, Optional, Union

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, StrictInt, StrictStr

from .cli import cluster_status, diagnose_gpu_oom, configured_environment_launchers, refresh_job, run_next_job
from .assets import AssetRegistry
from .jobs import JobQueue
from .experiments import compare_experiments
from .input_requirements import InputResolutionError, resolve_job_inputs
from .lifecycle import CleanupManager
from .projects import ProjectRegistry, list_projects
from .sweeps import expand_parameter_sweep, sweep_status
from .node_registry import ActiveNodeJobsError, NodeAlreadyExistsError, NodeRegistry
from .source_inputs import resolve_source_inputs
from .placement import placement_report
from .source_workspace import resolve_source_workspace
from .file_index import FileIndex, configured_index_roots, scan_configured_roots
from .file_requirements import resolve_file_requirements


class SourceInputLocation(BaseModel):
    class Config:
        extra = "forbid"

    name: Optional[StrictStr] = None
    node_id: Optional[StrictStr] = None
    path: StrictStr


class SourceWorkspaceLocation(BaseModel):
    class Config:
        extra = "forbid"

    node_id: Optional[StrictStr] = None
    path: StrictStr


class JobSubmission(BaseModel):
    name: str
    priority: StrictInt = Field(default=0, ge=-1000, le=1000)
    command: list[str]
    working_directory: Optional[StrictStr] = None
    source_workspace: Optional[Union[StrictStr, SourceWorkspaceLocation]] = None
    env: dict[str, str] = Field(default_factory=dict)
    resources: dict = Field(default_factory=dict)
    project: Optional[str] = None
    git_revision: Optional[str] = None
    dataset_version: Optional[str] = None
    required_environment: Optional[StrictStr] = None
    seed: Optional[int] = None
    parameters: dict = Field(default_factory=dict)
    inputs: list[str] = Field(default_factory=list)
    input_requirements: list[dict] = Field(default_factory=list)
    file_requirements: list[dict] = Field(default_factory=list)
    source_inputs: list[Union[StrictStr, SourceInputLocation]] = Field(default_factory=list)
    outputs: list[str] = Field(default_factory=list)
    cleanup_paths: list[str] = Field(default_factory=list)
    depends_on: list[str] = Field(default_factory=list)


class RetrySubmission(BaseModel):
    resources: Optional[dict] = None


class ParameterSweepSubmission(JobSubmission):
    parameters: dict[str, list]


class AssetRegistration(BaseModel):
    asset_type: str
    sha256: str
    size_bytes: int
    canonical_path: str
    original_path: Optional[str] = None
    project_id: Optional[str] = None
    experiment_id: Optional[str] = None
    git_revision: Optional[str] = None
    dataset_version: Optional[str] = None
    dependencies: list[str] = Field(default_factory=list)
    pinned: bool = False
    retention_class: str = "standard"
    backup_status: str = "unknown"


class NodeRegistration(BaseModel):
    class Config:
        extra = "forbid"

    node_id: str
    ssh_host: str
    audit_paths: list[str]
    usage_paths: list[str] = Field(default_factory=list)
    worker_state_dir: Optional[str] = None
    worker_asset_cache: Optional[str] = None
    worker_fetch_launcher: Optional[str] = None
    weft_host: Optional[str] = None
    managed_temporary_roots: list[str] = Field(default_factory=list)
    asset_source_roots: list[str] = Field(default_factory=list)
    file_index_roots: list[str] = Field(default_factory=list)
    environments: dict[StrictStr, list[StrictStr]] = Field(default_factory=dict)


class ProjectRegistration(BaseModel):
    class Config:
        extra = "forbid"

    project_id: str
    name: Optional[str] = None
    repository: Optional[str] = None
    documentation_path: Optional[str] = None


class CleanupApproval(BaseModel):
    plan_id: str
    confirmation: str


def _run_file_index_scan(index, config, password, node_id, root_path):
    try:
        scan_configured_roots(
            index, config, node_id=node_id, root_path=root_path, password=password,
        )
    except Exception:
        # Each root records its own failure while retaining the last complete index.
        return


def create_app(config_path=None, queue=None):
    path = Path(config_path or os.environ.get("MULTISERVER_CONFIG", ""))
    if not str(path):
        raise ValueError("MULTISERVER_CONFIG or config_path is required")
    config = json.loads(path.read_text())
    database = config.get(
        "task_database",
        os.environ.get("MULTISERVER_DATABASE", str(Path.home() / ".local/share/multiserver/jobs.sqlite3")),
    )
    job_queue = queue or JobQueue(database)
    registry = AssetRegistry(database)
    file_index = FileIndex(database)
    file_index.recover_incomplete_scans()
    configured_roots = configured_index_roots(config)
    for root in configured_roots:
        file_index.register_root(root["node_id"], root["root_path"])
    project_registry = ProjectRegistry(database)
    node_registry = NodeRegistry(path, database)
    ssh_password = os.environ.get("MULTISERVER_SSH_PASSWORD")
    cleanup_roots = config.get("managed_cache_roots", [])
    cleanup = CleanupManager(
        database, cleanup_roots, config.get("cleanup_retention_days", 30),
        config.get("cleanup_plan_dir"), snapshot_config=config,
        password=ssh_password,
    ) if cleanup_roots or config.get("nodes") else None
    app = FastAPI(title="MultiServer API", version="0.1.0")
    app.state.config = config
    app.state.queue = job_queue
    app.state.assets = registry
    app.state.file_index = file_index
    app.state.projects = project_registry
    app.state.cleanup = cleanup
    cluster_cache = {}
    cluster_cache_updated_at = 0.0
    cluster_refresh_lock = threading.Lock()

    def refresh_cluster_cache():
        nonlocal cluster_cache, cluster_cache_updated_at
        if not cluster_refresh_lock.acquire(blocking=False):
            return
        try:
            nodes = cluster_status(config, password=ssh_password)
            reservations = job_queue.reservations_by_node()
            sampled_at = time.time()
            for node_id, node in nodes.items():
                node["reserved_gpu_indices"] = reservations.get(node_id, [])
                node["telemetry_sampled_at"] = sampled_at
            cluster_cache = nodes
            cluster_cache_updated_at = time.monotonic()
        finally:
            cluster_refresh_lock.release()

    def get_cached_cluster(force_refresh=False):
        if force_refresh or time.monotonic() - cluster_cache_updated_at >= 10:
            threading.Thread(target=refresh_cluster_cache, daemon=True).start()
        if cluster_cache:
            return cluster_cache
        return {
            node_id: {"node_id": node_id, "status": "checking", "gpus": [], "disks": []}
            for node_id, node in config.get("nodes", {}).items()
            if node.get("enabled", True)
        }

    def placement_cluster_snapshot():
        get_cached_cluster()
        if cluster_cache and time.monotonic() - cluster_cache_updated_at <= 30:
            return cluster_cache
        return {
            node_id: {"node_id": node_id, "status": "checking", "gpus": [], "disks": []}
            for node_id, node in config.get("nodes", {}).items()
            if node.get("enabled", True)
        }

    def current_placement(spec):
        return placement_report(
            spec, placement_cluster_snapshot(), config, config.get("input_locations"),
            config.get("scheduler", {}).get("max_shared_gpu_utilization_percent", 50),
            job_queue.placement_reservations_by_node(),
        )

    dashboard = Path(__file__).with_name("dashboard")
    app.mount("/dashboard", StaticFiles(directory=dashboard), name="dashboard")

    @app.get("/")
    def dashboard_home():
        return FileResponse(dashboard / "index.html")

    @app.get("/api/health")
    def health():
        return {"status": "ok"}

    @app.get("/api/cluster")
    def get_cluster(refresh: bool = False):
        return get_cached_cluster(force_refresh=refresh)

    @app.get("/api/cluster/history")
    def get_cluster_history(hours: int = 24, node_id: Optional[str] = None):
        try:
            return job_queue.cluster_telemetry_history(hours=hours, node_id=node_id)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    def reload_config():
        config.clear()
        config.update(json.loads(path.read_text()))

    @app.get("/api/cluster/nodes")
    def list_cluster_nodes():
        return node_registry.list()

    @app.post("/api/cluster/nodes", status_code=201)
    def add_cluster_node(node: NodeRegistration):
        values = (
            node.model_dump(exclude={"node_id"})
            if hasattr(node, "model_dump") else node.dict(exclude={"node_id"})
        )
        values = {key: value for key, value in values.items() if value is not None}
        try:
            result = node_registry.add(node.node_id, values)
            reload_config()
            return result
        except NodeAlreadyExistsError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.delete("/api/cluster/nodes/{node_id}")
    def remove_cluster_node(node_id: str):
        try:
            result = node_registry.disable(node_id)
            reload_config()
            return result
        except ActiveNodeJobsError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc))

    @app.post("/api/cluster/nodes/{node_id}/enable")
    def enable_cluster_node(node_id: str):
        try:
            result = node_registry.enable(node_id)
            reload_config()
            return result
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc))

    @app.get("/api/storage/cleanup/history")
    def get_storage_cleanup_history(limit: int = Query(default=20, ge=1, le=100)):
        if cleanup is None:
            raise HTTPException(status_code=409, detail="managed_cache_roots are not configured")
        try:
            return cleanup.history(limit=limit)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.post("/api/storage/cleanup/preview")
    def preview_storage_cleanup():
        if cleanup is None:
            raise HTTPException(status_code=409, detail="managed_cache_roots are not configured")
        return cleanup.preview()

    @app.post("/api/storage/cleanup/apply")
    def apply_storage_cleanup(approval: CleanupApproval):
        if cleanup is None:
            raise HTTPException(status_code=409, detail="managed_cache_roots are not configured")
        try:
            return cleanup.apply(approval.plan_id, approval.confirmation)
        except (ValueError, OSError) as exc:
            raise HTTPException(status_code=409, detail=str(exc))

    @app.get("/api/jobs")
    def list_jobs(state: Optional[str] = None, limit: int = 100, project_id: Optional[str] = None):
        try:
            # Queue reads must remain local and side-effect free. Remote worker
            # reconciliation belongs to the scheduler, otherwise one stale
            # cleanup SSH request can block the entire Dashboard job list.
            jobs = job_queue.list(state=state, limit=limit, project_id=project_id)
            queued = [job for job in jobs if job.get("state") == "queued"]
            if queued:
                cluster = placement_cluster_snapshot()
                occupied = job_queue.placement_reservations_by_node()
                for job in queued:
                    job["placement"] = placement_report(
                        job["spec"], cluster, config, config.get("input_locations"),
                        config.get("scheduler", {}).get("max_shared_gpu_utilization_percent", 50),
                        occupied,
                    )
            return jobs
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.get("/api/experiments")
    def search_recorded_experiments(
        query: Optional[str] = Query(default=None, max_length=256),
        project_id: Optional[str] = Query(default=None, max_length=256),
        state: Optional[str] = None,
        dataset_version: Optional[str] = Query(default=None, max_length=256),
        git_revision: Optional[str] = Query(default=None, max_length=64),
        seed: Optional[int] = None,
        node_id: Optional[str] = Query(default=None, max_length=128),
        limit: int = Query(default=100, ge=1, le=1000),
    ):
        try:
            return job_queue.list(
                state=state, limit=limit, project_id=project_id, query=query,
                dataset_version=dataset_version, git_revision=git_revision,
                seed=seed, node_id=node_id,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.get("/api/experiments/compare")
    def compare_recorded_experiments(experiment_ids: List[str] = Query(...)):
        try:
            return compare_experiments(experiment_ids, config, job_queue, registry, password=ssh_password)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.get("/api/projects")
    def get_projects():
        return list_projects(job_queue, registry, project_registry)

    @app.get("/api/projects/{project_id}")
    def get_project(project_id: str):
        try:
            known_projects = list_projects(job_queue, registry, project_registry)
            return project_registry.get(project_id, known_projects)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc))

    @app.post("/api/projects", status_code=201)
    def register_project(project: ProjectRegistration):
        values = project.model_dump() if hasattr(project, "model_dump") else project.dict()
        try:
            return project_registry.register(**values)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.get("/api/storage/assets-summary")
    def get_registered_asset_storage_summary():
        return registry.storage_summary()

    @app.get("/api/storage/index/roots")
    def get_file_index_roots(node_id: Optional[str] = None):
        configured = configured_index_roots(config)
        if node_id is not None:
            configured = [root for root in configured if root["node_id"] == node_id]
        indexed = {
            (item["node_id"], item["root_path"]): item
            for item in file_index.roots(node_id=node_id)
        }
        results = []
        for root in configured:
            status = indexed.get((root["node_id"], root["root_path"]), {})
            results.append({
                "node_id": root["node_id"], "root_path": root["root_path"],
                "source": root["source"], "scan_status": status.get("scan_status", "never_scanned"),
                "scan_started_at": status.get("scan_started_at"),
                "scan_completed_at": status.get("scan_completed_at"),
                "last_updated_at": status.get("last_updated_at"),
                "indexed_entries": status.get("indexed_entries", 0),
                "scan_error": status.get("scan_error"),
            })
        return results

    @app.get("/api/storage/index/search")
    def search_file_index(
        query: Optional[str] = None,
        node_id: Optional[str] = None,
        filename: Optional[str] = None,
        path: Optional[str] = None,
        kind: Optional[str] = None,
        min_size: Optional[int] = Query(default=None, ge=0),
        max_size: Optional[int] = Query(default=None, ge=0),
        limit: int = Query(default=100, ge=1, le=1000),
        offset: int = Query(default=0, ge=0),
    ):
        try:
            return file_index.search(
                query=query, node_id=node_id, filename=filename, path=path,
                kind=kind, min_size=min_size, max_size=max_size,
                limit=limit, offset=offset,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.post("/api/storage/index/scan", status_code=202)
    def start_file_index_scan(node_id: Optional[str] = None, root_path: Optional[str] = None):
        roots = configured_index_roots(config)
        selected = roots
        if node_id is not None:
            selected = [root for root in selected if root["node_id"] == node_id]
        if root_path is not None:
            selected = [root for root in selected if root["root_path"] == root_path]
        if not selected:
            raise HTTPException(status_code=422, detail="No configured file-index roots match this request")
        active = {
            (item["node_id"], item["root_path"])
            for item in file_index.roots()
            if item["scan_status"] == "scanning"
        }
        conflicts = [
            root for root in selected
            if (root["node_id"], root["root_path"]) in active
        ]
        if conflicts:
            raise HTTPException(status_code=409, detail={
                "message": "A scan is already running for one or more selected roots",
                "roots": [{"node_id": item["node_id"], "root_path": item["root_path"]} for item in conflicts],
            })
        thread = threading.Thread(
            target=_run_file_index_scan,
            args=(file_index, config, ssh_password, node_id, root_path),
            daemon=True,
        )
        thread.start()
        return {"status": "started", "root_count": len(selected), "roots": [
            {"node_id": item["node_id"], "root_path": item["root_path"]}
            for item in selected
        ]}

    @app.get("/api/assets")
    def search_assets(
        query: Optional[str] = None,
        asset_type: Optional[str] = None,
        project_id: Optional[str] = None,
        pinned: Optional[bool] = None,
        limit: int = 100,
        experiment_id: Optional[str] = None,
        offset: int = 0,
        include_total: bool = False,
    ):
        try:
            return registry.search(
                query=query, asset_type=asset_type, project_id=project_id,
                pinned=pinned, limit=limit, experiment_id=experiment_id, offset=offset,
                include_total=include_total,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.get("/api/assets/{asset_id}")
    def get_asset(asset_id):
        try:
            return registry.get(asset_id)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc))

    @app.get("/api/assets/{asset_id}/dependencies")
    def get_asset_dependency_graph(asset_id: str, limit: int = Query(default=500, ge=1, le=5000)):
        try:
            return registry.dependency_graph(asset_id, limit=limit)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc))

    @app.post("/api/assets", status_code=201)
    def register_asset(asset: AssetRegistration):
        values = asset.model_dump() if hasattr(asset, "model_dump") else asset.dict()
        try:
            return registry.register(values)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.post("/api/assets/{asset_id}/pin")
    def pin_asset(asset_id, pinned=True):
        try:
            return registry.pin(asset_id, pinned=pinned)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc))

    @app.get("/api/jobs/{job_id}")
    def get_job(job_id):
        try:
            job = job_queue.get(job_id)
            if job.get("state") == "queued":
                job["placement"] = current_placement(job["spec"])
            return job
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc))

    @app.post("/api/jobs", status_code=201)
    def submit_job(submission: JobSubmission):
        values = submission.model_dump() if hasattr(submission, "model_dump") else submission.dict()
        try:
            values = resolve_file_requirements(values, file_index, config)
            values = resolve_job_inputs(values, registry)
            values = resolve_source_inputs(values, config, password=ssh_password)
            values = resolve_source_workspace(values, config, password=ssh_password)
            report = current_placement(values)
            if report["status"] == "impossible":
                raise HTTPException(status_code=422, detail={
                    "code": "placement_impossible",
                    "message": report["summary"],
                    "node_reasons": report["node_reasons"],
                })
            job = job_queue.submit(values)
            job["placement"] = report
            return job
        except InputResolutionError as exc:
            raise HTTPException(status_code=422, detail=exc.payload)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.get("/api/sweeps/{sweep_id}")
    def get_parameter_sweep(sweep_id: str):
        try:
            return sweep_status(sweep_id, config, job_queue, registry, password=ssh_password)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc))

    @app.post("/api/jobs/sweep", status_code=201)
    def submit_parameter_sweep(submission: ParameterSweepSubmission):
        values = submission.model_dump() if hasattr(submission, "model_dump") else submission.dict()
        try:
            values = resolve_file_requirements(values, file_index, config)
            values = resolve_job_inputs(values, registry)
            values = resolve_source_inputs(values, config, password=ssh_password)
            values = resolve_source_workspace(values, config, password=ssh_password)
            sweep_id, specifications = expand_parameter_sweep(values)
            report = current_placement(values)
            if report["status"] == "impossible":
                raise HTTPException(status_code=422, detail={
                    "code": "placement_impossible",
                    "message": report["summary"],
                    "node_reasons": report["node_reasons"],
                })
            jobs = job_queue.submit_many(specifications)
            for job in jobs:
                job["placement"] = report
            return {"sweep_id": sweep_id, "job_count": len(jobs), "jobs": jobs,
                    "placement": report}
        except InputResolutionError as exc:
            raise HTTPException(status_code=422, detail=exc.payload)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.post("/api/jobs/schedule")
    def schedule_job():
        return job_queue.reserve_next(
            cluster_status(config, password=ssh_password), config.get("input_locations"),
            max_shared_gpu_utilization_percent=config.get("scheduler", {}).get(
                "max_shared_gpu_utilization_percent", 50,
            ),
            environment_launchers=configured_environment_launchers(config),
        )

    @app.post("/api/jobs/run-next")
    def execute_next_job():
        return run_next_job(config, job_queue, password=ssh_password)

    @app.post("/api/jobs/{job_id}/archive")
    def archive_experiment(job_id):
        try:
            job = job_queue.get(job_id)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc))
        if job["state"] != "succeeded":
            raise HTTPException(status_code=409, detail="Only successfully completed experiments can be archived")
        if not job["spec"].get("outputs"):
            raise HTTPException(status_code=409, detail="Experiment has no declared outputs to archive")
        return refresh_job(config, job_queue, job, password=ssh_password)

    @app.post("/api/jobs/{job_id}/cancel")
    def cancel_job(job_id):
        try:
            job = job_queue.get(job_id)
            if job["state"] == "running":
                if job.get("execution_backend") == "weft":
                    from .weft_backend import WeftBackend
                    return WeftBackend(config, password=ssh_password).cancel(job["backend_job_id"])
                node = config["nodes"].get(job["assigned_node"])
                if node is None:
                    raise HTTPException(status_code=409, detail="Assigned node is not configured")
                from .cli import call_endpoint
                from .credentials import password_for_node
                return call_endpoint(
                    node.get("ssh_host"), "cancel_job",
                    password=password_for_node(config, job["assigned_node"], ssh_password),
                    state_path=job["remote_state_path"],
                )
            return job_queue.cancel(job_id)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc))

    @app.post("/api/jobs/{job_id}/retry", status_code=201)
    def retry_job(job_id, submission: Optional[RetrySubmission] = None):
        try:
            overrides = submission.resources if submission is not None else None
            return job_queue.retry(job_id, resource_overrides=overrides)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc))

    @app.get("/api/jobs/{job_id}/logs")
    def get_logs(job_id, offset: Optional[int] = None, max_bytes: int = 65536, tail: bool = True):
        if not 1 <= max_bytes <= 262144 or (offset is not None and offset < 0):
            raise HTTPException(status_code=422, detail="Invalid log offset or byte limit")
        try:
            job = job_queue.get(job_id)
            if job.get("execution_backend") == "weft":
                from .weft_backend import WeftBackend
                raw = WeftBackend(config, password=ssh_password).logs(job["backend_job_id"]).encode("utf-8")
                start = max(0, len(raw) - max_bytes) if offset is None and tail else (offset or 0)
                content = raw[start:start + max_bytes]
                return {
                    "job_id": job["job_id"], "content": content.decode("utf-8", errors="replace"),
                    "next_offset": start + len(content), "size_bytes": len(raw),
                    "truncated": start > 0 and offset is None,
                }
            node = config["nodes"].get(job["assigned_node"])
            if not node or not job.get("log_path"):
                raise HTTPException(status_code=409, detail="Job has no remote log")
            from .cli import call_endpoint
            from .credentials import password_for_node
            return call_endpoint(
                node.get("ssh_host"), "job_logs",
                password=password_for_node(config, job["assigned_node"], ssh_password),
                log_path=job["log_path"], offset=offset, max_bytes=max_bytes, tail=tail,
            )
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc))

    @app.get("/api/jobs/{job_id}/diagnostics/oom")
    def diagnose_failed_job_oom(job_id):
        try:
            job = job_queue.get(job_id)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc))
        if job["state"] != "failed":
            raise HTTPException(status_code=409, detail="Only failed jobs can be diagnosed")
        try:
            return diagnose_gpu_oom(config, job_queue, job, password=ssh_password)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        except (OSError, RuntimeError) as exc:
            raise HTTPException(status_code=502, detail="Could not read the failed job log: " + str(exc))

    return app


def main():
    import uvicorn
    uvicorn.run("multiserver.api:app", host=os.environ.get("MULTISERVER_API_HOST", "127.0.0.1"),
                port=int(os.environ.get("MULTISERVER_API_PORT", "8765")))


app = create_app() if os.environ.get("MULTISERVER_CONFIG") else FastAPI(title="MultiServer API")
