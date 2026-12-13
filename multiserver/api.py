"""REST API for cluster telemetry and experiment jobs."""

import json
import os
from pathlib import Path
from typing import List, Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .cli import cluster_status, refresh_job, run_next_job
from .assets import AssetRegistry
from .jobs import JobQueue
from .experiments import compare_experiments
from .lifecycle import CleanupManager
from .projects import list_projects
from .sweeps import expand_parameter_sweep
from .node_registry import ActiveNodeJobsError, NodeAlreadyExistsError, NodeRegistry


class JobSubmission(BaseModel):
    name: str
    command: list[str]
    working_directory: str
    env: dict[str, str] = Field(default_factory=dict)
    resources: dict = Field(default_factory=dict)
    project: Optional[str] = None
    git_revision: Optional[str] = None
    seed: Optional[int] = None
    inputs: list[str] = Field(default_factory=list)
    outputs: list[str] = Field(default_factory=list)
    depends_on: list[str] = Field(default_factory=list)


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


class CleanupApproval(BaseModel):
    plan_id: str
    confirmation: str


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
    app.state.cleanup = cleanup
    dashboard = Path(__file__).with_name("dashboard")
    app.mount("/dashboard", StaticFiles(directory=dashboard), name="dashboard")

    @app.get("/")
    def dashboard_home():
        return FileResponse(dashboard / "index.html")

    @app.get("/api/health")
    def health():
        return {"status": "ok"}

    @app.get("/api/cluster")
    def get_cluster():
        nodes = cluster_status(config, password=ssh_password)
        reservations = job_queue.reservations_by_node()
        for node_id, node in nodes.items():
            node["reserved_gpu_indices"] = reservations.get(node_id, [])
        return nodes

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
            jobs = job_queue.list(state=state, limit=limit, project_id=project_id)
            return [refresh_job(config, job_queue, job, password=ssh_password) for job in jobs]
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.get("/api/experiments/compare")
    def compare_recorded_experiments(experiment_ids: List[str]):
        try:
            return compare_experiments(experiment_ids, config, job_queue, registry, password=ssh_password)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.get("/api/projects")
    def get_projects():
        return list_projects(job_queue, registry)

    @app.get("/api/assets")
    def search_assets(
        query: Optional[str] = None,
        asset_type: Optional[str] = None,
        project_id: Optional[str] = None,
        pinned: Optional[bool] = None,
        limit: int = 100,
        experiment_id: Optional[str] = None,
        offset: int = 0,
    ):
        try:
            return registry.search(
                query=query, asset_type=asset_type, project_id=project_id,
                pinned=pinned, limit=limit, experiment_id=experiment_id, offset=offset,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.get("/api/assets/{asset_id}")
    def get_asset(asset_id):
        try:
            return registry.get(asset_id)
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
            return refresh_job(config, job_queue, job_queue.get(job_id), password=ssh_password)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc))

    @app.post("/api/jobs", status_code=201)
    def submit_job(submission: JobSubmission):
        values = submission.model_dump() if hasattr(submission, "model_dump") else submission.dict()
        try:
            return job_queue.submit(values)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.post("/api/jobs/sweep", status_code=201)
    def submit_parameter_sweep(submission: ParameterSweepSubmission):
        values = submission.model_dump() if hasattr(submission, "model_dump") else submission.dict()
        try:
            sweep_id, specifications = expand_parameter_sweep(values)
            jobs = job_queue.submit_many(specifications)
            return {"sweep_id": sweep_id, "job_count": len(jobs), "jobs": jobs}
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.post("/api/jobs/schedule")
    def schedule_job():
        return job_queue.reserve_next(
            cluster_status(config, password=ssh_password), config.get("input_locations"),
        )

    @app.post("/api/jobs/run-next")
    def execute_next_job():
        return run_next_job(config, job_queue, password=ssh_password)

    @app.post("/api/jobs/{job_id}/cancel")
    def cancel_job(job_id):
        try:
            job = job_queue.get(job_id)
            if job["state"] == "running":
                if job.get("execution_backend") == "weft":
                    from .weft_backend import WeftBackend
                    return WeftBackend(config, password=ssh_password).cancel(job["backend_job_id"])
                node = config["nodes"].get(job["assigned_node"])
                if not node or not node.get("ssh_host"):
                    raise HTTPException(status_code=409, detail="Assigned node is not configured")
                from .cli import call_endpoint
                return call_endpoint(
                    node["ssh_host"], "cancel_job",
                    password=ssh_password,
                    state_path=job["remote_state_path"],
                )
            return job_queue.cancel(job_id)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc))

    @app.post("/api/jobs/{job_id}/retry", status_code=201)
    def retry_job(job_id):
        try:
            return job_queue.retry(job_id)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc))

    @app.get("/api/jobs/{job_id}/logs")
    def get_logs(job_id):
        try:
            job = job_queue.get(job_id)
            if job.get("execution_backend") == "weft":
                from .weft_backend import WeftBackend
                logs = WeftBackend(config, password=ssh_password).logs(job["backend_job_id"])
                return {"job_id": job["job_id"], "content": logs}
            node = config["nodes"].get(job["assigned_node"])
            if not node or not job.get("log_path"):
                raise HTTPException(status_code=409, detail="Job has no remote log")
            from .cli import call_endpoint
            return call_endpoint(
                node["ssh_host"], "job_logs", password=ssh_password,
                log_path=job["log_path"],
            )
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc))

    return app


def main():
    import uvicorn
    uvicorn.run("multiserver.api:app", host=os.environ.get("MULTISERVER_API_HOST", "127.0.0.1"),
                port=int(os.environ.get("MULTISERVER_API_PORT", "8765")))


app = create_app() if os.environ.get("MULTISERVER_CONFIG") else FastAPI(title="MultiServer API")
