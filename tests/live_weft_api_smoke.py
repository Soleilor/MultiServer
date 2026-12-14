"""Run one isolated Weft job through ResearchHub's real ASGI routes."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import uuid


HOME = Path.home()
DEFAULT_TMPDIR = HOME / ".local" / "share" / "multiserver" / "tmp"
DEFAULT_TMPDIR.mkdir(parents=True, exist_ok=True)
os.environ.setdefault("TMPDIR", str(DEFAULT_TMPDIR))

from multiserver.api import create_app
from multiserver.assets import AssetRegistry


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=os.environ.get("MULTISERVER_CONFIG"))
    parser.add_argument("--node-id", default="37")
    parser.add_argument("--weft-host", required=True)
    parser.add_argument("--weft-binary", type=Path, required=True)
    parser.add_argument("--profile-root", type=Path, required=True)
    parser.add_argument("--ssh-wrapper-dir", type=Path, required=True)
    parser.add_argument("--sshpass-bin", type=Path, required=True)
    parser.add_argument("--timeout-seconds", type=int, default=240)
    parser.add_argument("--cancel-after-seconds", type=int)
    parser.add_argument("--reconcile-after-scheduler-restart", action="store_true")
    return parser.parse_args()


async def dispatch_asgi(app, method, path, payload=None):
    body = b"" if payload is None else json.dumps(payload).encode("utf-8")
    request_sent = False
    messages = []

    async def receive():
        nonlocal request_sent
        if not request_sent:
            request_sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message):
        messages.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("utf-8"),
        "query_string": b"",
        "root_path": "",
        "headers": [
            (b"host", b"researchhub-smoke"),
            (b"content-type", b"application/json"),
        ],
        "client": ("in-process", 1),
        "server": ("researchhub", 8766),
    }
    await app(scope, receive, send)
    response = next(item for item in messages if item["type"] == "http.response.start")
    content = b"".join(
        item.get("body", b"") for item in messages
        if item["type"] == "http.response.body"
    )
    result = json.loads(content) if content else None
    if response["status"] >= 400:
        raise RuntimeError(
            f"ResearchHub returned HTTP {response['status']} for {method} {path}: {result}"
        )
    return result


def temporary_project(project_root):
    project_root.mkdir(parents=True)
    source = project_root / "smoke.py"
    source.write_text(
        "from pathlib import Path\n"
        "Path('result.txt').write_text('researchhub-weft-api-smoke-ok\\n')\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "init", "-q", str(project_root)], check=True)
    subprocess.run(
        ["git", "-C", str(project_root), "config", "user.name", "ResearchHub Smoke"],
        check=True,
    )
    subprocess.run(
        ["git", "-C", str(project_root), "config", "user.email", "smoke@invalid"],
        check=True,
    )
    subprocess.run(["git", "-C", str(project_root), "add", "smoke.py"], check=True)
    subprocess.run(
        ["git", "-C", str(project_root), "commit", "-qm", "temporary Weft API smoke"],
        check=True,
    )


def temporary_config(args, root):
    if args.config is None:
        raise ValueError("Pass --config or set MULTISERVER_CONFIG")
    production = json.loads(args.config.expanduser().read_text(encoding="utf-8"))
    if args.node_id not in production.get("nodes", {}):
        raise ValueError(f"Node {args.node_id} is missing from the private cluster config")

    node = dict(production["nodes"][args.node_id])
    node["enabled"] = True
    node["weft_host"] = args.weft_host

    weft = dict(production.get("weft", {}))
    weft.update({
        "binary": str(args.weft_binary.expanduser()),
        "profile_root": str(args.profile_root.expanduser()),
        "ssh_wrapper_dir": str(args.ssh_wrapper_dir.expanduser()),
        "sshpass_bin": str(args.sshpass_bin.expanduser()),
        "asset_names": {},
    })
    storage = dict(production["storage"])
    storage.pop("ssh_host", None)
    storage["root"] = str(root / "archive")
    config = {
        "nodes": {args.node_id: node},
        "scheduler": {"backend": "weft"},
        "weft": weft,
        "storage": storage,
        "task_database": str(root / "jobs.sqlite3"),
        "artifact_staging_dir": str(root / "archive-staging"),
        "managed_cache_roots": [],
    }
    path = root / "cluster.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    path.chmod(0o600)
    return config, path


def reconcile_in_new_scheduler_process(config_path):
    command = """import json, os, sys
from pathlib import Path
from multiserver.cli import scheduler_loop
config_path = Path(sys.argv[1])
config = json.loads(config_path.read_text(encoding="utf-8"))
result = scheduler_loop(
    config, config["task_database"], interval=1,
    password=os.environ.get("MULTISERVER_SSH_PASSWORD"),
    stop_when_idle=True, config_path=config_path,
)
print(json.dumps(result, sort_keys=True))
"""
    return subprocess.run(
        [sys.executable, "-c", command, str(config_path)],
        check=True, text=True, capture_output=True, env=os.environ.copy(),
    )


async def run(args):
    if args.cancel_after_seconds is not None and args.cancel_after_seconds < 1:
        raise ValueError("--cancel-after-seconds must be positive")
    if args.reconcile_after_scheduler_restart and args.cancel_after_seconds is not None:
        raise ValueError("Scheduler restart reconciliation cannot be combined with cancellation")
    if not os.environ.get("MULTISERVER_SSH_PASSWORD"):
        raise ValueError("MULTISERVER_SSH_PASSWORD must be exported by the private runtime environment")
    root = HOME / ".local" / "state" / "multiserver" / "weft-api-smoke" / (
        time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]
    )
    root.mkdir(parents=True, mode=0o700)
    project = root / "project"
    temporary_project(project)
    config, config_path = temporary_config(args, root)
    app = create_app(config_path)
    project_id = "multiserver-weft-api-smoke-" + root.name[-8:]

    cancelling = args.cancel_after_seconds is not None
    command = (
        ["python3", "-c", "import time; time.sleep(90)"]
        if cancelling else ["python3", "smoke.py"]
    )
    if args.reconcile_after_scheduler_restart:
        command = [
            "python3", "-c",
            "import time; from pathlib import Path; time.sleep(15); "
            "Path('result.txt').write_text('researchhub-weft-api-smoke-ok\\n')",
        ]
    submitted = await dispatch_asgi(app, "POST", "/api/jobs", {
        "name": "weft-api-cancel-smoke" if cancelling else "weft-api-smoke",
        "command": command,
        "working_directory": str(project),
        "project": project_id,
        "outputs": [] if cancelling else ["result.txt"],
        "resources": {"cpu_count": 1, "ram_mib": 256},
    })
    job_id = submitted["job_id"]
    started = await dispatch_asgi(app, "POST", "/api/jobs/run-next")
    if (
        started.get("job_id") != job_id
        or started.get("state") != "running"
        or started.get("execution_backend") != "weft"
    ):
        raise RuntimeError("ResearchHub did not start the submitted job through Weft")

    if args.reconcile_after_scheduler_restart:
        previous_backend_job_id = started.get("backend_job_id")
        resumed = reconcile_in_new_scheduler_process(config_path)
        from multiserver.jobs import JobQueue
        recovered = JobQueue(config["task_database"]).get(job_id)
        if recovered.get("backend_job_id") != previous_backend_job_id:
            raise RuntimeError("The restarted scheduler did not recover the persisted Weft job ID")
        if recovered.get("last_reconciled_at") is None:
            raise RuntimeError("The restarted scheduler did not checkpoint Weft reconciliation")
        if recovered["state"] not in ("running", "succeeded"):
            raise RuntimeError("The restarted scheduler lost the running Weft task")
        print(json.dumps({
            "scheduler_process_exit": resumed.returncode,
            "scheduler_reconciliation": json.loads(resumed.stdout.strip().splitlines()[-1]),
            "job_id": job_id,
            "backend_job_id": recovered["backend_job_id"],
            "state_after_scheduler_restart": recovered["state"],
            "last_reconciled_at": recovered["last_reconciled_at"],
        }, sort_keys=True))
        app = create_app(config_path)

    if cancelling:
        await asyncio.sleep(args.cancel_after_seconds)
        result = await dispatch_asgi(app, "POST", "/api/jobs/" + job_id + "/cancel")
        if not result.get("requested"):
            raise RuntimeError("Weft did not accept the cancellation request")
        deadline = time.monotonic() + args.timeout_seconds
        while time.monotonic() < deadline:
            job = await dispatch_asgi(app, "GET", "/api/jobs/" + job_id)
            if job["state"] == "cancelled":
                print(json.dumps({
                    "job_id": job_id,
                    "backend_job_id": job["backend_job_id"],
                    "state": job["state"],
                    "cancel_requested": result["requested"],
                    "artifact_archive_status": job["artifact_archive_status"],
                    "smoke_root": str(root),
                }, sort_keys=True))
                shutil.rmtree(root)
                print("SMOKE_TEMP_CLEANED")
                return
            if job["state"] in ("failed", "succeeded"):
                raise RuntimeError("Cancellation smoke ended " + job["state"])
            await asyncio.sleep(2)
        raise TimeoutError("Weft cancellation did not reach a terminal state")

    deadline = time.monotonic() + args.timeout_seconds
    while time.monotonic() < deadline:
        job = await dispatch_asgi(app, "GET", "/api/jobs/" + job_id)
        if job["state"] in ("failed", "cancelled"):
            raise RuntimeError("Weft API job ended " + job["state"])
        if job["state"] == "succeeded" and job.get("artifact_archive_status") == "uploaded":
            break
        await asyncio.sleep(2)
    else:
        raise TimeoutError(
            f"Weft API job did not finish within {args.timeout_seconds} seconds"
        )

    registry = AssetRegistry(config["task_database"])
    records = registry.search(project_id=project_id, experiment_id="job-" + job_id)
    if len(records) != 1:
        raise RuntimeError("Expected exactly one registered output asset")
    record = records[0]
    archived = Path(record["canonical_path"])
    expected = "researchhub-weft-api-smoke-ok\n"
    if not archived.is_file() or archived.read_text(encoding="utf-8") != expected:
        raise RuntimeError("Archived output did not match the smoke result")
    if (
        AssetRegistry.checksum(archived) != record["sha256"]
        or record["verification_status"] != "verified"
    ):
        raise RuntimeError("Archived output failed registry checksum verification")

    print(json.dumps({
        "job_id": job_id,
        "state": job["state"],
        "execution_backend": job["execution_backend"],
        "backend_job_id": job["backend_job_id"],
        "archive_status": job["artifact_archive_status"],
        "asset_size_bytes": record["size_bytes"],
        "asset_sha256": record["sha256"],
        "source_pin_present": bool(job.get("backend_source_pin")),
        "scheduler_restart_reconciled": bool(args.reconcile_after_scheduler_restart),
        "smoke_root": str(root),
    }, sort_keys=True))
    shutil.rmtree(root)
    print("SMOKE_TEMP_CLEANED")


def main():
    args = parse_args()
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
