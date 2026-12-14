"""Verify SSH artifact archival recovers across API and scheduler restarts."""

import argparse
import http.client
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import time
import uuid

from live_archive_upload_recovery_smoke import remove_remote_smoke_state
from multiserver.assets import AssetRegistry
from multiserver.cli import call_endpoint
from multiserver.jobs import JobQueue

HOME = Path.home()


class UnixHTTPConnection(http.client.HTTPConnection):
    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.host)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=os.environ.get("MULTISERVER_CONFIG"))
    parser.add_argument("--node-id", default="39")
    parser.add_argument("--timeout-seconds", type=int, default=180)
    return parser.parse_args()


def create_isolated_config(production_path, root, node_id, remote_root):
    if production_path is None:
        raise ValueError("Pass --config or set MULTISERVER_CONFIG")
    production = json.loads(production_path.expanduser().read_text(encoding="utf-8"))
    if node_id not in production.get("nodes", {}):
        raise ValueError(f"Node {node_id} is missing from the private cluster config")

    node = dict(production["nodes"][node_id])
    node["enabled"] = True
    node["worker_state_dir"] = str(remote_root / "worker")
    node["managed_temporary_roots"] = ["/tmp"]
    storage = dict(production["storage"])
    storage.pop("ssh_host", None)
    storage["root"] = str(root / "archive")
    config = {
        "nodes": {node_id: node},
        "scheduler": {"backend": "ssh"},
        "storage": storage,
        "task_database": str(root / "jobs.sqlite3"),
        "artifact_staging_dir": str(root / "archive-staging"),
        "managed_cache_roots": [],
    }
    config_path = root / "cluster.json"
    config_path.write_text(json.dumps(config), encoding="utf-8")
    config_path.chmod(0o600)
    return config, config_path


def request(socket_path, method, route, payload=None):
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    connection = UnixHTTPConnection(str(socket_path), timeout=60)
    connection.request(
        method, route, body=body,
        headers={"Content-Type": "application/json"},
    )
    response = connection.getresponse()
    content = response.read()
    status = response.status
    connection.close()
    result = json.loads(content) if content else None
    if status >= 400:
        raise RuntimeError(f"ResearchHub returned HTTP {status} for {method} {route}: {result}")
    return result


def start_api(config_path, socket_path, environment, repository):
    socket_path.unlink(missing_ok=True)
    process = subprocess.Popen(
        [
            sys.executable, "-m", "uvicorn", "multiserver.api:create_app",
            "--factory", "--uds", str(socket_path), "--log-level", "warning",
        ],
        cwd=repository,
        env={**environment, "MULTISERVER_CONFIG": str(config_path)},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if process.poll() is not None:
            output = process.communicate()[0]
            raise RuntimeError("Isolated API exited during startup: " + output)
        if socket_path.exists():
            try:
                if request(socket_path, "GET", "/api/health").get("status") == "ok":
                    return process
            except (OSError, http.client.HTTPException, json.JSONDecodeError):
                pass
        time.sleep(0.1)
    stop_api(process)
    raise TimeoutError("Isolated API did not become healthy")


def stop_api(process):
    if process is None:
        return
    if process.poll() is None:
        process.terminate()
    try:
        output = process.communicate(timeout=10)[0]
    except subprocess.TimeoutExpired:
        process.kill()
        output = process.communicate(timeout=10)[0]
    if process.returncode not in (0, -signal.SIGTERM):
        raise RuntimeError(f"Isolated API exited {process.returncode}: {output}")


def install_one_shot_transfer_fault(root):
    hook_dir = root / "python-hook"
    hook_dir.mkdir()
    source = '''\
import os
from pathlib import Path
import multiserver.cli as cli

original_transfer = cli.transfer
archive_root = Path(os.environ["MULTISERVER_SMOKE_ARCHIVE_ROOT"]).resolve()
failure_marker = Path(os.environ["MULTISERVER_SMOKE_FAILURE_MARKER"])

def transfer_with_one_interruption(source, target, *, host=None, upload=False, resume=False, password=None):
    target_path = Path(target)
    is_archive_publish = (
        host is None and upload and target_path.is_absolute()
        and archive_root / ".staging" in target_path.parents
    )
    if is_archive_publish and not failure_marker.exists():
        failure_marker.write_text("injected once\\n", encoding="utf-8")
        raise OSError("injected one-time archive staging transfer interruption")
    return original_transfer(
        source, target, host=host, upload=upload, resume=resume, password=password,
    )

cli.transfer = transfer_with_one_interruption
'''
    (hook_dir / "sitecustomize.py").write_text(source, encoding="utf-8")
    return hook_dir


def run_scheduler_recovery(config_path, environment, repository):
    source = '''\
import json, os, sys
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
'''
    return subprocess.run(
        [sys.executable, "-c", source, str(config_path)],
        cwd=repository, env=environment, check=True, capture_output=True,
        text=True, timeout=90,
    )


def run(args):
    if not os.environ.get("MULTISERVER_SSH_PASSWORD"):
        raise ValueError("Load MULTISERVER_SSH_PASSWORD from the private runtime environment")
    if args.timeout_seconds < 30:
        raise ValueError("--timeout-seconds must be at least 30")

    run_name = "run-" + time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]
    root = HOME / ".local" / "state" / "multiserver" / "archive-upload-smoke" / run_name
    root.mkdir(parents=True, mode=0o700)
    remote_root = root
    config, config_path = create_isolated_config(args.config, root, args.node_id, remote_root)
    repository = Path(__file__).resolve().parents[1]
    socket_path = root / "api.sock"
    filename = "multiserver-archive-restart-" + uuid.uuid4().hex + ".json"
    expected = '{"archive_restart_smoke":"recovered"}\n'
    project_id = "multiserver-archive-restart-" + run_name[-8:]
    failure_marker = root / "failure-injected"
    hook_dir = install_one_shot_transfer_fault(root)
    base_environment = os.environ.copy()
    api_environment = dict(base_environment)
    api_environment["PYTHONPATH"] = str(hook_dir) + os.pathsep + api_environment.get("PYTHONPATH", "")
    api_environment["MULTISERVER_SMOKE_ARCHIVE_ROOT"] = str(root / "archive")
    api_environment["MULTISERVER_SMOKE_FAILURE_MARKER"] = str(failure_marker)

    api_process = None
    job_id = None
    try:
        api_process = start_api(config_path, socket_path, api_environment, repository)
        submitted = request(socket_path, "POST", "/api/jobs", {
            "name": "archive-process-restart-recovery-smoke",
            "command": [
                "python3", "-c",
                "import time; from pathlib import Path; time.sleep(3); "
                f"Path({filename!r}).write_text({expected!r}, encoding='utf-8')",
            ],
            "working_directory": "/tmp",
            "project": project_id,
            "outputs": [filename],
            "resources": {
                "gpu_count": 0,
                "cpu_count": 1,
                "ram_mib": 128,
                "node_restrictions": [args.node_id],
            },
        })
        job_id = submitted["job_id"]
        started = request(socket_path, "POST", "/api/jobs/run-next")
        if started.get("job_id") != job_id or started.get("state") != "running":
            raise RuntimeError("The isolated API did not start the SSH Worker task")
        if started.get("assigned_node") != args.node_id:
            raise RuntimeError("The task ran outside the requested Worker")

        deadline = time.monotonic() + args.timeout_seconds
        failed = None
        while time.monotonic() < deadline:
            current = request(socket_path, "GET", "/api/jobs/" + job_id)
            if current["state"] in ("failed", "cancelled"):
                raise RuntimeError("The worker task ended " + current["state"])
            if current.get("artifact_archive_status") == "failed":
                failed = current
                break
            time.sleep(1)
        if failed is None:
            raise TimeoutError("The API did not persist the injected archive-transfer failure")
        if not failure_marker.is_file() or failed.get("cleanup_status") != "pending":
            raise RuntimeError("The interrupted upload did not retain its failure marker and pending cleanup state")

        node = config["nodes"][args.node_id]
        worker_manifest = failed.get("cleanup_manifest", [])
        if not worker_manifest:
            raise RuntimeError("The worker output cleanup manifest was not retained")
        worker_output = worker_manifest[0]["path"]
        output_status = call_endpoint(
            node["ssh_host"], "inspect_job_output",
            password=os.environ["MULTISERVER_SSH_PASSWORD"],
            working_directory="/tmp", relative_path=filename,
        )
        if output_status["size_bytes"] != len(expected.encode("utf-8")):
            raise RuntimeError("The Worker output changed before archive retry")

        stage_parent = root / "archive" / ".staging" / ("job-" + job_id)
        if not stage_parent.is_dir() or not list(stage_parent.iterdir()):
            raise RuntimeError("The failed transfer did not preserve its staging directory")

        stop_api(api_process)
        api_process = None
        scheduler_result = run_scheduler_recovery(config_path, base_environment, repository)
        if not scheduler_result.stdout.strip():
            raise RuntimeError("The restarted scheduler did not report its recovery pass")

        api_process = start_api(config_path, socket_path, base_environment, repository)
        recovered = request(socket_path, "GET", "/api/jobs/" + job_id)
        if recovered.get("artifact_archive_status") != "uploaded":
            raise RuntimeError("The recovered API did not report the uploaded archive")
        if recovered.get("cleanup_status") != "cleaned":
            raise RuntimeError("The Worker output was not cleaned after archive registration")
        if stage_parent.exists():
            raise RuntimeError("The committed archive left its staging directory behind")

        records = AssetRegistry(config["task_database"]).search(
            project_id=project_id, experiment_id="job-" + job_id,
        )
        if len(records) != 1:
            raise RuntimeError("Expected one registered asset after process recovery")
        record = records[0]
        archived = Path(record["canonical_path"])
        expected_text = json.loads(expected)
        if not archived.is_file() or json.loads(archived.read_text(encoding="utf-8")) != expected_text:
            raise RuntimeError("The archived output content does not match the Worker result")
        if AssetRegistry.checksum(archived) != record["sha256"] or record["verification_status"] != "verified":
            raise RuntimeError("The recovered asset failed SHA-256 verification")
        cleanup_receipt = recovered.get("cleanup_receipt") or {}
        deleted_outputs = [
            item for item in cleanup_receipt.get("results", [])
            if item.get("path") == worker_output and item.get("deleted")
        ]
        if cleanup_receipt.get("deleted_count") != 1 or len(deleted_outputs) != 1:
            raise RuntimeError("The cleanup receipt does not confirm deletion of the exact Worker output")

        print(json.dumps({
            "job_id": job_id,
            "assigned_node": recovered["assigned_node"],
            "archive_status_after_interruption": failed["artifact_archive_status"],
            "cleanup_status_after_interruption": failed["cleanup_status"],
            "worker_output_retained_until_recovery": True,
            "api_process_restarted": True,
            "scheduler_process_restarted": True,
            "archive_status_after_recovery": recovered["artifact_archive_status"],
            "cleanup_status_after_recovery": recovered["cleanup_status"],
            "asset_size_bytes": record["size_bytes"],
            "asset_sha256": record["sha256"],
        }, sort_keys=True))
    finally:
        if api_process is not None:
            stop_api(api_process)
        if job_id is not None:
            with JobQueue(config["task_database"])._connect() as connection:
                row = connection.execute(
                    "SELECT state,artifact_archive_status,cleanup_status FROM jobs WHERE job_id=?",
                    (job_id,),
                ).fetchone()
            if row and row[0] == "succeeded" and row[1] == "uploaded" and row[2] == "cleaned":
                remove_remote_smoke_state(
                    config["nodes"][args.node_id], remote_root,
                    os.environ["MULTISERVER_SSH_PASSWORD"],
                )
                shutil.rmtree(root)
                print("SMOKE_TEMP_CLEANED")
            else:
                print("SMOKE_TEMP_RETAINED=" + str(root), file=sys.stderr)


def main():
    run(parse_args())


if __name__ == "__main__":
    main()
