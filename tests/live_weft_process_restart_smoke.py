"""Exercise API and scheduler process restarts during an isolated Weft job."""

import argparse
import http.client
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time
import uuid

from live_weft_api_smoke import temporary_config, temporary_project
from multiserver.assets import AssetRegistry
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
    parser.add_argument("--node-id", default="37")
    parser.add_argument("--weft-host", required=True)
    parser.add_argument("--weft-binary", type=Path, required=True)
    parser.add_argument("--profile-root", type=Path, required=True)
    parser.add_argument("--ssh-wrapper-dir", type=Path, required=True)
    parser.add_argument("--sshpass-bin", type=Path, required=True)
    parser.add_argument("--timeout-seconds", type=int, default=240)
    return parser.parse_args()


def request_response(socket_path, method, route, payload=None):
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
    try:
        result = json.loads(content) if content else None
    except json.JSONDecodeError:
        result = content.decode("utf-8", errors="replace")
    return status, result


def request_json(socket_path, method, route, payload=None):
    status, result = request_response(socket_path, method, route, payload)
    if status >= 400:
        raise RuntimeError(
            f"ResearchHub returned HTTP {status} for {method} {route}: {result}"
        )
    return result


def start_api_process(config_path, socket_path, environment, repository):
    if socket_path.exists():
        socket_path.unlink()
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
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if process.poll() is not None:
            output = process.communicate()[0]
            raise RuntimeError("ResearchHub API process exited during startup: " + output)
        if socket_path.exists():
            try:
                if request_json(socket_path, "GET", "/api/health").get("status") == "ok":
                    return process
            except (OSError, http.client.HTTPException, json.JSONDecodeError):
                pass
        time.sleep(0.1)
    process.terminate()
    output = process.communicate(timeout=10)[0]
    raise TimeoutError("ResearchHub API Unix socket did not become healthy: " + output)


def stop_process(process):
    if process.poll() is None:
        process.terminate()
    try:
        output = process.communicate(timeout=10)[0]
    except subprocess.TimeoutExpired:
        process.kill()
        output = process.communicate(timeout=10)[0]
    if process.returncode not in (0, -signal.SIGTERM):
        raise RuntimeError(f"ResearchHub API process exited {process.returncode}: {output}")


def run_scheduler_recovery(config_path, environment, repository):
    code = """import json, os, sys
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
        [sys.executable, "-c", code, str(config_path)],
        cwd=repository, env=environment, check=True, capture_output=True,
        text=True, timeout=90,
    )


def main():
    args = parse_args()
    if not os.environ.get("MULTISERVER_SSH_PASSWORD"):
        raise ValueError("MULTISERVER_SSH_PASSWORD must be exported by the private runtime environment")
    if args.timeout_seconds < 30:
        raise ValueError("--timeout-seconds must be at least 30")

    repository = Path(__file__).resolve().parents[1]
    root = HOME / ".local" / "state" / "multiserver" / "weft-process-restart-smoke" / (
        time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]
    )
    root.mkdir(parents=True, mode=0o700)
    project = root / "project"
    temporary_project(project)
    _, config_path = temporary_config(args, root)
    socket_path = root / "api.sock"
    environment = os.environ.copy()
    environment["MULTISERVER_SSHPASS_BIN"] = str(args.sshpass_bin.expanduser())
    environment["MULTISERVER_CONFIG"] = str(config_path)

    api_process = start_api_process(config_path, socket_path, environment, repository)
    try:
        submitted = request_json(socket_path, "POST", "/api/jobs", {
            "name": "weft-process-restart-smoke",
            "command": [
                "python3", "-c",
                "import time; from pathlib import Path; time.sleep(30); "
                "Path('result.txt').write_text('researchhub-process-restart-ok\\n')",
            ],
            "working_directory": str(project),
            "project": "multiserver-weft-process-restart-" + root.name[-8:],
            "outputs": ["result.txt"],
            "resources": {"cpu_count": 1, "ram_mib": 256},
        })
        job_id = submitted["job_id"]
        started = request_json(socket_path, "POST", "/api/jobs/run-next")
        if started.get("job_id") != job_id or started.get("state") != "running":
            raise RuntimeError("The isolated ResearchHub API did not start the Weft job")
        if started.get("execution_backend") != "weft":
            raise RuntimeError("The isolated ResearchHub API did not use the Weft backend")

        stop_process(api_process)
        api_process = None
        scheduler_process = run_scheduler_recovery(config_path, environment, repository)
        scheduler_output = scheduler_process.stdout.strip().splitlines()
        if not scheduler_output:
            raise RuntimeError("The restarted scheduler did not return a reconciliation result")
        scheduler_result = json.loads(scheduler_output[-1])

        recovered = JobQueue(str(root / "jobs.sqlite3")).get(job_id)
        if recovered.get("backend_job_id") != started.get("backend_job_id"):
            raise RuntimeError("The restarted scheduler did not retain the Weft backend job ID")
        if recovered.get("last_reconciled_at") is None:
            raise RuntimeError("The restarted scheduler did not checkpoint the job")
        if recovered["state"] not in ("running", "succeeded"):
            raise RuntimeError("The restarted scheduler lost the running Weft job")

        api_process = start_api_process(config_path, socket_path, environment, repository)
        restored = request_json(socket_path, "GET", "/api/jobs/" + job_id)
        if restored.get("backend_job_id") != started.get("backend_job_id"):
            raise RuntimeError("The restarted API did not reload the persisted Weft job ID")

        deadline = time.monotonic() + args.timeout_seconds
        while time.monotonic() < deadline:
            job = request_json(socket_path, "GET", "/api/jobs/" + job_id)
            if job["state"] in ("failed", "cancelled"):
                raise RuntimeError("The Weft task ended " + job["state"])
            if job["state"] == "succeeded" and job.get("artifact_archive_status") == "uploaded":
                break
            time.sleep(1)
        else:
            raise TimeoutError("The recovered Weft job did not archive before the timeout")

        project_id = "multiserver-weft-process-restart-" + root.name[-8:]
        records = AssetRegistry(str(root / "jobs.sqlite3")).search(
            project_id=project_id, experiment_id="job-" + job_id,
        )
        if len(records) != 1:
            raise RuntimeError("Expected one verified asset after API process restart")
        record = records[0]
        archived = Path(record["canonical_path"])
        expected = "researchhub-process-restart-ok\n"
        if not archived.is_file() or archived.read_text(encoding="utf-8") != expected:
            raise RuntimeError("The recovered artifact content is incorrect")
        if (
            AssetRegistry.checksum(archived) != record["sha256"]
            or record["verification_status"] != "verified"
        ):
            raise RuntimeError("The recovered artifact failed registry verification")

        print(json.dumps({
            "job_id": job_id,
            "backend_job_id": started["backend_job_id"],
            "scheduler_reconciliation": scheduler_result,
            "state_after_api_restart": restored["state"],
            "final_state": job["state"],
            "artifact_archive_status": job["artifact_archive_status"],
            "asset_size_bytes": record["size_bytes"],
            "asset_sha256": record["sha256"],
            "api_process_restarted": True,
            "scheduler_process_restarted": True,
        }, sort_keys=True))
    finally:
        if api_process is not None:
            stop_process(api_process)

    import shutil
    shutil.rmtree(root)
    print("SMOKE_TEMP_CLEANED")


if __name__ == "__main__":
    main()
