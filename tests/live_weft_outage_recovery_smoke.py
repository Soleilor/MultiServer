"""Verify isolated Weft object-store failure and recovery through ResearchHub."""

import argparse
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import sqlite3
import subprocess
import time
import uuid

from live_weft_api_smoke import temporary_config, temporary_project
from live_weft_process_restart_smoke import (
    request_json, request_response, start_api_process, stop_process,
)
from multiserver.assets import AssetRegistry
from multiserver.jobs import JobQueue


HOME = Path.home()
PRODUCTION_PROFILE = HOME / ".local" / "share" / "multiserver" / "weft-profile"
UNREACHABLE_ENDPOINT = "http://10.10.0.45:1"


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=os.environ.get("MULTISERVER_CONFIG"))
    parser.add_argument("--node-id", default="37")
    parser.add_argument("--weft-host", required=True)
    parser.add_argument("--weft-binary", type=Path, required=True)
    parser.add_argument("--ssh-wrapper-dir", type=Path, required=True)
    parser.add_argument("--sshpass-bin", type=Path, required=True)
    parser.add_argument("--timeout-seconds", type=int, default=240)
    return parser.parse_args()


def profile_endpoint(profile_config):
    text = profile_config.read_text(encoding="utf-8")
    match = re.search(r'(?m)^\s*endpoint\s*=\s*"([^"]+)"', text)
    if match is None:
        raise RuntimeError("The isolated Weft profile has no S3 endpoint")
    return match.group(1)


def set_profile_endpoint(profile_config, endpoint):
    original = profile_config.read_text(encoding="utf-8")
    changed, count = re.subn(
        r'(?m)^(\s*endpoint\s*=\s*)"[^"]+"',
        lambda match: match.group(1) + '"' + endpoint + '"',
        original,
    )
    if count != 1:
        raise RuntimeError("Expected exactly one S3 endpoint in the isolated Weft profile")
    temporary = profile_config.with_suffix(".tmp")
    temporary.write_text(changed, encoding="utf-8")
    temporary.chmod(0o600)
    temporary.replace(profile_config)


def prepare_remote_working_directory(args, path):
    environment = os.environ.copy()
    environment["PATH"] = str(args.ssh_wrapper_dir.expanduser()) + os.pathsep + environment.get("PATH", "")
    environment["MULTISERVER_SSHPASS_BIN"] = str(args.sshpass_bin.expanduser())
    remote_command = "mkdir -p -- " + shlex.quote(str(path))
    subprocess.run(
        ["ssh", args.weft_host, remote_command],
        env=environment, check=True, capture_output=True, text=True, timeout=30,
    )


def remove_remote_working_directory(args, path):
    environment = os.environ.copy()
    environment["PATH"] = str(args.ssh_wrapper_dir.expanduser()) + os.pathsep + environment.get("PATH", "")
    environment["MULTISERVER_SSHPASS_BIN"] = str(args.sshpass_bin.expanduser())
    allowed_root = "/home/Liq/.local/state/multiserver/weft-outage-smoke/"
    if not str(path).startswith(allowed_root):
        raise RuntimeError("Refusing to remove a Weft smoke path outside its isolated root")
    python_code = (
        "from pathlib import Path; import shutil; p=Path(" + repr(str(path)) + "); "
        "root=Path(" + repr(allowed_root) + "); "
        "assert p.parent == root / p.parent.name and p.name == 'project'; "
        "shutil.rmtree(p) if p.exists() else None"
    )
    subprocess.run(
        ["ssh", args.weft_host, "python3 -c " + shlex.quote(python_code)],
        env=environment, check=True, capture_output=True, text=True, timeout=30,
    )


def main():
    args = parse_args()
    if not os.environ.get("MULTISERVER_SSH_PASSWORD"):
        raise ValueError("MULTISERVER_SSH_PASSWORD must be exported by the private runtime environment")
    if args.timeout_seconds < 30:
        raise ValueError("--timeout-seconds must be at least 30")

    repository = Path(__file__).resolve().parents[1]
    root = HOME / ".local" / "state" / "multiserver" / "weft-outage-smoke" / (
        time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]
    )
    root.mkdir(parents=True, mode=0o700)
    project = root / "project"
    temporary_project(project)
    prepare_remote_working_directory(args, project)

    profile_root = root / "weft-profile"
    profile_config = profile_root / "config" / "weft" / "config.toml"
    profile_config.parent.mkdir(parents=True, mode=0o700)
    original_profile = PRODUCTION_PROFILE / "config" / "weft" / "config.toml"
    profile_config.write_bytes(original_profile.read_bytes())
    profile_config.chmod(0o600)
    canonical_endpoint = profile_endpoint(profile_config)
    host_name = Path(args.weft_host).name
    if host_name != args.weft_host or not re.fullmatch(r"[A-Za-z0-9_.-]+", host_name):
        raise ValueError("Weft host must be a simple configured alias")
    host_config_source = PRODUCTION_PROFILE / "config" / "weft" / "hosts" / (host_name + ".yaml")
    host_config_target = profile_root / "config" / "weft" / "hosts" / (host_name + ".yaml")
    host_config_target.parent.mkdir(parents=True, mode=0o700)
    host_config_target.write_bytes(host_config_source.read_bytes())
    host_config_target.chmod(0o600)

    config_args = argparse.Namespace(
        config=args.config,
        node_id=args.node_id,
        weft_host=args.weft_host,
        weft_binary=args.weft_binary,
        profile_root=profile_root,
        ssh_wrapper_dir=args.ssh_wrapper_dir,
        sshpass_bin=args.sshpass_bin,
    )
    config, config_path = temporary_config(config_args, root)
    config["weft"]["home"] = str(HOME)
    config["weft"]["state_home"] = str(PRODUCTION_PROFILE / "state")
    config["weft"]["cache_home"] = str(PRODUCTION_PROFILE / "cache")
    config_path.write_text(json.dumps(config), encoding="utf-8")
    config_path.chmod(0o600)
    socket_path = root / "api.sock"
    environment = os.environ.copy()
    environment["MULTISERVER_SSHPASS_BIN"] = str(args.sshpass_bin.expanduser())
    environment["MULTISERVER_CONFIG"] = str(config_path)
    api_process = start_api_process(config_path, socket_path, environment, repository)
    try:
        submitted = request_json(socket_path, "POST", "/api/jobs", {
            "name": "weft-outage-recovery-smoke",
            "command": [
                "python3", "-c",
                "import time; from pathlib import Path; time.sleep(5); "
                "Path('result.txt').write_text('researchhub-weft-api-smoke-ok\\n')",
            ],
            "working_directory": str(project),
            "project": "multiserver-weft-outage-" + root.name[-8:],
            "outputs": ["result.txt"],
            "resources": {"cpu_count": 1, "ram_mib": 256},
        })
        failed_id = submitted["job_id"]

        set_profile_endpoint(profile_config, UNREACHABLE_ENDPOINT)
        status, failure = request_response(
            socket_path, "POST", "/api/jobs/run-next",
        )
        failed_job = JobQueue(config["task_database"]).get(failed_id)
        if status < 500:
            raise RuntimeError(
                f"Expected Weft submission failure during object-store outage, got HTTP {status}: {failure}"
            )
        if failed_job["state"] != "failed" or failed_job.get("backend_job_id"):
            raise RuntimeError("The failed Weft launch was not recorded as a terminal failed attempt")
        if JobQueue(config["task_database"]).reservation(failed_id) is not None:
            raise RuntimeError("Failed Weft launch left a resource reservation behind")

        set_profile_endpoint(profile_config, canonical_endpoint)
        retried = request_json(
            socket_path, "POST", "/api/jobs/" + failed_id + "/retry",
        )
        retry_id = retried["job_id"]
        started = request_json(socket_path, "POST", "/api/jobs/run-next")
        if started.get("job_id") != retry_id or started.get("state") != "running":
            raise RuntimeError("ResearchHub did not start the retried job after storage recovery")

        deadline = time.monotonic() + args.timeout_seconds
        while time.monotonic() < deadline:
            job = request_json(socket_path, "GET", "/api/jobs/" + retry_id)
            if job["state"] in ("failed", "cancelled"):
                raise RuntimeError("Recovered Weft job ended " + job["state"])
            if job["state"] == "succeeded" and job.get("artifact_archive_status") == "uploaded":
                break
            time.sleep(1)
        else:
            raise TimeoutError("Retried Weft job did not archive before the timeout")

        project_id = "multiserver-weft-outage-" + root.name[-8:]
        records = AssetRegistry(config["task_database"]).search(
            project_id=project_id, experiment_id="job-" + retry_id,
        )
        if len(records) != 1:
            raise RuntimeError("Expected one registered output after retry")
        record = records[0]
        archived = Path(record["canonical_path"])
        expected = "researchhub-weft-api-smoke-ok\n"
        if not archived.is_file() or archived.read_text(encoding="utf-8") != expected:
            raise RuntimeError("The retried output content does not match the expected result")
        if (
            AssetRegistry.checksum(archived) != record["sha256"]
            or record["verification_status"] != "verified"
        ):
            raise RuntimeError("The retried output failed registry verification")
        if JobQueue(config["task_database"]).reservation(retry_id) is not None:
            raise RuntimeError("The successful retry left a resource reservation behind")

        weft_job_number = int(job["backend_job_id"][2:])
        weft_database = PRODUCTION_PROFILE / "state" / "weft" / "jobs.db"
        with sqlite3.connect(weft_database) as connection:
            isolated_job = connection.execute(
                "SELECT project FROM jobs WHERE id=?", (weft_job_number,),
            ).fetchone()
        if isolated_job is None or isolated_job[0] != project_id:
            raise RuntimeError("The retry was recorded outside its isolated Weft database")

        print(json.dumps({
            "failed_job_id": failed_id,
            "failure_http_status": status,
            "failed_job_state": failed_job["state"],
            "failed_job_backend_id": failed_job.get("backend_job_id"),
            "retry_job_id": retry_id,
            "retry_backend_job_id": job["backend_job_id"],
            "retry_final_state": job["state"],
            "artifact_archive_status": job["artifact_archive_status"],
            "asset_size_bytes": record["size_bytes"],
            "asset_sha256": record["sha256"],
        }, sort_keys=True))
    finally:
        if profile_config.is_file():
            set_profile_endpoint(profile_config, canonical_endpoint)
        if api_process is not None:
            stop_process(api_process)

    remove_remote_working_directory(args, project)
    shutil.rmtree(root)
    print("SMOKE_TEMP_CLEANED")


if __name__ == "__main__":
    main()
