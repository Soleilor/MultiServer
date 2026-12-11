"""Inventory servers, fetch versioned assets, and publish experiment results."""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import socket
import subprocess
import sys
import tempfile

import getpass
import yaml

from .endpoint import digest, dispatch, resolve_file
from .jobs import JobQueue


ENDPOINT_SOURCE = Path(__file__).with_name("endpoint.py")
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
SHA256 = re.compile(r"[0-9a-f]{64}")


def identifier(value):
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise ValueError(f"Invalid identifier or SSH alias: {value!r}")
    return value


def absolute_path(value):
    path = Path(value)
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError(f"Expected an absolute path without traversal: {value}")
    return path


def run_ssh(host, remote_command, password=None, input_data=None):
    alias = identifier(host)
    if password is None:
        command = [
            "ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8",
            alias, remote_command,
        ]
        return subprocess.run(
            command, check=True, text=True, capture_output=True, input=input_data,
            timeout=25,
        ).stdout
    command = [
        "ssh", "-o", "ConnectTimeout=8",
        "-o", "PreferredAuthentications=password,keyboard-interactive",
        "-o", "PubkeyAuthentication=no", alias, remote_command,
    ]
    environment = os.environ.copy()
    environment["SSHPASS"] = password
    process = subprocess.run(
        ["sshpass", "-e", *command],
        check=False, text=True, capture_output=True, env=environment, input=input_data,
        timeout=25,
    )
    if process.returncode:
        raise RuntimeError(
            f"SSH failed for {alias} with exit status {process.returncode}: "
            f"{process.stderr.strip()}"
        )
    return process.stdout


def call_endpoint(host, operation, password=None, **data):
    if host is None:
        return dispatch(operation, data)
    encoded_source = base64.b64encode(ENDPOINT_SOURCE.read_bytes()).decode("ascii")
    command = shlex.join([
        "python3", "-c",
        f'import base64;exec(base64.b64decode("{encoded_source}"))',
        operation,
    ])
    output = run_ssh(host, command, password=password, input_data=json.dumps(data))
    return json.loads(output)


def transfer(source, target, *, host=None, upload=False, resume=False, password=None):
    command = ["rsync"]
    if resume:
        command += ["--partial", "--checksum"]
    if host is not None:
        command += ["--protect-args", "-e", "ssh -o ConnectTimeout=8"]
        alias = identifier(host)
        if upload:
            target = f"{alias}:{target}"
        else:
            source = f"{alias}:{source}"
    # Keep stdout available for the CLI's JSON result.
    args = [*command, "--", str(source), str(target)]
    if password is None:
        subprocess.run(args, check=True, stdout=sys.stderr)
    else:
        # rsync invokes SSH itself, so pass the password only through sshpass's
        # inherited environment rather than putting it in argv or a config file.
        environment = os.environ.copy()
        environment["SSHPASS"] = password
        environment["RSYNC_RSH"] = "sshpass -e ssh -o ConnectTimeout=8"
        subprocess.run(args, check=True, stdout=sys.stderr, env=environment)


def audit(config, password=None):
    def inspect(item):
        node_id, node = item
        try:
            roots = [str(absolute_path(path)) for path in node["audit_paths"]]
            usage = [str(absolute_path(path)) for path in node.get("usage_paths", [])]
            return node_id, call_endpoint(
                node.get("ssh_host"), "inventory", password=password, roots=roots, usage_paths=usage
            )
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
            return node_id, {"error": str(exc)}

    with ThreadPoolExecutor(max_workers=4) as pool:
        return dict(pool.map(inspect, config["nodes"].items()))


def cluster_status(config, password=None):
    def inspect(item):
        node_id, node = item
        try:
            roots = [str(absolute_path(path)) for path in node["audit_paths"]]
            result = call_endpoint(
                node.get("ssh_host"), "telemetry", password=password, roots=roots
            )
            result["node_id"] = node_id
            result["status"] = "online"
            return node_id, result
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
            return node_id, {"node_id": node_id, "status": "offline", "error": str(exc)}

    with ThreadPoolExecutor(max_workers=4) as pool:
        return dict(pool.map(inspect, config["nodes"].items()))


def node_for_job(config, job):
    node = config["nodes"].get(job["assigned_node"])
    if node is None or not node.get("ssh_host"):
        raise ValueError(f"No SSH host configured for assigned node {job['assigned_node']}")
    return node


def run_next_job(config, queue, password=None):
    job = queue.reserve_next(cluster_status(config, password=password))
    if job is None:
        return {"status": "no_feasible_job"}
    spec = job["spec"]
    node = config["nodes"][job["assigned_node"]]
    state_dir = node.get("worker_state_dir", "~/.local/state/multiserver/jobs")
    remote = None
    try:
        remote = call_endpoint(
            node["ssh_host"], "launch_job", password=password,
            job_id=job["job_id"], command=spec.get("command"),
            working_directory=spec.get("working_directory"), env=spec.get("env", {}),
            state_dir=state_dir, gpu_indices=job.get("reserved_gpu_indices", []),
        )
        return queue.start(
            job["job_id"], job["assigned_node"], remote["worker_pid"],
            remote["state_path"], remote["log_path"],
        )
    except Exception as exc:
        if remote is not None and remote.get("worker_pid"):
            try:
                call_endpoint(
                    node["ssh_host"], "cancel_job", password=password,
                    state_path=remote["state_path"],
                )
            except Exception:
                pass
        queue.fail_launch(job["job_id"], str(exc))
        raise


def refresh_job(config, queue, job, password=None):
    if job["state"] != "running":
        return job
    node = node_for_job(config, job)
    remote = call_endpoint(
        node["ssh_host"], "job_status", password=password,
        state_path=job["remote_state_path"],
    )
    if remote.get("status") in ("succeeded", "failed", "cancelled"):
        return queue.finish(job["job_id"], remote["status"])
    if remote.get("status") == "stale":
        return queue.finish(job["job_id"], "failed", error="Worker disappeared before recording a terminal state")
    job["remote"] = remote
    return job


def fetch(config, asset_id, cache, password=None):
    asset = config["assets"][identifier(asset_id)]
    checksum = asset["sha256"]
    if not SHA256.fullmatch(checksum):
        raise ValueError(f"Invalid SHA-256 for {asset_id}")
    remote_path = absolute_path(asset["path"])
    target = cache.resolve() / checksum / remote_path.name
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists() and digest(target) == checksum:
        return {"asset_id": asset_id, "path": str(target), "cached": True}

    fd, filename = tempfile.mkstemp(dir=target.parent, prefix=".download-")
    os.close(fd)
    temporary = Path(filename)
    try:
        transfer(remote_path, temporary, host=config["storage"].get("ssh_host"), password=password)
        if digest(temporary) != checksum:
            raise ValueError(f"Downloaded asset checksum does not match: {asset_id}")
        temporary.replace(target)
    finally:
        temporary.unlink(missing_ok=True)
    return {"asset_id": asset_id, "path": str(target), "cached": False}


def make_manifest(run_id, source, spec):
    metadata = spec["metadata"]
    if not isinstance(metadata, dict):
        raise ValueError("metadata must be a JSON object")
    outputs = spec["outputs"]
    if not isinstance(outputs, list) or not outputs:
        raise ValueError("outputs must be a non-empty list of relative file paths")
    files = []
    for relative in sorted(set(outputs)):
        path = resolve_file(source, relative)
        normalized = path.relative_to(source)
        if normalized.parts[0].startswith(".") or normalized.parts[0] == "manifest.json":
            raise ValueError(f"Reserved archive path: {relative}")
        if relative != normalized.as_posix():
            raise ValueError(f"Use a normalized relative path: {relative}")
        files.append({"path": relative, "bytes": path.stat().st_size, "sha256": digest(path)})
    return {"version": 1, "run_id": run_id, "metadata": metadata, "files": files}


@contextmanager
def run_lock(cache, run_id):
    cache.mkdir(parents=True, exist_ok=True)
    lock = cache / f"{run_id}.lock"
    try:
        lock.mkdir()
    except FileExistsError as exc:
        raise ValueError(f"Publish already active or interrupted: {lock}") from exc
    try:
        yield
    finally:
        lock.rmdir()


def publish(config, run_id, source, spec, lock_dir, password=None):
    run_id = identifier(run_id)
    source = source.resolve(strict=True)
    archive = config["storage"]
    root = str(absolute_path(archive["root"]))
    host = archive.get("ssh_host")
    manifest = make_manifest(run_id, source, spec)
    worker_source = json.dumps([socket.gethostname(), os.getuid(), str(source)])
    stage_key = hashlib.sha256(worker_source.encode()).hexdigest()
    params = {"root": root, "run_id": run_id, "manifest": manifest, "stage_key": stage_key}
    with run_lock(lock_dir, run_id):
        if call_endpoint(host, "status", password=password, **params):
            return {"run_id": run_id, "path": str(Path(root) / "runs" / run_id), "existing": True}
        stage = Path(call_endpoint(host, "prepare", password=password, **params))
        for entry in manifest["files"]:
            relative = entry["path"]
            transfer(source / relative, stage / relative, host=host, upload=True, resume=True, password=password)
        destination = call_endpoint(host, "commit", password=password, **params)
    return {"run_id": run_id, "path": destination, "existing": False}


def parser():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--config", type=Path, required=True)
    cli.add_argument("--password-auth", action="store_true", help="prompt locally for an SSH password")
    commands = cli.add_subparsers(dest="command", required=True)
    cluster = commands.add_parser("cluster", help="inspect registered compute nodes")
    cluster_commands = cluster.add_subparsers(dest="cluster_command", required=True)
    cluster_commands.add_parser("status", help="read live CPU, memory, GPU and disk status")
    jobs = commands.add_parser("jobs", help="submit and inspect persistent experiment jobs")
    job_commands = jobs.add_subparsers(dest="jobs_command", required=True)
    submit = job_commands.add_parser("submit", help="submit a YAML experiment specification")
    submit.add_argument("spec", type=Path)
    listing = job_commands.add_parser("list", help="list persisted jobs")
    listing.add_argument("--state", choices=("queued", "running", "succeeded", "failed", "cancelled"))
    listing.add_argument("--limit", type=int, default=100)
    status = job_commands.add_parser("status", help="show one job")
    status.add_argument("job_id")
    cancel = job_commands.add_parser("cancel", help="cancel a queued job")
    cancel.add_argument("job_id")
    retry = job_commands.add_parser("retry", help="create a new queued attempt from a failed job")
    retry.add_argument("job_id")
    job_commands.add_parser("schedule", help="reserve resources for the oldest feasible queued job")
    job_commands.add_parser("run-next", help="reserve resources and launch one experiment remotely")
    logs = job_commands.add_parser("logs", help="read the latest remote job log output")
    logs.add_argument("job_id")
    commands.add_parser("audit", help="list disk and inode capacity at configured paths")
    asset = commands.add_parser("fetch", help="download and verify a registered asset")
    asset.add_argument("asset_id")
    asset.add_argument("--cache", type=Path, required=True)
    archive = commands.add_parser("publish", help="publish an explicit list of result files")
    archive.add_argument("run_id")
    archive.add_argument("source", type=Path)
    archive.add_argument("spec", type=Path)
    check = commands.add_parser("verify", help="recheck a published archive")
    check.add_argument("run_id")
    return cli


def main():
    args = parser().parse_args()
    try:
        config = json.loads(args.config.read_text())
        password = getpass.getpass("SSH password (used in memory only): ") if args.password_auth else None
        database = config.get("task_database", str(Path.home() / ".local" / "share" / "multiserver" / "jobs.sqlite3"))
        queue = JobQueue(database)
        if args.command == "jobs":
            if args.jobs_command == "submit":
                spec = yaml.safe_load(args.spec.read_text())
                result = queue.submit(spec)
            elif args.jobs_command == "list":
                result = queue.list(state=args.state, limit=args.limit)
            elif args.jobs_command == "status":
                result = refresh_job(config, queue, queue.get(args.job_id), password=password)
            elif args.jobs_command == "cancel":
                existing = queue.get(args.job_id)
                if existing["state"] == "running":
                    node = node_for_job(config, existing)
                    result = call_endpoint(
                        node["ssh_host"], "cancel_job", password=password,
                        state_path=existing["remote_state_path"],
                    )
                else:
                    result = queue.cancel(args.job_id)
            elif args.jobs_command == "retry":
                result = queue.retry(args.job_id)
            elif args.jobs_command == "logs":
                existing = queue.get(args.job_id)
                node = node_for_job(config, existing)
                result = call_endpoint(
                    node["ssh_host"], "job_logs", password=password,
                    log_path=existing["log_path"],
                )
            elif args.jobs_command == "run-next":
                result = run_next_job(config, queue, password=password)
            else:
                cluster = cluster_status(config, password=password)
                result = queue.reserve_next(cluster)
        elif args.command == "cluster":
            result = cluster_status(config, password=password)
        elif args.command == "audit":
            result = audit(config, password=password)
        elif args.command == "fetch":
            result = fetch(config, args.asset_id, args.cache, password=password)
        elif args.command == "publish":
            lock_dir = Path.home() / ".cache" / "multiserver" / "locks"
            result = publish(config, args.run_id, args.source, json.loads(args.spec.read_text()), lock_dir, password=password)
        else:
            archive = config["storage"]
            result = call_endpoint(
                archive.get("ssh_host"), "verify", password=password,
                root=str(absolute_path(archive["root"])), run_id=identifier(args.run_id),
            )
        print(json.dumps(result, ensure_ascii=False, indent=2))
        if args.command == "cluster" and any(
            node.get("status") != "online" for node in result.values()
        ):
            return 1
        if args.command == "audit" and any(
            isinstance(node, dict) or any("error" in path for path in node)
            for node in result.values()
        ):
            return 1
        return 0
    except (OSError, TypeError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f"multiserver: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
