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
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import urlopen

import getpass
import yaml

from .endpoint import digest, dispatch, resolve_file
from .assets import AssetRegistry
from .jobs import JobQueue
from .experiments import compare_experiments
from .lifecycle import CleanupManager
from .projects import list_projects
from .sweeps import expand_parameter_sweep
from .weft_backend import WeftBackend
from .node_registry import NodeRegistry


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


def run_ssh(host, remote_command, password=None, input_data=None, timeout=25):
    alias = identifier(host)
    if password is None:
        command = [
            "ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8",
            alias, remote_command,
        ]
        return subprocess.run(
            command, check=True, text=True, capture_output=True, input=input_data,
            timeout=timeout,
        ).stdout
    sshpass = shutil.which("sshpass") or os.environ.get("MULTISERVER_SSHPASS_BIN")
    if not sshpass or not Path(sshpass).is_file():
        raise RuntimeError("Password SSH requires the local sshpass executable")
    command = [
        "ssh", "-o", "ConnectTimeout=8",
        "-o", "PreferredAuthentications=password,keyboard-interactive",
        "-o", "PubkeyAuthentication=no", alias, remote_command,
    ]
    environment = os.environ.copy()
    environment["SSHPASS"] = password
    process = subprocess.run(
        [sshpass, "-e", *command],
        check=False, text=True, capture_output=True, env=environment, input=input_data,
        timeout=timeout,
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
        if password is None:
            remote_shell = "ssh -o ConnectTimeout=8"
        else:
            sshpass = shutil.which("sshpass") or os.environ.get("MULTISERVER_SSHPASS_BIN")
            if not sshpass:
                raise RuntimeError("Password rsync requires the local sshpass executable")
            remote_shell = shlex.join([sshpass, "-e", "ssh", "-o", "ConnectTimeout=8"])
        command += ["-e", remote_shell]
        alias = identifier(host)
        if upload:
            target = f"{alias}:{shlex.quote(str(target))}"
        else:
            source = f"{alias}:{shlex.quote(str(source))}"
    # Keep stdout available for the CLI's JSON result.
    args = [*command, "--", str(source), str(target)]
    if password is None:
        subprocess.run(args, check=True, stdout=sys.stderr)
    else:
        # rsync invokes SSH itself, so pass the password only through sshpass's
        # inherited environment rather than putting it in argv or a config file.
        environment = os.environ.copy()
        environment["SSHPASS"] = password
        sshpass = shutil.which("sshpass") or environment.get("MULTISERVER_SSHPASS_BIN")
        if not sshpass:
            raise RuntimeError("Password rsync requires the local sshpass executable")
        environment["SSHPASS"] = password
        subprocess.run(args, check=True, stdout=sys.stderr, env=environment)


def active_nodes(config):
    return {node_id: node for node_id, node in config.get("nodes", {}).items()
            if node.get("enabled", True)}


def audit(config, password=None):
    nodes = active_nodes(config)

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
        return dict(pool.map(inspect, nodes.items()))


def worker_cache_inventory(config, password=None):
    days = int(config.get("cleanup_retention_days", 30))
    if days < 1:
        raise ValueError("cleanup retention_days must be at least one")
    scanned_at = time.time()
    nodes = active_nodes(config)

    def inspect(item):
        node_id, node = item
        root = node.get("worker_asset_cache", "~/.cache/multiserver/assets")
        try:
            report = call_endpoint(
                node.get("ssh_host"), "cache_inventory", password=password,
                root=root, cutoff=scanned_at - days * 86400,
            )
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
            report = {"root": root, "status": "error", "error_type": type(exc).__name__}
        return node_id, report

    with ThreadPoolExecutor(max_workers=4) as pool:
        nodes = dict(pool.map(inspect, nodes.items()))
    return {"scanned_at": scanned_at, "retention_days": days, "nodes": nodes}


def cluster_status(config, password=None):
    nodes = active_nodes(config)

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
        return dict(pool.map(inspect, nodes.items()))


def node_for_job(config, job):
    node = config["nodes"].get(job["assigned_node"])
    if node is None or not node.get("ssh_host"):
        raise ValueError(f"No SSH host configured for assigned node {job['assigned_node']}")
    return node


def prepare_worker_inputs(config, node, spec, password=None):
    launcher = node.get("worker_fetch_launcher")
    resident = config.get("input_locations", {})
    assets = list(dict.fromkeys(asset for asset in spec.get("inputs", []) if asset not in resident))
    if not launcher or not assets:
        return {}

    worker = """
import json, os, subprocess, sys
from pathlib import Path
request = json.load(sys.stdin)
launcher = Path(request['launcher']).expanduser()
cache = Path(request['cache']).expanduser()
env = dict(os.environ)
if request['password'] is not None:
    env['MULTISERVER_SSH_PASSWORD'] = request['password']
paths = {}
for asset in request['assets']:
    result = subprocess.run([str(launcher), asset, '--cache', str(cache)],
                            env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.DEVNULL, universal_newlines=True)
    if result.returncode:
        sys.exit('Could not fetch input asset ' + asset)
    row = json.loads(result.stdout)
    path = Path(row['path']).resolve(strict=True)
    if row['asset_id'] != asset or cache.resolve() not in path.parents or not path.is_file():
        sys.exit('Invalid cache path for input asset ' + asset)
    paths[asset] = str(path)
print(json.dumps(paths))
"""
    # Send the SSH credential only to the prefetch process, over SSH stdin.
    # It must not end up in the job specification, launch payload, or job logs.
    request = {
        "launcher": launcher,
        "cache": node.get("worker_asset_cache", "~/.cache/multiserver/assets"),
        "assets": [identifier(asset) for asset in assets],
        "password": password,
    }
    try:
        output = run_ssh(
            node["ssh_host"], shlex.join(["python3", "-c", worker]),
            password=password, input_data=json.dumps(request), timeout=3600,
        )
        paths = json.loads(output)
        if not isinstance(paths, dict) or set(paths) != set(assets) or not all(
            isinstance(path, str) and Path(path).is_absolute() for path in paths.values()
        ):
            raise ValueError("Invalid response from the worker asset cache")
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        raise RuntimeError("Worker input prefetch failed for " + ", ".join(assets)) from None
    return paths


def run_next_job(config, queue, password=None):
    job = queue.reserve_next(
        cluster_status(config, password=password), config.get("input_locations"),
    )
    if job is None:
        return {"status": "no_feasible_job"}
    spec = job["spec"]
    node = config["nodes"][job["assigned_node"]]
    if config.get("scheduler", {}).get("backend", "ssh") == "weft":
        backend = WeftBackend(config, password=password)
        remote = None
        try:
            host = node.get("weft_host") or node.get("ssh_host")
            if not host:
                raise ValueError(f"No Weft host configured for node {job['assigned_node']}")
            if spec.get("git_revision"):
                ssh_host = node.get("ssh_host") or host
                call_endpoint(
                    ssh_host, "verify_git_revision", password=password,
                    working_directory=spec.get("working_directory"),
                    git_revision=spec["git_revision"],
                )
            remote = backend.submit(
                spec, host, job["job_id"],
                gpu_indices=job.get("reserved_gpu_indices", []),
            )
            remote_job_id = remote["job_id"]
            return queue.start(
                job["job_id"], job["assigned_node"], None,
                "weft:" + remote_job_id, None,
                execution_backend="weft", backend_job_id=remote_job_id,
                backend_source_pin=remote.get("source_pin"),
            )
        except Exception as exc:
            if remote and remote.get("job_id"):
                try:
                    backend.cancel(remote["job_id"])
                except Exception:
                    pass
            queue.fail_launch(job["job_id"], str(exc))
            raise
    state_dir = node.get("worker_state_dir", "~/.local/state/multiserver/jobs")
    remote = None
    try:
        paths = prepare_worker_inputs(config, node, spec, password=password)
        env = dict(spec.get("env", {}))
        if paths:
            env["MULTISERVER_INPUTS_JSON"] = json.dumps(paths)
        remote = call_endpoint(
            node["ssh_host"], "launch_job", password=password,
            job_id=job["job_id"], command=spec.get("command"),
            working_directory=spec.get("working_directory"), env=env,
            state_dir=state_dir, gpu_indices=job.get("reserved_gpu_indices", []),
            git_revision=spec.get("git_revision"),
        )
        return queue.start(
            job["job_id"], job["assigned_node"], remote["worker_pid"],
            remote["state_path"], remote["log_path"],
            execution_working_directory=remote.get("execution_working_directory"),
            source_snapshot_path=remote.get("source_snapshot_path"),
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


def scheduler_loop(config, database, interval=20, password=None, stop_when_idle=False, config_path=None):
    if interval < 1:
        raise ValueError("scheduler interval must be at least one second")
    queue = JobQueue(database)
    previous_node_registry = None
    while True:
        if config_path is not None:
            try:
                latest_config = json.loads(Path(config_path).read_text())
                if not isinstance(latest_config, dict):
                    raise ValueError("Cluster configuration must be a JSON object")
                latest_nodes = latest_config.get("nodes", {})
                if not isinstance(latest_nodes, dict):
                    raise ValueError("Cluster nodes must be a JSON object")
                node_registry = json.dumps(latest_nodes, sort_keys=True, separators=(",", ":"))
                if node_registry != previous_node_registry:
                    event = "node_registry_loaded" if previous_node_registry is None else "node_registry_reloaded"
                    enabled_nodes = sorted(
                        node_id for node_id, node in latest_nodes.items()
                        if node.get("enabled", True)
                    )
                    print(json.dumps({
                        "event": event,
                        "enabled_nodes": enabled_nodes,
                    }, ensure_ascii=False), flush=True)
                    previous_node_registry = node_registry
                config.clear()
                config.update(latest_config)
            except (OSError, ValueError) as exc:
                print(json.dumps({"event": "config_reload_error", "error": str(exc)}, ensure_ascii=False), file=sys.stderr, flush=True)
                time.sleep(interval)
                continue
        for job in queue.list(limit=100):
            if job["state"] == "running" or job["state"] == "succeeded":
                refresh_job(config, queue, job, password=password)
        try:
            started = run_next_job(config, queue, password=password)
            if started.get("state") == "running":
                print(json.dumps({"event": "job_started", "job_id": started["job_id"], "node": started["assigned_node"]}), flush=True)
                continue
            if stop_when_idle:
                return started
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            print(json.dumps({"event": "scheduler_error", "error": str(exc)}, ensure_ascii=False), file=sys.stderr, flush=True)
        time.sleep(interval)


def refresh_job(config, queue, job, password=None):
    if job["state"] == "running":
        if job.get("execution_backend") == "weft":
            remote = WeftBackend(config, password=password).status(job["backend_job_id"])
            status = str(remote.get("status", "")).lower()
            terminal_states = {
                "completed": "succeeded", "succeeded": "succeeded",
                "failed": "failed", "dead": "failed", "killed": "failed",
                "canceled": "cancelled", "cancelled": "cancelled",
            }
            terminal_state = terminal_states.get(status)
            if terminal_state:
                job = queue.finish(job["job_id"], terminal_state)
            else:
                job["remote"] = remote
                return job
        else:
            node = node_for_job(config, job)
            remote = call_endpoint(
                node["ssh_host"], "job_status", password=password,
                state_path=job["remote_state_path"],
            )
            if remote.get("status") in ("succeeded", "failed", "cancelled"):
                job = queue.finish(job["job_id"], remote["status"])
            elif remote.get("status") == "stale":
                return queue.finish(
                    job["job_id"], "failed",
                    error="Worker disappeared before recording a terminal state",
                )
            else:
                job["remote"] = remote
                return job
    if job["state"] == "succeeded" and job["spec"].get("outputs"):
        if job.get("artifact_archive_status") != "uploaded":
            try:
                claimed = queue.claim_artifact_archive(job["job_id"])
                if claimed:
                    job = archive_job_outputs(config, queue, job, password=password, claimed=True)
                else:
                    job = queue.get(job["job_id"])
            except Exception as exc:
                job = queue.set_artifact_archive(
                    job["job_id"], "failed", error=str(exc)
                )
    snapshot_ready_for_cleanup = (
        job["state"] == "succeeded"
        and job.get("source_snapshot_path")
        and (not job["spec"].get("outputs") or job.get("artifact_archive_status") == "uploaded")
        and job.get("source_snapshot_status") != "cleaned"
    )
    if snapshot_ready_for_cleanup:
        try:
            node = node_for_job(config, job)
            call_endpoint(
                node["ssh_host"], "cleanup_git_snapshot", password=password,
                job_id=job["job_id"], state_dir=str(Path(job["remote_state_path"]).parent),
                state_path=job["remote_state_path"],
            )
            job = queue.set_source_snapshot_status(job["job_id"], "cleaned")
        except Exception as exc:
            job = queue.set_source_snapshot_status(
                job["job_id"], "cleanup_failed", error=str(exc),
            )
    return job


def archive_job_outputs(config, queue, job, password=None, claimed=False):
    spec = job["spec"]
    outputs = spec.get("outputs", [])
    if not outputs:
        return queue.set_artifact_archive(job["job_id"], "not_requested")
    node = node_for_job(config, job)
    working_directory = job.get("execution_working_directory") or spec.get("working_directory")
    if not working_directory or not Path(working_directory).is_absolute():
        raise ValueError("Artifact upload requires an absolute working_directory")
    run_id = "job-" + job["job_id"]
    if not claimed and not queue.claim_artifact_archive(job["job_id"]):
        return queue.get(job["job_id"])
    queue.set_artifact_archive(job["job_id"], "uploading", run_id=run_id)
    with tempfile.TemporaryDirectory(prefix="multiserver-job-archive-") as directory:
        local_root = Path(directory)
        for relative in outputs:
            destination = local_root / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            if job.get("execution_backend") == "weft":
                WeftBackend(config, password=password).fetch_artifact(
                    job["backend_job_id"], relative, destination,
                )
            else:
                remote_info = call_endpoint(
                    node["ssh_host"], "inspect_job_output", password=password,
                    working_directory=working_directory, relative_path=relative,
                )
                transfer(
                    Path(remote_info["path"]), destination, host=node["ssh_host"],
                    password=password,
                )
                if destination.stat().st_size != remote_info["size_bytes"]:
                    raise ValueError("Output size changed during transfer: " + relative)
                if digest(destination) != remote_info["sha256"]:
                    raise ValueError("Output checksum mismatch after transfer: " + relative)
            if not destination.is_file():
                raise ValueError("Archived output is missing after transfer: " + relative)
        metadata = {
            "project_id": spec.get("project"),
            "git_revision": spec.get("git_revision"),
            "seed": spec.get("seed"),
            "input_assets": spec.get("inputs", []),
            "dataset_version": spec.get("dataset_version"),
            "job_id": job["job_id"],
            "execution_backend": job.get("execution_backend", "ssh"),
            "execution_source_pin": job.get("backend_source_pin"),
        }
        lock_dir = Path.home() / ".cache" / "multiserver" / "locks"
        publish(
            config, run_id, local_root,
            {"metadata": metadata, "outputs": outputs},
            lock_dir, password=password,
        )
    return queue.set_artifact_archive(job["job_id"], "uploaded", run_id=run_id)


def lookup_remote_asset(registry_url, asset_id):
    base = urlsplit(registry_url)
    if base.scheme not in ("http", "https") or not base.hostname or (
        base.username is not None or base.password is not None or base.query or base.fragment
    ):
        raise ValueError("asset_registry_url must be an HTTP(S) service URL without credentials")
    url = registry_url.rstrip("/") + "/api/assets/" + identifier(asset_id)
    try:
        with urlopen(url, timeout=8) as response:
            payload = response.read(65537)
    except HTTPError as exc:
        if exc.code == 404:
            raise ValueError(f"Unknown asset ID: {asset_id}") from exc
        raise
    if len(payload) > 65536:
        raise ValueError("Asset registry response is too large")
    record = json.loads(payload)
    if not isinstance(record, dict) or record.get("asset_id") != asset_id or any(
        not isinstance(record.get(key), str) for key in ("canonical_path", "sha256", "verification_status")
    ):
        raise ValueError(f"Invalid asset registry record: {asset_id}")
    return record


def fetch(config, asset_id, cache, password=None, registry=None):
    asset_id = identifier(asset_id)
    asset = config.get("assets", {}).get(asset_id)
    registered = asset is None
    if registered:
        registry_url = config.get("asset_registry_url")
        if registry_url:
            record = lookup_remote_asset(registry_url, asset_id)
        elif registry is not None:
            record = registry.get(asset_id)
        else:
            raise ValueError(f"Unknown asset ID: {asset_id}")
        if record["verification_status"] != "verified":
            raise ValueError(f"Asset has not been verified: {asset_id}")
        canonical = absolute_path(record["canonical_path"])
        root = absolute_path(config["storage"]["root"])
        if canonical == root or root not in canonical.parents:
            raise ValueError(f"Registered asset is outside the storage root: {asset_id}")
        asset = {"path": str(canonical), "sha256": record["sha256"]}
    checksum = asset["sha256"]
    if not SHA256.fullmatch(checksum):
        raise ValueError(f"Invalid SHA-256 for {asset_id}")
    remote_path = absolute_path(asset["path"])
    target = cache.resolve() / checksum / remote_path.name
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists() and digest(target) == checksum:
        return {"asset_id": asset_id, "path": str(target), "cached": True}

    if registered:
        info = call_endpoint(
            config["storage"].get("ssh_host"), "inspect_job_output", password=password,
            working_directory=str(root), relative_path=remote_path.relative_to(root).as_posix(),
        )
        if info["sha256"] != checksum:
            raise ValueError(f"Stored asset checksum does not match: {asset_id}")
        remote_path = Path(info["path"])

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
    def inspect(relative):
        path = resolve_file(source, relative)
        normalized = path.relative_to(source)
        if normalized.parts[0].startswith(".") or normalized.parts[0] == "manifest.json":
            raise ValueError(f"Reserved archive path: {relative}")
        if relative != normalized.as_posix():
            raise ValueError(f"Use a normalized relative path: {relative}")
        return {"path": relative, "bytes": path.stat().st_size, "sha256": digest(path)}

    with ThreadPoolExecutor(max_workers=4) as pool:
        files = list(pool.map(inspect, sorted(set(outputs))))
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
        existing = call_endpoint(host, "status", password=password, **params)
        if existing:
            destination = str(Path(root) / "runs" / run_id)
        else:
            stage = Path(call_endpoint(host, "prepare", password=password, **params))

            def upload(entry):
                relative = entry["path"]
                transfer(source / relative, stage / relative, host=host, upload=True, resume=True, password=password)

            with ThreadPoolExecutor(max_workers=4) as pool:
                list(pool.map(upload, manifest["files"]))
            destination = call_endpoint(host, "commit", password=password, **params)
    database = config.get("task_database", str(Path.home() / ".local" / "share" / "multiserver" / "jobs.sqlite3"))
    registry = AssetRegistry(database)
    metadata = spec.get("metadata", {})
    registered = []
    backup_results = []
    for entry in manifest["files"]:
        suffix = Path(entry["path"]).suffix.lower()
        asset_type = "checkpoint" if suffix in (".pt", ".pth", ".ckpt", ".safetensors") else "artifact"
        retention_class = metadata.get("retention_class", "standard")
        backup_status = "not_configured" if config.get("backup") else "not_required"
        backup = config.get("backup")
        backup_types = set((backup or {}).get("asset_types", ["checkpoint"]))
        should_backup = bool(backup) and (
            asset_type in backup_types or retention_class in (backup or {}).get(
                "retention_classes", ["critical", "publication"]
            )
        )
        if should_backup:
            try:
                backup_result = backup_asset(config, entry, run_id, password=password)
                backup_status = "verified"
                backup_results.append(backup_result)
            except Exception as exc:
                backup_status = "failed"
                backup_results.append({
                    "path": str(Path(root) / "runs" / run_id / entry["path"]),
                    "status": "failed", "error": str(exc),
                })
        asset = registry.register({
            "asset_type": asset_type,
            "project_id": metadata.get("project_id"),
            "experiment_id": run_id,
            "git_revision": metadata.get("git_revision"),
            "dataset_version": metadata.get("dataset_version"),
            "sha256": entry["sha256"],
            "size_bytes": entry["bytes"],
            "original_path": str(source / entry["path"]),
            "canonical_path": str(Path(root) / "runs" / run_id / entry["path"]),
            "dependencies": metadata.get("input_assets", []),
            "retention_class": retention_class,
            "backup_status": backup_status,
            "verification_status": "verified",
        })
        if asset["backup_status"] != backup_status:
            asset = registry.set_backup_status(asset["asset_id"], backup_status)
        registered.append(asset)
    return {
        "run_id": run_id, "path": destination, "existing": existing,
        "assets": registered, "backups": backup_results,
    }


def backup_asset(config, entry, run_id, password=None):
    backup = config["backup"]
    backup_host = backup.get("ssh_host")
    backup_root = str(absolute_path(backup["root"]))
    free = call_endpoint(
        backup_host, "inventory", password=password,
        roots=[backup_root], usage_paths=[]
    )[0]["available_bytes"]
    minimum_free = int(backup.get("minimum_free_bytes", 100 * 1024 ** 3))
    if free - entry["bytes"] < minimum_free:
        raise ValueError("Independent backup would reduce free space below the configured reserve")
    relative = "runs/{}/{}".format(run_id, entry["path"])
    paths = call_endpoint(
        backup_host, "prepare_backup_path", password=password,
        root=backup_root, relative_path=relative,
    )
    try:
        existing = call_endpoint(
            backup_host, "inspect_backup_file", password=password,
            root=backup_root, relative_path=relative,
        )
    except (ValueError, subprocess.SubprocessError, RuntimeError):
        existing = None
    if existing:
        if existing["size_bytes"] != entry["bytes"] or existing["sha256"] != entry["sha256"]:
            raise ValueError("Independent backup path already contains different content")
        return {"path": paths["path"], "status": "verified", "already_present": True}

    primary_source = Path(config["storage"]["root"]) / "runs" / run_id / entry["path"]
    primary_host = config["storage"].get("ssh_host")
    if primary_host:
        with tempfile.TemporaryDirectory(prefix="multiserver-backup-stage-") as directory:
            staged = Path(directory) / Path(entry["path"]).name
            transfer(primary_source, staged, host=primary_host, password=password)
            if staged.stat().st_size != entry["bytes"] or digest(staged) != entry["sha256"]:
                raise ValueError("Primary artifact checksum failed before independent backup")
            transfer(
                staged, Path(paths["partial_path"]), host=backup_host,
                upload=True, resume=True, password=password,
            )
    else:
        transfer(
            primary_source, Path(paths["partial_path"]), host=backup_host,
            upload=True, resume=True, password=password,
        )
    result = call_endpoint(
        backup_host, "commit_backup_file", password=password,
        root=backup_root, relative_path=relative,
        size_bytes=entry["bytes"], sha256=entry["sha256"],
    )
    return {"path": result["path"], "status": "verified", "already_present": result["already_present"]}


def parser():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--config", type=Path, required=True)
    cli.add_argument("--password-auth", action="store_true", help="prompt locally for an SSH password")
    commands = cli.add_subparsers(dest="command", required=True)
    cluster = commands.add_parser("cluster", help="inspect registered compute nodes")
    cluster_commands = cluster.add_subparsers(dest="cluster_command", required=True)
    cluster_commands.add_parser("status", help="read live CPU, memory, GPU and disk status")
    cluster_commands.add_parser("list", help="list configured and disabled nodes")
    add_node = cluster_commands.add_parser("add", help="register a worker node")
    add_node.add_argument("node_id")
    add_node.add_argument("--ssh-host", required=True)
    add_node.add_argument("--audit-path", action="append", required=True)
    add_node.add_argument("--usage-path", action="append", default=[])
    add_node.add_argument("--worker-state-dir")
    add_node.add_argument("--worker-asset-cache")
    add_node.add_argument("--worker-fetch-launcher")
    add_node.add_argument("--weft-host")
    remove_node = cluster_commands.add_parser("remove", help="deactivate a node after active jobs finish")
    remove_node.add_argument("node_id")
    enable_node = cluster_commands.add_parser("enable", help="reactivate a configured node")
    enable_node.add_argument("node_id")
    jobs = commands.add_parser("jobs", help="submit and inspect persistent experiment jobs")
    job_commands = jobs.add_subparsers(dest="jobs_command", required=True)
    submit = job_commands.add_parser("submit", help="submit a YAML experiment specification")
    submit.add_argument("spec", type=Path)
    sweep = job_commands.add_parser("sweep", help="expand a parameter grid into experiment jobs")
    sweep.add_argument("spec", type=Path)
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
    assets = commands.add_parser("assets", help="register, search and pin research assets")
    asset_commands = assets.add_subparsers(dest="assets_command", required=True)
    register = asset_commands.add_parser("register", help="register and hash a local asset")
    register.add_argument("path", type=Path)
    register.add_argument("--type", required=True)
    register.add_argument("--canonical-path")
    register.add_argument("--project")
    register.add_argument("--experiment")
    register.add_argument("--git-revision")
    register.add_argument("--dataset-version")
    register.add_argument("--retention-class", default="standard")
    search = asset_commands.add_parser("search", help="search the asset registry")
    search.add_argument("query", nargs="?")
    search.add_argument("--type")
    search.add_argument("--project")
    search.add_argument("--pinned", action="store_true", default=None)
    search.add_argument("--limit", type=int, default=100)
    pin = asset_commands.add_parser("pin", help="protect an asset from retention cleanup")
    pin.add_argument("asset_id")
    pin.add_argument("--unpin", action="store_true")
    projects = commands.add_parser("projects", help="list research projects")
    project_commands = projects.add_subparsers(dest="projects_command", required=True)
    project_commands.add_parser("list", help="list project IDs from experiments and assets")
    experiments = commands.add_parser("experiments", help="compare recorded experiments")
    experiment_commands = experiments.add_subparsers(dest="experiments_command", required=True)
    compare = experiment_commands.add_parser("compare", help="compare configs and registered metrics")
    compare.add_argument("experiment_ids", nargs="+", metavar="EXPERIMENT_ID")
    scheduler = commands.add_parser("scheduler", help="run the persistent job scheduler")
    scheduler_commands = scheduler.add_subparsers(dest="scheduler_command", required=True)
    scheduler_run = scheduler_commands.add_parser("run", help="continuously schedule feasible jobs")
    scheduler_run.add_argument("--interval", type=int, default=20)
    scheduler_run.add_argument("--once", action="store_true", help="run one scheduling pass and exit")
    storage = commands.add_parser("storage", help="audit and manage configured local caches")
    storage_commands = storage.add_subparsers(dest="storage_command", required=True)
    storage_commands.add_parser("cache-inventory", help="report worker cache usage and file age")
    cleanup = storage_commands.add_parser("cleanup", help="preview or apply an exact cache and expired snapshot cleanup manifest")
    cleanup_mode = cleanup.add_mutually_exclusive_group(required=True)
    cleanup_mode.add_argument("--dry-run", action="store_true")
    cleanup_mode.add_argument("--apply", metavar="PLAN_ID")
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
        password = os.environ.get("MULTISERVER_SSH_PASSWORD")
        if args.password_auth:
            password = getpass.getpass("SSH password (used in memory only): ")
        database = config.get("task_database", str(Path.home() / ".local" / "share" / "multiserver" / "jobs.sqlite3"))
        queue = JobQueue(database)
        registry = AssetRegistry(database)
        if args.command == "storage" and args.storage_command == "cache-inventory":
            result = worker_cache_inventory(config, password=password)
        elif args.command == "storage":
            if not config.get("managed_cache_roots") and not config.get("nodes"):
                raise ValueError("Configure managed_cache_roots or worker nodes before running cleanup")
            cleaner = CleanupManager(
                database, config.get("managed_cache_roots", []),
                config.get("cleanup_retention_days", 30), config.get("cleanup_plan_dir"),
                snapshot_config=config, password=password,
            )
            if args.dry_run:
                result = cleaner.preview()
            else:
                confirmation = input("Type DELETE {} to apply this exact manifest: ".format(args.apply))
                result = cleaner.apply(args.apply, confirmation)
        elif args.command == "projects":
            result = list_projects(queue, registry)
        elif args.command == "experiments":
            result = compare_experiments(args.experiment_ids, config, queue, registry)
        elif args.command == "scheduler":
            result = scheduler_loop(
                config, database, interval=args.interval, password=password,
                stop_when_idle=args.once, config_path=args.config,
            )
        elif args.command == "assets":
            if args.assets_command == "register":
                if args.path.is_symlink():
                    raise ValueError("Asset path must be a regular non-symlink file")
                path = args.path.resolve(strict=True)
                if not path.is_file():
                    raise ValueError("Asset path must be a regular non-symlink file")
                result = registry.register({
                    "asset_type": args.type, "project_id": args.project,
                    "experiment_id": args.experiment, "git_revision": args.git_revision,
                    "dataset_version": args.dataset_version,
                    "sha256": AssetRegistry.checksum(path), "size_bytes": path.stat().st_size,
                    "original_path": str(path),
                    "canonical_path": args.canonical_path or str(path),
                    "retention_class": args.retention_class,
                    "verification_status": "verified",
                })
            elif args.assets_command == "search":
                result = registry.search(
                    query=args.query, asset_type=args.type, project_id=args.project,
                    pinned=args.pinned, limit=args.limit,
                )
            else:
                result = registry.pin(args.asset_id, pinned=not args.unpin)
        elif args.command == "jobs":
            if args.jobs_command == "submit":
                spec = yaml.safe_load(args.spec.read_text())
                result = queue.submit(spec)
            elif args.jobs_command == "sweep":
                spec = yaml.safe_load(args.spec.read_text())
                sweep_id, specifications = expand_parameter_sweep(spec)
                jobs = queue.submit_many(specifications)
                result = {"sweep_id": sweep_id, "job_count": len(jobs), "jobs": jobs}
            elif args.jobs_command == "list":
                result = [
                    refresh_job(config, queue, job, password=password)
                    for job in queue.list(state=args.state, limit=args.limit)
                ]
            elif args.jobs_command == "status":
                result = refresh_job(config, queue, queue.get(args.job_id), password=password)
            elif args.jobs_command == "cancel":
                existing = queue.get(args.job_id)
                if existing["state"] == "running":
                    if existing.get("execution_backend") == "weft":
                        result = WeftBackend(config, password=password).cancel(existing["backend_job_id"])
                    else:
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
                if existing.get("execution_backend") == "weft":
                    result = WeftBackend(config, password=password).logs(existing["backend_job_id"])
                else:
                    node = node_for_job(config, existing)
                    result = call_endpoint(
                        node["ssh_host"], "job_logs", password=password,
                        log_path=existing["log_path"],
                    )
            elif args.jobs_command == "run-next":
                result = run_next_job(config, queue, password=password)
            else:
                cluster = cluster_status(config, password=password)
                result = queue.reserve_next(cluster, config.get("input_locations"))
        elif args.command == "cluster":
            nodes = NodeRegistry(args.config, database)
            if args.cluster_command == "list":
                result = nodes.list()
            elif args.cluster_command == "add":
                node = {
                    "ssh_host": args.ssh_host,
                    "audit_paths": args.audit_path,
                    "usage_paths": args.usage_path,
                }
                for field, value in (
                    ("worker_state_dir", args.worker_state_dir),
                    ("worker_asset_cache", args.worker_asset_cache),
                    ("worker_fetch_launcher", args.worker_fetch_launcher),
                    ("weft_host", args.weft_host),
                ):
                    if value is not None:
                        node[field] = value
                nodes.add(args.node_id, node)
                result = nodes.list()
            elif args.cluster_command == "remove":
                result = nodes.disable(args.node_id)
            elif args.cluster_command == "enable":
                result = nodes.enable(args.node_id)
            else:
                result = cluster_status(config, password=password)
        elif args.command == "audit":
            result = audit(config, password=password)
        elif args.command == "fetch":
            result = fetch(config, args.asset_id, args.cache, password=password, registry=registry)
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
        if args.command == "cluster" and args.cluster_command == "status" and any(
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
