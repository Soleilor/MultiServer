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
import signal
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
from .experiments import compare_experiments, _read_metrics
from .mlflow_tracking import MlflowClient
from .lifecycle import CleanupManager
from .projects import ProjectRegistry, list_projects
from .sweeps import expand_parameter_sweep, sweep_status
from .weft_backend import WeftBackend
from .node_registry import NodeRegistry
from .oom import analyze_gpu_oom
from .credentials import password_for_node
from .archive_storage import storage_targets, target_for_path, choose_target
from .input_requirements import resolve_job_inputs
from .source_inputs import resolve_source_inputs, source_roots_for_node, source_host_for_node_path
from .placement import live_placement_report
from .source_workspace import resolve_source_workspace
from .file_index import FileIndex, configured_index_roots, scan_configured_roots
from .file_requirements import resolve_file_requirements


ENDPOINT_SOURCE = Path(__file__).with_name("endpoint.py")
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
SHA256 = re.compile(r"[0-9a-f]{64}")
_UNSET_PASSWORD = object()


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
        environment = None
    else:
        sshpass = shutil.which("sshpass") or os.environ.get("MULTISERVER_SSHPASS_BIN")
        if not sshpass or not Path(sshpass).is_file():
            raise RuntimeError("Password SSH requires the local sshpass executable")
        command = [
            sshpass, "-e", "ssh", "-o", "ConnectTimeout=8",
            "-o", "PreferredAuthentications=password,keyboard-interactive",
            "-o", "PubkeyAuthentication=no", alias, remote_command,
        ]
        environment = os.environ.copy()
        environment["SSHPASS"] = password

    try:
        process = subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True, env=environment,
            start_new_session=True,
        )
    except OSError as exc:
        raise RuntimeError("Could not start SSH for {}: {}".format(alias, exc)) from None

    try:
        stdout, stderr = process.communicate(input=input_data, timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            process.communicate(timeout=2)
        except subprocess.TimeoutExpired:
            process.stdout.close()
            process.stderr.close()
            process.wait(timeout=2)
        raise TimeoutError(
            "SSH to {} timed out after {} seconds".format(alias, timeout)
        ) from None

    if process.returncode:
        if password is None:
            details = stderr.strip()[-1000:]
            message = "SSH to {} failed with exit status {}".format(alias, process.returncode)
            if details:
                message += ": " + details
            raise RuntimeError(message)
        raise RuntimeError(
            f"SSH failed for {alias} with exit status {process.returncode}: "
            f"{stderr.strip()}"
        )
    return stdout


def call_endpoint(host, operation, password=None, timeout=25, **data):
    if host is None:
        return dispatch(operation, data)
    encoded_source = base64.b64encode(ENDPOINT_SOURCE.read_bytes()).decode("ascii")
    command = shlex.join([
        "python3", "-c",
        f'import base64;exec(base64.b64decode("{encoded_source}"))',
        operation,
    ])
    output = run_ssh(host, command, password=password, input_data=json.dumps(data), timeout=timeout)
    return json.loads(output)


def stream_remote_input(source_host, source_path, target_host, target_path,
                       source_password=None, target_password=None, timeout=86400):
    """Stream a server-side input through the controller without a local disk copy."""
    source = Path(source_path)
    source_command = "cd -- {} && tar -cf - -- {}".format(
        shlex.quote(str(source.parent)), shlex.quote(source.name),
    )
    target_command = "tar -xf - -C {} --no-same-owner --no-same-permissions".format(
        shlex.quote(target_path),
    )

    def ssh_process(host, remote_command, password, stdin=None, stdout=None):
        command = ["ssh", "-T", "-o", "ConnectTimeout=8"]
        environment = os.environ.copy()
        if host is None:
            return subprocess.Popen(["bash", "-lc", remote_command], stdin=stdin, stdout=stdout, stderr=subprocess.DEVNULL, env=environment)
        if password is not None:
            sshpass = shutil.which("sshpass") or environment.get("MULTISERVER_SSHPASS_BIN")
            if not sshpass:
                raise RuntimeError("Password SSH requires the local sshpass executable")
            command = [sshpass, "-e", *command, "-o", "PreferredAuthentications=password,keyboard-interactive", "-o", "PubkeyAuthentication=no"]
            environment["SSHPASS"] = password
        else:
            command += ["-o", "BatchMode=yes"]
        command += [identifier(host), remote_command]
        return subprocess.Popen(command, stdin=stdin, stdout=stdout, stderr=subprocess.DEVNULL, env=environment)

    source_process = ssh_process(source_host, source_command, source_password, stdout=subprocess.PIPE)
    target_process = None
    try:
        target_process = ssh_process(target_host, target_command, target_password, stdin=source_process.stdout)
        source_process.stdout.close()
        target_process.communicate(timeout=timeout)
        source_process.wait(timeout=timeout)
        if source_process.returncode or target_process.returncode:
            raise RuntimeError(
                "Server-to-server input transfer failed (source {}, destination {})".format(
                    source_process.returncode, target_process.returncode,
                )
            )
    except Exception:
        if target_process is not None and target_process.poll() is None:
            target_process.kill()
            target_process.communicate()
        if source_process.poll() is None:
            source_process.kill()
            source_process.communicate()
        raise


def prepare_worker_source_inputs(config, job, node, password=None):
    sources = job["spec"].get("source_inputs", [])
    if not sources:
        return {}, []
    cache_root = node.get("worker_asset_cache", "~/.cache/multiserver/assets")
    target_host = node.get("ssh_host") or node.get("weft_host")
    target_password = password_for_node(config, job["assigned_node"], password)
    paths = {}
    manifest = []
    try:
        for source in sources:
            source_node = config["nodes"][source["node_id"]]
            source_password = password_for_node(config, source["node_id"], password)
            source_host = source_host_for_node_path(config, source["node_id"], source["path"])
            inspection = call_endpoint(
                source_host, "inspect_source_input",
                password=source_password, path=source["path"],
                allowed_roots=source_roots_for_node(config, source["node_id"]), timeout=3600,
            )
            manifest.append({
                "name": source["name"], "node_id": source["node_id"],
                "path": source["path"], "kind": inspection["kind"],
                "files": inspection["files"],
            })
            if source["node_id"] == job["assigned_node"]:
                paths[source["name"]] = inspection["path"]
                continue
            expected = {
                item["relative_path"]: (item["size_bytes"], int(item["mtime_ns"] / 1_000_000_000))
                for item in inspection["files"]
            }
            cache = call_endpoint(
                target_host, "prepare_source_cache", password=target_password,
                root=cache_root, job_id=job["job_id"], name=source["name"], timeout=60,
            )
            stream_remote_input(
                source_host, source["path"], target_host,
                cache["path"], source_password=source_password,
                target_password=target_password,
                timeout=config.get("source_input_transfer_timeout_seconds", 86400),
            )
            staged = call_endpoint(
                target_host, "inspect_source_input", password=target_password,
                path=cache["path"] + "/" + Path(source["path"]).name,
                allowed_roots=[cache["path"]], timeout=3600,
            )
            actual = {
                item["relative_path"]: (item["size_bytes"], int(item["mtime_ns"] / 1_000_000_000))
                for item in staged["files"]
            }
            if actual != expected:
                raise RuntimeError("Staged input differs from its source by file path, size or modification time: " + source["name"])
            paths[source["name"]] = staged["path"]
    except Exception:
        cleanup_worker_source_inputs(config, job, node, password=password, raise_errors=False)
        raise
    return paths, manifest


def source_workspace_needs_worker_cache(spec, worker_node_id, backend="ssh"):
    workspace = spec.get("source_workspace")
    return bool(spec.get("source_inputs")) or (
        isinstance(workspace, dict)
        and (workspace.get("node_id") != worker_node_id or backend == "weft")
    )


def cleanup_worker_source_inputs(config, job, node, password=None, raise_errors=True):
    if not source_workspace_needs_worker_cache(
        job["spec"], job.get("assigned_node"), job.get("execution_backend", "ssh"),
    ):
        return {"deleted": True, "status": "not_requested"}
    try:
        timeout = config.get("source_input_cleanup_timeout_seconds", 15)
        if not isinstance(timeout, int) or isinstance(timeout, bool) or not 1 <= timeout <= 3600:
            raise ValueError("source_input_cleanup_timeout_seconds must be an integer from 1 to 3600")
        node_password = password_for_node(config, job["assigned_node"], password)
        host = node.get("ssh_host") or node.get("weft_host")
        root = node.get("worker_asset_cache", "~/.cache/multiserver/assets")
        result = call_endpoint(
            host, "cleanup_source_cache", password=node_password,
            root=root, job_id=job["job_id"], timeout=timeout,
        )
        workspace = job["spec"].get("source_workspace")
        if (isinstance(workspace, dict) and (
                workspace.get("node_id") != job.get("assigned_node")
                or job.get("execution_backend") == "weft"
        )):
            source_node = config["nodes"][workspace["node_id"]]
            export_receipt = call_endpoint(
                source_node.get("ssh_host"), "cleanup_workspace_export",
                password=password_for_node(config, workspace["node_id"], password),
                root=source_node.get("worker_asset_cache", "~/.cache/multiserver/assets"),
                job_id=job["job_id"], git_revision=job["spec"]["git_revision"],
                timeout=timeout,
            )
            result["workspace_export"] = export_receipt
        return dict(result, status="cleaned")
    except Exception as exc:
        if raise_errors:
            raise
        return {"status": "failed", "error": str(exc)}


def prepare_worker_source_workspace(config, job, node, password=None, backend="ssh"):
    workspace = job["spec"].get("source_workspace")
    if not workspace:
        return None
    if workspace["node_id"] == job["assigned_node"] and backend == "ssh":
        return {
            "working_directory": workspace["path"],
            "snapshot_path": None,
            "staged": False,
            "export_snapshot": False,
            "manifest": {
                "name": "source_workspace", "node_id": workspace["node_id"],
                "path": workspace["path"], "git_revision": job["spec"]["git_revision"],
            },
        }

    source_node = config["nodes"][workspace["node_id"]]
    source_host = source_node.get("ssh_host")
    target_host = node.get("ssh_host") or node.get("weft_host")
    source_password = password_for_node(config, workspace["node_id"], password)
    target_password = password_for_node(config, job["assigned_node"], password)
    source_cache_root = source_node.get("worker_asset_cache", "~/.cache/multiserver/assets")
    target_cache_root = node.get("worker_asset_cache", "~/.cache/multiserver/assets")
    export = None
    try:
        export = call_endpoint(
            source_host, "prepare_workspace_export", password=source_password,
            root=source_cache_root, job_id=job["job_id"],
            working_directory=workspace["path"], git_revision=job["spec"]["git_revision"],
            allowed_roots=source_node.get("asset_source_roots", []), timeout=3600,
        )
        expected = call_endpoint(
            source_host, "inspect_workspace_snapshot", password=source_password,
            root=source_cache_root, job_id=job["job_id"], path=export["snapshot_root"],
            role="export", git_revision=job["spec"]["git_revision"], timeout=3600,
        )
        same_worker = workspace["node_id"] == job["assigned_node"]
        if same_worker:
            staged_root = export["snapshot_root"]
            actual = expected
        else:
            target = call_endpoint(
                target_host, "prepare_source_cache", password=target_password,
                root=target_cache_root, job_id=job["job_id"], name="workspace", timeout=60,
            )
            stream_remote_input(
                source_host, export["snapshot_root"], target_host, target["path"],
                source_password=source_password, target_password=target_password,
                timeout=config.get("source_workspace_transfer_timeout_seconds", 3600),
            )
            staged_root = str(Path(target["path"]) / job["job_id"])
            actual = call_endpoint(
                target_host, "inspect_workspace_snapshot", password=target_password,
                root=target_cache_root, job_id=job["job_id"], path=staged_root,
                role="staged", git_revision=job["spec"]["git_revision"], timeout=3600,
            )
        if actual["files"] != expected["files"]:
            raise RuntimeError("Staged source workspace differs from the Git snapshot file manifest")
        if actual["working_directory"] != expected["working_directory"]:
            raise RuntimeError("Staged source workspace has a different working directory")
        relative_working_directory = Path(expected["working_directory"])
        execution_directory = Path(staged_root) / relative_working_directory
        if same_worker:
            execution_directory = Path(export["working_directory"])
        return {
            "working_directory": str(execution_directory),
            "snapshot_path": staged_root,
            "staged": not same_worker,
            "export_snapshot": same_worker,
            "manifest": {
                "name": "source_workspace", "node_id": workspace["node_id"],
                "path": workspace["path"], "git_revision": job["spec"]["git_revision"],
                "file_count": expected["file_count"], "size_bytes": expected["size_bytes"],
            },
        }
    except Exception:
        cleanup_worker_source_inputs(config, job, node, password=password, raise_errors=False)
        if workspace["node_id"] == job["assigned_node"]:
            try:
                call_endpoint(
                    source_host, "cleanup_workspace_export", password=source_password,
                    root=source_cache_root, job_id=job["job_id"],
                    git_revision=job["spec"]["git_revision"], timeout=60,
                )
            except Exception:
                pass
        raise
    finally:
        if workspace["node_id"] != job["assigned_node"]:
            call_endpoint(
                source_host, "cleanup_workspace_export", password=source_password,
                root=source_cache_root, job_id=job["job_id"],
                git_revision=job["spec"]["git_revision"], timeout=60,
            )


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
        # Pass remote paths literally through the rsync protocol.
        command += ["--protect-args", "-e", remote_shell]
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
                node.get("ssh_host"), "inventory",
                password=password_for_node(config, node_id, password), roots=roots, usage_paths=usage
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
                node.get("ssh_host"), "cache_inventory",
                password=password_for_node(config, node_id, password),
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
    scheduler = config.get("scheduler", {})
    timeout = scheduler.get("node_health_timeout_seconds", 12)
    if not isinstance(timeout, (int, float)) or isinstance(timeout, bool) or timeout <= 0:
        raise ValueError("scheduler.node_health_timeout_seconds must be positive")

    def inspect(item):
        node_id, node = item
        try:
            roots = [str(absolute_path(path)) for path in node["audit_paths"]]
            result = call_endpoint(
                node.get("ssh_host"), "telemetry", timeout=timeout,
                password=password_for_node(config, node_id, password), roots=roots
            )
            result["node_id"] = node_id
            result["status"] = "online"
            return node_id, result
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
            return node_id, {"node_id": node_id, "status": "offline", "error": str(exc)}

    if not nodes:
        return {}
    with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
        return dict(pool.map(inspect, nodes.items()))


def node_for_job(config, job):
    node = config["nodes"].get(job["assigned_node"])
    if node is None:
        raise ValueError(f"No configuration for assigned node {job['assigned_node']}")
    return node


def configured_environment_launchers(config):
    return {
        node_id: node.get("environments", {})
        for node_id, node in config.get("nodes", {}).items()
    }


def resolved_execution_command(job, spec):
    prefix = job.get("environment_command")
    if spec.get("required_environment") and not prefix:
        raise RuntimeError(
            "The reserved job has no runtime command for environment "
            + spec["required_environment"]
        )
    return [*(prefix or []), *(spec.get("command") or [])]


def prepare_worker_inputs(config, node, spec, password=None, worker_password=_UNSET_PASSWORD):
    launcher = node.get("worker_fetch_launcher")
    resident = config.get("input_locations", {})
    assets = list(dict.fromkeys(asset for asset in spec.get("inputs", []) if asset not in resident))
    if not assets:
        return {}
    if not launcher:
        raise RuntimeError("Worker input assets require a configured worker_fetch_launcher: " + ", ".join(assets))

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
        "password": password if worker_password is _UNSET_PASSWORD else worker_password,
    }
    worker_host = node.get("ssh_host")
    try:
        if worker_host is None:
            result = subprocess.run(
                [sys.executable, "-c", worker], input=json.dumps(request),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=3600,
            )
            if result.returncode:
                raise RuntimeError("Local worker input fetch failed")
            output = result.stdout
        else:
            output = run_ssh(
                worker_host, shlex.join(["python3", "-c", worker]),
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


def automatic_output_cleanup_paths(node, spec):
    if spec.get("git_revision"):
        return []
    return list(spec.get("outputs", []))


def _cleanup_workspace_export(config, job, password=None):
    workspace = job["spec"].get("source_workspace")
    if not isinstance(workspace, dict):
        return {"cleaned": True, "already_removed": True}
    source_node = config["nodes"][workspace["node_id"]]
    return call_endpoint(
        source_node.get("ssh_host"), "cleanup_workspace_export",
        password=password_for_node(config, workspace["node_id"], password),
        root=source_node.get("worker_asset_cache", "~/.cache/multiserver/assets"),
        job_id=job["job_id"], git_revision=job["spec"]["git_revision"], timeout=60,
    )


def _set_source_cache_cleanup(queue, config, job, node, password=None):
    receipt = cleanup_worker_source_inputs(
        config, job, node, password=password, raise_errors=False,
    )
    queue.set_source_input_cleanup(
        job["job_id"], "cleaned" if receipt.get("status") == "cleaned" else "failed",
        receipt=receipt if receipt.get("status") == "cleaned" else None,
        error=receipt.get("error"),
    )


def run_next_job(config, queue, password=None):
    cluster = cluster_status(config, password=password)
    queue.record_cluster_telemetry(
        cluster,
        sample_interval_seconds=int(config.get("telemetry_sample_interval_seconds", 60)),
        retention_days=int(config.get("telemetry_retention_days", 30)),
    )
    job = queue.reserve_next(
        cluster, config.get("input_locations"),
        max_shared_gpu_utilization_percent=config.get("scheduler", {}).get("max_shared_gpu_utilization_percent", 50),
        environment_launchers=configured_environment_launchers(config),
    )
    if job is None:
        return {"status": "no_feasible_job"}
    spec = job["spec"]
    node = config["nodes"][job["assigned_node"]]
    node_password = password_for_node(config, job["assigned_node"], password)
    backend_name = config.get("scheduler", {}).get("backend", "ssh")
    if backend_name == "weft":
        backend = WeftBackend(config, password=password)
        cleanup_paths = list(dict.fromkeys(
            spec.get("cleanup_paths", []) + automatic_output_cleanup_paths(node, spec)
        ))
        remote = None
        workspace = None
        try:
            host = node.get("weft_host") or node.get("ssh_host")
            if not host:
                raise ValueError("No Weft host configured for node {}".format(job["assigned_node"]))
            if spec.get("git_revision") and not spec.get("source_workspace"):
                ssh_host = node.get("ssh_host") or host
                call_endpoint(
                    ssh_host, "verify_git_revision", password=node_password,
                    working_directory=spec["working_directory"],
                    git_revision=spec["git_revision"],
                )
            workspace = prepare_worker_source_workspace(
                config, job, node, password=password, backend="weft",
            )
            source_paths, source_manifest = prepare_worker_source_inputs(
                config, job, node, password=password,
            )
            if workspace:
                source_manifest.append(workspace["manifest"])
            execution_spec = dict(spec)
            execution_spec["working_directory"] = (
                workspace["working_directory"] if workspace else spec["working_directory"]
            )
            execution_spec["command"] = resolved_execution_command(job, spec)
            execution_spec["env"] = dict(spec.get("env", {}))
            if source_manifest:
                queue.set_source_input_manifest(job["job_id"], source_manifest)
                execution_spec["env"]["MULTISERVER_INPUTS_JSON"] = json.dumps(source_paths)
            if workspace:
                execution_spec["env"]["MULTISERVER_GIT_REVISION"] = spec["git_revision"]
                execution_spec["env"]["MULTISERVER_SOURCE_SNAPSHOT"] = workspace["snapshot_path"]
            remote = backend.submit(
                execution_spec, host, job["job_id"],
                gpu_indices=job.get("reserved_gpu_indices", []),
            )
            return queue.start(
                job["job_id"], job["assigned_node"], None,
                "weft:" + remote["job_id"], None,
                execution_backend="weft", backend_job_id=remote["job_id"],
                backend_source_pin=remote.get("source_pin"),
                execution_working_directory=execution_spec["working_directory"],
                cleanup_status="pending" if cleanup_paths else "not_requested",
            )
        except Exception as exc:
            if remote and remote.get("job_id"):
                try:
                    backend.cancel(remote["job_id"])
                except Exception:
                    pass
            queue.fail_launch(job["job_id"], str(exc))
            if remote and remote.get("job_id"):
                queue.set_source_input_cleanup(
                    job["job_id"], "not_requested",
                    error="Weft accepted the job but queue start failed; retain staged inputs until remote task state is reconciled",
                )
            elif source_workspace_needs_worker_cache(spec, job["assigned_node"], "weft"):
                _set_source_cache_cleanup(queue, config, job, node, password=password)
            elif workspace and workspace.get("export_snapshot"):
                try:
                    _cleanup_workspace_export(config, job, password=password)
                except Exception as cleanup_error:
                    queue.set_source_input_cleanup(
                        job["job_id"], "failed", error=str(cleanup_error),
                    )
            raise

    cleanup_paths = list(dict.fromkeys(
        spec.get("cleanup_paths", []) + automatic_output_cleanup_paths(node, spec)
    ))
    state_dir = node.get("worker_state_dir", "~/.local/state/multiserver/jobs")
    remote = None
    try:
        asset_paths = prepare_worker_inputs(
            config, node, spec, password=node_password, worker_password=password,
        )
        source_paths, source_manifest = prepare_worker_source_inputs(
            config, job, node, password=password,
        )
        workspace = prepare_worker_source_workspace(
            config, job, node, password=password, backend="ssh",
        )
        if workspace:
            source_manifest.append(workspace["manifest"])
        if source_manifest:
            queue.set_source_input_manifest(job["job_id"], source_manifest)
        input_paths = dict(asset_paths)
        input_paths.update(source_paths)
        queue.acquire_cache_leases(job["job_id"], job["assigned_node"], asset_paths)
        env = dict(spec.get("env", {}))
        if input_paths:
            env["MULTISERVER_INPUTS_JSON"] = json.dumps(input_paths)
        execution_directory = (
            workspace["working_directory"] if workspace else spec["working_directory"]
        )
        remote = call_endpoint(
            node.get("ssh_host"), "launch_job", password=node_password,
            job_id=job["job_id"], command=resolved_execution_command(job, spec),
            working_directory=execution_directory, env=env,
            state_dir=state_dir, gpu_indices=job.get("reserved_gpu_indices", []),
            git_revision=spec.get("git_revision"),
            prepared_source_snapshot_path=(workspace["snapshot_path"] if workspace and workspace["staged"] else None),
            worker_asset_cache=node.get("worker_asset_cache", "~/.cache/multiserver/assets"),
            cleanup_paths=cleanup_paths,
        )
        return queue.start(
            job["job_id"], job["assigned_node"], remote["worker_pid"],
            remote["state_path"], remote["log_path"],
            execution_working_directory=remote.get("execution_working_directory"),
            source_snapshot_path=remote.get("source_snapshot_path"),
            cleanup_status="pending" if cleanup_paths else "not_requested",
        )
    except Exception as exc:
        if remote is not None and remote.get("worker_pid"):
            try:
                call_endpoint(
                    node.get("ssh_host"), "cancel_job", password=node_password,
                    state_path=remote["state_path"],
                )
            except Exception:
                pass
        queue.fail_launch(job["job_id"], str(exc))
        if source_workspace_needs_worker_cache(spec, job["assigned_node"], "ssh"):
            if remote is None:
                _set_source_cache_cleanup(queue, config, job, node, password=password)
            else:
                queue.set_source_input_cleanup(
                    job["job_id"], "pending",
                    error="Worker launch was interrupted; staged source remains until worker state is reconciled",
                )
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
        started = None
        try:
            started = run_next_job(config, queue, password=password)
            if started.get("state") == "running":
                print(json.dumps({"event": "job_started", "job_id": started["job_id"], "node": started["assigned_node"]}), flush=True)
                continue
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
            print(json.dumps({"event": "scheduler_error", "error": str(exc)}, ensure_ascii=False), file=sys.stderr, flush=True)

        candidates = queue.list_reconciliation_candidates(
            limit=1000,
            include_mlflow=bool(config.get("mlflow")),
            source_cleanup_retry_seconds=config.get("source_input_cleanup_retry_seconds", 300),
            artifact_archive_retry_seconds=config.get("artifact_archive_retry_seconds", 300),
        )
        running_jobs = [job for job in candidates if job["state"] == "running"]
        terminal_followups = [job for job in candidates if job["state"] != "running"]
        for job in running_jobs + terminal_followups[:1]:
            try:
                refresh_job(config, queue, job, password=password)
            except Exception as exc:
                print(json.dumps({
                    "event": "job_reconciliation_error",
                    "job_id": job["job_id"],
                    "error": str(exc),
                }, ensure_ascii=False), file=sys.stderr, flush=True)
            finally:
                try:
                    queue.mark_reconciled(job["job_id"])
                except Exception as exc:
                    print(json.dumps({
                        "event": "job_reconciliation_checkpoint_error",
                        "job_id": job["job_id"],
                        "error": str(exc),
                    }, ensure_ascii=False), file=sys.stderr, flush=True)

        if stop_when_idle and started is not None:
            return started
        time.sleep(interval)



def diagnose_gpu_oom(config, queue, job, password=None):
    if job["state"] != "failed":
        raise ValueError("Only failed jobs can be diagnosed")
    if job.get("execution_backend") == "weft":
        log_text = WeftBackend(config, password=password).logs(job["backend_job_id"])
    else:
        if not job.get("assigned_node") or not job.get("log_path"):
            raise ValueError("Failed job has no remote log")
        node = node_for_job(config, job)
        remote_log = call_endpoint(
            node.get("ssh_host"), "job_logs",
            password=password_for_node(config, job["assigned_node"], password),
            log_path=job["log_path"], max_bytes=262144, tail=True,
        )
        log_text = remote_log["content"]
    cluster = cluster_status(config, password=password)
    return analyze_gpu_oom(
        job, log_text, cluster, queue.reservations_by_node(),
        utilization_limit=config.get("scheduler", {}).get("max_shared_gpu_utilization_percent", 50),
    )

def refresh_job(config, queue, job, password=None, force_archive_retry=False):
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
            node_password = password_for_node(config, job["assigned_node"], password)
            remote = call_endpoint(
                node.get("ssh_host"), "job_status", password=node_password,
                state_path=job["remote_state_path"],
            )
            if remote.get("status") in ("succeeded", "failed", "cancelled"):
                error = remote.get("error")
                if remote["status"] == "failed" and not error:
                    exit_code = remote.get("exit_code")
                    if exit_code is not None:
                        error = "Task process exited with code {}".format(exit_code)
                job = queue.finish(
                    job["job_id"], remote["status"], error=error,
                    cleanup_manifest=remote.get("cleanup_manifest"),
                )
            elif remote.get("status") == "stale":
                job = queue.finish(
                    job["job_id"], "failed",
                    error="Worker disappeared before recording a terminal state",
                )
            else:
                job["remote"] = remote
                return job
    if job["state"] == "succeeded" and job["spec"].get("outputs"):
        archive_status = job.get("artifact_archive_status")
        retry_seconds = config.get("artifact_archive_retry_seconds", 300)
        if (not isinstance(retry_seconds, int) or isinstance(retry_seconds, bool)
                or retry_seconds < 1):
            raise ValueError("artifact_archive_retry_seconds must be a positive integer")
        archive_age = time.time() - float(job.get("artifact_archive_updated_at") or 0)
        archive_retry_ready = (
            archive_status in (None, "pending", "not_requested")
            or (archive_status == "failed" and archive_age >= retry_seconds)
            or (archive_status == "uploading" and archive_age >= max(900, retry_seconds))
        )
        if force_archive_retry or (archive_status != "uploaded" and archive_retry_ready):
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
    cleanup_manifest = job.get("cleanup_manifest", [])
    manifested_paths = {
        item.get("relative_path") for item in cleanup_manifest
        if isinstance(item, dict) and isinstance(item.get("relative_path"), str)
    }
    cleanup_paths = list(dict.fromkeys(
        job["spec"].get("cleanup_paths", [])
        + [output for output in job["spec"].get("outputs", []) if output in manifested_paths]
    ))
    if job.get("execution_backend") == "weft":
        cleanup_paths = list(dict.fromkeys(
            cleanup_paths + automatic_output_cleanup_paths(node_for_job(config, job), job["spec"])
        ))
    cleanup_ready = (
        job["state"] == "succeeded"
        and cleanup_paths
        and job.get("cleanup_status") in ("pending", "failed")
        and (not job["spec"].get("outputs") or job.get("artifact_archive_status") == "uploaded")
        and (not job.get("source_snapshot_path") or job.get("source_snapshot_status") == "cleaned")
    )
    if cleanup_ready:
        try:
            manifest = cleanup_manifest
            node = node_for_job(config, job)
            roots = [
                Path(os.path.abspath(str(Path(root).expanduser())))
                for root in node.get("managed_temporary_roots", [])
                if Path(root).expanduser().is_absolute()
            ]
            working_directory = job.get("execution_working_directory") or job["spec"].get("working_directory")
            if isinstance(working_directory, str) and Path(working_directory).is_absolute():
                task_root = Path(os.path.abspath(working_directory))
                if task_root not in roots:
                    roots.append(task_root)
            if not roots:
                raise ValueError("assigned node has no absolute cleanup root")
            if job.get("execution_backend") == "weft" and not manifest:
                captured = call_endpoint(
                    node.get("ssh_host") or node.get("weft_host"), "capture_job_cleanup_manifest",
                    password=password_for_node(config, job["assigned_node"], password),
                    working_directory=job["spec"].get("working_directory"),
                    relative_paths=cleanup_paths,
                    allowed_roots=[str(root) for root in roots],
                )
                manifest = captured.get("manifest", [])
                job = queue.set_job_cleanup(job["job_id"], "pending", manifest=manifest)
            for item in manifest:
                target = Path(os.path.abspath(item.get("path", "")))
                if not any(target == root or root in target.parents for root in roots):
                    raise ValueError("cleanup path is outside managed_temporary_roots: " + str(target))
            references = queue.cleanup_references(
                job["job_id"], job["assigned_node"],
                [item.get("path", "") for item in manifest],
            )
            if references:
                raise ValueError("cleanup paths are referenced by active jobs: " + json.dumps(references))
            expected_outputs = set(cleanup_paths) & set(job["spec"].get("outputs", []))
            if expected_outputs:
                registry = AssetRegistry(queue.database)
                records = registry.search(experiment_id=job.get("artifact_run_id"), limit=1000)
                archive_suffix = f"/runs/{job.get('artifact_run_id')}/"
                for relative in expected_outputs:
                    matching = next((item for item in manifest if item.get("relative_path") == relative), None)
                    if not matching:
                        raise ValueError("cleanup output is missing its worker completion manifest: " + relative)
                    canonical_suffix = archive_suffix + relative
                    archived_hashes = [
                        item.get("sha256") for item in records
                        if str(item.get("canonical_path", "")).endswith(canonical_suffix)
                    ]
                    if len(archived_hashes) != 1 or not archived_hashes[0]:
                        raise ValueError("cleanup output has no unique registered archived asset: " + relative)
                    matching["expected_sha256"] = archived_hashes[0]
            for relative in cleanup_paths:
                matching = [item for item in manifest if item.get("relative_path") == relative]
                if not matching:
                    raise ValueError("cleanup path is missing its worker completion manifest: " + relative)
            indexable_paths = [
                item["path"] for item in manifest
                if item.get("status") == "ready" and item.get("size_bytes") is not None
                and item.get("mtime_ns") is not None
            ]
            if indexable_paths:
                _record_indexed_absolute_paths(
                    config, queue.database, job["assigned_node"],
                    indexable_paths, "task_output", password=password,
                )
            job = queue.set_job_cleanup(job["job_id"], "running")
            node = node_for_job(config, job)
            result = call_endpoint(
                node.get("ssh_host") or node.get("weft_host"), "cleanup_job_files",
                password=password_for_node(config, job["assigned_node"], password),
                manifest=manifest, allowed_roots=[str(root) for root in roots],
            )
            failed = [item for item in result.get("results", []) if not item.get("deleted")]
            status = "failed" if failed else "cleaned"
            job = queue.set_job_cleanup(
                job["job_id"], status, receipt=result,
                error=json.dumps(failed, ensure_ascii=False) if failed else None,
            )
            if not failed:
                from .file_index import FileIndex
                index = FileIndex(queue.database)
                for item in result.get("results", []):
                    if item.get("deleted"):
                        index.mark_absent(
                            job["assigned_node"], item["path"], descendants=True,
                        )
        except Exception as exc:
            job = queue.set_job_cleanup(job["job_id"], "failed", error=str(exc))
    if (
        job["state"] in ("succeeded", "failed", "cancelled")
        and source_workspace_needs_worker_cache(
            job["spec"], job.get("assigned_node"), job.get("execution_backend", "ssh"),
        )
        and (
            job.get("source_input_cleanup_status") == "pending"
            or (
                job.get("source_input_cleanup_status") == "failed"
                and time.time() - float(job.get("last_reconciled_at") or 0)
                >= config.get("source_input_cleanup_retry_seconds", 300)
            )
        )
    ):
        try:
            node = node_for_job(config, job)
            receipt = cleanup_worker_source_inputs(config, job, node, password=password)
            job = queue.set_source_input_cleanup(job["job_id"], "cleaned", receipt=receipt)
        except Exception as exc:
            job = queue.set_source_input_cleanup(job["job_id"], "failed", error=str(exc))
    if config.get("mlflow") and job["state"] in ("succeeded", "failed", "cancelled"):
        try:
            job = sync_mlflow_run(config, queue, job, password=password)
        except Exception as exc:
            job = queue.set_mlflow_sync(job["job_id"], "failed", error=str(exc))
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
                node.get("ssh_host"), "cleanup_git_snapshot",
                password=password_for_node(config, job["assigned_node"], password),
                job_id=job["job_id"], state_dir=str(Path(job["remote_state_path"]).parent),
                state_path=job["remote_state_path"],
            )
            job = queue.set_source_snapshot_status(job["job_id"], "cleaned")
        except Exception as exc:
            job = queue.set_source_snapshot_status(
                job["job_id"], "cleanup_failed", error=str(exc),
            )
    return job



def sync_mlflow_run(config, queue, job, password=None):
    tracking = config.get("mlflow")
    if not tracking:
        return job
    sync_after = tracking.get("sync_jobs_created_after")
    if sync_after is not None:
        if not isinstance(sync_after, (int, float)) or isinstance(sync_after, bool) or sync_after < 0:
            raise ValueError("mlflow.sync_jobs_created_after must be a non-negative Unix timestamp")
        if job["created_at"] < sync_after:
            return queue.set_mlflow_sync(job["job_id"], "skipped")
    if job["state"] == "succeeded" and job["spec"].get("outputs") and job.get("artifact_archive_status") != "uploaded":
        if job.get("mlflow_status") == "pending":
            return job
        return queue.set_mlflow_sync(job["job_id"], "pending")
    if job.get("mlflow_status") == "synced":
        return job
    job = queue.set_mlflow_sync(job["job_id"], "syncing")
    client = MlflowClient(tracking)
    experiment_id = client.ensure_experiment()
    run_id = job.get("mlflow_run_id") or client.find_run(experiment_id, job["job_id"])
    if run_id is None:
        run_id = client.create_run(experiment_id, job["name"], {
            "researchhub.job_id": job["job_id"],
            "researchhub.project_id": job["spec"].get("project"),
        })
    spec = job["spec"]
    params = {
        "job.name": job["name"],
        "job_id": job["job_id"],
        "project": spec.get("project"),
        "git_revision": spec.get("git_revision"),
        "seed": spec.get("seed"),
        "dataset_version": spec.get("dataset_version"),
        "parameters": spec.get("parameters"),
        **spec.get("sweep_parameters", {}),
    }
    registry = AssetRegistry(queue.database)
    archived_run_id = job.get("artifact_run_id") or ("job-" + job["job_id"])
    records = registry.search(experiment_id=archived_run_id, limit=1000) if spec.get("outputs") else []
    metrics, _, failures = _read_metrics(archived_run_id, records, config, password=password)
    tags = {
        "researchhub.state": job["state"],
        "researchhub.archive_status": job.get("artifact_archive_status"),
        "researchhub.node": job.get("assigned_node"),
    }
    if failures:
        tags["researchhub.metric_read_errors"] = len(failures)
    client.log_run(run_id, params, metrics, tags)
    client.finish_run(run_id, job["state"])
    return queue.set_mlflow_sync(job["job_id"], "synced", run_id=run_id)


def artifact_staging_root(config):
    configured = config.get("artifact_staging_dir")
    default = Path.home() / ".local" / "state" / "multiserver" / "archive-staging"
    root = Path(configured).expanduser() if configured else default
    root.mkdir(parents=True, exist_ok=True)
    return root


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
    staging_root = artifact_staging_root(config)
    with tempfile.TemporaryDirectory(
        prefix="multiserver-job-archive-", dir=staging_root,
    ) as directory:
        local_root = Path(directory)
        archived_outputs = []
        worker_output_paths = []
        archived_paths = set()
        for relative in outputs:
            if job.get("execution_backend") == "weft":
                output_files = [{"relative_path": relative}]
                weft_output = True
            else:
                node_password = password_for_node(config, job["assigned_node"], password)
                remote_info = call_endpoint(
                    node.get("ssh_host"), "inspect_job_output", password=node_password,
                    working_directory=working_directory, relative_path=relative,
                )
                output_files = remote_info.get("files")
                if output_files is None:
                    output_files = [{
                        "relative_path": relative,
                        "path": remote_info["path"],
                        "size_bytes": remote_info["size_bytes"],
                        "sha256": remote_info["sha256"],
                    }]
                weft_output = False
            for output_file in output_files:
                source_path = output_file.get("path")
                if source_path:
                    worker_output_paths.append(source_path)
                file_relative = output_file["relative_path"]
                file_path = Path(file_relative)
                if (file_path.is_absolute() or ".." in file_path.parts or not file_path.parts
                        or file_path.as_posix() != file_relative):
                    raise ValueError("Worker returned an unsafe output path: " + str(file_relative))
                if file_relative in archived_paths:
                    continue
                destination = local_root / file_path
                destination.parent.mkdir(parents=True, exist_ok=True)
                if weft_output:
                    WeftBackend(config, password=password).fetch_artifact(
                        job["backend_job_id"], file_relative, destination,
                    )
                else:
                    transfer(
                        Path(output_file["path"]), destination, host=node.get("ssh_host"),
                        password=node_password,
                    )
                    if destination.stat().st_size != output_file["size_bytes"]:
                        raise ValueError("Output size changed during transfer: " + file_relative)
                    if digest(destination) != output_file["sha256"]:
                        raise ValueError("Output checksum mismatch after transfer: " + file_relative)
                if not destination.is_file():
                    raise ValueError("Archived output is missing after transfer: " + file_relative)
                archived_paths.add(file_relative)
                archived_outputs.append(file_relative)
        if not archived_outputs:
            raise ValueError("Declared outputs did not contain any files to archive")
        metadata = {
            "project_id": spec.get("project"),
            "git_revision": spec.get("git_revision"),
            "seed": spec.get("seed"),
            "input_assets": spec.get("inputs", []),
            "source_input_manifest": job.get("source_input_manifest", []),
            "dataset_version": spec.get("dataset_version"),
            "job_id": job["job_id"],
            "execution_backend": job.get("execution_backend", "ssh"),
            "execution_source_pin": job.get("backend_source_pin"),
        }
        lock_dir = Path.home() / ".cache" / "multiserver" / "locks"
        publish(
            config, run_id, local_root,
            {"metadata": metadata, "outputs": archived_outputs},
            lock_dir, password=password,
        )
        if worker_output_paths and job.get("execution_backend", "ssh") == "ssh":
            _record_indexed_absolute_paths(
                config, queue.database, job["assigned_node"],
                worker_output_paths, "task_output", password=password,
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
    target = None
    root = None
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
        target, relative = target_for_path(storage_targets(config), canonical)
        root = absolute_path(target["root"])
        asset = {"path": str(canonical), "sha256": record["sha256"]}
    checksum = asset["sha256"]
    if not SHA256.fullmatch(checksum):
        raise ValueError(f"Invalid SHA-256 for {asset_id}")
    remote_path = absolute_path(asset["path"])
    target = target or storage_targets(config)[0]
    root = root or absolute_path(target["root"])
    target_password = password_for_node(config, target.get("node_id"), password) if target.get("node_id") else password
    cache_path = cache.resolve() / checksum / remote_path.name
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    if cache_path.exists() and digest(cache_path) == checksum:
        return {"asset_id": asset_id, "path": str(cache_path), "cached": True}

    if registered:
        info = call_endpoint(
            target.get("ssh_host"), "inspect_job_output", password=target_password,
            working_directory=str(root), relative_path=remote_path.relative_to(root).as_posix(),
        )
        if info["sha256"] != checksum:
            raise ValueError(f"Stored asset checksum does not match: {asset_id}")
        remote_path = Path(info["path"])

    fd, filename = tempfile.mkstemp(dir=cache_path.parent, prefix=".download-")
    os.close(fd)
    temporary = Path(filename)
    try:
        transfer(remote_path, temporary, host=target.get("ssh_host"), password=target_password)
        if digest(temporary) != checksum:
            raise ValueError(f"Downloaded asset checksum does not match: {asset_id}")
        temporary.replace(cache_path)
    finally:
        temporary.unlink(missing_ok=True)
    return {"asset_id": asset_id, "path": str(cache_path), "cached": False}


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


def _archive_password(config, target, password):
    node_id = target.get("node_id")
    return password_for_node(config, node_id, password) if node_id else password


def _archive_capacity(config, target, password):
    report = call_endpoint(
        target.get("ssh_host"), "archive_capacity",
        password=_archive_password(config, target, password), root=target["root"],
    )
    if report.get("error") or not isinstance(report.get("available_bytes"), int):
        raise RuntimeError("Could not measure archive capacity at " + target["root"])
    return report["available_bytes"]


def _index_node_id(config, target):
    node_id = target.get("node_id")
    host = target.get("ssh_host")
    if node_id is None and host:
        node_id = next((
            candidate_id for candidate_id, node in config.get("nodes", {}).items()
            if node.get("ssh_host") == host
        ), None)
    return node_id or config.get("control_node_id")


def _record_index_location(config, database, node_id, host, root, relative_paths, source, password):
    from .file_index import FileIndex

    if node_id is None:
        return {"status": "node_id_unconfigured", "root_path": root}
    root_path = absolute_path(root)
    relatives = set()
    for relative in relative_paths:
        relative_path = Path(relative)
        if relative_path.is_absolute() or ".." in relative_path.parts:
            raise ValueError("File-index update contains an unsafe relative path")
        current = Path()
        for part in relative_path.parts:
            current = current / part
            relatives.add(current.as_posix())
    if not relatives:
        return {"status": "empty", "root_path": str(root_path)}
    node = config.get("nodes", {}).get(node_id, {})
    actual_host = host
    if actual_host is None and node.get("ssh_host"):
        actual_host = node["ssh_host"]
    target_password = password_for_node(config, node_id, password) if node_id in config.get("nodes", {}) else password
    metadata = call_endpoint(
        actual_host, "inspect_index_paths", password=target_password,
        root=str(root_path), relative_paths=sorted(relatives), timeout=300,
    )
    index = FileIndex(database)
    index.register_root(node_id, str(root_path))
    count = index.record_entries(node_id, str(root_path), metadata, source=source)
    return {"status": "updated", "node_id": node_id, "root_path": str(root_path), "entries": count}


def _record_indexed_absolute_paths(config, database, node_id, paths, source, password=None):
    from .file_index import FileIndex, configured_index_roots

    if node_id not in config.get("nodes", {}):
        return []
    indexed_roots = [
        item for item in configured_index_roots(config)
        if item["node_id"] == node_id
    ]
    host_node = config["nodes"][node_id]
    host = host_node.get("ssh_host") or host_node.get("weft_host")
    target_password = password_for_node(config, node_id, password)
    groups = {}
    for value in paths:
        candidate = Path(value)
        if not candidate.is_absolute():
            continue
        matching = [
            item for item in indexed_roots
            if candidate == Path(item["root_path"]) or Path(item["root_path"]) in candidate.parents
        ]
        if not matching:
            continue
        root = max(matching, key=lambda item: len(Path(item["root_path"]).parts))
        relative = candidate.relative_to(Path(root["root_path"])).as_posix()
        if relative == ".":
            continue
        groups.setdefault(root["root_path"], {"root": root, "paths": set()})["paths"].add(relative)
    index = FileIndex(database)
    results = []
    for root_path, group in groups.items():
        root = group["root"]
        records = call_endpoint(
            root.get("ssh_host"), "inspect_index_paths",
            password=target_password, root=root_path,
            relative_paths=sorted(group["paths"]), timeout=300,
        )
        index.register_root(node_id, root_path)
        count = index.record_entries(node_id, root_path, records, source=source)
        results.append({"root_path": root_path, "entries": count})
    return results


def publish(config, run_id, source, spec, lock_dir, password=None):
    run_id = identifier(run_id)
    source = source.resolve(strict=True)
    targets = storage_targets(config)
    if not targets:
        raise ValueError("No archive storage root is configured")
    manifest = make_manifest(run_id, source, spec)
    required_bytes = sum(item["bytes"] for item in manifest["files"])
    with run_lock(lock_dir, run_id):
        selected = None
        existing = False
        stage_key_by_root = {
            target["root"]: hashlib.sha256(json.dumps([target["root"], run_id]).encode()).hexdigest()
            for target in targets
        }
        params_by_root = {
            target["root"]: {
                "root": target["root"], "run_id": run_id, "manifest": manifest,
                "stage_key": stage_key_by_root[target["root"]],
            }
            for target in targets
        }
        for target in targets:
            target_password = _archive_password(config, target, password)
            params = params_by_root[target["root"]]
            if call_endpoint(target.get("ssh_host"), "status", password=target_password, **params):
                selected, existing = target, True
                break
        if selected is None:
            for target in targets:
                target_password = _archive_password(config, target, password)
                staged = call_endpoint(
                    target.get("ssh_host"), "archive_staging_status", password=target_password,
                    **params_by_root[target["root"]],
                )
                if staged.get("exists"):
                    available = _archive_capacity(config, target, password)
                    if available - staged["remaining_bytes"] >= target["minimum_free_bytes"]:
                        selected = target
                        break
        if selected is None:
            free_by_root = {}
            capacity_errors = []
            for target in targets:
                try:
                    free_by_root[target["root"]] = _archive_capacity(config, target, password)
                except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
                    capacity_errors.append("{}: {}".format(target["root"], exc))
            try:
                selected = choose_target(targets, required_bytes, free_by_root)
            except ValueError as exc:
                if capacity_errors:
                    raise ValueError(str(exc) + "; capacity checks failed: " + "; ".join(capacity_errors)) from None
                raise
        target_password = _archive_password(config, selected, password)
        params = params_by_root[selected["root"]]
        root = selected["root"]
        host = selected.get("ssh_host")
        if existing:
            destination = str(Path(root) / "runs" / run_id)
        else:
            stage = Path(call_endpoint(host, "prepare", password=target_password, **params))

            def upload(entry):
                relative = entry["path"]
                transfer(source / relative, stage / relative, host=host, upload=True, resume=True, password=target_password)

            with ThreadPoolExecutor(max_workers=4) as pool:
                list(pool.map(upload, manifest["files"]))
            destination = call_endpoint(host, "commit", password=target_password, **params)
    database = config.get("task_database", str(Path.home() / ".local" / "share" / "multiserver" / "jobs.sqlite3"))
    registry = AssetRegistry(database)
    metadata = spec.get("metadata", {})
    registered = []
    backup_results = []
    backup_index_paths = []
    for entry in manifest["files"]:
        suffix = Path(entry["path"]).suffix.lower()
        asset_type = "checkpoint" if suffix in (".pt", ".pth", ".ckpt", ".safetensors") else "artifact"
        retention_class = metadata.get("retention_class", "standard")
        backup_status = "not_configured" if config.get("backup") else "not_required"
        backup = config.get("backup")
        backup_types = set((backup or {}).get("asset_types", ["checkpoint"]))
        should_backup = bool(backup) and (
            asset_type in backup_types or retention_class in (backup or {}).get("retention_classes", ["critical", "publication"])
        )
        canonical_path = str(Path(root) / "runs" / run_id / entry["path"])
        if should_backup:
            try:
                backup_result = backup_asset(config, entry, run_id, source_target=selected, password=password)
                backup_status = "verified"
                backup_results.append(backup_result)
                backup_index_paths.append("runs/{}/{}".format(run_id, entry["path"]))
            except Exception as exc:
                backup_status = "failed"
                backup_results.append({"path": canonical_path, "status": "failed", "error": str(exc)})
        asset = registry.register({
            "asset_type": asset_type,
            "project_id": metadata.get("project_id"),
            "experiment_id": run_id,
            "git_revision": metadata.get("git_revision"),
            "dataset_version": metadata.get("dataset_version"),
            "sha256": entry["sha256"],
            "size_bytes": entry["bytes"],
            "original_path": str(source / entry["path"]),
            "canonical_path": canonical_path,
            "dependencies": metadata.get("input_assets", []),
            "retention_class": retention_class,
            "backup_status": backup_status,
            "verification_status": "verified",
        })
        if asset["backup_status"] != backup_status:
            asset = registry.set_backup_status(asset["asset_id"], backup_status)
        registered.append(asset)
    selected_node_id = _index_node_id(config, selected)
    index_updates = [_record_index_location(
        config, database, selected_node_id, selected.get("ssh_host"), root,
        ["runs/{}/{}".format(run_id, entry["path"]) for entry in manifest["files"]],
        "archive", password,
    )]
    backup = config.get("backup")
    if backup_index_paths and isinstance(backup, dict):
        backup_node_id = _index_node_id(config, backup)
        index_updates.append(_record_index_location(
            config, database, backup_node_id, backup.get("ssh_host"), backup["root"],
            backup_index_paths, "backup", password,
        ))
    return {
        "run_id": run_id, "path": destination, "existing": existing,
        "archive_root": root, "assets": registered, "backups": backup_results,
        "file_index_updates": index_updates,
    }


def backup_asset(config, entry, run_id, source_target=None, password=None):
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

    source_target = source_target or storage_targets(config)[0]
    primary_source = Path(source_target["root"]) / "runs" / run_id / entry["path"]
    primary_host = source_target.get("ssh_host")
    primary_password = _archive_password(config, source_target, password)
    if primary_host:
        with tempfile.TemporaryDirectory(
            prefix="multiserver-backup-stage-", dir=artifact_staging_root(config),
        ) as directory:
            staged = Path(directory) / Path(entry["path"]).name
            transfer(primary_source, staged, host=primary_host, password=primary_password)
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


def parse_environment_launchers(values):
    launchers = {}
    for value in values:
        environment_id, separator, encoded_command = value.partition("=")
        if not separator or not environment_id:
            raise ValueError("--environment-launcher must use ID=JSON_ARRAY")
        if environment_id in launchers:
            raise ValueError("Duplicate environment launcher ID: " + environment_id)
        command = json.loads(encoded_command)
        if not isinstance(command, list) or not command or any(
            not isinstance(part, str) or not part for part in command
        ):
            raise ValueError("Environment launcher must be a non-empty string array")
        launchers[environment_id] = command
    return launchers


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
    add_node.add_argument("--asset-source-root", action="append", default=[])
    add_node.add_argument("--file-index-root", action="append", default=[])
    add_node.add_argument("--worker-state-dir")
    add_node.add_argument("--worker-asset-cache")
    add_node.add_argument("--worker-fetch-launcher")
    add_node.add_argument("--weft-host")
    add_node.add_argument("--ssh-password-env")
    add_node.add_argument(
        "--environment-launcher", action="append", default=[], metavar="ID=JSON_ARRAY",
        help="register an environment ID and argv prefix, for example ID='[\"conda\",\"run\",\"-n\",\"frb-py310\"]'",
    )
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
    retry.add_argument("--resources", help="JSON object with resource fields to override on the retry")
    diagnose = job_commands.add_parser("diagnose-oom", help="analyze GPU OOM logs and larger-GPU candidates")
    diagnose.add_argument("job_id")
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
    asset_fetch = asset_commands.add_parser("fetch", help="download and verify a registered asset")
    asset_fetch.add_argument("asset_id")
    asset_fetch.add_argument("--cache", type=Path, required=True)
    projects = commands.add_parser("projects", help="list research projects")
    project_commands = projects.add_subparsers(dest="projects_command", required=True)
    project_commands.add_parser("list", help="list registered projects, jobs and assets")
    project_register = project_commands.add_parser("register", help="register project metadata")
    project_register.add_argument("project_id")
    project_register.add_argument("--name")
    project_register.add_argument("--repository")
    project_register.add_argument("--documentation-path")
    project_get = project_commands.add_parser("get", help="show project metadata")
    project_get.add_argument("project_id")
    sweeps = commands.add_parser("sweeps", help="inspect parameter sweep groups")
    sweep_commands = sweeps.add_subparsers(dest="sweeps_command", required=True)
    sweep_status_parser = sweep_commands.add_parser("status", help="summarize a sweep and compare successful runs")
    sweep_status_parser.add_argument("sweep_id")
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
    index = storage_commands.add_parser("index", help="search and refresh metadata-only server file indexes")
    index_commands = index.add_subparsers(dest="index_command", required=True)
    index_status = index_commands.add_parser("status", help="show indexed roots and their scan status")
    index_status.add_argument("--node-id")
    index_scan = index_commands.add_parser("scan", help="scan configured roots once and update the central index")
    index_scan.add_argument("--node-id")
    index_scan.add_argument("--root")
    index_search = index_commands.add_parser("search", help="find files by name, path or metadata")
    index_search.add_argument("query", nargs="?")
    index_search.add_argument("--node-id")
    index_search.add_argument("--filename")
    index_search.add_argument("--path")
    index_search.add_argument("--kind", choices=("file", "directory", "symlink", "other"))
    index_search.add_argument("--min-size", type=int)
    index_search.add_argument("--max-size", type=int)
    index_search.add_argument("--limit", type=int, default=100)
    index_search.add_argument("--offset", type=int, default=0)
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
    archive_commands = commands.add_parser("archive", help="inspect published experiment archives")
    archive_subcommands = archive_commands.add_subparsers(dest="archive_command", required=True)
    archive_verify = archive_subcommands.add_parser("verify", help="recheck a published archive")
    archive_verify.add_argument("run_id")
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
        project_registry = ProjectRegistry(database)
        if args.command == "storage" and args.storage_command == "cache-inventory":
            result = worker_cache_inventory(config, password=password)
        elif args.command == "storage" and args.storage_command == "index":
            file_index = FileIndex(database)
            roots = configured_index_roots(config)
            for root in roots:
                file_index.register_root(root["node_id"], root["root_path"])
            if args.index_command == "status":
                result = []
                for root in roots:
                    if args.node_id is not None and root["node_id"] != args.node_id:
                        continue
                    status = file_index.effective_root_status(root["node_id"], root["root_path"]) or {}
                    result.append(dict(root, **{
                        key: status.get(key)
                        for key in ("scan_status", "scan_started_at", "scan_completed_at", "last_updated_at", "indexed_entries", "scan_error", "covered_by")
                    }))
            elif args.index_command == "scan":
                result = scan_configured_roots(
                    file_index, config, node_id=args.node_id, root_path=args.root,
                    password=password,
                )
            else:
                result = file_index.search(
                    query=args.query, node_id=args.node_id, filename=args.filename,
                    path=args.path, kind=args.kind, min_size=args.min_size,
                    max_size=args.max_size, limit=args.limit, offset=args.offset,
                )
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
            if args.projects_command == "list":
                result = list_projects(queue, registry, project_registry)
            elif args.projects_command == "register":
                result = project_registry.register(
                    args.project_id, args.name, args.repository,
                    args.documentation_path,
                )
            else:
                result = project_registry.get(
                    args.project_id, list_projects(queue, registry, project_registry)
                )
        elif args.command == "sweeps":
            result = sweep_status(args.sweep_id, config, queue, registry, password=password)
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
            elif args.assets_command == "pin":
                result = registry.pin(args.asset_id, pinned=not args.unpin)
            else:
                result = fetch(config, args.asset_id, args.cache, password=password, registry=registry)
        elif args.command == "jobs":
            if args.jobs_command == "submit":
                spec = yaml.safe_load(args.spec.read_text())
                spec = resolve_file_requirements(spec, FileIndex(database), config)
                spec = resolve_source_inputs(resolve_job_inputs(spec, registry), config, password=password)
                spec = resolve_source_workspace(spec, config, password=password)
                placement = live_placement_report(spec, config, queue, password=password)
                result = queue.submit(spec)
                result["placement"] = placement
            elif args.jobs_command == "sweep":
                spec = yaml.safe_load(args.spec.read_text())
                spec = resolve_file_requirements(spec, FileIndex(database), config)
                spec = resolve_source_inputs(resolve_job_inputs(spec, registry), config, password=password)
                spec = resolve_source_workspace(spec, config, password=password)
                placement = live_placement_report(spec, config, queue, password=password)
                sweep_id, specifications = expand_parameter_sweep(spec)
                jobs = queue.submit_many(specifications)
                for job in jobs:
                    job["placement"] = placement
                result = {"sweep_id": sweep_id, "job_count": len(jobs), "jobs": jobs,
                          "placement": placement}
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
                            node.get("ssh_host"), "cancel_job",
                            password=password_for_node(config, existing["assigned_node"], password),
                            state_path=existing["remote_state_path"],
                        )
                else:
                    result = queue.cancel(args.job_id)
            elif args.jobs_command == "retry":
                resource_overrides = json.loads(args.resources) if args.resources else None
                if resource_overrides is not None and not isinstance(resource_overrides, dict):
                    raise ValueError("--resources must be a JSON object")
                result = queue.retry(args.job_id, resource_overrides=resource_overrides)
            elif args.jobs_command == "diagnose-oom":
                result = diagnose_gpu_oom(config, queue, queue.get(args.job_id), password=password)
            elif args.jobs_command == "logs":
                existing = queue.get(args.job_id)
                if existing.get("execution_backend") == "weft":
                    result = WeftBackend(config, password=password).logs(existing["backend_job_id"])
                else:
                    node = node_for_job(config, existing)
                    result = call_endpoint(
                        node.get("ssh_host"), "job_logs",
                        password=password_for_node(config, existing["assigned_node"], password),
                        log_path=existing["log_path"],
                    )
            elif args.jobs_command == "run-next":
                result = run_next_job(config, queue, password=password)
            else:
                cluster = cluster_status(config, password=password)
                result = queue.reserve_next(
                    cluster, config.get("input_locations"),
                    max_shared_gpu_utilization_percent=config.get("scheduler", {}).get(
                        "max_shared_gpu_utilization_percent", 50,
                    ),
                    environment_launchers=configured_environment_launchers(config),
                )
        elif args.command == "cluster":
            nodes = NodeRegistry(args.config, database)
            if args.cluster_command == "list":
                result = nodes.list()
            elif args.cluster_command == "add":
                node = {
                    "ssh_host": args.ssh_host,
                    "audit_paths": args.audit_path,
                    "usage_paths": args.usage_path,
                    "asset_source_roots": args.asset_source_root,
                    "file_index_roots": args.file_index_root,
                    "environments": parse_environment_launchers(args.environment_launcher),
                }
                for field, value in (
                    ("worker_state_dir", args.worker_state_dir),
                    ("worker_asset_cache", args.worker_asset_cache),
                    ("worker_fetch_launcher", args.worker_fetch_launcher),
                    ("weft_host", args.weft_host),
                    ("ssh_password_env", args.ssh_password_env),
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
        elif args.command == "fetch" or (args.command == "assets" and args.assets_command == "fetch"):
            result = fetch(config, args.asset_id, args.cache, password=password, registry=registry)
        elif args.command == "publish":
            lock_dir = Path.home() / ".cache" / "multiserver" / "locks"
            result = publish(config, args.run_id, args.source, json.loads(args.spec.read_text()), lock_dir, password=password)
        elif args.command == "verify" or (args.command == "archive" and args.archive_command == "verify"):
            run_id = identifier(args.run_id)
            result = None
            failures = []
            for archive in storage_targets(config):
                try:
                    result = call_endpoint(
                        archive.get("ssh_host"), "verify",
                        password=_archive_password(config, archive, password),
                        root=str(absolute_path(archive["root"])), run_id=run_id,
                    )
                    break
                except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
                    failures.append(str(exc))
            if result is None:
                raise ValueError("Could not verify run in configured archive roots: " + "; ".join(failures))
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
