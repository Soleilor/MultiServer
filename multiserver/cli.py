"""Inventory servers, fetch versioned assets, and publish experiment results."""

import argparse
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

from .endpoint import digest, dispatch, resolve_file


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


def call_endpoint(host, operation, **data):
    if host is None:
        return dispatch(operation, data)
    command = shlex.join([
        "python3", "-c", ENDPOINT_SOURCE.read_text(), operation,
    ])
    output = subprocess.check_output(
        ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", identifier(host), command],
        input=json.dumps(data), text=True,
    )
    return json.loads(output)


def transfer(source, target, *, host=None, upload=False, resume=False):
    command = ["rsync"]
    if resume:
        command += ["--partial", "--checksum"]
    if host is not None:
        command += ["--protect-args", "-e", "ssh -o BatchMode=yes -o ConnectTimeout=8"]
        alias = identifier(host)
        if upload:
            target = f"{alias}:{target}"
        else:
            source = f"{alias}:{source}"
    # Keep stdout available for the CLI's JSON result.
    subprocess.run([*command, "--", str(source), str(target)], check=True, stdout=sys.stderr)


def audit(config):
    def inspect(item):
        node_id, node = item
        try:
            roots = [str(absolute_path(path)) for path in node["audit_paths"]]
            usage = [str(absolute_path(path)) for path in node.get("usage_paths", [])]
            return node_id, call_endpoint(
                node.get("ssh_host"), "inventory", roots=roots, usage_paths=usage
            )
        except (OSError, ValueError, subprocess.CalledProcessError) as exc:
            return node_id, {"error": str(exc)}

    with ThreadPoolExecutor(max_workers=4) as pool:
        return dict(pool.map(inspect, config["nodes"].items()))


def fetch(config, asset_id, cache):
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
        transfer(remote_path, temporary, host=config["storage"].get("ssh_host"))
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


def publish(config, run_id, source, spec, lock_dir):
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
        if call_endpoint(host, "status", **params):
            return {"run_id": run_id, "path": str(Path(root) / "runs" / run_id), "existing": True}
        stage = Path(call_endpoint(host, "prepare", **params))
        for entry in manifest["files"]:
            relative = entry["path"]
            transfer(source / relative, stage / relative, host=host, upload=True, resume=True)
        destination = call_endpoint(host, "commit", **params)
    return {"run_id": run_id, "path": destination, "existing": False}


def parser():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--config", type=Path, required=True)
    commands = cli.add_subparsers(dest="command", required=True)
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
        if args.command == "audit":
            result = audit(config)
        elif args.command == "fetch":
            result = fetch(config, args.asset_id, args.cache)
        elif args.command == "publish":
            lock_dir = Path.home() / ".cache" / "multiserver" / "locks"
            result = publish(config, args.run_id, args.source, json.loads(args.spec.read_text()), lock_dir)
        else:
            archive = config["storage"]
            result = call_endpoint(
                archive.get("ssh_host"), "verify",
                root=str(absolute_path(archive["root"])), run_id=identifier(args.run_id),
            )
        print(json.dumps(result, ensure_ascii=False, indent=2))
        if args.command == "audit" and any(
            isinstance(node, dict) or any("error" in path for path in node)
            for node in result.values()
        ):
            return 1
        return 0
    except (OSError, TypeError, ValueError, KeyError, subprocess.CalledProcessError) as exc:
        print(f"multiserver: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
