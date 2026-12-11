"""Operations executed at the storage or inventory endpoint."""

import errno
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys


def digest(path):
    checksum = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            checksum.update(chunk)
    return checksum.hexdigest()


def inventory(roots, usage_paths):
    results = []
    for root in roots:
        try:
            stats = os.statvfs(root)
            result = {
                "path": root,
                "capacity_bytes": stats.f_blocks * stats.f_frsize,
                "available_bytes": stats.f_bavail * stats.f_frsize,
                "available_inodes": stats.f_favail,
                "filesystem": subprocess.check_output(
                ["df", "-P", root], universal_newlines=True
                ).splitlines()[-1],
            }
            results.append(result)
        except (OSError, subprocess.CalledProcessError) as exc:
            results.append({"path": root, "error": str(exc)})
    for root in usage_paths:
        try:
            size = subprocess.check_output(
                ["du", "-skx", root], universal_newlines=True
            ).split()[0]
            results.append({"path": root, "allocated_bytes": int(size) * 1024})
        except (OSError, subprocess.CalledProcessError) as exc:
            results.append({"path": root, "error": str(exc)})
    return results


def resolve_file(root, relative):
    if Path(relative).is_absolute():
        raise ValueError(f"Expected a relative path: {relative}")
    current = root
    for part in Path(relative).parts:
        if part == "..":
            raise ValueError(f"Path leaves its root: {relative}")
        current = current / part
        if current.is_symlink():
            raise ValueError(f"Symlinks are unsupported: {current}")
    if not current.is_file():
        raise ValueError(f"Expected a regular file: {current}")
    return current


def verify(directory, manifest):
    for entry in manifest["files"]:
        path = resolve_file(directory, entry["path"])
        if path.stat().st_size != entry["bytes"] or digest(path) != entry["sha256"]:
            raise ValueError(f"Archive verification failed: {entry['path']}")


def published(directory, manifest):
    if directory.is_symlink():
        raise ValueError(f"Archive path is a symlink: {directory}")
    if not directory.exists():
        return False
    existing = json.loads(resolve_file(directory, "manifest.json").read_text())
    if existing != manifest:
        raise ValueError(f"Run ID already has a different manifest: {directory.name}")
    verify(directory, manifest)
    return True


def dispatch(operation, data):
    if operation == "inventory":
        return inventory(data["roots"], data["usage_paths"])
    root = Path(data["root"])
    final = root / "runs" / data["run_id"]
    if operation == "verify":
        manifest = json.loads(resolve_file(final, "manifest.json").read_text())
        verify(final, manifest)
        return manifest

    manifest = data["manifest"]
    if operation == "status":
        return published(final, manifest)
    stage = root / ".staging" / data["run_id"] / data["stage_key"]
    if operation == "prepare":
        stage.mkdir(parents=True, exist_ok=True)
        marker = stage / ".expected.json"
        serialized = json.dumps(manifest, sort_keys=True)
        # An interrupted transfer can be resumed with the exact same manifest.
        if marker.exists():
            if marker.read_text() != serialized:
                raise ValueError(f"Staging contains a different manifest: {stage.name}")
        else:
            temporary = stage / f".expected.{os.getpid()}.tmp"
            temporary.write_text(serialized)
            try:
                os.link(temporary, marker)
            except FileExistsError:
                if marker.read_text() != serialized:
                    raise ValueError(f"Staging contains a different manifest: {stage.name}")
            finally:
                temporary.unlink()
        for entry in manifest["files"]:
            (stage / entry["path"]).parent.mkdir(parents=True, exist_ok=True)
        return str(stage)

    if operation != "commit":
        raise ValueError(f"Unknown endpoint operation: {operation}")
    if published(final, manifest):
        return str(final)
    verify(stage, manifest)
    temporary = stage / f".manifest.{os.getpid()}.tmp"
    temporary.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n")
    temporary.replace(stage / "manifest.json")
    final.parent.mkdir(parents=True, exist_ok=True)
    try:
        stage.rename(final)
    except OSError as exc:
        if exc.errno not in (errno.EEXIST, errno.ENOTEMPTY) or not published(final, manifest):
            raise
    return str(final)


if __name__ == "__main__":
    print(json.dumps(dispatch(sys.argv[1], json.load(sys.stdin)), ensure_ascii=False))
