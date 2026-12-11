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


def telemetry(roots):
    memory = {}
    try:
        with open("/proc/meminfo", "r") as stream:
            for line in stream:
                key, value = line.split(":", 1)
                if key in ("MemTotal", "MemAvailable", "SwapTotal", "SwapFree"):
                    memory[key] = int(value.strip().split()[0]) * 1024
    except OSError:
        pass

    gpus = []
    try:
        output = subprocess.check_output(
            ["nvidia-smi", "--query-gpu=index,name,uuid,utilization.gpu,memory.total,memory.used,temperature.gpu,power.draw", "--format=csv,noheader,nounits"],
            universal_newlines=True, stderr=subprocess.DEVNULL, timeout=5,
        )
        for line in output.splitlines():
            fields = [field.strip() for field in line.split(",")]
            if len(fields) == 8:
                gpus.append({
                    "index": int(fields[0]), "name": fields[1], "uuid": fields[2],
                    "utilization_percent": _number(fields[3]),
                    "memory_total_mib": _number(fields[4]),
                    "memory_used_mib": _number(fields[5]),
                    "temperature_c": _number(fields[6]), "power_w": _number(fields[7]),
                })
    except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired, ValueError):
        pass

    processes = []
    try:
        output = subprocess.check_output(
            ["nvidia-smi", "--query-compute-apps=gpu_uuid,pid,process_name,used_memory", "--format=csv,noheader,nounits"],
            universal_newlines=True, stderr=subprocess.DEVNULL, timeout=5,
        )
        for line in output.splitlines():
            fields = [field.strip() for field in line.split(",", 3)]
            if len(fields) == 4:
                processes.append({
                    "gpu_uuid": fields[0], "pid": int(fields[1]),
                    "process_name": fields[2], "memory_used_mib": _number(fields[3]),
                })
    except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired, ValueError):
        pass

    disks = inventory(roots, [])
    return {
        "hostname": __import__("socket").gethostname(),
        "timestamp": __import__("time").time(),
        "cpu_count": os.cpu_count(),
        "load_average": list(os.getloadavg()) if hasattr(os, "getloadavg") else None,
        "memory": memory,
        "gpus": gpus,
        "gpu_processes": processes,
        "disks": disks,
    }


def _number(value):
    try:
        return float(value) if "." in value else int(value)
    except ValueError:
        return None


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
    if operation == "telemetry":
        return telemetry(data["roots"])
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
