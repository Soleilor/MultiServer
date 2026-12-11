"""Operations executed at the storage or inventory endpoint."""

from concurrent.futures import ThreadPoolExecutor
import errno
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
import time


_LOCAL_WORKERS = []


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


def _write_json(path, data):
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(data, ensure_ascii=False))
    os.replace(str(temporary), str(path))


def launch_job(data):
    job_id = data["job_id"]
    if not re.fullmatch(r"[0-9a-f-]{36}", job_id):
        raise ValueError("Invalid job ID")
    command = data["command"]
    if not isinstance(command, list) or not command or not all(isinstance(x, str) for x in command):
        raise ValueError("Job command must be a non-empty list of strings")
    cwd = Path(data["working_directory"]).expanduser().resolve(strict=True)
    if not cwd.is_dir():
        raise ValueError("Job working_directory must be an existing directory")
    state_dir = Path(data["state_dir"]).expanduser().resolve()
    environment = data.get("env", {})
    if not isinstance(environment, dict) or not all(
        isinstance(key, str) and isinstance(value, str) for key, value in environment.items()
    ):
        raise ValueError("Job env must map strings to strings")
    state_dir.mkdir(parents=True, exist_ok=True)
    state_path = state_dir / (job_id + ".json")
    log_path = state_dir / (job_id + ".log")
    if state_path.exists():
        existing = json.loads(state_path.read_text())
        if existing.get("job_id") != job_id:
            raise ValueError("Remote job state collision")
        return existing
    payload = {
        "job_id": job_id,
        "command": command,
        "cwd": str(cwd),
        "env": data.get("env", {}),
        "state_path": str(state_path),
        "log_path": str(log_path),
        "gpu_indices": data.get("gpu_indices", []),
    }
    encoded = __import__("base64").b64encode(json.dumps(payload).encode()).decode("ascii")
    runner = '''import base64, json, os, signal, subprocess, sys, time
p = json.loads(base64.b64decode(sys.argv[1]))
state_path = p["state_path"]
child = [None]
cancelled = [False]
def write_state(state):
    temporary = state_path + ".tmp"
    with open(temporary, "w") as stream:
        json.dump(state, stream)
    os.replace(temporary, state_path)
def handle_cancel(signum, frame):
    cancelled[0] = True
    if child[0] is not None and child[0].poll() is None:
        child[0].send_signal(signum)
signal.signal(signal.SIGTERM, handle_cancel)
write_state({"job_id":p["job_id"],"status":"starting","host":os.uname().nodename,"worker_pid":os.getpid(),"started_at":time.time()})
environment = os.environ.copy()
environment.update(p["env"])
if p["gpu_indices"]:
    environment["CUDA_VISIBLE_DEVICES"] = ",".join(str(index) for index in p["gpu_indices"])
with open(p["log_path"], "ab", buffering=0) as log:
    try:
        process = subprocess.Popen(p["command"], cwd=p["cwd"], env=environment, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
    except Exception as error:
        write_state({"job_id":p["job_id"],"status":"failed","host":os.uname().nodename,"worker_pid":os.getpid(),"error":str(error),"log_path":p["log_path"],"finished_at":time.time()})
        raise SystemExit(1)
    child[0] = process
    write_state({"job_id":p["job_id"],"status":"running","host":os.uname().nodename,"pid":process.pid,"worker_pid":os.getpid(),"log_path":p["log_path"],"started_at":time.time()})
    exit_code = process.wait()
final_status = "cancelled" if cancelled[0] else ("succeeded" if exit_code == 0 else "failed")
write_state({"job_id":p["job_id"],"status":final_status,"host":os.uname().nodename,"pid":process.pid,"worker_pid":os.getpid(),"exit_code":exit_code,"log_path":p["log_path"],"finished_at":time.time()})
'''
    with open(os.devnull, "wb") as null:
        worker = subprocess.Popen(
            [sys.executable, "-c", runner, encoded],
            stdin=null, stdout=null, stderr=null, close_fds=True,
            start_new_session=True,
        )
    _LOCAL_WORKERS.append(worker)
    return {
        "job_id": job_id, "status": "starting", "worker_pid": worker.pid,
        "state_path": str(state_path), "log_path": str(log_path),
    }


def job_status(data):
    for worker in _LOCAL_WORKERS[:]:
        if worker.poll() is not None:
            _LOCAL_WORKERS.remove(worker)
    path = Path(data["state_path"]).expanduser()
    if not path.exists():
        return {"status": "unknown", "state_path": str(path)}
    state = json.loads(path.read_text())
    if state.get("status") in ("starting", "running"):
        worker_alive = _process_alive(state.get("worker_pid"))
        task_alive = _process_alive(state.get("pid"))
        if not worker_alive and task_alive:
            state["status"] = "orphaned"
        elif not worker_alive and not task_alive:
            state["status"] = "stale"
    return state


def _process_alive(pid):
    if pid is None:
        return False
    try:
        os.kill(int(pid), 0)
        with open("/proc/{}/stat".format(int(pid)), "r") as stream:
            return stream.read().split()[2] != "Z"
    except (OSError, ValueError, IndexError):
        return False


def cancel_job(data):
    path = Path(data["state_path"]).expanduser()
    state = json.loads(path.read_text())
    if state.get("status") not in ("starting", "running"):
        return state
    worker_pid = state.get("worker_pid")
    if not worker_pid:
        raise ValueError("Worker process ID is not available yet")
    os.killpg(int(worker_pid), signal.SIGTERM)
    return {"job_id": state["job_id"], "status": "cancelling", "worker_pid": worker_pid}


def job_logs(data):
    path = Path(data["log_path"]).expanduser()
    if not path.is_file():
        raise ValueError(f"Job log does not exist: {path}")
    with path.open("rb") as stream:
        stream.seek(0, os.SEEK_END)
        size = stream.tell()
        stream.seek(max(0, size - data.get("max_bytes", 65536)))
        content = stream.read().decode("utf-8", errors="replace")
    return {"log_path": str(path), "content": content}


def read_json_asset(data):
    root = Path(data["root"]).expanduser().resolve(strict=True)
    relative = Path(data["relative_path"])
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError("Asset path must stay inside the configured storage root")
    path = root / relative
    if path.is_symlink() or not path.is_file():
        raise ValueError("Asset must be a regular file inside storage")
    resolved = path.resolve(strict=True)
    if root not in resolved.parents:
        raise ValueError("Asset path leaves the configured storage root")
    if resolved.stat().st_size > data.get("max_bytes", 2 * 1024 * 1024):
        raise ValueError("JSON asset exceeds the read size limit")
    return json.loads(resolved.read_text())


def inspect_job_output(data):
    root = Path(data["working_directory"]).expanduser().resolve(strict=True)
    relative = data["relative_path"]
    path = resolve_file(root, relative)
    stat = path.stat()
    return {"path": str(path), "size_bytes": stat.st_size, "sha256": digest(path)}


def prepare_backup_path(data):
    root = Path(data["root"]).expanduser().resolve(strict=True)
    relative = Path(data["relative_path"])
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise ValueError("Backup path must stay inside configured backup root")
    current = root
    for part in relative.parts[:-1]:
        current = current / part
        if current.is_symlink():
            raise ValueError("Symlinks are not allowed in backup path")
        current.mkdir(exist_ok=True)
    target = current / relative.parts[-1]
    partial = current / (relative.parts[-1] + ".multiserver-partial")
    if target.is_symlink() or partial.is_symlink():
        raise ValueError("Backup target or partial is a symlink")
    return {"path": str(target), "partial_path": str(partial)}


def inspect_backup_file(data):
    root = Path(data["root"]).expanduser().resolve(strict=True)
    relative = Path(data["relative_path"])
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise ValueError("Backup path must stay inside configured backup root")
    path = root / relative
    current = root
    for part in relative.parts:
        current = current / part
        if current.is_symlink():
            raise ValueError("Symlinks are not allowed in backup path")
    if not path.is_file():
        raise ValueError("Backup file is missing")
    resolved = path.resolve(strict=True)
    if root not in resolved.parents:
        raise ValueError("Backup path leaves the configured root")
    return {"size_bytes": path.stat().st_size, "sha256": digest(path)}


def commit_backup_file(data):
    paths = prepare_backup_path(data)
    partial = Path(paths["partial_path"])
    target = Path(paths["path"])
    if not partial.is_file() or partial.stat().st_size != data["size_bytes"] or digest(partial) != data["sha256"]:
        raise ValueError("Backup partial failed size or SHA-256 verification")
    if target.exists():
        if target.is_file() and not target.is_symlink() and target.stat().st_size == data["size_bytes"] and digest(target) == data["sha256"]:
            partial.unlink()
            return {"path": str(target), "already_present": True}
        raise ValueError("Backup destination already exists with different content")
    try:
        os.link(partial, target)
    except FileExistsError:
        if not target.is_file() or target.is_symlink() or target.stat().st_size != data["size_bytes"] or digest(target) != data["sha256"]:
            raise ValueError("Concurrent backup destination conflicts")
    partial.unlink()
    return {"path": str(target), "already_present": False}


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
    def verify_file(entry):
        path = resolve_file(directory, entry["path"])
        if path.stat().st_size != entry["bytes"] or digest(path) != entry["sha256"]:
            raise ValueError(f"Archive verification failed: {entry['path']}")


    with ThreadPoolExecutor(max_workers=4) as pool:
        for _ in pool.map(verify_file, manifest["files"]):
            pass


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


def cache_inventory(root, cutoff):
    root = Path(root).expanduser()
    if not root.is_absolute() or root.resolve() != root:
        raise ValueError("Cache root must be an absolute, non-symlink path")
    summary = {"root": str(root), "status": "scanned", "files": 0,
               "allocated_bytes": 0, "past_retention_files": 0,
               "past_retention_allocated_bytes": 0}
    if not root.exists():
        return dict(summary, status="missing")
    for directory in root.iterdir():
        if directory.is_symlink() or not directory.is_dir():
            continue
        if not re.fullmatch(r"[0-9a-f]{64}", directory.name):
            continue
        for path in directory.iterdir():
            if path.name.startswith("."):
                continue
            try:
                info = path.lstat()
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1:
                continue
            summary["files"] += 1
            summary["allocated_bytes"] += info.st_blocks * 512
            if info.st_mtime <= cutoff:
                summary["past_retention_files"] += 1
                summary["past_retention_allocated_bytes"] += info.st_blocks * 512
    return summary


def dispatch(operation, data):
    if operation == "inventory":
        return inventory(data["roots"], data["usage_paths"])
    if operation == "cache_inventory":
        return cache_inventory(data["root"], data["cutoff"])
    if operation == "telemetry":
        return telemetry(data["roots"])
    if operation == "launch_job":
        return launch_job(data)
    if operation == "job_status":
        return job_status(data)
    if operation == "cancel_job":
        return cancel_job(data)
    if operation == "job_logs":
        return job_logs(data)
    if operation == "read_json_asset":
        return read_json_asset(data)
    if operation == "inspect_job_output":
        return inspect_job_output(data)
    if operation == "prepare_backup_path":
        return prepare_backup_path(data)
    if operation == "inspect_backup_file":
        return inspect_backup_file(data)
    if operation == "commit_backup_file":
        return commit_backup_file(data)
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
