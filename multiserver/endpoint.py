"""Operations executed at the storage or inventory endpoint."""

from concurrent.futures import ThreadPoolExecutor
import errno
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import signal
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import time


_LOCAL_WORKERS = []
_GIT_LFS_POINTER = b"version https://git-lfs.github.com/spec/v1"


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


def _gitlinks(repository_root, revision):
    try:
        output = subprocess.check_output(
            ["git", "-C", str(repository_root), "ls-tree", "-rz", "--full-tree", revision],
            stderr=subprocess.DEVNULL, timeout=30,
        )
    except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        raise ValueError("Could not read the pinned Git tree") from exc
    links = []
    for record in output.split(b"\0"):
        if not record:
            continue
        metadata, raw_path = record.split(b"\t", 1)
        mode, kind, object_id = metadata.split(b" ", 2)
        if mode != b"160000" or kind != b"commit":
            continue
        relative = PurePosixPath(os.fsdecode(raw_path))
        if relative.is_absolute() or not relative.parts or ".." in relative.parts:
            raise ValueError("Git tree contains an unsafe submodule path")
        links.append((relative, object_id.decode("ascii").lower()))
    return links


def _collect_git_submodules(repository_root, revision, relative_root=PurePosixPath("."), depth=0):
    if depth > 32:
        raise ValueError("Git submodule nesting exceeds the supported depth")
    components = []
    for relative, pinned_revision in _gitlinks(repository_root, revision):
        checkout = repository_root.joinpath(*relative.parts)
        cursor = repository_root
        for part in relative.parts:
            cursor = cursor / part
            if cursor.is_symlink():
                raise ValueError("Git submodule checkout contains a symlink path")
        try:
            checkout_root = checkout.resolve(strict=True)
            if not checkout_root.is_dir():
                raise ValueError("not a directory")
            top_level = Path(subprocess.check_output(
                ["git", "-C", str(checkout_root), "rev-parse", "--show-toplevel"],
                universal_newlines=True, stderr=subprocess.DEVNULL, timeout=15,
            ).strip()).resolve(strict=True)
            head = subprocess.check_output(
                ["git", "-C", str(checkout_root), "rev-parse", "--verify", "HEAD^{commit}"],
                universal_newlines=True, stderr=subprocess.DEVNULL, timeout=15,
            ).strip().lower()
            changes = subprocess.check_output(
                ["git", "-C", str(checkout_root), "status", "--porcelain", "--untracked-files=normal"],
                universal_newlines=True, stderr=subprocess.DEVNULL, timeout=30,
            )
        except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired, ValueError) as exc:
            raise ValueError("Git submodule is missing or unavailable: " + relative.as_posix()) from exc
        if top_level != checkout_root:
            raise ValueError("Git submodule path is not an independent checkout: " + relative.as_posix())
        if head != pinned_revision:
            raise ValueError("Git submodule checkout does not match its pinned commit: " + relative.as_posix())
        if changes:
            raise ValueError("Git submodule has uncommitted or untracked changes: " + relative.as_posix())
        snapshot_path = relative if relative_root == PurePosixPath(".") else relative_root / relative
        components.append({
            "repository_root": str(checkout_root),
            "relative_path": snapshot_path.as_posix(),
            "revision": pinned_revision,
        })
        components.extend(_collect_git_submodules(
            checkout_root, pinned_revision, snapshot_path, depth + 1,
        ))
    return components


def verify_git_revision(data):
    working_directory = Path(data["working_directory"]).expanduser().resolve(strict=True)
    revision = data.get("git_revision")
    if not isinstance(revision, str) or not re.fullmatch(r"(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})", revision):
        raise ValueError("git_revision must be a full Git commit ID")

    try:
        repository_root = Path(subprocess.check_output(
            ["git", "-C", str(working_directory), "rev-parse", "--show-toplevel"],
            universal_newlines=True, stderr=subprocess.DEVNULL, timeout=15,
        ).strip()).resolve(strict=True)
        head = subprocess.check_output(
            ["git", "-C", str(repository_root), "rev-parse", "--verify", "HEAD^{commit}"],
            universal_newlines=True, stderr=subprocess.DEVNULL, timeout=15,
        ).strip().lower()
        requested = subprocess.check_output(
            ["git", "-C", str(repository_root), "rev-parse", "--verify", revision + "^{commit}"],
            universal_newlines=True, stderr=subprocess.DEVNULL, timeout=15,
        ).strip().lower()
        changes = subprocess.check_output(
            ["git", "-C", str(repository_root), "status", "--porcelain", "--untracked-files=normal"],
            universal_newlines=True, stderr=subprocess.DEVNULL, timeout=30,
        )
    except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        raise ValueError("Could not verify the requested Git source revision") from exc

    try:
        working_directory.relative_to(repository_root)
    except ValueError as exc:
        raise ValueError("working_directory is outside the Git repository") from exc
    if head != requested:
        raise ValueError("Git HEAD does not match git_revision")
    submodules = _collect_git_submodules(repository_root, requested)
    if changes:
        raise ValueError("Git working tree has uncommitted or untracked changes")
    components = [{
        "repository_root": str(repository_root),
        "relative_path": ".",
        "revision": requested,
    }, *submodules]
    return {
        "repository_root": str(repository_root),
        "working_directory": str(working_directory),
        "revision": requested,
        "clean": True,
        "has_submodules": bool(submodules),
        "git_components": components,
    }

def _parse_lfs_pointer(content):
    try:
        lines = content.decode("ascii").splitlines()
    except UnicodeDecodeError as exc:
        raise ValueError("Git LFS pointer is not valid ASCII") from exc
    if len(lines) != 3 or lines[0] != _GIT_LFS_POINTER.decode("ascii"):
        raise ValueError("Git LFS pointer format or extensions are unsupported")
    object_match = re.fullmatch(r"oid sha256:([0-9a-f]{64})", lines[1])
    size_match = re.fullmatch(r"size ([0-9]+)", lines[2])
    if not object_match or not size_match:
        raise ValueError("Git LFS pointer is malformed")
    return {"sha256": object_match.group(1), "size_bytes": int(size_match.group(1))}


def _copy_lfs_payload(source_root, relative_path, destination, pointer, mode):
    source_root = Path(source_root).resolve(strict=True)
    source_path = source_root.joinpath(*relative_path.parts)
    if source_path.is_symlink() or not source_path.is_file():
        raise ValueError("Git LFS materialized payload is missing: " + relative_path.as_posix())
    try:
        source_path.resolve(strict=True).relative_to(source_root)
    except ValueError as exc:
        raise ValueError("Materialized Git LFS payload leaves its repository") from exc
    checksum = hashlib.sha256()
    size = 0
    try:
        with source_path.open("rb") as source, destination.open("xb") as output:
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                checksum.update(chunk)
                size += len(chunk)
                output.write(chunk)
        if size != pointer["size_bytes"] or checksum.hexdigest() != pointer["sha256"]:
            raise ValueError("Git LFS payload failed size or SHA-256 verification: " + relative_path.as_posix())
        destination.chmod(mode & 0o777)
    except Exception:
        try:
            destination.unlink()
        except FileNotFoundError:
            pass
        raise


def _extract_git_archive(repository_root, revision, destination, source_root=None):
    repository_root = Path(repository_root).resolve(strict=True)
    source_root = Path(source_root or repository_root).resolve(strict=True)
    destination.mkdir(parents=True, exist_ok=True)
    process = subprocess.Popen(
        ["git", "-c", "filter.lfs.process=", "-c", "filter.lfs.smudge=cat",
         "-c", "filter.lfs.required=false", "-C", str(repository_root),
         "archive", "--format=tar", revision],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    lfs_files = []
    try:
        with tarfile.open(fileobj=process.stdout, mode="r|") as archive:
            for member in archive:
                relative = PurePosixPath(member.name)
                if relative.is_absolute() or ".." in relative.parts or not relative.parts:
                    raise ValueError("Git archive contains an unsafe path")
                target = destination.joinpath(*relative.parts)
                current = destination
                for part in relative.parts[:-1]:
                    current = current / part
                    if current.is_symlink():
                        raise ValueError("Git archive path traverses a symlink")
                    if current.exists() and not current.is_dir():
                        raise ValueError("Git archive path traverses a non-directory")
                    current.mkdir(exist_ok=True)
                if member.isdir():
                    target.mkdir(exist_ok=True)
                    continue
                if member.issym():
                    link = Path(member.linkname)
                    if link.is_absolute():
                        raise ValueError("Git archive contains an absolute symlink")
                    resolved_link = (target.parent / link).resolve(strict=False)
                    try:
                        resolved_link.relative_to(destination.resolve())
                    except ValueError as exc:
                        raise ValueError("Git archive symlink leaves the source snapshot") from exc
                    target.symlink_to(member.linkname)
                    continue
                if not member.isreg():
                    raise ValueError("Git archive contains an unsupported file type")
                source = archive.extractfile(member)
                if source is None:
                    raise ValueError("Git archive contains an unreadable file")
                with source:
                    first_chunk = source.read(128)
                    if first_chunk.startswith(_GIT_LFS_POINTER):
                        pointer_content = first_chunk + source.read(2049 - len(first_chunk))
                        if len(pointer_content) > 2048 or source.read(1):
                            raise ValueError("Git LFS pointer is unexpectedly large")
                        pointer = _parse_lfs_pointer(pointer_content)
                        _copy_lfs_payload(source_root, relative, target, pointer, member.mode)
                        lfs_files.append({
                            "path": relative.as_posix(),
                            "sha256": pointer["sha256"],
                            "size_bytes": pointer["size_bytes"],
                        })
                    else:
                        with target.open("xb") as output:
                            output.write(first_chunk)
                            shutil.copyfileobj(source, output, length=1024 * 1024)
                        target.chmod(member.mode & 0o777)
        error = process.stderr.read().decode("utf-8", errors="replace")
        if process.wait() != 0:
            raise ValueError("Could not create Git source snapshot: " + error.strip())
    except tarfile.ReadError as exc:
        if process.poll() is None:
            process.kill()
        process.wait()
        error = process.stderr.read().decode("utf-8", errors="replace")
        if process.returncode:
            raise ValueError("Could not create Git source snapshot: " + error.strip()) from exc
        raise ValueError("Git source archive stream is invalid") from exc
    except Exception:
        if process.poll() is None:
            process.kill()
        process.wait()
        raise
    finally:
        if process.stdout:
            process.stdout.close()
        if process.stderr:
            process.stderr.close()
    return lfs_files

def create_git_snapshot(data):
    job_id = data["job_id"]
    if not re.fullmatch(r"[0-9a-f-]{36}", job_id):
        raise ValueError("Invalid job ID")
    verified = verify_git_revision(data)
    state_dir = Path(data["state_dir"]).expanduser().resolve()
    snapshots_dir = state_dir / "snapshots"
    state_dir.mkdir(parents=True, exist_ok=True)
    if snapshots_dir.is_symlink():
        raise ValueError("Worker source snapshot directory cannot be a symlink")
    snapshots_dir.mkdir(parents=True, exist_ok=True)
    snapshot_root = snapshots_dir / job_id
    if snapshot_root.is_symlink():
        raise ValueError("Existing job source snapshot cannot be a symlink")
    marker = snapshot_root / ".multiserver-source.json"
    working_directory = Path(verified["working_directory"])
    relative_working_directory = working_directory.relative_to(verified["repository_root"])
    component_revisions = [
        {"path": item["relative_path"], "revision": item["revision"]}
        for item in verified["git_components"]
    ]
    if snapshot_root.exists():
        if not marker.is_file():
            raise ValueError("Existing job source snapshot has no metadata")
        metadata = json.loads(marker.read_text())
        existing_components = metadata.get("components", [{
            "path": ".", "revision": metadata.get("revision"),
        }])
        if (
            metadata.get("revision") != verified["revision"]
            or metadata.get("working_directory") != relative_working_directory.as_posix()
            or existing_components != component_revisions
        ):
            raise ValueError("Existing job source snapshot does not match this job")
        return {
            "snapshot_root": str(snapshot_root),
            "working_directory": str(snapshot_root / relative_working_directory),
            "revision": verified["revision"],
        }

    temporary = Path(tempfile.mkdtemp(prefix="." + job_id + "-", dir=str(snapshots_dir)))
    try:
        lfs_files = []
        for component in verified["git_components"]:
            relative_component = PurePosixPath(component["relative_path"])
            destination = temporary
            if relative_component != PurePosixPath("."):
                for part in relative_component.parts:
                    destination = destination / part
                    if destination.is_symlink():
                        raise ValueError("Submodule destination traverses a symlink")
                    if destination.exists() and not destination.is_dir():
                        raise ValueError("Submodule destination traverses a non-directory")
                    destination.mkdir(exist_ok=True)
            extracted_lfs = _extract_git_archive(
                component["repository_root"], component["revision"], destination,
                source_root=component["repository_root"],
            )
            for entry in extracted_lfs:
                lfs_files.append({"component_path": component["relative_path"], **entry})
        marker = temporary / ".multiserver-source.json"
        if marker.exists() or marker.is_symlink():
            raise ValueError("Git source contains a reserved ResearchHub metadata path")
        marker.write_text(json.dumps({
            "revision": verified["revision"],
            "working_directory": relative_working_directory.as_posix(),
            "repository_root": verified["repository_root"],
            "components": component_revisions,
            "lfs_files": lfs_files,
        }, sort_keys=True))
        try:
            os.rename(str(temporary), str(snapshot_root))
        except FileExistsError:
            shutil.rmtree(temporary)
            return create_git_snapshot(data)
    except Exception:
        if temporary.exists():
            shutil.rmtree(temporary)
        raise
    return {
        "snapshot_root": str(snapshot_root),
        "working_directory": str(snapshot_root / relative_working_directory),
        "revision": verified["revision"],
    }


def _snapshot_source_rebuildable(metadata):
    repository_root = metadata.get("repository_root")
    revision = metadata.get("revision")
    if not isinstance(repository_root, str):
        return False
    try:
        verified = verify_git_revision({
            "working_directory": repository_root,
            "git_revision": revision,
        })
        actual_components = [
            {"path": item["relative_path"], "revision": item["revision"]}
            for item in verified["git_components"]
        ]
        expected_components = metadata.get("components", [{
            "path": ".", "revision": revision,
        }])
        if actual_components != expected_components:
            return False
        component_roots = {
            item["relative_path"]: Path(item["repository_root"])
            for item in verified["git_components"]
        }
        lfs_files = metadata.get("lfs_files", [])
        if not isinstance(lfs_files, list):
            return False
        for entry in lfs_files:
            if not isinstance(entry, dict):
                return False
            component_path = entry.get("component_path")
            relative = PurePosixPath(entry.get("path", ""))
            if (
                component_path not in component_roots
                or relative.is_absolute() or not relative.parts or ".." in relative.parts
                or not re.fullmatch(r"[0-9a-f]{64}", str(entry.get("sha256", "")))
                or not isinstance(entry.get("size_bytes"), int)
                or isinstance(entry.get("size_bytes"), bool)
            ):
                return False
            source = component_roots[component_path].joinpath(*relative.parts)
            if source.is_symlink() or not source.is_file():
                return False
            if source.stat().st_size != entry["size_bytes"] or digest(source) != entry["sha256"]:
                return False
        return True
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError,
            subprocess.TimeoutExpired):
        return False


def _validated_snapshot_state(data, allowed_statuses):
    job_id = data["job_id"]
    if not re.fullmatch(r"[0-9a-f-]{36}", job_id):
        raise ValueError("Invalid job ID")
    state_dir = Path(data["state_dir"]).expanduser().resolve(strict=True)
    state_path = Path(data["state_path"]).expanduser().resolve(strict=True)
    if state_path.parent != state_dir or state_path.name != job_id + ".json":
        raise ValueError("Job state path is outside the configured state directory")
    state = json.loads(state_path.read_text())
    if state.get("job_id") != job_id or state.get("status") not in allowed_statuses:
        raise ValueError("Source snapshot state is not eligible for cleanup")
    if _process_alive(state.get("worker_pid")):
        raise ValueError("Source snapshot cleanup requires the worker process to exit")
    if _process_alive(state.get("pid")):
        raise ValueError("Source snapshot cleanup requires the experiment process to exit")
    snapshot_root = state_dir / "snapshots" / job_id
    recorded_root = state.get("source_snapshot")
    if not recorded_root:
        raise ValueError("Job has no recorded source snapshot")
    if (state_dir / "snapshots").is_symlink():
        raise ValueError("Worker source snapshot directory cannot be a symlink")
    if Path(recorded_root).resolve(strict=False) != snapshot_root:
        raise ValueError("Recorded source snapshot path is invalid")
    if snapshot_root.is_symlink():
        raise ValueError("Source snapshot is not a regular directory")
    if not snapshot_root.exists():
        return {
            "job_id": job_id, "state": state, "state_dir": state_dir,
            "state_path": state_path, "snapshot_root": snapshot_root,
            "metadata": {}, "rebuildable": False, "snapshot_exists": False,
        }
    if not snapshot_root.is_dir():
        raise ValueError("Source snapshot is not a regular directory")
    marker = snapshot_root / ".multiserver-source.json"
    if marker.is_symlink() or not marker.is_file():
        raise ValueError("Source snapshot metadata is missing or unsafe")
    metadata = json.loads(marker.read_text())
    if not isinstance(metadata, dict) or not re.fullmatch(
        r"(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})", str(metadata.get("revision", "")),
    ):
        raise ValueError("Source snapshot metadata is invalid")
    if state.get("git_revision") != metadata.get("revision"):
        raise ValueError("Source snapshot revision does not match worker state")
    rebuildable = _snapshot_source_rebuildable(metadata)
    return {
        "job_id": job_id, "state": state, "state_dir": state_dir,
        "state_path": state_path, "snapshot_root": snapshot_root,
        "metadata": metadata, "rebuildable": rebuildable, "snapshot_exists": True,
    }


def inspect_git_snapshot(data):
    info = _validated_snapshot_state(data, {"failed", "cancelled"})
    state = info["state"]
    allocated_bytes = None
    try:
        output = subprocess.check_output(
            ["du", "-skx", str(info["snapshot_root"])],
            universal_newlines=True, stderr=subprocess.DEVNULL, timeout=60,
        )
        allocated_bytes = int(output.split()[0]) * 1024
    except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired, ValueError, IndexError):
        pass
    return {
        "job_id": info["job_id"], "status": state["status"],
        "finished_at": state.get("finished_at"),
        "snapshot_path": str(info["snapshot_root"]),
        "revision": info["metadata"].get("revision"),
        "allocated_bytes": allocated_bytes,
        "rebuildable": info["rebuildable"],
        "snapshot_exists": info["snapshot_exists"],
    }


def cleanup_git_snapshot(data):
    job_id = data["job_id"]
    # Successful snapshots are reclaimed after artifact archival. Failed and
    # cancelled snapshots require an expired retention window and rebuildable source.
    info = _validated_snapshot_state(data, {"succeeded", "failed", "cancelled"})
    state = info["state"]
    expected_path = data.get("snapshot_path")
    if expected_path is not None and str(info["snapshot_root"]) != expected_path:
        raise ValueError("Source snapshot path changed since preview")
    if not info["snapshot_exists"]:
        return {"cleaned": True, "already_removed": True}
    if state.get("status") != "succeeded":
        retention_before = data.get("retention_before")
        finished_at = info["state"].get("finished_at")
        if not isinstance(retention_before, (int, float)) or not isinstance(finished_at, (int, float)) or finished_at > retention_before:
            raise ValueError("Failed source snapshot has not reached its retention deadline")
        if not info["rebuildable"]:
            raise ValueError("Source revision is unavailable for reconstruction")
    shutil.rmtree(info["snapshot_root"])
    return {"cleaned": True, "already_removed": False}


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
    source_revision = data.get("git_revision")
    environment = data.get("env", {})
    if not isinstance(environment, dict) or not all(
        isinstance(key, str) and isinstance(value, str) for key, value in environment.items()
    ):
        raise ValueError("Job env must map strings to strings")
    state_path = state_dir / (job_id + ".json")
    log_path = state_dir / (job_id + ".log")
    if state_path.exists():
        existing = json.loads(state_path.read_text())
        if existing.get("job_id") != job_id:
            raise ValueError("Remote job state collision")
        return existing
    source_snapshot = None
    execution_cwd = cwd
    managed_source_snapshot = False
    prepared_snapshot_path = data.get("prepared_source_snapshot_path")
    if prepared_snapshot_path is not None:
        if source_revision is None:
            raise ValueError("A prepared source workspace requires git_revision")
        cache_root = Path(data["worker_asset_cache"]).expanduser()
        expected_root = cache_root / "source-inputs" / job_id / "workspace" / job_id
        prepared_root = Path(prepared_snapshot_path).expanduser()
        if (prepared_root != expected_root or prepared_root.is_symlink()
                or not prepared_root.is_dir() or prepared_root.resolve(strict=True) != prepared_root):
            raise ValueError("Prepared source workspace is outside the per-job worker cache")
        marker = prepared_root / ".multiserver-source.json"
        if marker.is_symlink() or not marker.is_file():
            raise ValueError("Prepared source workspace metadata is missing")
        metadata = json.loads(marker.read_text())
        if metadata.get("revision", "").lower() != source_revision.lower():
            raise ValueError("Prepared source workspace has a different Git revision")
        try:
            cwd.relative_to(prepared_root)
        except ValueError as exc:
            raise ValueError("Job working directory is outside the prepared source workspace") from exc
        source_snapshot = {
            "snapshot_root": str(prepared_root),
            "working_directory": str(cwd),
            "revision": source_revision,
        }
        execution_cwd = cwd
    elif source_revision is not None:
        source_snapshot = create_git_snapshot({
            "job_id": job_id, "working_directory": str(cwd),
            "git_revision": source_revision, "state_dir": str(state_dir),
        })
        execution_cwd = Path(source_snapshot["working_directory"])
        managed_source_snapshot = True
    else:
        state_dir.mkdir(parents=True, exist_ok=True)
    payload = {
        "job_id": job_id,
        "command": command,
        "cwd": str(execution_cwd),
        "source_snapshot": source_snapshot["snapshot_root"] if source_snapshot else None,
        "git_revision": source_snapshot["revision"] if source_snapshot else None,
        "env": data.get("env", {}),
        "state_path": str(state_path),
        "log_path": str(log_path),
        "gpu_indices": data.get("gpu_indices", []),
        "cleanup_paths": data.get("cleanup_paths", []),
    }
    encoded = __import__("base64").b64encode(json.dumps(payload).encode()).decode("ascii")
    runner = '''import base64, json, os, signal, subprocess, sys, time
from pathlib import Path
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
write_state({"job_id":p["job_id"],"status":"starting","host":os.uname().nodename,"worker_pid":os.getpid(),"execution_cwd":p["cwd"],"source_snapshot":p["source_snapshot"],"git_revision":p["git_revision"],"started_at":time.time()})
environment = os.environ.copy()
environment.update(p["env"])
if p["git_revision"]:
    environment["MULTISERVER_GIT_REVISION"] = p["git_revision"]
    environment["MULTISERVER_SOURCE_SNAPSHOT"] = p["source_snapshot"]
if p["gpu_indices"]:
    environment["CUDA_VISIBLE_DEVICES"] = ",".join(str(index) for index in p["gpu_indices"])
with open(p["log_path"], "ab", buffering=0) as log:
    try:
        process = subprocess.Popen(p["command"], cwd=p["cwd"], env=environment, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
    except Exception as error:
        write_state({"job_id":p["job_id"],"status":"failed","host":os.uname().nodename,"worker_pid":os.getpid(),"execution_cwd":p["cwd"],"source_snapshot":p["source_snapshot"],"git_revision":p["git_revision"],"error":str(error),"log_path":p["log_path"],"finished_at":time.time()})
        raise SystemExit(1)
    child[0] = process
    write_state({"job_id":p["job_id"],"status":"running","host":os.uname().nodename,"pid":process.pid,"worker_pid":os.getpid(),"execution_cwd":p["cwd"],"source_snapshot":p["source_snapshot"],"git_revision":p["git_revision"],"log_path":p["log_path"],"started_at":time.time()})
    exit_code = process.wait()
final_status = "cancelled" if cancelled[0] else ("succeeded" if exit_code == 0 else "failed")
cleanup_manifest = []
if final_status == "succeeded":
    for relative in p["cleanup_paths"]:
        path = Path(p["cwd"]) / relative
        item = {"relative_path":relative,"path":str(path)}
        try:
            info = path.lstat()
            if not path.is_file() or path.is_symlink() or info.st_uid != os.getuid() or info.st_nlink != 1:
                raise ValueError("not an owned regular file with a single link")
            after = path.lstat()
            if (info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns)!=(after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns):
                raise ValueError("file changed while its cleanup manifest was captured")
            item.update({"device":info.st_dev,"inode":info.st_ino,"size_bytes":info.st_size,"mtime_ns":info.st_mtime_ns,"status":"ready"})
        except (OSError, ValueError) as error:
            item.update({"status":"ineligible","error":str(error)})
        cleanup_manifest.append(item)
write_state({"job_id":p["job_id"],"status":final_status,"host":os.uname().nodename,"pid":process.pid,"worker_pid":os.getpid(),"execution_cwd":p["cwd"],"source_snapshot":p["source_snapshot"],"git_revision":p["git_revision"],"exit_code":exit_code,"log_path":p["log_path"],"cleanup_manifest":cleanup_manifest,"finished_at":time.time()})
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
        "execution_working_directory": str(execution_cwd),
        "source_snapshot_path": (
            source_snapshot["snapshot_root"] if source_snapshot and managed_source_snapshot else None
        ),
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
    max_bytes = data.get("max_bytes", 65536)
    offset = data.get("offset")
    tail = data.get("tail", True)
    if not isinstance(max_bytes, int) or isinstance(max_bytes, bool) or not 1 <= max_bytes <= 262144:
        raise ValueError("max_bytes must be an integer between 1 and 262144")
    if offset is not None and (not isinstance(offset, int) or isinstance(offset, bool) or offset < 0):
        raise ValueError("offset must be a non-negative integer")
    if not isinstance(tail, bool):
        raise ValueError("tail must be a Boolean")
    with path.open("rb") as stream:
        stream.seek(0, os.SEEK_END)
        size = stream.tell()
        start = max(0, size - max_bytes) if offset is None and tail else (offset or 0)
        stream.seek(start)
        content = stream.read(max_bytes)
    return {
        "log_path": str(path), "content": content.decode("utf-8", errors="replace"),
        "next_offset": start + len(content), "size_bytes": size,
        "truncated": start > 0 and offset is None,
    }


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


def capture_job_cleanup_manifest(data):
    working_directory = Path(data["working_directory"]).expanduser()
    if not working_directory.is_absolute() or working_directory.is_symlink():
        raise ValueError("Job working directory must be an absolute non-symlink directory")
    working_directory = working_directory.resolve(strict=True)
    if not working_directory.is_dir():
        raise ValueError("Job working directory must be a directory")
    roots = [Path(root).expanduser().resolve(strict=True) for root in data.get("allowed_roots", [])]
    if not roots:
        raise ValueError("At least one managed temporary root is required")
    paths = []
    handle_candidates = []
    candidate_identities = {}
    for relative_text in data.get("relative_paths", []):
        relative = Path(relative_text)
        if not relative_text or relative.is_absolute() or ".." in relative.parts or relative.as_posix() != relative_text:
            raise ValueError("Cleanup paths must be normalized safe relative paths")
        target = working_directory / relative
        if target.is_symlink():
            raise ValueError("Cleanup target is a symbolic link: " + str(target))
        resolved = target.resolve(strict=False)
        if not any(resolved != root and root in resolved.parents for root in roots):
            raise ValueError("Cleanup target is outside managed temporary roots: " + str(target))
        item = {"relative_path": relative.as_posix(), "path": str(target)}
        if target.exists():
            info = target.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1:
                raise ValueError("Cleanup target is not an exclusively owned regular file: " + str(target))
            identity = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
            handle_candidates.append(target)
            candidate_identities[target] = identity
            item.update({"device": info.st_dev, "inode": info.st_ino,
                         "size_bytes": info.st_size, "mtime_ns": info.st_mtime_ns,
                         "status": "ready"})
        else:
            item["status"] = "ready"
        paths.append(item)
    _ensure_cache_files_closed(handle_candidates)
    for target, identity in candidate_identities.items():
        current = target.lstat()
        current_identity = (current.st_dev, current.st_ino, current.st_size, current.st_mtime_ns)
        if current_identity != identity:
            raise ValueError("Cleanup target changed during inspection: " + str(target))
    return {"manifest": paths}


def cleanup_job_files(data):
    roots = [Path(root).expanduser().resolve(strict=True) for root in data.get("allowed_roots", [])]
    if not roots:
        raise ValueError("At least one managed temporary root is required")
    results = []
    candidates = []
    for item in data.get("manifest", []):
        path = Path(item["path"]).expanduser()
        result = {"path": str(path), "deleted": False}
        if not path.exists() and not path.is_symlink():
            result.update({"deleted": True, "already_absent": True})
            results.append(result)
            continue
        try:
            if item.get("status") != "ready":
                raise ValueError(item.get("error", "file was not eligible at job completion"))
            resolved = path.resolve(strict=True)
            if not any(resolved == root or root in resolved.parents for root in roots):
                raise ValueError("cleanup target is outside managed temporary roots")
            if path.is_symlink() or not path.is_file() or resolved != path:
                raise ValueError("cleanup target is no longer the same regular file")
            info = path.lstat()
            identity = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
            expected = (item["device"], item["inode"], item["size_bytes"], item["mtime_ns"])
            if identity != expected or info.st_uid != os.getuid() or info.st_nlink != 1:
                raise ValueError("cleanup target identity or ownership changed")
            if item.get("expected_sha256") and digest(path) != item["expected_sha256"]:
                raise ValueError("cleanup target content differs from its archived copy")
            candidates.append((path, item, result, expected))
        except (OSError, ValueError, KeyError) as error:
            result["error"] = str(error)
        results.append(result)

    if candidates:
        try:
            _ensure_cache_files_closed([candidate[0] for candidate in candidates])
        except (OSError, ValueError) as error:
            for _, _, result, _ in candidates:
                result["error"] = str(error)
            return {"results": results, "deleted_count": sum(item["deleted"] for item in results)}

    for path, item, result, expected in candidates:
        try:
            current = path.lstat()
            identity = (current.st_dev, current.st_ino, current.st_size, current.st_mtime_ns)
            if identity != expected:
                raise ValueError("cleanup target changed before removal")
            os.unlink(path)
            result.update({"deleted": True, "sha256": item.get("expected_sha256"), "size_bytes": item["size_bytes"]})
        except (OSError, ValueError, KeyError) as error:
            result["error"] = str(error)
    return {"results": results, "deleted_count": sum(item["deleted"] for item in results)}


def preview_archive_staging(data):
    configured_root = Path(data["root"]).expanduser()
    if not configured_root.is_absolute():
        raise ValueError("Archive root must be an absolute directory")
    root = configured_root.resolve(strict=True)
    if not root.is_dir() or root != configured_root:
        raise ValueError("Archive root must be a non-symlink directory")
    staging_root = root / ".staging"
    if not staging_root.exists():
        return {"status": "missing", "entries": [], "skipped": []}
    if staging_root.is_symlink() or not staging_root.is_dir():
        raise ValueError("Archive staging root is unsafe")
    active_run_ids = set(data.get("active_run_ids", []))
    cutoff = data["cutoff"]
    entries, skipped = [], []

    def inspect_tree(directory):
        size_bytes = 0
        latest_mtime = directory.lstat().st_mtime
        unsafe_path = None
        item_count = 0
        for current, directories, filenames in os.walk(directory, topdown=True, followlinks=False):
            current_path = Path(current)
            for name in list(directories):
                child = current_path / name
                info = child.lstat()
                if not stat.S_ISDIR(info.st_mode):
                    unsafe_path = str(child)
                    directories.remove(name)
                    continue
                item_count += 1
                latest_mtime = max(latest_mtime, info.st_mtime)
            for name in filenames:
                child = current_path / name
                info = child.lstat()
                if not stat.S_ISREG(info.st_mode):
                    unsafe_path = str(child)
                    continue
                item_count += 1
                size_bytes += info.st_size
                latest_mtime = max(latest_mtime, info.st_mtime)
        return size_bytes, latest_mtime, item_count, unsafe_path

    for run_path in sorted(staging_root.iterdir()):
        if run_path.is_symlink() or not run_path.is_dir():
            skipped.append({"path": str(run_path), "reason": "staging entry is not a real directory"})
            continue
        children = sorted(run_path.iterdir())
        paths = children or [run_path]
        for stage_path in paths:
            if stage_path.is_symlink() or not stage_path.is_dir():
                skipped.append({"path": str(stage_path), "reason": "staging entry is not a real directory"})
                continue
            size_bytes, latest_mtime, item_count, unsafe_path = inspect_tree(stage_path)
            entry = {
                "path": str(stage_path),
                "run_id": run_path.name,
                "stage_key": stage_path.name if stage_path != run_path else None,
                "bytes": size_bytes,
                "modified_at": latest_mtime,
                "preview_candidate": False,
            }
            if unsafe_path:
                entry.update({"status": "unsafe", "reason": "symlink or special file found: " + unsafe_path})
            elif run_path.name in active_run_ids:
                entry.update({"status": "active", "reason": "referenced by an active archive upload"})
            else:
                marker = stage_path / ".expected.json"
                recent = latest_mtime > cutoff
                if not marker.exists() and item_count == 0:
                    if recent:
                        entry.update({"status": "recent_empty", "reason": "empty staging directory is within the retention period"})
                    else:
                        entry.update({"status": "empty", "reason": "stale empty staging directory", "preview_candidate": True})
                elif not marker.exists() or marker.is_symlink() or not marker.is_file():
                    entry.update({"status": "incomplete_unknown", "reason": "no valid expected manifest, retained for review"})
                else:
                    try:
                        if marker.stat().st_size > 8 * 1024 * 1024:
                            raise ValueError("expected manifest is too large")
                        expected = json.loads(marker.read_text())
                        if not isinstance(expected, dict) or expected.get("run_id") != run_path.name:
                            raise ValueError("expected manifest does not match its run directory")
                    except (OSError, ValueError, json.JSONDecodeError) as error:
                        entry.update({"status": "invalid_manifest", "reason": str(error)})
                    else:
                        runs_root = root / "runs"
                        final = runs_root / run_path.name
                        final_manifest = final / "manifest.json"
                        if runs_root.is_symlink() or final.is_symlink() or final_manifest.is_symlink():
                            entry.update({"status": "unsafe", "reason": "final archive path is symlinked"})
                        elif final_manifest.is_file():
                            try:
                                if final_manifest.stat().st_size > 8 * 1024 * 1024:
                                    raise ValueError("published manifest is too large")
                                published_manifest = json.loads(final_manifest.read_text())
                            except (OSError, ValueError, json.JSONDecodeError) as error:
                                entry.update({"status": "conflict", "reason": "published manifest cannot be read: " + str(error)})
                            else:
                                if published_manifest == expected:
                                    if recent:
                                        entry.update({"status": "recent_duplicate_published", "reason": "matching final archive exists and staging is within the retention period"})
                                    else:
                                        entry.update({"status": "duplicate_published", "reason": "matching final archive exists", "preview_candidate": True})
                                else:
                                    entry.update({"status": "manifest_conflict", "reason": "staged and published manifests differ"})
                        elif final.exists():
                            entry.update({"status": "conflict", "reason": "final archive exists without a manifest"})
                        elif recent:
                            entry.update({"status": "recent", "reason": "modified within the retention period; staging manifest retained for retry"})
                        else:
                            entry.update({"status": "retryable", "reason": "staging manifest is retained for archive retry"})
            entries.append(entry)
    return {"status": "scanned", "entries": entries, "skipped": skipped}


def inspect_index_paths(data):
    """Read filesystem metadata for exact in-root paths without hashing contents."""
    root = Path(data["root"]).expanduser()
    if not root.is_absolute() or ".." in root.parts or root.resolve(strict=True) != root:
        raise ValueError("File index root must be an absolute non-symlink path")
    paths = data.get("relative_paths")
    if not isinstance(paths, list) or any(not isinstance(item, str) for item in paths):
        raise ValueError("relative_paths must be a list of paths")
    entries = []
    for relative in sorted(set(paths)):
        path = resolve_file_index_path(root, relative)
        info = path.lstat()
        if stat.S_ISREG(info.st_mode):
            kind, size = "file", info.st_size
        elif stat.S_ISDIR(info.st_mode):
            kind, size = "directory", None
        else:
            raise ValueError("Indexed archive path is not a regular file or directory: " + str(path))
        entries.append({
            "path": str(path), "kind": kind, "size_bytes": size,
            "mtime_ns": info.st_mtime_ns, "mode": info.st_mode,
        })
    return entries


def resolve_file_index_path(root, relative):
    path = Path(relative)
    if path.is_absolute() or not path.parts or path.as_posix() != relative:
        raise ValueError("File index update path must be a normalized relative path")
    current = root
    for part in path.parts:
        if part in (".", ".."):
            raise ValueError("File index update path leaves its root")
        current = current / part
        if current.is_symlink():
            raise ValueError("File index update refuses symbolic links: " + str(current))
    resolved = current.resolve(strict=True)
    if resolved != root and root not in resolved.parents:
        raise ValueError("File index update path leaves its root")
    return resolved


def inspect_job_output(data):
    root = Path(data["working_directory"]).expanduser().resolve(strict=True)
    relative = data["relative_path"]
    path = resolve_output_path(root, relative)
    if path.is_file():
        files = [inspect_output_file(root, path)]
        return {
            "path": files[0]["path"],
            "size_bytes": files[0]["size_bytes"],
            "sha256": files[0]["sha256"],
            "files": files,
        }
    if path.is_dir():
        files = inspect_output_directory(root, path)
        if not files:
            raise ValueError("Output directory contains no regular files: " + relative)
        return {"files": files}
    raise ValueError("Output must be a regular file or directory: " + str(path))


def resolve_output_path(root, relative):
    relative_path = Path(relative)
    if relative_path.is_absolute() or not relative_path.parts:
        raise ValueError("Output path must be a non-empty relative path: " + str(relative))
    current = root
    for part in relative_path.parts:
        if part == "..":
            raise ValueError("Output path leaves its working directory: " + str(relative))
        current = current / part
        if current.is_symlink():
            raise ValueError("Symlinks are unsupported: " + str(current))
    resolved = current.resolve(strict=False)
    if resolved != root and root not in resolved.parents:
        raise ValueError("Output path leaves its working directory: " + str(relative))
    if not resolved.exists():
        raise ValueError("Declared output does not exist: " + str(relative))
    return resolved


def inspect_output_file(root, path):
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode):
        raise ValueError("Output is not a regular file: " + str(path))
    checksum = digest(path)
    after = path.lstat()
    identity_before = (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
    identity_after = (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
    if identity_before != identity_after:
        raise ValueError("Output changed while it was being inspected: " + str(path))
    return {
        "relative_path": path.relative_to(root).as_posix(),
        "path": str(path),
        "size_bytes": after.st_size,
        "sha256": checksum,
    }


def inspect_output_directory(root, directory):
    files = []
    for current, directories, filenames in os.walk(directory, followlinks=False):
        current_path = Path(current)
        for name in directories:
            child = current_path / name
            if child.is_symlink():
                raise ValueError("Symlinks are unsupported: " + str(child))
        for name in filenames:
            child = current_path / name
            if child.is_symlink():
                raise ValueError("Symlinks are unsupported: " + str(child))
            files.append(inspect_output_file(root, child))
    return sorted(files, key=lambda entry: entry["relative_path"])



def resolve_source_path(data):
    """Check one exact source path without recursively scanning its contents."""
    source = Path(data["path"]).expanduser()
    if not source.is_absolute() or ".." in source.parts:
        raise ValueError("Input source must be an absolute normalized path")
    roots = [Path(root).expanduser().resolve(strict=True) for root in data.get("allowed_roots", [])]
    if not roots:
        raise ValueError("Input source has no configured allowed roots")
    cursor = Path(source.anchor)
    for part in source.parts[1:]:
        cursor = cursor / part
        if cursor.is_symlink():
            raise ValueError("Input source contains a symbolic link: " + str(cursor))
    resolved = source.resolve(strict=True)
    if not any(resolved == root or root in resolved.parents for root in roots):
        raise ValueError("Input source is outside configured asset_source_roots")
    info = resolved.lstat()
    if stat.S_ISREG(info.st_mode):
        kind = "file"
        size = info.st_size
    elif stat.S_ISDIR(info.st_mode):
        kind = "directory"
        size = None
    else:
        raise ValueError("Input source must be a regular file or directory")
    return {
        "kind": kind, "path": str(resolved), "size_bytes": size,
        "mtime_ns": info.st_mtime_ns,
    }



def walk_tree_batches(data):
    """Stream a metadata-only tree snapshot without following symbolic links."""
    root_text = data["root"]
    root = Path(root_text)
    if not root.is_absolute() or ".." in root.parts or str(root) != root_text:
        raise ValueError("File index root must be an absolute normalized path")
    if root.is_symlink() or not root.is_dir() or root.resolve(strict=True) != root:
        raise ValueError("File index root must be an accessible non-symlink directory")
    root_info = root.lstat()
    batch = [{
        "path": str(root), "kind": "directory", "size_bytes": None,
        "mtime_ns": root_info.st_mtime_ns, "mode": root_info.st_mode,
    }]
    errors = []
    omitted_errors = 0
    count = 1
    pending = [root]

    def record_error(path, error):
        nonlocal omitted_errors
        if len(errors) < 1000:
            errors.append({"path": str(path), "error": str(error)})
        else:
            omitted_errors += 1

    while pending:
        directory = pending.pop()
        try:
            with os.scandir(str(directory)) as entries:
                for entry in entries:
                    path = Path(entry.path)
                    try:
                        info = entry.stat(follow_symlinks=False)
                        if stat.S_ISDIR(info.st_mode):
                            kind = "directory"
                            size = None
                            pending.append(path)
                        elif stat.S_ISREG(info.st_mode):
                            kind = "file"
                            size = info.st_size
                        elif stat.S_ISLNK(info.st_mode):
                            kind = "symlink"
                            size = info.st_size
                        else:
                            kind = "other"
                            size = info.st_size
                        batch.append({
                            "path": str(path), "kind": kind, "size_bytes": size,
                            "mtime_ns": info.st_mtime_ns, "mode": info.st_mode,
                        })
                        count += 1
                        if len(batch) >= 500:
                            yield {"type": "batch", "entries": batch}
                            batch = []
                    except OSError as exc:
                        record_error(path, exc)
        except OSError as exc:
            record_error(directory, exc)
        if len(batch) >= 500:
            yield {"type": "batch", "entries": batch}
            batch = []
    if batch:
        yield {"type": "batch", "entries": batch}
    yield {
        "type": "complete", "complete": not errors and omitted_errors == 0,
        "entry_count": count, "errors": errors, "omitted_errors": omitted_errors,
    }


def inspect_source_input(data):
    source = Path(data["path"]).expanduser()
    if not source.is_absolute() or ".." in source.parts:
        raise ValueError("Input source must be an absolute normalized path")
    roots = [Path(root).expanduser().resolve(strict=True) for root in data.get("allowed_roots", [])]
    if not roots:
        raise ValueError("Input source has no configured allowed roots")
    cursor = Path(source.anchor)
    for part in source.parts[1:]:
        cursor = cursor / part
        if cursor.is_symlink():
            raise ValueError("Input source contains a symbolic link: " + str(cursor))
    resolved = source.resolve(strict=True)
    if not any(resolved == root or root in resolved.parents for root in roots):
        raise ValueError("Input source is outside configured asset_source_roots")
    if resolved.is_file():
        info = resolved.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("Input source must be a regular file")
        return {"kind": "file", "path": str(resolved), "files": [{
            "relative_path": resolved.name, "size_bytes": info.st_size,
            "mtime_ns": info.st_mtime_ns,
        }]}
    if not resolved.is_dir():
        raise ValueError("Input source must be a regular file or directory")
    files = []
    for current, directories, filenames in os.walk(resolved, topdown=True, followlinks=False):
        current_path = Path(current)
        for name in list(directories):
            child = current_path / name
            info = child.lstat()
            if not stat.S_ISDIR(info.st_mode):
                raise ValueError("Input directory contains a symlink or special file: " + str(child))
        for name in filenames:
            child = current_path / name
            info = child.lstat()
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("Input directory contains a symlink or special file: " + str(child))
            files.append({
                "relative_path": child.relative_to(resolved).as_posix(),
                "size_bytes": info.st_size, "mtime_ns": info.st_mtime_ns,
            })
    if not files:
        raise ValueError("Input directory contains no regular files")
    return {"kind": "directory", "path": str(resolved), "files": sorted(files, key=lambda item: item["relative_path"])}


def prepare_workspace_export(data):
    job_id = data["job_id"]
    if not re.fullmatch(r"[0-9a-f-]{36}", job_id):
        raise ValueError("Invalid job ID")
    root = Path(data["root"]).expanduser()
    if not root.is_absolute() or root.resolve(strict=False) != root:
        raise ValueError("Workspace export root must be an absolute non-symlink path")
    allowed_roots = [Path(item).expanduser().resolve(strict=True) for item in data.get("allowed_roots", [])]
    working_directory = Path(data["working_directory"]).expanduser().resolve(strict=True)
    if not allowed_roots or not any(working_directory == allowed or allowed in working_directory.parents for allowed in allowed_roots):
        raise ValueError("Source workspace is outside configured asset_source_roots")
    root.mkdir(parents=True, exist_ok=True)
    if root.is_symlink() or root.resolve(strict=True) != root:
        raise ValueError("Workspace export root is unsafe")
    exports = root / "workspace-exports"
    export = exports / job_id
    if exports.is_symlink() or export.is_symlink():
        raise ValueError("Workspace export path contains a symlink")
    exports.mkdir(exist_ok=True)
    export.mkdir(exist_ok=True)
    state_dir = export / "state"
    try:
        snapshot = create_git_snapshot({
            "job_id": job_id, "working_directory": str(working_directory),
            "git_revision": data["git_revision"], "state_dir": str(state_dir),
        })
    except Exception:
        if export.exists():
            shutil.rmtree(export)
        raise
    return snapshot


def cleanup_workspace_export(data):
    job_id = data["job_id"]
    if not re.fullmatch(r"[0-9a-f-]{36}", job_id):
        raise ValueError("Invalid job ID")
    root = Path(data["root"]).expanduser()
    if not root.is_absolute() or root.is_symlink() or root.resolve(strict=False) != root:
        raise ValueError("Workspace export root is unsafe")
    exports = root / "workspace-exports"
    export = exports / job_id
    if not exports.exists() or not export.exists():
        return {"cleaned": True, "already_removed": True}
    if exports.is_symlink() or export.is_symlink() or not export.is_dir():
        raise ValueError("Workspace export path is unsafe")
    snapshot = export / "state" / "snapshots" / job_id
    marker = snapshot / ".multiserver-source.json"
    if snapshot.is_symlink() or marker.is_symlink() or not marker.is_file():
        raise ValueError("Workspace export snapshot metadata is missing or unsafe")
    metadata = json.loads(marker.read_text())
    expected_revision = data.get("git_revision")
    if metadata.get("revision", "").lower() != str(expected_revision).lower():
        raise ValueError("Workspace export revision changed before cleanup")
    shutil.rmtree(export)
    return {"cleaned": True, "already_removed": False}


def inspect_workspace_snapshot(data):
    root = Path(data["root"]).expanduser()
    if not root.is_absolute() or root.is_symlink() or root.resolve(strict=True) != root:
        raise ValueError("Workspace cache root is unsafe")
    job_id = data["job_id"]
    if not re.fullmatch(r"[0-9a-f-]{36}", job_id):
        raise ValueError("Invalid job ID")
    role = data["role"]
    if role == "export":
        expected = root / "workspace-exports" / job_id / "state" / "snapshots" / job_id
    elif role == "staged":
        expected = root / "source-inputs" / job_id / "workspace" / job_id
    else:
        raise ValueError("Invalid workspace snapshot role")
    snapshot = Path(data["path"]).expanduser()
    if snapshot != expected or snapshot.is_symlink() or not snapshot.is_dir():
        raise ValueError("Workspace snapshot path is missing or outside its job cache")
    marker = snapshot / ".multiserver-source.json"
    if marker.is_symlink() or not marker.is_file():
        raise ValueError("Workspace snapshot metadata is missing or unsafe")
    metadata = json.loads(marker.read_text())
    if metadata.get("revision", "").lower() != str(data["git_revision"]).lower():
        raise ValueError("Workspace snapshot has a different Git revision")
    working_directory = Path(metadata.get("working_directory", "."))
    if working_directory.is_absolute() or ".." in working_directory.parts:
        raise ValueError("Workspace working directory escapes its snapshot")
    resolved_working_directory = (snapshot / working_directory).resolve(strict=True)
    try:
        resolved_working_directory.relative_to(snapshot.resolve(strict=True))
    except ValueError as exc:
        raise ValueError("Workspace working directory escapes its snapshot") from exc
    if not resolved_working_directory.is_dir():
        raise ValueError("Workspace working directory is missing from its snapshot")

    files = []
    for current, directories, filenames in os.walk(snapshot, topdown=True, followlinks=False):
        current_path = Path(current)
        for name in list(directories):
            child = current_path / name
            info = child.lstat()
            relative = child.relative_to(snapshot).as_posix()
            if stat.S_ISLNK(info.st_mode):
                link_target = os.readlink(child)
                resolved_link = (child.parent / link_target).resolve(strict=False)
                try:
                    resolved_link.relative_to(snapshot.resolve(strict=True))
                except ValueError as exc:
                    raise ValueError("Workspace snapshot symlink leaves its root") from exc
                files.append({"relative_path": relative, "kind": "symlink", "link_target": link_target})
                directories.remove(name)
            elif not stat.S_ISDIR(info.st_mode):
                raise ValueError("Workspace snapshot contains a special directory entry")
        for name in filenames:
            child = current_path / name
            info = child.lstat()
            relative = child.relative_to(snapshot).as_posix()
            if stat.S_ISLNK(info.st_mode):
                link_target = os.readlink(child)
                resolved_link = (child.parent / link_target).resolve(strict=False)
                try:
                    resolved_link.relative_to(snapshot.resolve(strict=True))
                except ValueError as exc:
                    raise ValueError("Workspace snapshot symlink leaves its root") from exc
                files.append({"relative_path": relative, "kind": "symlink", "link_target": link_target})
            elif stat.S_ISREG(info.st_mode):
                files.append({
                    "relative_path": relative, "kind": "file", "size_bytes": info.st_size,
                    "mtime_seconds": int(info.st_mtime),
                    "executable": bool(info.st_mode & stat.S_IXUSR),
                })
            else:
                raise ValueError("Workspace snapshot contains a special file")
    files.sort(key=lambda item: item["relative_path"])
    return {
        "snapshot_root": str(snapshot), "revision": metadata["revision"],
        "working_directory": working_directory.as_posix(),
        "file_count": len(files),
        "size_bytes": sum(item.get("size_bytes", 0) for item in files),
        "files": files,
    }


def prepare_source_cache(data):
    root = Path(data["root"]).expanduser()
    if not root.is_absolute() or root.resolve(strict=False) != root:
        raise ValueError("Input cache root must be an absolute non-symlink path")
    job_id = data["job_id"]
    name = data["name"]
    if not re.fullmatch(r"[A-Za-z0-9-]{1,80}", job_id) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name):
        raise ValueError("Invalid job input cache identifier")
    target_root = root / "source-inputs" / job_id
    target = target_root / name
    root.mkdir(parents=True, exist_ok=True)
    for path in (root, root / "source-inputs", target_root, target):
        if path.exists() and (path.is_symlink() or not path.is_dir()):
            raise ValueError("Input cache path is not a real directory: " + str(path))
        path.mkdir(exist_ok=True)
    relative = Path(data.get("relative_path", ""))
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError("Unsafe input cache relative path")
    destination = target / relative if relative.parts else target
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.parent.resolve() != destination.parent or destination.is_symlink():
        raise ValueError("Input cache destination contains a symlink")
    return {"path": str(destination)}


def cleanup_source_cache(data):
    root = Path(data["root"]).expanduser()
    job_id = data["job_id"]
    if not root.is_absolute():
        raise ValueError("Input cache root is unsafe")
    if not root.exists() and not root.is_symlink():
        return {"deleted": True, "already_absent": True, "path": str(root / "source-inputs" / job_id)}
    if root.is_symlink() or root.resolve(strict=True) != root:
        raise ValueError("Input cache root is unsafe")
    if not re.fullmatch(r"[A-Za-z0-9-]{1,80}", job_id):
        raise ValueError("Invalid job input cache identifier")
    parent = root / "source-inputs"
    target = parent / job_id
    if not parent.exists() or not target.exists():
        return {"deleted": True, "already_absent": True, "path": str(target)}
    if parent.is_symlink() or target.is_symlink() or not target.is_dir():
        raise ValueError("Job input cache target is unsafe")
    if target.resolve() != target or target.parent.resolve() != parent:
        raise ValueError("Job input cache target escaped its configured root")
    workspace_root = target / "workspace" / job_id
    workspace_marker = workspace_root / ".multiserver-source.json"
    allow_workspace_links = workspace_marker.is_file() and not workspace_marker.is_symlink()
    if allow_workspace_links:
        metadata = json.loads(workspace_marker.read_text())
        allow_workspace_links = bool(re.fullmatch(
            r"(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})", str(metadata.get("revision", "")),
        ))
    for current, directories, filenames in os.walk(target, followlinks=False):
        current_path = Path(current)
        for name in directories + filenames:
            child = current_path / name
            info = child.lstat()
            if info.st_uid != os.getuid():
                raise ValueError("Job input cache contains a foreign-owned path")
            if stat.S_ISLNK(info.st_mode):
                if not allow_workspace_links:
                    raise ValueError("Job input cache contains an unexpected symlink")
                try:
                    child.relative_to(workspace_root)
                    child.resolve(strict=False).relative_to(workspace_root.resolve(strict=True))
                except (ValueError, OSError) as exc:
                    raise ValueError("Workspace symlink leaves its job snapshot") from exc
                continue
            if not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode)):
                raise ValueError("Job input cache contains a special file")
            # This job-specific cache is removed only before launch or after the
            # scheduler confirms a terminal state. Avoid spawning one handle
            # inspection process per file for large staged inputs.
    shutil.rmtree(str(target))
    return {"deleted": True, "path": str(target)}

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


def archive_capacity(root):
    configured = Path(root).expanduser()
    if not configured.is_absolute() or ".." in configured.parts:
        raise ValueError("Archive root must be an absolute path without traversal")
    candidate = configured
    while not candidate.exists():
        parent = candidate.parent
        if parent == candidate:
            raise ValueError("No existing parent directory for archive root")
        candidate = parent
    if candidate.is_symlink():
        raise ValueError("Archive capacity path cannot traverse a symlink")
    return inventory([str(candidate)], [])[0]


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



def preview_asset_cache_cleanup(root, cutoff, eligible_hashes):
    root = Path(root).expanduser()
    if not root.is_absolute() or root.resolve() != root:
        raise ValueError("Cache root must be an absolute, non-symlink path")
    if not root.is_dir():
        return {"root": str(root), "status": "missing", "candidates": []}
    eligible = set(eligible_hashes)
    candidates = []
    skipped = []
    for directory in root.iterdir():
        if directory.name not in eligible or directory.is_symlink() or not directory.is_dir():
            continue
        if not re.fullmatch(r"[0-9a-f]{64}", directory.name):
            continue
        for path in directory.iterdir():
            try:
                info = path.lstat()
                if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1:
                    continue
                if info.st_mtime > cutoff:
                    continue
                checksum = digest(path)
                if checksum != directory.name:
                    skipped.append({"path": str(path), "reason": "cache content does not match its digest directory"})
                    continue
                candidates.append({
                    "path": str(path), "bytes": info.st_size, "sha256": checksum,
                    "device": info.st_dev, "inode": info.st_ino, "mtime_ns": info.st_mtime_ns,
                })
            except FileNotFoundError:
                continue
            except OSError as exc:
                skipped.append({"path": str(path), "reason": str(exc)})
    return {"root": str(root), "status": "scanned", "candidates": candidates, "skipped": skipped}


def cleanup_asset_cache(root, candidates, retention_before):
    root = Path(root).expanduser()
    if not root.is_absolute() or root.resolve() != root:
        raise ValueError("Cache root must be an absolute, non-symlink path")
    results = []
    for item in candidates:
        path = Path(item["path"])
        try:
            relative = path.relative_to(root)
            if len(relative.parts) != 2 or relative.parts[0] != item["sha256"]:
                raise ValueError("cache path is outside the expected digest layout")
            if not re.fullmatch(r"[0-9a-f]{64}", item["sha256"]):
                raise ValueError("invalid cache digest")
            directory = root / item["sha256"]
            if (root.resolve() != root or directory.is_symlink() or not directory.is_dir()
                    or directory.resolve() != directory or path.is_symlink()):
                raise ValueError("cache path is symlinked or its root changed")
            if not path.exists():
                results.append({"path": str(path), "sha256": item["sha256"], "bytes": item["bytes"], "deleted": True, "already_absent": True})
                continue
            if not path.is_file() or path.resolve() != path:
                raise ValueError("cache path is not a regular in-root file")
            info = path.lstat()
            if info.st_uid != os.getuid() or info.st_nlink != 1:
                raise ValueError("cache file ownership or link count changed")
            expected_identity = (
                item["device"], item["inode"], item["bytes"], item["mtime_ns"]
            )
            identity = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
            if identity != expected_identity:
                raise ValueError("cache file changed since preview")
            if info.st_mtime > retention_before or digest(path) != item["sha256"]:
                raise ValueError("cache file is too recent or its digest changed")
            verified = path.lstat()
            if (verified.st_dev, verified.st_ino, verified.st_size, verified.st_mtime_ns) != expected_identity:
                raise ValueError("cache file changed while its digest was checked")
            _ensure_cache_file_closed(path)
            current = path.lstat()
            if (current.st_dev, current.st_ino, current.st_size, current.st_mtime_ns) != expected_identity:
                raise ValueError("cache file changed before removal")
            os.unlink(path)
            results.append({"path": str(path), "sha256": item["sha256"], "bytes": item["bytes"], "deleted": True})
        except (OSError, ValueError, KeyError) as exc:
            results.append({"path": str(path), "sha256": item.get("sha256"), "deleted": False, "error": str(exc)})
    return {"root": str(root), "results": results}


def _ensure_cache_file_closed(path):
    _ensure_cache_files_closed([path])


def _ensure_cache_files_closed(paths):
    paths = [str(path) for path in paths]
    if not paths:
        return
    fuser = shutil.which("fuser")
    lsof = shutil.which("lsof")
    checker = fuser or lsof
    if not checker:
        raise ValueError("lsof or fuser is required to verify active file handles")
    batch_size = 64
    for start in range(0, len(paths), batch_size):
        batch = paths[start:start + batch_size]
        if fuser:
            command = [fuser, "-s", *batch]
        else:
            command = [lsof, "-t", "--", *batch]
        try:
            result = subprocess.run(
                command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                universal_newlines=True, timeout=10,
            )
        except subprocess.TimeoutExpired:
            raise ValueError("timed out while verifying active file handles") from None
        if result.returncode == 0 and (fuser or result.stdout.strip()):
            raise ValueError("one or more files are open by a process")
        if result.returncode not in (0, 1):
            raise ValueError("could not verify active file handles")

def dispatch(operation, data):
    if operation == "inventory":
        return inventory(data["roots"], data["usage_paths"])
    if operation == "archive_capacity":
        return archive_capacity(data["root"])
    if operation == "cache_inventory":
        return cache_inventory(data["root"], data["cutoff"])
    if operation == "preview_asset_cache_cleanup":
        return preview_asset_cache_cleanup(data["root"], data["cutoff"], data["eligible_hashes"])
    if operation == "cleanup_asset_cache":
        return cleanup_asset_cache(data["root"], data["candidates"], data["retention_before"])
    if operation == "telemetry":
        return telemetry(data["roots"])
    if operation == "launch_job":
        return launch_job(data)
    if operation == "verify_git_revision":
        return verify_git_revision(data)
    if operation == "cleanup_git_snapshot":
        return cleanup_git_snapshot(data)
    if operation == "inspect_git_snapshot":
        return inspect_git_snapshot(data)
    if operation == "job_status":
        return job_status(data)
    if operation == "cancel_job":
        return cancel_job(data)
    if operation == "job_logs":
        return job_logs(data)
    if operation == "read_json_asset":
        return read_json_asset(data)
    if operation == "capture_job_cleanup_manifest":
        return capture_job_cleanup_manifest(data)
    if operation == "cleanup_job_files":
        return cleanup_job_files(data)
    if operation == "inspect_job_output":
        return inspect_job_output(data)
    if operation == "inspect_index_paths":
        return inspect_index_paths(data)
    if operation == "inspect_source_input":
        return inspect_source_input(data)
    if operation == "resolve_source_path":
        return resolve_source_path(data)
    if operation == "prepare_source_cache":
        return prepare_source_cache(data)
    if operation == "prepare_workspace_export":
        return prepare_workspace_export(data)
    if operation == "cleanup_workspace_export":
        return cleanup_workspace_export(data)
    if operation == "inspect_workspace_snapshot":
        return inspect_workspace_snapshot(data)
    if operation == "cleanup_source_cache":
        return cleanup_source_cache(data)
    if operation == "preview_archive_staging":
        return preview_archive_staging(data)
    if operation == "archive_staging_status":
        root = Path(data["root"])
        stage_root = root / ".staging"
        stage_parent = stage_root / data["run_id"]
        stage = stage_parent / data["stage_key"]
        if not stage.exists():
            return {"exists": False, "remaining_bytes": sum(item["bytes"] for item in data["manifest"]["files"])}
        marker = stage / ".expected.json"
        if any(path.is_symlink() for path in (root, stage_root, stage_parent, stage, marker)):
            raise ValueError("Archive staging path is unsafe")
        if not marker.is_file():
            raise ValueError("Archive staging has no expected manifest")
        expected = json.dumps(data["manifest"], sort_keys=True)
        if marker.read_text() != expected:
            raise ValueError("Archive staging contains a different manifest")
        remaining_bytes = 0
        for item in data["manifest"]["files"]:
            path = resolve_file(stage, item["path"]) if (stage / item["path"]).exists() else None
            current_size = path.stat().st_size if path else 0
            remaining_bytes += max(0, item["bytes"] - current_size)
        return {"exists": True, "remaining_bytes": remaining_bytes}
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
    try:
        stage.parent.rmdir()
    except OSError:
        pass
    return str(final)


if __name__ == "__main__":
    try:
        operation = sys.argv[1]
        request = json.load(sys.stdin)
        if operation == "stream_tree":
            for event in walk_tree_batches(request):
                print(json.dumps(event, ensure_ascii=False), flush=True)
        else:
            print(json.dumps(dispatch(operation, request), ensure_ascii=False))
    except (OSError, ValueError) as exc:
        sys.stderr.write("{}: {}\n".format(type(exc).__name__, exc))
        sys.exit(2)
