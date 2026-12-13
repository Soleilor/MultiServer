"""Manifest cleanup for reconstructible caches and expired remote job snapshots."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from .assets import AssetRegistry
from .jobs import JobQueue


class CleanupManager:
    def __init__(self, database, roots, retention_days=30, plan_dir=None,
                 snapshot_config=None, password=None):
        self.database = Path(database)
        configured_roots = [Path(root).expanduser() for root in roots]
        if any(not root.is_absolute() for root in configured_roots):
            raise ValueError("managed_cache_roots must be absolute paths")
        if not configured_roots and snapshot_config is None:
            raise ValueError("Configure managed cache roots or a worker inventory")
        self.roots = [Path(os.path.abspath(root)) for root in configured_roots]
        self.retention_days = int(retention_days)
        self.plan_dir = Path(plan_dir or Path.home() / ".local/share/multiserver/cleanup-plans").expanduser()
        self.snapshot_config = snapshot_config
        self.password = password
        if self.retention_days < 1:
            raise ValueError("cleanup retention_days must be at least one")

    @staticmethod
    def _sha256(path):
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    def _database_references(self):
        registry = AssetRegistry(self.database)
        with JobQueue(self.database)._connect() as connection:
            jobs = connection.execute(
                "SELECT spec_json,state FROM jobs WHERE state IN ('queued','running')"
            ).fetchall()
        with registry._connect() as connection:
            assets = [dict(row) for row in connection.execute("SELECT * FROM assets").fetchall()]
        for asset in assets:
            asset["pinned"] = bool(asset["pinned"])
        active_paths, active_asset_ids = set(), set()
        for job in jobs:
            spec = json.loads(job["spec_json"])
            for value in spec.get("inputs", []):
                if isinstance(value, str):
                    if value.startswith("/"):
                        active_paths.add(os.path.realpath(value))
                    else:
                        active_asset_ids.add(value)
        by_id = {asset["asset_id"]: asset for asset in assets}
        protected_ids = {asset["asset_id"] for asset in assets if asset["pinned"]}
        protected_ids.update(active_asset_ids)
        pending = list(protected_ids)
        while pending:
            current = by_id.get(pending.pop())
            if not current:
                continue
            for dependency in json.loads(current["dependencies_json"]):
                if dependency not in protected_ids:
                    protected_ids.add(dependency)
                    pending.append(dependency)
        protected_hashes = {
            asset["sha256"] for asset in assets if asset["asset_id"] in protected_ids
        }
        return assets, active_paths, protected_hashes

    @staticmethod
    def _is_referenced(path, references):
        for reference in references:
            try:
                Path(path).relative_to(Path(reference))
                return True
            except ValueError:
                if os.path.realpath(path) == reference:
                    return True
        return False

    def _audit_event(self, event):
        audit_path = self.plan_dir / "audit.jsonl"
        with audit_path.open("a") as audit:
            audit.write(json.dumps(event, ensure_ascii=False) + "\n")
            audit.flush()
            os.fsync(audit.fileno())

    def _snapshot_candidates(self, now):
        if self.snapshot_config is None:
            return [], []
        cutoff = now - self.retention_days * 86400
        with JobQueue(self.database)._connect() as connection:
            rows = [dict(row) for row in connection.execute(
                "SELECT job_id,state,updated_at,assigned_node,remote_state_path,source_snapshot_path,source_snapshot_status "
                "FROM jobs WHERE state IN ('failed','cancelled') "
                "AND source_snapshot_path IS NOT NULL "
                "AND source_snapshot_status IN ('ready','cleanup_failed')"
            )]

        def inspect(row):
            if row["source_snapshot_status"] == "ready" and row["updated_at"] > cutoff:
                return None, None
            node = self.snapshot_config.get("nodes", {}).get(row["assigned_node"])
            host = node.get("ssh_host") if node else None
            if not host or not row.get("remote_state_path"):
                return None, {"job_id": row["job_id"], "reason": "worker endpoint is not configured"}
            try:
                from .cli import call_endpoint
                info = call_endpoint(
                    host, "inspect_git_snapshot", password=self.password,
                    job_id=row["job_id"],
                    state_dir=str(Path(row["remote_state_path"]).parent),
                    state_path=row["remote_state_path"],
                )
            except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
                return None, {"job_id": row["job_id"], "reason": str(exc)}
            if info.get("snapshot_path") != row["source_snapshot_path"]:
                return None, {"job_id": row["job_id"], "reason": "worker snapshot path differs from the task record"}
            if not info.get("snapshot_exists"):
                return None, None
            if not isinstance(info.get("allocated_bytes"), int) or info["allocated_bytes"] <= 0:
                return None, {"job_id": row["job_id"], "reason": "could not measure source snapshot size"}
            if info.get("status") not in ("failed", "cancelled") or not info.get("finished_at"):
                return None, {"job_id": row["job_id"], "reason": "worker has no terminal failure timestamp"}
            if info["finished_at"] > cutoff:
                return None, None
            if not info.get("rebuildable"):
                return None, {"job_id": row["job_id"], "reason": "source revision is unavailable for reconstruction"}
            return ({
                "job_id": row["job_id"], "node_id": row["assigned_node"],
                "path": info["snapshot_path"], "bytes": info["allocated_bytes"],
                "revision": info.get("revision"), "finished_at": info["finished_at"],
                "state_path": row["remote_state_path"],
                "state_dir": str(Path(row["remote_state_path"]).parent),
            }, None)

        with ThreadPoolExecutor(max_workers=8) as pool:
            inspected = list(pool.map(inspect, rows))
        candidates = [candidate for candidate, _ in inspected if candidate]
        skipped = [item for _, item in inspected if item]
        return sorted(candidates, key=lambda item: (item["node_id"], item["path"])), skipped

    def preview(self):
        assets, active_paths, protected_hashes = self._database_references()
        canonical_paths = {os.path.realpath(asset["canonical_path"]) for asset in assets}
        eligible_assets = {}
        for asset in assets:
            if asset["verification_status"] != "verified" or asset["pinned"]:
                continue
            if asset["retention_class"] in ("critical", "publication") and asset["backup_status"] != "verified":
                continue
            key = (asset["size_bytes"], asset["sha256"])
            eligible_assets.setdefault(key, []).append(asset)
        eligible_sizes = {size for size, _ in eligible_assets}
        verified_assets = {}

        cutoff = time.time() - self.retention_days * 86400
        candidates, skipped = [], []
        for root in self.roots:
            if not root.is_dir() or root.resolve() != root:
                skipped.append({"path": str(root), "reason": "managed cache root missing or unsafe"})
                continue
            for current, directories, files in os.walk(root, topdown=True, followlinks=False):
                directories[:] = [name for name in directories if not (Path(current) / name).is_symlink()]
                for name in files:
                    path = Path(current) / name
                    try:
                        if path.is_symlink() or not path.is_file():
                            continue
                        stat = os.stat(str(path), follow_symlinks=False)
                        if stat.st_mtime > cutoff:
                            continue
                        if self._is_referenced(path, active_paths):
                            skipped.append({"path": str(path), "reason": "referenced by queued or running job"})
                            continue
                        if stat.st_size == 0 or stat.st_size not in eligible_sizes:
                            skipped.append({"path": str(path), "reason": "no verified canonical asset found"})
                            continue
                        checksum = self._sha256(path)
                        if checksum in protected_hashes:
                            skipped.append({"path": str(path), "reason": "pinned or actively referenced asset"})
                            continue
                        key = (stat.st_size, checksum)
                        if key not in verified_assets:
                            verified_assets[key] = self._verify_replicas(eligible_assets.get(key, []))
                        replicas = verified_assets[key]
                        if not replicas:
                            skipped.append({"path": str(path), "reason": "no verified canonical asset found"})
                            continue
                        if os.path.realpath(path) in canonical_paths:
                            skipped.append({"path": str(path), "reason": "path is the canonical asset"})
                            continue
                        candidates.append({
                            "path": str(path), "bytes": stat.st_size, "sha256": checksum,
                            "device": stat.st_dev, "inode": stat.st_ino,
                            "mtime_ns": stat.st_mtime_ns,
                            "canonical_asset_ids": [asset["asset_id"] for asset in replicas],
                        })
                    except OSError as exc:
                        skipped.append({"path": str(path), "reason": str(exc)})
        plan_id = str(uuid.uuid4())
        source_snapshots, snapshot_skipped = self._snapshot_candidates(time.time())
        plan = {
            "plan_id": plan_id,
            "created_at": time.time(),
            "retention_days": self.retention_days,
            "managed_roots": [str(root) for root in self.roots],
            "candidates": sorted(candidates, key=lambda item: item["path"]),
            "source_snapshots": source_snapshots,
            "skipped": skipped + snapshot_skipped,
            "status": "preview",
        }
        manifest = {
            "candidates": plan["candidates"],
            "source_snapshots": plan["source_snapshots"],
        }
        plan["manifest_sha256"] = hashlib.sha256(
            json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        self.plan_dir.mkdir(parents=True, exist_ok=True)
        self._write_plan(plan)
        return plan

    def _verify_replicas(self, assets):
        verified = []
        for asset in assets:
            path = Path(asset["canonical_path"])
            try:
                if (path.is_file() and not path.is_symlink()
                        and path.stat().st_size == asset["size_bytes"]
                        and self._sha256(path) == asset["sha256"]):
                    verified.append(asset)
            except OSError:
                continue
        return verified

    def _write_plan(self, plan):
        path = self.plan_dir / (plan["plan_id"] + ".json")
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(plan, indent=2, ensure_ascii=False) + "\n")
        os.replace(str(temporary), str(path))

    def apply(self, plan_id, confirmation):
        plan_id = str(uuid.UUID(plan_id))
        if confirmation != "DELETE " + plan_id:
            raise ValueError("Confirmation must exactly match DELETE <plan_id>")
        path = self.plan_dir / (plan_id + ".json")
        plan = json.loads(path.read_text())
        if plan.get("status") not in ("preview", "partially_applied"):
            raise ValueError("Cleanup manifest is not in an applicable state")
        if "source_snapshots" in plan:
            manifest = {
                "candidates": plan["candidates"],
                "source_snapshots": plan["source_snapshots"],
            }
        else:
            manifest = plan["candidates"]
        expected = hashlib.sha256(
            json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        if expected != plan.get("manifest_sha256"):
            raise ValueError("Cleanup manifest checksum mismatch")

        connection = sqlite3.connect(str(self.database), timeout=30)
        connection.row_factory = sqlite3.Row
        try:
            connection.execute("BEGIN IMMEDIATE")
            assets, active_paths, protected_hashes = self._database_references()
            canonical_paths = {os.path.realpath(asset["canonical_path"]) for asset in assets}
            eligible_assets = {}
            for asset in assets:
                if asset["verification_status"] != "verified" or asset["pinned"]:
                    continue
                if asset["retention_class"] in ("critical", "publication") and asset["backup_status"] != "verified":
                    continue
                key = (asset["size_bytes"], asset["sha256"])
                eligible_assets.setdefault(key, []).append(asset)
            verified_assets = {}
            deleted = list(plan.get("deleted", []))
            deleted_paths = {item["path"] for item in deleted}
            remaining = []
            cleaned_snapshot_ids = []
            for item in plan["candidates"]:
                if item["path"] in deleted_paths:
                    continue
                candidate = Path(item["path"])
                try:
                    root = next(root for root in self.roots if candidate.is_relative_to(root))
                    relative = candidate.relative_to(root)
                    if not relative.parts or ".." in relative.parts or root.resolve() != root or (
                        candidate.resolve() != root / relative
                    ):
                        raise ValueError("path leaves the managed cache or traverses a symlink")
                    if str(candidate.resolve()) in canonical_paths:
                        raise ValueError("path is a registered canonical asset")
                    if candidate.is_symlink() or not candidate.is_file():
                        remaining.append(dict(item, error="path is missing, symlinked or not a regular file"))
                        continue
                    stat = os.stat(str(candidate), follow_symlinks=False)
                    if (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns) != (
                        item["device"], item["inode"], item["bytes"], item["mtime_ns"]
                    ) or self._sha256(candidate) != item["sha256"]:
                        remaining.append(dict(item, error="file changed since preview"))
                        continue
                    if self._is_referenced(candidate, active_paths) or item["sha256"] in protected_hashes:
                        remaining.append(dict(item, error="now referenced by a task or pinned asset"))
                        continue
                    key = (item["bytes"], item["sha256"])
                    if key not in verified_assets:
                        verified_assets[key] = self._verify_replicas(eligible_assets.get(key, []))
                    if not verified_assets[key]:
                        remaining.append(dict(item, error="verified canonical copy is no longer available"))
                        continue
                    self._check_open(candidate)
                    self._audit_event({
                        "event": "delete_started", "plan_id": plan_id,
                        "path": str(candidate), "sha256": item["sha256"],
                        "at": time.time(),
                    })
                    os.unlink(candidate)
                    deleted.append(item)
                    self._audit_event({
                        "event": "deleted", "plan_id": plan_id,
                        "path": str(candidate), "sha256": item["sha256"],
                        "bytes": item["bytes"], "at": time.time(),
                    })
                except (OSError, ValueError, StopIteration) as exc:
                    remaining.append(dict(item, error=str(exc)))
            snapshot_rows = {
                row[0]: row for row in connection.execute(
                    "SELECT job_id,state,assigned_node,remote_state_path,source_snapshot_path,source_snapshot_status "
                    "FROM jobs WHERE job_id IN ({})".format(
                        ",".join("?" for _ in plan.get("source_snapshots", [])) or "NULL"
                    ),
                    tuple(item["job_id"] for item in plan.get("source_snapshots", [])),
                )
            }
            for item in plan.get("source_snapshots", []):
                if item["path"] in deleted_paths:
                    continue
                record = snapshot_rows.get(item["job_id"])
                try:
                    if not record or record["state"] not in ("failed", "cancelled"):
                        raise ValueError("job is no longer in a terminal failure state")
                    if record["assigned_node"] != item["node_id"] or record["source_snapshot_path"] != item["path"]:
                        raise ValueError("job or snapshot assignment changed since preview")
                    if record["source_snapshot_status"] == "cleaned":
                        deleted_paths.add(item["path"])
                        continue
                    node = self.snapshot_config.get("nodes", {}).get(item["node_id"])
                    host = node.get("ssh_host") if node else None
                    if not host or record["remote_state_path"] != item["state_path"]:
                        raise ValueError("worker state path changed or host is not configured")
                    self._audit_event({
                        "event": "snapshot_delete_started", "plan_id": plan_id,
                        "job_id": item["job_id"], "node_id": item["node_id"],
                        "path": item["path"], "revision": item["revision"],
                        "at": time.time(),
                    })
                    from .cli import call_endpoint
                    result = call_endpoint(
                        host, "cleanup_git_snapshot", password=self.password,
                        job_id=item["job_id"], state_dir=item["state_dir"],
                        state_path=item["state_path"], snapshot_path=item["path"],
                        retention_before=plan["created_at"] - plan["retention_days"] * 86400,
                    )
                    if not result.get("cleaned"):
                        raise ValueError("worker did not remove the source snapshot")
                    deleted.append(dict(item, kind="source_snapshot"))
                    deleted_paths.add(item["path"])
                    cleaned_snapshot_ids.append(item["job_id"])
                    self._audit_event({
                        "event": "snapshot_deleted", "plan_id": plan_id,
                        "job_id": item["job_id"], "node_id": item["node_id"],
                        "path": item["path"], "revision": item["revision"],
                        "bytes": item["bytes"], "at": time.time(),
                    })
                except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
                    remaining.append(dict(item, error=str(exc)))
            plan["deleted"] = deleted
            plan["last_failures"] = remaining
            deleted_paths.update(item["path"] for item in deleted)
            total_candidates = len(plan["candidates"]) + len(plan.get("source_snapshots", []))
            plan["status"] = "applied" if len(deleted_paths) == total_candidates else "partially_applied"
            plan["applied_at"] = time.time()
            plan["reclaimed_bytes"] = sum(item["bytes"] for item in plan["deleted"])
            self._write_plan(plan)
            connection.commit()
            for job_id in cleaned_snapshot_ids:
                JobQueue(self.database).set_source_snapshot_status(job_id, "cleaned")
            return plan
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    @staticmethod
    def _check_open(path):
        lsof = shutil.which("lsof")
        fuser = shutil.which("fuser")
        if lsof:
            result = subprocess.run([lsof, "-t", "--", str(path)], capture_output=True, text=True)
            if result.returncode == 0 and result.stdout.strip():
                raise ValueError("file is open by a process")
            if result.returncode not in (0, 1):
                raise ValueError("could not verify active file handles")
            return
        if fuser:
            result = subprocess.run([fuser, "-s", str(path)], capture_output=True)
            if result.returncode == 0:
                raise ValueError("file is open by a process")
            if result.returncode != 1:
                raise ValueError("could not verify active file handles")
            return
        raise ValueError("lsof or fuser is required to verify active file handles")
