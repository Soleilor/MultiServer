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
from .credentials import password_for_node


def cleanup_plan_summary(plan):
    control_files = plan.get("candidates", [])
    worker_files = plan.get("worker_cache_candidates", [])
    snapshots = plan.get("source_snapshots", [])
    weft_candidates = [
        candidate
        for group in plan.get("weft_cleanup_manifests", [])
        for candidate in group.get("manifest", {}).get("candidates", [])
    ]
    weft_sessions = sum(item.get("kind") == "session" for item in weft_candidates)
    weft_logs = sum(item.get("kind") == "log" for item in weft_candidates)
    archive_staging = plan.get("archive_staging", [])
    archive_staging_candidates = sum(item.get("preview_candidate") is True for item in archive_staging)
    return {
        "control_cache_candidates": len(control_files),
        "worker_cache_candidates": len(worker_files),
        "source_snapshots": len(snapshots),
        "weft_sessions": weft_sessions,
        "weft_logs": weft_logs,
        "archive_staging_candidates": archive_staging_candidates,
        "archive_staging_retained": len(archive_staging) - archive_staging_candidates,
        "candidates": len(control_files) + len(worker_files) + len(snapshots) + len(weft_candidates),
        "candidate_bytes": sum(
            item["bytes"] for item in control_files + worker_files + snapshots
        ) + sum(item.get("size_bytes", 0) for item in weft_candidates),
        "skipped": len(plan.get("skipped", [])),
    }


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

    def _node_password(self, node_id):
        return password_for_node(self.snapshot_config or {}, node_id, self.password)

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
        with JobQueue(self.database)._connect() as connection:
            protected_hashes.update(
                row["sha256"] for row in connection.execute(
                    "SELECT sha256 FROM cache_leases WHERE state='active'"
                )
            )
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
            if node is None or not row.get("remote_state_path"):
                return None, {"job_id": row["job_id"], "reason": "worker endpoint is not configured"}
            try:
                from .cli import call_endpoint
                info = call_endpoint(
                    host, "inspect_git_snapshot", password=self._node_password(row["assigned_node"]),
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
        worker_cache_candidates, worker_cache_skipped = self._worker_cache_candidates(
            eligible_assets, verified_assets, protected_hashes, cutoff,
        )
        weft_cleanup_manifests, weft_cleanup_skipped = self._weft_cleanup_manifests(cutoff)
        archive_staging, archive_staging_skipped = self._archive_staging_preview(cutoff)
        plan_id = str(uuid.uuid4())
        source_snapshots, snapshot_skipped = self._snapshot_candidates(time.time())
        plan = {
            "plan_id": plan_id,
            "created_at": time.time(),
            "retention_days": self.retention_days,
            "managed_roots": [str(root) for root in self.roots],
            "candidates": sorted(candidates, key=lambda item: item["path"]),
            "source_snapshots": source_snapshots,
            "worker_cache_candidates": worker_cache_candidates,
            "weft_cleanup_manifests": weft_cleanup_manifests,
            "archive_staging": archive_staging,
            "weft_cleanup_deleted": [],
            "skipped": skipped + snapshot_skipped + worker_cache_skipped + weft_cleanup_skipped + archive_staging_skipped,
            "status": "preview",
        }
        manifest = {
            "candidates": plan["candidates"],
            "source_snapshots": plan["source_snapshots"],
            "worker_cache_candidates": plan["worker_cache_candidates"],
            "weft_cleanup_manifests": plan["weft_cleanup_manifests"],
            "archive_staging": plan["archive_staging"],
        }
        plan["manifest_sha256"] = hashlib.sha256(
            json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        self.plan_dir.mkdir(parents=True, exist_ok=True)
        self._write_plan(plan)
        return plan

    def _archive_staging_preview(self, cutoff):
        from .archive_storage import storage_targets
        storage_config = self.snapshot_config or {}
        try:
            targets = storage_targets(storage_config)
        except (TypeError, ValueError) as exc:
            return [], [{"path": "archive", "reason": str(exc)}]
        if not targets:
            return [], []
        with JobQueue(self.database)._connect() as connection:
            rows = connection.execute(
                "SELECT job_id,artifact_run_id FROM jobs WHERE state='succeeded' "
                "AND artifact_archive_status IN ('pending','uploading')"
            ).fetchall()
        active_run_ids = [row["artifact_run_id"] or ("job-" + row["job_id"]) for row in rows]
        from .cli import call_endpoint
        entries, skipped = [], []
        for target in targets:
            root_path = Path(target["root"]).expanduser()
            if not root_path.is_absolute():
                skipped.append({"path": str(root_path), "reason": "archive root is not absolute"})
                continue
            node_id = target.get("node_id")
            target_password = self._node_password(node_id) if node_id else self.password
            try:
                report = call_endpoint(
                    target.get("ssh_host"), "preview_archive_staging",
                    password=target_password, root=str(root_path), cutoff=cutoff,
                    active_run_ids=active_run_ids,
                )
            except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
                skipped.append({"path": str(root_path), "reason": str(exc)})
                continue
            if not isinstance(report, dict):
                skipped.append({"path": str(root_path), "reason": "invalid archive staging preview response"})
                continue
            if report.get("status") == "missing":
                continue
            if report.get("status") != "scanned" or not isinstance(report.get("entries"), list):
                skipped.append({"path": str(root_path), "reason": "invalid archive staging preview"})
                continue
            for item in report["entries"]:
                if isinstance(item, dict):
                    entries.append(dict(item, archive_root=str(root_path), archive_node_id=node_id))
            skipped.extend(dict(item, archive_root=str(root_path)) for item in report.get("skipped", []) if isinstance(item, dict))
        return entries, skipped

    def _weft_cleanup_manifests(self, cutoff):
        if not self.snapshot_config:
            return [], []
        from .weft_backend import WeftBackend
        nodes = [
            (node_id, node) for node_id, node in self.snapshot_config.get("nodes", {}).items()
            if isinstance(node, dict) and node.get("weft_host")
        ]
        if not nodes:
            return [], []

        with JobQueue(self.database)._connect() as connection:
            active_weft_ids = {
                row["backend_job_id"] for row in connection.execute(
                    "SELECT backend_job_id FROM jobs WHERE execution_backend='weft' "
                    "AND state IN ('queued','running') AND backend_job_id IS NOT NULL"
                )
            }

        def inspect(entry):
            node_id, node = entry
            host = node["weft_host"]
            try:
                manifest = WeftBackend(
                    self.snapshot_config, password=self._node_password(node_id),
                ).cleanup_preview(
                    host, self.retention_days,
                )
            except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
                return None, {"node_id": node_id, "host": host, "reason": str(exc)}
            candidates = []
            skipped = []
            for candidate in manifest["candidates"]:
                if candidate.get("kind") == "session" and "wj" + str(candidate.get("job_id")) in active_weft_ids:
                    skipped.append({
                        "node_id": node_id, "host": host,
                        "session_name": candidate.get("session_name"),
                        "reason": "referenced by an active ResearchHub Weft job",
                    })
                else:
                    candidates.append(candidate)
            manifest = dict(manifest, candidates=candidates)
            return {"node_id": node_id, "host": host, "manifest": manifest}, skipped

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(inspect, nodes))
        manifests = [manifest for manifest, _ in results if manifest]
        skipped = [item for _, group in results for item in (group or [])]
        failures = [
            item for manifest, _ in results for item in ([manifest] if manifest is None else [])
        ]
        return sorted(manifests, key=lambda item: item["node_id"]), skipped + failures

    def _worker_cache_candidates(self, eligible_assets, verified_assets, protected_hashes, cutoff):
        if not self.snapshot_config:
            return [], []
        nodes = self.snapshot_config.get("nodes", {})
        eligible_hashes = sorted({sha for _, sha in eligible_assets})
        if not eligible_hashes:
            return [], []

        def inspect(entry):
            node_id, node = entry
            if node is None:
                return [], [{"node_id": node_id, "reason": "worker node is not configured"}]
            host = node.get("ssh_host")
            root = node.get("worker_asset_cache", "~/.cache/multiserver/assets")
            try:
                from .cli import call_endpoint
                report = call_endpoint(
                    host, "preview_asset_cache_cleanup",
                    password=self._node_password(node_id),
                    root=root, cutoff=cutoff, eligible_hashes=eligible_hashes,
                    timeout=3600,
                )
            except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
                return [], [{"node_id": node_id, "root": root, "reason": str(exc)}]
            if report.get("status") == "missing":
                return [], []
            if report.get("status") != "scanned" or not isinstance(report.get("candidates"), list):
                return [], [{"node_id": node_id, "root": root, "reason": "invalid worker cache cleanup preview"}]
            candidates = [
                dict(item, node_id=node_id, worker_cache_root=report["root"])
                for item in report["candidates"]
            ]
            skipped = [dict(item, node_id=node_id) for item in report.get("skipped", [])]
            return candidates, skipped

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(inspect, nodes.items()))
        remote_candidates = [item for group, _ in results for item in group]
        skipped = [item for _, group in results for item in group]
        candidates = []
        for item in remote_candidates:
            checksum = item.get("sha256")
            size = item.get("bytes")
            if checksum in protected_hashes:
                skipped.append({"node_id": item["node_id"], "path": item.get("path"), "reason": "pinned or actively referenced asset"})
                continue
            key = (size, checksum)
            if key not in eligible_assets:
                skipped.append({"node_id": item["node_id"], "path": item.get("path"), "reason": "no verified canonical asset found"})
                continue
            if key not in verified_assets:
                verified_assets[key] = self._verify_replicas(eligible_assets.get(key, []))
            replicas = verified_assets[key]
            if not replicas:
                skipped.append({"node_id": item["node_id"], "path": item.get("path"), "reason": "no verified canonical asset found"})
                continue
            candidates.append({
                **item,
                "canonical_asset_ids": [asset["asset_id"] for asset in replicas],
            })
        return sorted(candidates, key=lambda item: (item["node_id"], item["path"])), skipped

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

    def history(self, limit=20):
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 100:
            raise ValueError("history limit must be between 1 and 100")
        if not self.plan_dir.exists():
            return {"plans": [], "total_reclaimed_bytes": 0, "plan_count": 0, "unreadable_count": 0}

        plans = []
        total_reclaimed_bytes = 0
        unreadable_count = 0
        try:
            entries = list(os.scandir(self.plan_dir))
        except OSError:
            return {"plans": [], "total_reclaimed_bytes": 0, "plan_count": 0, "unreadable_count": 1}

        for entry in entries:
            if not entry.name.endswith(".json") or entry.name == "audit.jsonl":
                continue
            try:
                info = entry.stat(follow_symlinks=False)
                if not entry.is_file(follow_symlinks=False) or info.st_size > 16 * 1024 * 1024:
                    unreadable_count += 1
                    continue
                plan = json.loads(Path(entry.path).read_text())
                plan_id = str(uuid.UUID(plan["plan_id"]))
                created_at = plan.get("created_at")
                if not isinstance(created_at, (int, float)) or isinstance(created_at, bool):
                    raise ValueError("cleanup plan has no valid creation time")
                weft_candidates = [
                    candidate
                    for group in plan.get("weft_cleanup_manifests", [])
                    for candidate in group.get("manifest", {}).get("candidates", [])
                ]
                candidate_groups = [
                    plan.get("candidates", []),
                    plan.get("worker_cache_candidates", []),
                    plan.get("source_snapshots", []),
                    weft_candidates,
                ]
                if any(not isinstance(group, list) for group in candidate_groups):
                    raise ValueError("cleanup plan has an invalid candidate list")
                candidates = [item for group in candidate_groups for item in group]
                if any(not isinstance(item, dict) for item in candidates):
                    raise ValueError("cleanup plan has an invalid candidate")
                candidate_bytes = sum(
                    item.get("bytes", item.get("size_bytes", 0)) for item in candidates
                    if isinstance(item.get("bytes", item.get("size_bytes")), int)
                    and not isinstance(item.get("bytes", item.get("size_bytes")), bool)
                    and item.get("bytes", item.get("size_bytes")) > 0
                )
                reclaimed_bytes = plan.get("reclaimed_bytes", 0)
                if (not isinstance(reclaimed_bytes, int) or isinstance(reclaimed_bytes, bool)
                        or reclaimed_bytes < 0):
                    reclaimed_bytes = 0
                total_reclaimed_bytes += reclaimed_bytes
                failures = plan.get("last_failures", [])
                plans.append({
                    "plan_id": plan_id,
                    "status": str(plan.get("status", "unknown")),
                    "created_at": created_at,
                    "applied_at": plan.get("applied_at"),
                    "candidate_count": len(candidates),
                    "candidate_bytes": candidate_bytes,
                    "reclaimed_bytes": reclaimed_bytes,
                    "failure_count": len(failures) if isinstance(failures, list) else 0,
                })
            except (OSError, ValueError, TypeError, KeyError, AttributeError, json.JSONDecodeError):
                unreadable_count += 1

        plans.sort(key=lambda item: (item["created_at"] or 0, item["plan_id"]), reverse=True)
        return {
            "plans": plans[:limit],
            "total_reclaimed_bytes": total_reclaimed_bytes,
            "plan_count": len(plans),
            "unreadable_count": unreadable_count,
        }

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
            if "worker_cache_candidates" in plan:
                manifest["worker_cache_candidates"] = plan["worker_cache_candidates"]
            if "weft_cleanup_manifests" in plan:
                manifest["weft_cleanup_manifests"] = plan["weft_cleanup_manifests"]
            if "archive_staging" in plan:
                manifest["archive_staging"] = plan["archive_staging"]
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
            worker_cache_deleted = list(plan.get("worker_cache_deleted", []))
            already_deleted_worker = {
                (item["node_id"], item["path"]) for item in worker_cache_deleted
            }
            worker_groups = {}
            for item in plan.get("worker_cache_candidates", []):
                identity = (item.get("node_id"), item.get("path"))
                if identity in already_deleted_worker:
                    continue
                checksum = item.get("sha256")
                key = (item.get("bytes"), checksum)
                try:
                    if not self.snapshot_config:
                        raise ValueError("worker node registry is not configured")
                    if checksum in protected_hashes:
                        raise ValueError("now referenced by a task or pinned asset")
                    if key not in eligible_assets:
                        raise ValueError("verified canonical copy is no longer available")
                    if key not in verified_assets:
                        verified_assets[key] = self._verify_replicas(eligible_assets.get(key, []))
                    replicas = verified_assets[key]
                    if not replicas:
                        raise ValueError("verified canonical copy is no longer available")
                    if sorted(item.get("canonical_asset_ids", [])) != sorted(
                        asset["asset_id"] for asset in replicas
                    ):
                        raise ValueError("verified canonical asset set changed since preview")
                    node = self.snapshot_config.get("nodes", {}).get(item["node_id"])
                    if node is None:
                        raise ValueError("worker node is not configured")
                    root = node.get("worker_asset_cache", "~/.cache/multiserver/assets")
                    if Path(item["path"]).parent.parent != Path(item.get("worker_cache_root", "")):
                        raise ValueError("worker cache path differs from the previewed cache root")
                    worker_groups.setdefault(item["node_id"], []).append(item)
                except (KeyError, TypeError, ValueError) as exc:
                    remaining.append(dict(item, error=str(exc)))

            def apply_worker_group(group):
                node_id, items = group
                node = self.snapshot_config["nodes"][node_id]
                host = node.get("ssh_host")
                from .cli import call_endpoint
                return node_id, items, call_endpoint(
                    host, "cleanup_asset_cache", password=self._node_password(node_id),
                    root=node.get("worker_asset_cache", "~/.cache/multiserver/assets"),
                    candidates=items,
                    retention_before=plan["created_at"] - plan["retention_days"] * 86400,
                    timeout=3600,
                )

            for node_id, items in worker_groups.items():
                for item in items:
                    self._audit_event({
                        "event": "worker_cache_delete_started", "plan_id": plan_id,
                        "node_id": node_id, "path": item["path"],
                        "sha256": item["sha256"], "at": time.time(),
                    })
            with ThreadPoolExecutor(max_workers=8) as pool:
                futures = {pool.submit(apply_worker_group, group): group for group in worker_groups.items()}
                for future, group in futures.items():
                    node_id, items = group
                    try:
                        response_node, response_items, response = future.result()
                        if response_node != node_id or response_items != items:
                            raise ValueError("worker cleanup response did not match the request")
                        by_path = {result.get("path"): result for result in response.get("results", [])}
                        for item in items:
                            result = by_path.get(item["path"])
                            if not result or result.get("sha256") != item["sha256"]:
                                remaining.append(dict(item, error="worker returned no matching cleanup result"))
                                continue
                            if not result.get("deleted"):
                                remaining.append(dict(item, error=result.get("error", "worker did not remove cache file")))
                                continue
                            deleted_item = dict(item, kind="worker_cache", already_absent=bool(result.get("already_absent")))
                            worker_cache_deleted.append(deleted_item)
                            self._audit_event({
                                "event": "worker_cache_deleted", "plan_id": plan_id,
                                "node_id": node_id, "path": item["path"],
                                "sha256": item["sha256"], "bytes": item["bytes"],
                                "already_absent": bool(result.get("already_absent")), "at": time.time(),
                            })
                    except (OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as exc:
                        remaining.extend(dict(item, error=str(exc)) for item in items)
            plan["worker_cache_deleted"] = worker_cache_deleted

            with JobQueue(self.database)._connect() as active_connection:
                active_weft_ids = {
                    row["backend_job_id"] for row in active_connection.execute(
                        "SELECT backend_job_id FROM jobs WHERE execution_backend='weft' "
                        "AND state IN ('queued','running') AND backend_job_id IS NOT NULL"
                    )
                }
            weft_cleanup_deleted = list(plan.get("weft_cleanup_deleted", []))
            completed_weft_keys = {
                (
                    item.get("node_id"), item.get("candidate", {}).get("kind"),
                    item.get("candidate", {}).get("session_name") or item.get("candidate", {}).get("path"),
                )
                for item in weft_cleanup_deleted
            }
            for group in plan.get("weft_cleanup_manifests", []):
                node_id = group.get("node_id")
                node = self.snapshot_config.get("nodes", {}).get(node_id) if self.snapshot_config else None
                manifest = group.get("manifest")
                try:
                    if not isinstance(node, dict) or node.get("weft_host") != group.get("host"):
                        raise ValueError("Weft host assignment changed since preview")
                    if not isinstance(manifest, dict):
                        raise ValueError("Weft cleanup manifest is invalid")
                    pending_candidates = []
                    for candidate in manifest.get("candidates", []):
                        key = (
                            node_id, candidate.get("kind"),
                            candidate.get("session_name") or candidate.get("path"),
                        )
                        if key in completed_weft_keys:
                            continue
                        if candidate.get("kind") == "session" and "wj" + str(candidate.get("job_id")) in active_weft_ids:
                            remaining.append(dict(candidate, node_id=node_id, error="referenced by an active ResearchHub Weft job"))
                            continue
                        pending_candidates.append(candidate)
                    if not pending_candidates:
                        continue
                    request_manifest = dict(manifest, candidates=pending_candidates)
                    from .weft_backend import WeftBackend
                    response = WeftBackend(
                        self.snapshot_config, password=self._node_password(node_id),
                    ).cleanup_apply(
                        group["host"], request_manifest,
                    )
                    result_by_key = {}
                    for result in response["results"]:
                        candidate = result.get("candidate")
                        if not isinstance(candidate, dict):
                            continue
                        key = (
                            candidate.get("kind"),
                            candidate.get("session_name") or candidate.get("path"),
                        )
                        result_by_key[key] = result
                    for candidate in pending_candidates:
                        key = (candidate.get("kind"), candidate.get("session_name") or candidate.get("path"))
                        result = result_by_key.get(key)
                        if not result or result.get("candidate") != candidate:
                            remaining.append(dict(candidate, node_id=node_id, error="Weft cleanup response did not match candidate"))
                            continue
                        if not result.get("deleted"):
                            remaining.append(dict(candidate, node_id=node_id, error=result.get("error", "Weft did not remove candidate")))
                            continue
                        deleted_item = {
                            "node_id": node_id, "candidate": candidate,
                            "already_absent": bool(result.get("already_absent")),
                        }
                        weft_cleanup_deleted.append(deleted_item)
                        completed_weft_keys.add((node_id, key[0], key[1]))
                        self._audit_event({
                            "event": "weft_cleanup_deleted", "plan_id": plan_id,
                            "node_id": node_id, "host": group["host"],
                            "kind": candidate["kind"],
                            "path": candidate.get("path"),
                            "session_name": candidate.get("session_name"),
                            "bytes": candidate.get("size_bytes", 0),
                            "already_absent": bool(result.get("already_absent")),
                            "at": time.time(),
                        })
                except (OSError, RuntimeError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
                    candidates = manifest.get("candidates", []) if isinstance(manifest, dict) else []
                    remaining.extend(
                        dict(candidate, node_id=node_id, error=str(exc))
                        for candidate in candidates
                        if (
                            node_id, candidate.get("kind"),
                            candidate.get("session_name") or candidate.get("path"),
                        ) not in completed_weft_keys
                    )
            plan["weft_cleanup_deleted"] = weft_cleanup_deleted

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
                    if node is None or record["remote_state_path"] != item["state_path"]:
                        raise ValueError("worker state path changed or node is not configured")
                    self._audit_event({
                        "event": "snapshot_delete_started", "plan_id": plan_id,
                        "job_id": item["job_id"], "node_id": item["node_id"],
                        "path": item["path"], "revision": item["revision"],
                        "at": time.time(),
                    })
                    from .cli import call_endpoint
                    result = call_endpoint(
                        host, "cleanup_git_snapshot",
                        password=self._node_password(item["node_id"]),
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
            local_done = sum(item["path"] in deleted_paths for item in plan["candidates"])
            snapshot_done = sum(
                item["path"] in deleted_paths for item in plan.get("source_snapshots", [])
            )
            worker_done_keys = {
                (item["node_id"], item["path"]) for item in worker_cache_deleted
            }
            worker_done = sum(
                (item["node_id"], item["path"]) in worker_done_keys
                for item in plan.get("worker_cache_candidates", [])
            )
            weft_done_keys = {
                (
                    item.get("node_id"), item.get("candidate", {}).get("kind"),
                    item.get("candidate", {}).get("session_name") or item.get("candidate", {}).get("path"),
                )
                for item in weft_cleanup_deleted
            }
            weft_total = sum(
                len(group.get("manifest", {}).get("candidates", []))
                for group in plan.get("weft_cleanup_manifests", [])
            )
            weft_done = sum(
                (
                    group.get("node_id"), candidate.get("kind"),
                    candidate.get("session_name") or candidate.get("path"),
                ) in weft_done_keys
                for group in plan.get("weft_cleanup_manifests", [])
                for candidate in group.get("manifest", {}).get("candidates", [])
            )
            total_candidates = (
                len(plan["candidates"])
                + len(plan.get("source_snapshots", []))
                + len(plan.get("worker_cache_candidates", []))
                + weft_total
            )
            plan["status"] = "applied" if local_done + snapshot_done + worker_done + weft_done == total_candidates else "partially_applied"
            plan["applied_at"] = time.time()
            plan["reclaimed_bytes"] = sum(item["bytes"] for item in plan["deleted"])
            plan["reclaimed_bytes"] += sum(
                item["bytes"] for item in worker_cache_deleted if not item.get("already_absent")
            )
            plan["reclaimed_bytes"] += sum(
                item.get("candidate", {}).get("size_bytes", 0)
                for item in weft_cleanup_deleted if not item.get("already_absent")
            )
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
            try:
                result = subprocess.run(
                    [lsof, "-t", "--", str(path)], capture_output=True,
                    text=True, timeout=5,
                )
            except subprocess.TimeoutExpired:
                raise ValueError("timed out while verifying active file handles") from None
            if result.returncode == 0 and result.stdout.strip():
                raise ValueError("file is open by a process")
            if result.returncode not in (0, 1):
                raise ValueError("could not verify active file handles")
            return
        if fuser:
            try:
                result = subprocess.run(
                    [fuser, "-s", str(path)], capture_output=True, timeout=5,
                )
            except subprocess.TimeoutExpired:
                raise ValueError("timed out while verifying active file handles") from None
            if result.returncode == 0:
                raise ValueError("file is open by a process")
            if result.returncode != 1:
                raise ValueError("could not verify active file handles")
            return
        raise ValueError("lsof or fuser is required to verify active file handles")
