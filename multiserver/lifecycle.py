"""Manifest-based cleanup for configured, reconstructible local cache roots."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import time
import uuid

from .assets import AssetRegistry
from .jobs import JobQueue


class CleanupManager:
    def __init__(self, database, roots, retention_days=30, plan_dir=None):
        self.database = Path(database)
        configured_roots = [Path(root).expanduser() for root in roots]
        if not configured_roots or any(not root.is_absolute() for root in configured_roots):
            raise ValueError("Configure one or more absolute managed_cache_roots")
        self.roots = [Path(os.path.abspath(root)) for root in configured_roots]
        self.retention_days = int(retention_days)
        self.plan_dir = Path(plan_dir or Path.home() / ".local/share/multiserver/cleanup-plans").expanduser()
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
        plan = {
            "plan_id": plan_id,
            "created_at": time.time(),
            "retention_days": self.retention_days,
            "managed_roots": [str(root) for root in self.roots],
            "candidates": sorted(candidates, key=lambda item: item["path"]),
            "skipped": skipped,
            "status": "preview",
        }
        plan["manifest_sha256"] = hashlib.sha256(
            json.dumps(plan["candidates"], sort_keys=True, separators=(",", ":")).encode()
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
        expected = hashlib.sha256(
            json.dumps(plan["candidates"], sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        if expected != plan.get("manifest_sha256"):
            raise ValueError("Cleanup manifest checksum mismatch")

        connection = sqlite3.connect(str(self.database), timeout=30)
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
            plan["deleted"] = deleted
            plan["last_failures"] = remaining
            deleted_paths.update(item["path"] for item in deleted)
            plan["status"] = "applied" if len(deleted_paths) == len(plan["candidates"]) else "partially_applied"
            plan["applied_at"] = time.time()
            plan["reclaimed_bytes"] = sum(item["bytes"] for item in plan["deleted"])
            self._write_plan(plan)
            connection.commit()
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
