"""SQLite-backed provenance registry for datasets, checkpoints and artifacts."""

import hashlib
import json
from pathlib import Path
from pathlib import PurePosixPath
import sqlite3
import time
import uuid


class AssetRegistry:
    def __init__(self, database):
        self.database = Path(database)
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("""CREATE TABLE IF NOT EXISTS assets (
                asset_id TEXT PRIMARY KEY,
                asset_type TEXT NOT NULL,
                project_id TEXT,
                experiment_id TEXT,
                git_revision TEXT,
                dataset_version TEXT,
                sha256 TEXT NOT NULL,
                size_bytes INTEGER NOT NULL,
                original_path TEXT,
                canonical_path TEXT NOT NULL,
                dependencies_json TEXT NOT NULL,
                pinned INTEGER NOT NULL DEFAULT 0,
                retention_class TEXT NOT NULL DEFAULT 'standard',
                backup_status TEXT NOT NULL DEFAULT 'unknown',
                verification_status TEXT NOT NULL DEFAULT 'unverified',
                created_at REAL NOT NULL,
                UNIQUE(canonical_path, sha256)
            )""")
            connection.execute("CREATE INDEX IF NOT EXISTS assets_sha256 ON assets(sha256)")
            connection.execute("CREATE INDEX IF NOT EXISTS assets_project ON assets(project_id, experiment_id)")

    def _connect(self):
        connection = sqlite3.connect(str(self.database), timeout=30)
        connection.row_factory = sqlite3.Row
        return connection

    @staticmethod
    def _record(row):
        if row is None:
            return None
        result = dict(row)
        result["dependencies"] = json.loads(result.pop("dependencies_json"))
        result["pinned"] = bool(result["pinned"])
        return result

    @staticmethod
    def checksum(path):
        sha = hashlib.sha256()
        with Path(path).open("rb") as stream:
            for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
                sha.update(chunk)
        return sha.hexdigest()

    def register(self, record):
        if not isinstance(record, dict):
            raise ValueError("Asset record must be an object")
        required = ("asset_type", "canonical_path", "sha256", "size_bytes")
        missing = [key for key in required if key not in record]
        if missing:
            raise ValueError("Missing asset fields: " + ", ".join(missing))
        for field in ("asset_type", "canonical_path"):
            value = record[field]
            if not isinstance(value, str) or not value.strip():
                raise ValueError(field + " must be a non-empty string")
        digest = record["sha256"]
        if not isinstance(digest, str) or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
            raise ValueError("sha256 must be a lowercase hexadecimal SHA-256")
        size_bytes = record["size_bytes"]
        if isinstance(size_bytes, bool) or not isinstance(size_bytes, int) or size_bytes < 0:
            raise ValueError("size_bytes must be a non-negative integer")
        for field in (
            "asset_id", "project_id", "experiment_id", "git_revision",
            "dataset_version", "original_path", "retention_class",
            "backup_status", "verification_status",
        ):
            value = record.get(field)
            if value is not None and not isinstance(value, str):
                raise ValueError(field + " must be a string")
        dependencies = record.get("dependencies", [])
        if not isinstance(dependencies, list) or any(
            not isinstance(item, str) or not item.strip() for item in dependencies
        ):
            raise ValueError("dependencies must be a list of non-empty strings")
        pinned = record.get("pinned", False)
        if not isinstance(pinned, bool):
            raise ValueError("pinned must be a boolean")
        asset_id = record.get("asset_id") or str(uuid.uuid4())
        now = time.time()
        values = (
            asset_id, record["asset_type"], record.get("project_id"),
            record.get("experiment_id"), record.get("git_revision"),
            record.get("dataset_version"), record["sha256"], record["size_bytes"],
            record.get("original_path"), record["canonical_path"],
            json.dumps(dependencies, sort_keys=True),
            int(pinned), record.get("retention_class", "standard"),
            record.get("backup_status", "unknown"), record.get("verification_status", "unverified"), now,
        )
        with self._connect() as connection:
            connection.execute("""INSERT OR IGNORE INTO assets(
                asset_id,asset_type,project_id,experiment_id,git_revision,dataset_version,
                sha256,size_bytes,original_path,canonical_path,dependencies_json,pinned,
                retention_class,backup_status,verification_status,created_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""", values)
            row = connection.execute(
                "SELECT * FROM assets WHERE canonical_path=? AND sha256=?",
                (record["canonical_path"], record["sha256"]),
            ).fetchone()
        if row is None:
            raise ValueError("Asset ID already exists with different content")
        return self._record(row)

    def search(self, query=None, asset_type=None, project_id=None, pinned=None, limit=100, experiment_id=None, offset=0, include_total=False):
        if not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        if offset < 0:
            raise ValueError("offset must be non-negative")
        conditions, values = [], []
        if query:
            like = "%" + query + "%"
            conditions.append("(asset_id LIKE ? OR canonical_path LIKE ? OR experiment_id LIKE ? OR sha256 LIKE ?)")
            values.extend([like] * 4)
        if asset_type:
            conditions.append("asset_type=?")
            values.append(asset_type)
        if project_id:
            conditions.append("project_id=?")
            values.append(project_id)
        if experiment_id:
            conditions.append("experiment_id=?")
            values.append(experiment_id)
        if pinned is not None:
            conditions.append("pinned=?")
            values.append(int(pinned))
        where = " WHERE " + " AND ".join(conditions) if conditions else ""
        with self._connect() as connection:
            total = None
            if include_total:
                total = connection.execute(
                    "SELECT COUNT(*) FROM assets" + where, values,
                ).fetchone()[0]
            rows = connection.execute(
                "SELECT * FROM assets" + where + " ORDER BY created_at DESC, asset_id LIMIT ? OFFSET ?",
                values + [limit, offset],
            ).fetchall()
        items = [self._record(row) for row in rows]
        if include_total:
            return {"items": items, "total": total, "limit": limit, "offset": offset}
        return items

    def match_input_requirement(self, requirement):
        """Return catalog records matching exact selector metadata and filename."""
        conditions, values = [], []
        for field in (
            "sha256", "asset_type", "project_id", "experiment_id",
            "dataset_version", "git_revision",
        ):
            value = requirement.get(field)
            if value is not None:
                conditions.append(field + "=?")
                values.append(value)
        where = " WHERE " + " AND ".join(conditions) if conditions else ""
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT * FROM assets" + where + " ORDER BY created_at DESC, asset_id",
                values,
            ).fetchall()
        assets = [self._record(row) for row in rows]
        filename = requirement.get("filename")
        if filename:
            assets = [
                asset for asset in assets
                if any(
                    path and PurePosixPath(path).name == filename
                    for path in (asset.get("canonical_path"), asset.get("original_path"))
                )
            ]
        return assets

    def storage_summary(self):
        with self._connect() as connection:
            totals = connection.execute("""
                SELECT COUNT(*) AS asset_count,
                       COALESCE(SUM(CASE WHEN pinned=1 THEN 1 ELSE 0 END), 0) AS pinned_asset_count,
                       COALESCE(SUM(size_bytes), 0) AS registered_logical_bytes,
                       COALESCE(SUM(CASE WHEN verification_status='verified' THEN 1 ELSE 0 END), 0) AS verified_asset_count,
                       COALESCE(SUM(CASE WHEN verification_status='verified' THEN size_bytes ELSE 0 END), 0) AS verified_logical_bytes,
                       COALESCE(SUM(CASE WHEN verification_status!='verified' THEN 1 ELSE 0 END), 0) AS unverified_asset_count,
                       COALESCE(SUM(CASE WHEN verification_status!='verified' THEN size_bytes ELSE 0 END), 0) AS unverified_bytes
                FROM assets
            """).fetchone()
            unique_total = connection.execute("""
                SELECT COALESCE(SUM(size_bytes), 0) AS unique_verified_content_bytes,
                       COUNT(*) AS unique_verified_content_count
                FROM (
                    SELECT sha256, MAX(size_bytes) AS size_bytes
                    FROM assets
                    WHERE verification_status='verified'
                    GROUP BY sha256
                )
            """).fetchone()
            duplicate_groups = connection.execute("""
                SELECT COUNT(*)
                FROM (
                    SELECT sha256
                    FROM assets
                    WHERE verification_status='verified'
                    GROUP BY sha256
                    HAVING COUNT(DISTINCT canonical_path) > 1
                )
            """).fetchone()[0]
            projects = connection.execute("""
                SELECT project_id, COUNT(*) AS asset_count,
                       COALESCE(SUM(size_bytes), 0) AS registered_logical_bytes,
                       COALESCE(SUM(CASE WHEN verification_status='verified' THEN 1 ELSE 0 END), 0) AS verified_asset_count,
                       COALESCE(SUM(CASE WHEN verification_status='verified' THEN size_bytes ELSE 0 END), 0) AS verified_logical_bytes,
                       COALESCE(SUM(CASE WHEN verification_status!='verified' THEN 1 ELSE 0 END), 0) AS unverified_asset_count,
                       COALESCE(SUM(CASE WHEN verification_status!='verified' THEN size_bytes ELSE 0 END), 0) AS unverified_bytes
                FROM assets
                GROUP BY project_id
                ORDER BY verified_logical_bytes DESC, asset_count DESC, project_id
            """).fetchall()
            unique_by_project = connection.execute("""
                SELECT project_id, COALESCE(SUM(size_bytes), 0) AS unique_verified_content_bytes,
                       COUNT(*) AS unique_verified_content_count
                FROM (
                    SELECT project_id, sha256, MAX(size_bytes) AS size_bytes
                    FROM assets
                    WHERE verification_status='verified'
                    GROUP BY project_id, sha256
                )
                GROUP BY project_id
            """).fetchall()
            duplicate_by_project = connection.execute("""
                SELECT project_id, COUNT(*) AS duplicate_verified_content_groups
                FROM (
                    SELECT project_id, sha256
                    FROM assets
                    WHERE verification_status='verified'
                    GROUP BY project_id, sha256
                    HAVING COUNT(DISTINCT canonical_path) > 1
                )
                GROUP BY project_id
            """).fetchall()

        unique_map = {row["project_id"]: dict(row) for row in unique_by_project}
        duplicate_map = {row["project_id"]: row["duplicate_verified_content_groups"] for row in duplicate_by_project}
        project_rows = []
        for row in projects:
            project = dict(row)
            unique = unique_map.get(project["project_id"], {})
            unique_bytes = unique.get("unique_verified_content_bytes", 0)
            project["unique_verified_content_bytes"] = unique_bytes
            project["unique_verified_content_count"] = unique.get("unique_verified_content_count", 0)
            project["duplicate_verified_content_bytes"] = project["verified_logical_bytes"] - unique_bytes
            project["duplicate_verified_content_groups"] = duplicate_map.get(project["project_id"], 0)
            project_rows.append(project)

        result = dict(totals)
        result.update(dict(unique_total))
        result["duplicate_verified_content_bytes"] = result["verified_logical_bytes"] - result["unique_verified_content_bytes"]
        result["duplicate_verified_content_groups"] = duplicate_groups
        result["projects"] = project_rows
        result["scope"] = "registered asset metadata; sizes are logical catalog totals, not measured filesystem allocation"
        return result

    def get(self, asset_id):
        with self._connect() as connection:
            row = connection.execute("SELECT * FROM assets WHERE asset_id=?", (asset_id,)).fetchone()
        if row is None:
            raise ValueError("Unknown asset ID: " + asset_id)
        return self._record(row)

    def dependency_graph(self, asset_id, limit=500):
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 5000:
            raise ValueError("limit must be between 1 and 5000")
        with self._connect() as connection:
            rows = connection.execute("SELECT * FROM assets ORDER BY asset_id").fetchall()
        assets = {row["asset_id"]: self._record(row) for row in rows}
        if asset_id not in assets:
            raise ValueError("Unknown asset ID: " + asset_id)

        nodes = {}
        edges = []
        pending = [asset_id]
        processed = set()
        truncated = False
        while pending:
            current_id = pending.pop(0)
            if current_id in processed:
                continue
            processed.add(current_id)
            current = assets[current_id]
            nodes[current_id] = {
                key: current[key] for key in (
                    "asset_id", "asset_type", "canonical_path", "sha256", "size_bytes",
                    "project_id", "experiment_id", "pinned", "verification_status",
                )
            }
            for dependency_id in sorted(set(current["dependencies"])):
                if dependency_id not in nodes:
                    if len(nodes) >= limit:
                        truncated = True
                        continue
                    dependency = assets.get(dependency_id)
                    if dependency is None:
                        nodes[dependency_id] = {"asset_id": dependency_id, "missing": True}
                    else:
                        nodes[dependency_id] = {"asset_id": dependency_id, "missing": False}
                        pending.append(dependency_id)
                if len(edges) >= limit:
                    truncated = True
                    break
                edges.append({"source": dependency_id, "target": current_id})

        return {
            "root_asset_id": asset_id,
            "nodes": list(nodes.values()),
            "edges": edges,
            "truncated": truncated,
        }

    def pin(self, asset_id, pinned=True):
        if not isinstance(pinned, bool):
            raise ValueError("pinned must be a boolean")
        with self._connect() as connection:
            cursor = connection.execute(
                "UPDATE assets SET pinned=? WHERE asset_id=?", (int(pinned), asset_id)
            )
            if cursor.rowcount != 1:
                raise ValueError("Unknown asset ID: " + asset_id)
        return self.get(asset_id)

    def set_backup_status(self, asset_id, status):
        with self._connect() as connection:
            cursor = connection.execute(
                "UPDATE assets SET backup_status=? WHERE asset_id=?",
                (status, asset_id),
            )
            if cursor.rowcount != 1:
                raise ValueError("Unknown asset ID: " + asset_id)
        return self.get(asset_id)
