"""SQLite-backed provenance registry for datasets, checkpoints and artifacts."""

import hashlib
import json
from pathlib import Path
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
        required = ("asset_type", "canonical_path", "sha256", "size_bytes")
        missing = [key for key in required if key not in record]
        if missing:
            raise ValueError("Missing asset fields: " + ", ".join(missing))
        if len(record["sha256"]) != 64 or any(c not in "0123456789abcdef" for c in record["sha256"]):
            raise ValueError("sha256 must be a lowercase hexadecimal SHA-256")
        if not isinstance(record["size_bytes"], int) or record["size_bytes"] < 0:
            raise ValueError("size_bytes must be a non-negative integer")
        asset_id = record.get("asset_id") or str(uuid.uuid4())
        now = time.time()
        values = (
            asset_id, record["asset_type"], record.get("project_id"),
            record.get("experiment_id"), record.get("git_revision"),
            record.get("dataset_version"), record["sha256"], record["size_bytes"],
            record.get("original_path"), record["canonical_path"],
            json.dumps(record.get("dependencies", []), sort_keys=True),
            int(bool(record.get("pinned", False))), record.get("retention_class", "standard"),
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

    def search(self, query=None, asset_type=None, project_id=None, pinned=None, limit=100, experiment_id=None, offset=0):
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
            rows = connection.execute(
                "SELECT * FROM assets" + where + " ORDER BY created_at DESC, asset_id LIMIT ? OFFSET ?",
                values + [limit, offset],
            ).fetchall()
        return [self._record(row) for row in rows]

    def get(self, asset_id):
        with self._connect() as connection:
            row = connection.execute("SELECT * FROM assets WHERE asset_id=?", (asset_id,)).fetchone()
        if row is None:
            raise ValueError("Unknown asset ID: " + asset_id)
        return self._record(row)

    def pin(self, asset_id, pinned=True):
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
