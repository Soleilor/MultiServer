"""Persistent local SQLite queue for experiment submissions."""

import json
from pathlib import Path
import sqlite3
import time
import uuid


STATES = ("queued", "running", "succeeded", "failed", "cancelled")


class JobQueue:
    def __init__(self, database):
        self.database = Path(database)
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("""CREATE TABLE IF NOT EXISTS jobs (
                job_id TEXT PRIMARY KEY,
                parent_job_id TEXT REFERENCES jobs(job_id),
                name TEXT NOT NULL,
                spec_json TEXT NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('queued','running','succeeded','failed','cancelled')),
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                assigned_node TEXT,
                worker_pid INTEGER,
                error TEXT
            )""")
            connection.execute("CREATE INDEX IF NOT EXISTS jobs_state_created ON jobs(state, created_at)")

    def _connect(self):
        connection = sqlite3.connect(str(self.database), timeout=30)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys=ON")
        return connection

    @staticmethod
    def _record(row):
        if row is None:
            return None
        record = dict(row)
        record["spec"] = json.loads(record.pop("spec_json"))
        return record

    def submit(self, spec, parent_job_id=None):
        if not isinstance(spec, dict):
            raise ValueError("Experiment specification must be an object")
        name = spec.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ValueError("Experiment specification requires a non-empty name")
        resources = spec.get("resources", {})
        if not isinstance(resources, dict):
            raise ValueError("resources must be an object")
        for field in ("gpu_count", "min_gpu_memory_mib", "cpu_count", "ram_mib", "scratch_gib"):
            if field in resources and (not isinstance(resources[field], int) or resources[field] < 0):
                raise ValueError(f"resources.{field} must be a non-negative integer")
        job_id = str(uuid.uuid4())
        now = time.time()
        with self._connect() as connection:
            connection.execute(
                "INSERT INTO jobs(job_id,parent_job_id,name,spec_json,state,created_at,updated_at) VALUES(?,?,?,?,?,?,?)",
                (job_id, parent_job_id, name.strip(), json.dumps(spec, sort_keys=True), "queued", now, now),
            )
            row = connection.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        return self._record(row)

    def list(self, state=None, limit=100):
        if state is not None and state not in STATES:
            raise ValueError(f"Unknown job state: {state}")
        if not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        with self._connect() as connection:
            if state:
                rows = connection.execute(
                    "SELECT * FROM jobs WHERE state=? ORDER BY created_at DESC LIMIT ?",
                    (state, limit),
                ).fetchall()
            else:
                rows = connection.execute(
                    "SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?", (limit,)
                ).fetchall()
        return [self._record(row) for row in rows]

    def get(self, job_id):
        with self._connect() as connection:
            row = connection.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        if row is None:
            raise ValueError(f"Unknown job ID: {job_id}")
        return self._record(row)

    def cancel(self, job_id):
        now = time.time()
        with self._connect() as connection:
            cursor = connection.execute(
                "UPDATE jobs SET state='cancelled',updated_at=? WHERE job_id=? AND state='queued'",
                (now, job_id),
            )
            row = connection.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        if row is None:
            raise ValueError(f"Unknown job ID: {job_id}")
        if cursor.rowcount != 1:
            raise ValueError(f"Only queued jobs can be cancelled in this queue, current state is {row['state']}")
        return self._record(row)

    def retry(self, job_id):
        original = self.get(job_id)
        if original["state"] not in ("failed", "cancelled"):
            raise ValueError(f"Only failed or cancelled jobs can be retried, current state is {original['state']}")
        return self.submit(original["spec"], parent_job_id=job_id)
