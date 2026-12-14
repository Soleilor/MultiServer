"""Persistent local SQLite queue for experiment submissions."""

import json
import math
import os
from pathlib import Path
import re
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
                priority INTEGER NOT NULL DEFAULT 0,
                assigned_node TEXT,
                worker_pid INTEGER,
                error TEXT,
                environment_command_json TEXT
            )""")
            connection.execute("CREATE INDEX IF NOT EXISTS jobs_state_created ON jobs(state, created_at)")
            connection.execute("""CREATE TABLE IF NOT EXISTS cluster_telemetry (
                sampled_at REAL NOT NULL,
                node_id TEXT NOT NULL,
                status TEXT NOT NULL,
                cpu_load_percent REAL,
                memory_used_percent REAL,
                gpu_utilization_percent REAL,
                home_used_percent REAL,
                PRIMARY KEY(sampled_at, node_id)
            )""")
            connection.execute("CREATE INDEX IF NOT EXISTS cluster_telemetry_time ON cluster_telemetry(sampled_at, node_id)")
            connection.execute("""CREATE TABLE IF NOT EXISTS cache_leases (
                job_id TEXT NOT NULL REFERENCES jobs(job_id),
                asset_id TEXT NOT NULL,
                node_id TEXT NOT NULL,
                cache_path TEXT NOT NULL,
                sha256 TEXT NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('active','released')),
                created_at REAL NOT NULL,
                released_at REAL,
                PRIMARY KEY(job_id, asset_id)
            )""")
            connection.execute("CREATE INDEX IF NOT EXISTS cache_leases_active_hash ON cache_leases(state, sha256)")
            columns = {row["name"] for row in connection.execute("PRAGMA table_info(jobs)")}
            archive_timestamp_added = "artifact_archive_updated_at" not in columns
            for name, kind in (
                ("remote_state_path", "TEXT"), ("log_path", "TEXT"),
                ("artifact_archive_status", "TEXT NOT NULL DEFAULT 'not_requested'"),
                ("artifact_archive_updated_at", "REAL"),
                ("artifact_run_id", "TEXT"), ("artifact_error", "TEXT"),
                ("mlflow_status", "TEXT NOT NULL DEFAULT 'not_configured'"),
                ("mlflow_run_id", "TEXT"), ("mlflow_error", "TEXT"),
                ("execution_backend", "TEXT NOT NULL DEFAULT 'ssh'"),
                ("backend_job_id", "TEXT"), ("backend_source_pin", "TEXT"),
                ("execution_working_directory", "TEXT"),
                ("source_snapshot_path", "TEXT"),
                ("source_snapshot_status", "TEXT NOT NULL DEFAULT 'not_requested'"),
                ("source_snapshot_error", "TEXT"), ("priority", "INTEGER NOT NULL DEFAULT 0"),
                ("source_input_cleanup_status", "TEXT NOT NULL DEFAULT 'not_requested'"),
                ("source_input_cleanup_error", "TEXT"), ("source_input_cleanup_receipt_json", "TEXT"),
                ("source_input_manifest_json", "TEXT NOT NULL DEFAULT '[]'"),
                ("cleanup_status", "TEXT NOT NULL DEFAULT 'not_requested'"),
                ("cleanup_manifest_json", "TEXT NOT NULL DEFAULT '[]'"),
                ("cleanup_receipt_json", "TEXT"), ("cleanup_error", "TEXT"),
                ("last_reconciled_at", "REAL"),
                ("environment_command_json", "TEXT"),
            ):
                if name not in columns:
                    connection.execute(f"ALTER TABLE jobs ADD COLUMN {name} {kind}")
            if archive_timestamp_added:
                connection.execute(
                    "UPDATE jobs SET artifact_archive_updated_at=updated_at "
                    "WHERE artifact_archive_status='uploading'"
                )
            connection.execute("CREATE INDEX IF NOT EXISTS jobs_priority_created ON jobs(state,priority DESC,created_at,job_id)")
            connection.execute("CREATE INDEX IF NOT EXISTS jobs_reconcile_order ON jobs(state,last_reconciled_at,updated_at,created_at)")
            connection.execute("""CREATE TABLE IF NOT EXISTS reservations (
                job_id TEXT NOT NULL REFERENCES jobs(job_id),
                node_id TEXT NOT NULL,
                gpu_indices_json TEXT NOT NULL,
                resources_json TEXT NOT NULL DEFAULT '{}',
                created_at REAL NOT NULL,
                PRIMARY KEY(job_id),
                UNIQUE(node_id, gpu_indices_json, job_id)
            )""")
            reservation_columns = {row["name"] for row in connection.execute("PRAGMA table_info(reservations)")}
            if "resources_json" not in reservation_columns:
                connection.execute("ALTER TABLE reservations ADD COLUMN resources_json TEXT NOT NULL DEFAULT '{}'")

    def _connect(self):
        connection = sqlite3.connect(str(self.database), timeout=30)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys=ON")
        return connection

    def record_cluster_telemetry(self, nodes, sample_interval_seconds=60, retention_days=30, now=None):
        if not isinstance(nodes, dict) or not nodes:
            return False
        if (not isinstance(sample_interval_seconds, int) or isinstance(sample_interval_seconds, bool)
                or not 1 <= sample_interval_seconds <= 3600):
            raise ValueError("Telemetry sample interval must be between 1 and 3600 seconds")
        if (not isinstance(retention_days, int) or isinstance(retention_days, bool)
                or not 1 <= retention_days <= 3650):
            raise ValueError("Telemetry retention must be between 1 and 3650 days")
        sampled_at = time.time() if now is None else float(now)
        rows = []
        for node_id, node in nodes.items():
            if not isinstance(node, dict):
                continue
            status = "online" if node.get("status") == "online" else "offline"
            cpu_count = node.get("cpu_count")
            load_average = node.get("load_average") or []
            load_one = load_average[0] if load_average else None
            cpu_load_percent = None
            if status == "online" and _finite_number(load_one) and _finite_number(cpu_count) and cpu_count > 0:
                cpu_load_percent = round(float(load_one) / float(cpu_count) * 100, 3)

            memory = node.get("memory") or {}
            total_memory = memory.get("MemTotal")
            available_memory = memory.get("MemAvailable")
            memory_used_percent = None
            if (status == "online" and _finite_number(total_memory)
                    and _finite_number(available_memory) and total_memory > 0):
                memory_used_percent = round((total_memory - available_memory) / total_memory * 100, 3)

            gpu_values = [
                gpu.get("utilization_percent") for gpu in node.get("gpus", [])
                if isinstance(gpu, dict) and _finite_number(gpu.get("utilization_percent"))
            ]
            gpu_utilization_percent = (
                round(sum(gpu_values) / len(gpu_values), 3)
                if status == "online" and gpu_values else None
            )

            home_used_percent = None
            for disk in node.get("disks", []):
                if not isinstance(disk, dict) or not str(disk.get("path", "")).startswith("/home"):
                    continue
                capacity = disk.get("capacity_bytes")
                available = disk.get("available_bytes")
                if (status == "online" and _finite_number(capacity)
                        and _finite_number(available) and capacity > 0):
                    home_used_percent = round((capacity - available) / capacity * 100, 3)
                    break

            rows.append((
                sampled_at, str(node_id), status,
                cpu_load_percent, memory_used_percent,
                gpu_utilization_percent, home_used_percent,
            ))
        if not rows:
            return False

        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            last = connection.execute(
                "SELECT MAX(sampled_at) AS sampled_at FROM cluster_telemetry"
            ).fetchone()["sampled_at"]
            if last is not None and sampled_at - last < sample_interval_seconds:
                connection.rollback()
                return False
            connection.executemany(
                "INSERT OR REPLACE INTO cluster_telemetry "
                "(sampled_at,node_id,status,cpu_load_percent,memory_used_percent,gpu_utilization_percent,home_used_percent) "
                "VALUES(?,?,?,?,?,?,?)",
                rows,
            )
            connection.execute(
                "DELETE FROM cluster_telemetry WHERE sampled_at < ?",
                (sampled_at - retention_days * 86400,),
            )
            connection.commit()
        return True

    def cluster_telemetry_history(self, hours=24, node_id=None, now=None, max_points=500):
        if not 1 <= hours <= 168:
            raise ValueError("hours must be between 1 and 168")
        if not 1 <= max_points <= 2000:
            raise ValueError("max_points must be between 1 and 2000")
        current_time = time.time() if now is None else float(now)
        bucket_seconds = max(60, math.ceil(hours * 3600 / max_points))
        conditions = ["sampled_at >= ?"]
        values = [current_time - hours * 3600]
        if node_id is not None:
            conditions.append("node_id = ?")
            values.append(node_id)
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT node_id, CAST(sampled_at / ? AS INTEGER) * ? AS bucket, "
                "AVG(cpu_load_percent) AS cpu_load_percent, "
                "AVG(memory_used_percent) AS memory_used_percent, "
                "AVG(gpu_utilization_percent) AS gpu_utilization_percent, "
                "AVG(home_used_percent) AS home_used_percent, "
                "SUM(CASE WHEN status='online' THEN 1 ELSE 0 END) AS online_samples, "
                "COUNT(*) AS sample_count "
                "FROM cluster_telemetry WHERE " + " AND ".join(conditions) +
                " GROUP BY node_id, bucket ORDER BY bucket, node_id",
                (bucket_seconds, bucket_seconds, *values),
            ).fetchall()
        result = {}
        for row in rows:
            result.setdefault(row["node_id"], []).append({
                "timestamp": row["bucket"],
                "status": "online" if row["online_samples"] else "offline",
                "sample_count": row["sample_count"],
                "cpu_load_percent": row["cpu_load_percent"],
                "memory_used_percent": row["memory_used_percent"],
                "gpu_utilization_percent": row["gpu_utilization_percent"],
                "home_used_percent": row["home_used_percent"],
            })
        return {
            "window_hours": hours,
            "bucket_seconds": bucket_seconds,
            "nodes": result,
        }

    @staticmethod
    def _record(row):
        if row is None:
            return None
        record = dict(row)
        record["spec"] = json.loads(record.pop("spec_json"))
        environment_command = record.get("environment_command_json")
        record["environment_command"] = (
            json.loads(environment_command) if environment_command else None
        )
        record.pop("environment_command_json", None)
        record["cleanup_manifest"] = json.loads(record.pop("cleanup_manifest_json", "[]"))
        receipt = record.pop("cleanup_receipt_json", None)
        record["cleanup_receipt"] = json.loads(receipt) if receipt else None
        source_receipt = record.pop("source_input_cleanup_receipt_json", None)
        record["source_input_cleanup_receipt"] = json.loads(source_receipt) if source_receipt else None
        record["source_input_manifest"] = json.loads(record.pop("source_input_manifest_json", "[]"))
        return record

    def submit(self, spec, parent_job_id=None):
        parents = [parent_job_id]
        return self.submit_many([spec], parent_job_ids=parents)[0]

    def submit_many(self, specs, parent_job_ids=None):
        if not isinstance(specs, list) or not specs or len(specs) > 1000:
            raise ValueError("Submit between one and 1000 jobs at a time")
        validated_specs = [dict(_validate_spec(spec)) for spec in specs]
        for spec in validated_specs:
            spec.setdefault("priority", 0)
        if parent_job_ids is None:
            parent_job_ids = [None] * len(validated_specs)
        if len(parent_job_ids) != len(validated_specs):
            raise ValueError("parent_job_ids must match the submitted jobs")
        job_ids = [str(uuid.uuid4()) for _ in validated_specs]
        now = time.time()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            existing_ids = {
                row["job_id"] for row in connection.execute("SELECT job_id FROM jobs")
            }
            for spec, parent_job_id in zip(validated_specs, parent_job_ids):
                missing = [dependency for dependency in spec.get("depends_on", [])
                           if dependency not in existing_ids]
                if missing:
                    raise ValueError("Unknown dependency job ID(s): " + ", ".join(missing))
                if parent_job_id is not None and parent_job_id not in existing_ids:
                    raise ValueError("Unknown parent job ID: " + str(parent_job_id))
            for job_id, spec, parent_job_id in zip(job_ids, validated_specs, parent_job_ids):
                connection.execute(
                    "INSERT INTO jobs(job_id,parent_job_id,name,spec_json,state,created_at,updated_at,priority) VALUES(?,?,?,?,?,?,?,?)",
                    (job_id, parent_job_id, spec["name"].strip(), json.dumps(spec, sort_keys=True), "queued", now, now, spec["priority"]),
                )
        return [self.get(job_id) for job_id in job_ids]

    def list(
        self, state=None, limit=100, project_id=None, query=None,
        dataset_version=None, git_revision=None, seed=None, node_id=None, sweep_id=None,
    ):
        if state is not None and state not in STATES:
            raise ValueError(f"Unknown job state: {state}")
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 1000:
            raise ValueError("limit must be an integer between 1 and 1000")
        if query is not None:
            if not isinstance(query, str):
                raise ValueError("query must be a string")
            query = query.strip() or None
        for field, value in (
            ("project_id", project_id), ("dataset_version", dataset_version),
            ("git_revision", git_revision), ("node_id", node_id), ("sweep_id", sweep_id),
        ):
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise ValueError(f"{field} must be a non-empty string")
        if seed is not None and (not isinstance(seed, int) or isinstance(seed, bool)):
            raise ValueError("seed must be an integer")

        conditions, values = [], []
        if state:
            conditions.append("state=?")
            values.append(state)
        if project_id is not None:
            conditions.append("json_extract(spec_json, '$.project')=?")
            values.append(project_id)
        if dataset_version is not None:
            conditions.append("json_extract(spec_json, '$.dataset_version')=?")
            values.append(dataset_version)
        if git_revision is not None:
            conditions.append("json_extract(spec_json, '$.git_revision')=?")
            values.append(git_revision)
        if seed is not None:
            conditions.append("json_extract(spec_json, '$.seed')=?")
            values.append(seed)
        if node_id is not None:
            conditions.append("assigned_node=?")
            values.append(node_id)
        if sweep_id is not None:
            conditions.append("json_extract(spec_json, '$.sweep_id')=?")
            values.append(sweep_id)
        if query is not None:
            escaped = query.casefold().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            conditions.append(
                "(lower(name) LIKE ? ESCAPE '\\' "
                "OR lower(job_id) LIKE ? ESCAPE '\\' "
                "OR lower(COALESCE(json_extract(spec_json, '$.project'), '')) LIKE ? ESCAPE '\\' "
                "OR lower(COALESCE(json_extract(spec_json, '$.git_revision'), '')) LIKE ? ESCAPE '\\' "
                "OR lower(COALESCE(json_extract(spec_json, '$.dataset_version'), '')) LIKE ? ESCAPE '\\')"
            )
            pattern = "%" + escaped.casefold() + "%"
            values.extend([pattern] * 5)
        where = " WHERE " + " AND ".join(conditions) if conditions else ""
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT * FROM jobs" + where + " ORDER BY created_at DESC LIMIT ?",
                (*values, limit),
            ).fetchall()
            states = self._dependency_snapshot(connection)
        return [self._with_dependency_status(self._record(row), states) for row in rows]

    def list_reconciliation_candidates(
        self, limit=1000, include_mlflow=False, source_cleanup_retry_seconds=300,
        artifact_archive_retry_seconds=300,
    ):
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        if not isinstance(include_mlflow, bool):
            raise ValueError("include_mlflow must be a Boolean")
        if (not isinstance(source_cleanup_retry_seconds, int)
                or isinstance(source_cleanup_retry_seconds, bool)
                or source_cleanup_retry_seconds < 1):
            raise ValueError("source_cleanup_retry_seconds must be a positive integer")
        if (not isinstance(artifact_archive_retry_seconds, int)
                or isinstance(artifact_archive_retry_seconds, bool)
                or artifact_archive_retry_seconds < 1):
            raise ValueError("artifact_archive_retry_seconds must be a positive integer")
        candidate_filter = """
            state='running'
            OR (state='succeeded' AND (
                (json_array_length(COALESCE(json_extract(spec_json, '$.outputs'), '[]')) > 0
                    AND (
                        artifact_archive_status IN ('pending','not_requested')
                        OR (artifact_archive_status='failed'
                            AND COALESCE(artifact_archive_updated_at, 0) <= ?)
                        OR (artifact_archive_status='uploading'
                            AND COALESCE(artifact_archive_updated_at, 0) <= ?)
                    ))
                OR (source_snapshot_path IS NOT NULL AND source_snapshot_status != 'cleaned')
                    OR cleanup_status IN ('pending','running','failed')
                OR (? AND mlflow_status NOT IN ('synced','skipped'))
            ))
            OR (state IN ('succeeded','failed','cancelled')
                AND (source_input_cleanup_status='pending'
                    OR (source_input_cleanup_status='failed'
                        AND COALESCE(last_reconciled_at, 0) <= ?)))
            OR (? AND state IN ('failed','cancelled')
                AND mlflow_status NOT IN ('synced','skipped'))
        """
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT * FROM jobs WHERE " + candidate_filter + " "
                "ORDER BY CASE state WHEN 'running' THEN 0 ELSE 1 END, "
                "COALESCE(last_reconciled_at, updated_at), created_at, job_id LIMIT ?",
                (
                    time.time() - artifact_archive_retry_seconds,
                    time.time() - max(900, artifact_archive_retry_seconds),
                    include_mlflow,
                    time.time() - source_cleanup_retry_seconds,
                    include_mlflow,
                    limit,
                ),
            ).fetchall()
            states = self._dependency_snapshot(connection)
        return [self._with_dependency_status(self._record(row), states) for row in rows]

    def mark_reconciled(self, job_id, reconciled_at=None):
        timestamp = time.time() if reconciled_at is None else float(reconciled_at)
        with self._connect() as connection:
            cursor = connection.execute(
                "UPDATE jobs SET last_reconciled_at=? WHERE job_id=?",
                (timestamp, job_id),
            )
        if cursor.rowcount != 1:
            raise ValueError(f"Unknown job ID: {job_id}")

    def get(self, job_id):
        with self._connect() as connection:
            row = connection.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            states = self._dependency_snapshot(connection)
        if row is None:
            raise ValueError(f"Unknown job ID: {job_id}")
        return self._with_dependency_status(self._record(row), states)

    @staticmethod
    def _dependency_snapshot(connection):
        states = {}
        for row in connection.execute(
            "SELECT job_id,state,spec_json,artifact_archive_status FROM jobs"
        ):
            spec = json.loads(row["spec_json"])
            states[row["job_id"]] = {
                "state": row["state"],
                "requires_archive": bool(spec.get("outputs")),
                "archive_status": row["artifact_archive_status"],
            }
        return states

    @staticmethod
    def _with_dependency_status(job, states):
        dependency_ids = job["spec"].get("depends_on", [])
        if not isinstance(dependency_ids, list) or any(
            not isinstance(dependency_id, str) for dependency_id in dependency_ids
        ):
            job["dependency_states"] = []
            job["dependency_status"] = "invalid"
            return job
        job["dependency_states"] = []
        for dependency_id in dependency_ids:
            dependency = states.get(dependency_id)
            if dependency is None:
                job["dependency_states"].append({"job_id": dependency_id, "state": "missing", "ready": False})
                continue
            ready = dependency["state"] == "succeeded" and (
                not dependency["requires_archive"] or dependency["archive_status"] == "uploaded"
            )
            job["dependency_states"].append({
                "job_id": dependency_id,
                "state": dependency["state"],
                "archive_status": dependency["archive_status"],
                "ready": ready,
            })
        dependency_states = job["dependency_states"]
        if any(item["state"] == "missing" for item in dependency_states):
            job["dependency_status"] = "missing"
        elif any(item["state"] in ("failed", "cancelled") for item in dependency_states):
            job["dependency_status"] = "blocked"
        elif all(item["ready"] for item in dependency_states):
            job["dependency_status"] = "ready"
        else:
            job["dependency_status"] = "waiting"
        return job

    def reservation(self, job_id):
        with self._connect() as connection:
            row = connection.execute(
                "SELECT node_id,gpu_indices_json FROM reservations WHERE job_id=?", (job_id,)
            ).fetchone()
        if row is None:
            return None
        return {"node_id": row["node_id"], "gpu_indices": json.loads(row["gpu_indices_json"])}

    def reservations_by_node(self):
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT node_id,gpu_indices_json FROM reservations ORDER BY node_id"
            ).fetchall()
        reservations = {}
        for row in rows:
            indices = json.loads(row["gpu_indices_json"])
            reservations.setdefault(row["node_id"], set()).update(indices)
        return {node_id: sorted(indices) for node_id, indices in reservations.items()}

    def placement_reservations_by_node(self):
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT node_id,gpu_indices_json,resources_json FROM reservations ORDER BY node_id"
            ).fetchall()
        reservations = {}
        for row in rows:
            item = reservations.setdefault(row["node_id"], {
                "gpus": set(), "cpu_count": 0, "ram_mib": 0, "scratch_gib": 0,
            })
            item["gpus"].update(json.loads(row["gpu_indices_json"]))
            for field in ("cpu_count", "ram_mib", "scratch_gib"):
                item[field] += json.loads(row["resources_json"]).get(field, 0)
        return reservations

    def cancel(self, job_id):
        now = time.time()
        with self._connect() as connection:
            cursor = connection.execute(
                "UPDATE jobs SET state='cancelled',updated_at=? WHERE job_id=? AND state='queued'",
                (now, job_id),
            )
            if cursor.rowcount == 1:
                connection.execute("DELETE FROM reservations WHERE job_id=?", (job_id,))
                connection.execute(
                    "UPDATE cache_leases SET state='released',released_at=? WHERE job_id=? AND state='active'",
                    (now, job_id),
                )
            row = connection.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        if row is None:
            raise ValueError(f"Unknown job ID: {job_id}")
        if cursor.rowcount != 1:
            raise ValueError(f"Only queued jobs can be cancelled in this queue, current state is {row['state']}")
        return self._record(row)

    def retry(self, job_id, resource_overrides=None):
        original = self.get(job_id)
        if original["state"] not in ("failed", "cancelled"):
            raise ValueError(f"Only failed or cancelled jobs can be retried, current state is {original['state']}")
        spec = dict(original["spec"])
        if resource_overrides is not None:
            if not isinstance(resource_overrides, dict):
                raise ValueError("resource_overrides must be an object")
            resources = dict(spec.get("resources", {}))
            resources.update(resource_overrides)
            spec["resources"] = resources
        return self.submit(spec, parent_job_id=job_id)

    def start(self, job_id, node_id, worker_pid, state_path, log_path,
              execution_backend="ssh", backend_job_id=None, backend_source_pin=None,
              execution_working_directory=None, source_snapshot_path=None,
              cleanup_status="not_requested", cleanup_error=None):
        if cleanup_status not in ("not_requested", "pending", "skipped", "unsupported"):
            raise ValueError("Invalid post-archive cleanup state: " + cleanup_status)
        now = time.time()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            current_spec = json.loads(connection.execute(
                "SELECT spec_json FROM jobs WHERE job_id=?", (job_id,),
            ).fetchone()["spec_json"])
            workspace = current_spec.get("source_workspace")
            staged_workspace = isinstance(workspace, dict) and (
                workspace.get("node_id") != node_id or execution_backend == "weft"
            )
            source_cache_cleanup = bool(current_spec.get("source_inputs")) or staged_workspace
            cursor = connection.execute(
                "UPDATE jobs SET state='running',assigned_node=?,worker_pid=?,remote_state_path=?,log_path=?,execution_backend=?,backend_job_id=?,backend_source_pin=?,execution_working_directory=?,source_snapshot_path=?,source_snapshot_status=?,source_snapshot_error=NULL,source_input_cleanup_status=?,source_input_cleanup_error=NULL,source_input_cleanup_receipt_json=NULL,cleanup_status=?,cleanup_error=?,cleanup_manifest_json='[]',cleanup_receipt_json=NULL,updated_at=? WHERE job_id=? AND state='queued' AND assigned_node=?",
                (node_id, worker_pid, state_path, log_path, execution_backend, backend_job_id, backend_source_pin,
                 execution_working_directory, source_snapshot_path,
                 "ready" if source_snapshot_path else "not_requested",
                 "pending" if source_cache_cleanup else "not_requested",
                 cleanup_status, cleanup_error,
                 now, job_id, node_id),
            )
            row = connection.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            if cursor.rowcount == 1:
                connection.commit()
            else:
                connection.rollback()
        if row is None:
            raise ValueError(f"Unknown job ID: {job_id}")
        if cursor.rowcount != 1:
            raise ValueError(f"Job is not queued on node {node_id}")
        return self._record(row)

    def set_source_snapshot_status(self, job_id, status, error=None):
        if status not in ("ready", "cleaned", "cleanup_failed"):
            raise ValueError("Invalid source snapshot state: " + status)
        with self._connect() as connection:
            connection.execute(
                "UPDATE jobs SET source_snapshot_status=?,source_snapshot_error=?,updated_at=? WHERE job_id=?",
                (status, error, time.time(), job_id),
            )
            row = connection.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        if row is None:
            raise ValueError(f"Unknown job ID: {job_id}")
        return self._record(row)

    def set_source_input_manifest(self, job_id, manifest):
        if not isinstance(manifest, list) or any(not isinstance(item, dict) for item in manifest):
            raise ValueError("source input manifest must be a list of objects")
        with self._connect() as connection:
            cursor = connection.execute(
                "UPDATE jobs SET source_input_manifest_json=?,updated_at=? WHERE job_id=?",
                (json.dumps(manifest, sort_keys=True), time.time(), job_id),
            )
        if cursor.rowcount != 1:
            raise ValueError("Unknown job ID: " + job_id)
        return self.get(job_id)

    def set_source_input_cleanup(self, job_id, status, receipt=None, error=None):
        if status not in ("not_requested", "pending", "cleaned", "failed"):
            raise ValueError("Invalid source input cleanup state: " + status)
        with self._connect() as connection:
            cursor = connection.execute(
                "UPDATE jobs SET source_input_cleanup_status=?,source_input_cleanup_receipt_json=?,source_input_cleanup_error=?,updated_at=? WHERE job_id=?",
                (status, json.dumps(receipt, sort_keys=True) if receipt is not None else None,
                 error, time.time(), job_id),
            )
            row = connection.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        if cursor.rowcount != 1:
            raise ValueError("Unknown job ID: " + job_id)
        return self._record(row)

    def finish(self, job_id, state, error=None, cleanup_manifest=None):
        if state not in ("succeeded", "failed", "cancelled"):
            raise ValueError(f"Invalid terminal job state: {state}")
        now = time.time()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(
                "UPDATE jobs SET state=?,error=?,updated_at=? WHERE job_id=? AND state='running'",
                (state, error, now, job_id),
            )
            if cursor.rowcount == 1 and state == "succeeded" and cleanup_manifest is not None:
                connection.execute(
                    "UPDATE jobs SET cleanup_manifest_json=? WHERE job_id=? AND cleanup_status='pending'",
                    (json.dumps(cleanup_manifest, sort_keys=True), job_id),
                )
            elif cursor.rowcount == 1 and state in ("failed", "cancelled"):
                connection.execute(
                    "UPDATE jobs SET cleanup_status='skipped',cleanup_error='job did not succeed' "
                    "WHERE job_id=? AND cleanup_status='pending'",
                    (job_id,),
                )
            if cursor.rowcount == 1:
                connection.execute("DELETE FROM reservations WHERE job_id=?", (job_id,))
                connection.execute(
                    "UPDATE cache_leases SET state='released',released_at=? WHERE job_id=? AND state='active'",
                    (now, job_id),
                )
            row = connection.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            connection.commit()
        if row is None:
            raise ValueError(f"Unknown job ID: {job_id}")
        return self._record(row)

    def set_job_cleanup(self, job_id, status, receipt=None, error=None, manifest=None):
        allowed = ("not_requested", "pending", "running", "cleaned", "failed", "skipped", "unsupported")
        if status not in allowed:
            raise ValueError("Invalid post-archive cleanup state: " + status)
        with self._connect() as connection:
            cursor = connection.execute(
                "UPDATE jobs SET cleanup_status=?,cleanup_receipt_json=?,cleanup_error=?,cleanup_manifest_json=COALESCE(?,cleanup_manifest_json),updated_at=? WHERE job_id=?",
                (status, json.dumps(receipt, sort_keys=True) if receipt is not None else None,
                 error, json.dumps(manifest, sort_keys=True) if manifest is not None else None,
                 time.time(), job_id),
            )
        if cursor.rowcount != 1:
            raise ValueError(f"Unknown job ID: {job_id}")
        return self.get(job_id)

    def cleanup_references(self, job_id, node_id, candidate_paths):
        targets = {Path(os.path.abspath(str(Path(path)))) for path in candidate_paths}
        if not targets:
            return []
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT job_id,state,assigned_node,spec_json,execution_working_directory "
                "FROM jobs WHERE state IN ('queued','running') AND job_id != ?",
                (job_id,),
            ).fetchall()
        references = []
        for row in rows:
            spec = json.loads(row["spec_json"])
            if job_id in spec.get("depends_on", []):
                references.append({"job_id": row["job_id"], "reason": "active dependent job"})
                continue
            if row["assigned_node"] not in (None, node_id):
                continue
            working_directory = row["execution_working_directory"] or spec.get("working_directory")
            if isinstance(working_directory, str) and Path(working_directory).is_absolute():
                root = Path(working_directory)
                declared_paths = list(spec.get("outputs", [])) + list(spec.get("cleanup_paths", []))
                declared_paths.extend(
                    value for value in spec.get("inputs", [])
                    if isinstance(value, str) and Path(value).is_absolute()
                )
                if any(
                    Path(os.path.abspath(str(path if path.is_absolute() else root / path))) in targets
                    for path in (Path(relative) for relative in declared_paths)
                ):
                    references.append({"job_id": row["job_id"], "reason": "active path reference"})
                    continue
            workspace = spec.get("source_workspace")
            source_paths = list(spec.get("source_inputs", []))
            if isinstance(workspace, dict):
                source_paths.append(workspace)
            for source in source_paths:
                if not isinstance(source, dict) or source.get("node_id") != node_id:
                    continue
                source_path = source.get("path")
                if not isinstance(source_path, str) or not Path(source_path).is_absolute():
                    continue
                source_target = Path(os.path.abspath(source_path))
                if any(
                    target == source_target or source_target in target.parents or target in source_target.parents
                    for target in targets
                ):
                    references.append({"job_id": row["job_id"], "reason": "active source input reference"})
                    break
        return references

    def acquire_cache_leases(self, job_id, node_id, asset_paths):
        if not isinstance(asset_paths, dict):
            raise ValueError("asset_paths must map asset IDs to absolute cache paths")
        now = time.time()
        rows = []
        for asset_id, cache_path in asset_paths.items():
            if not isinstance(asset_id, str) or not asset_id or not isinstance(cache_path, str):
                raise ValueError("cache lease asset IDs and paths must be strings")
            path = Path(cache_path)
            digest = path.parent.name
            if not path.is_absolute() or not re.fullmatch(r"[0-9a-f]{64}", digest):
                raise ValueError("cache lease paths must use the absolute digest cache layout")
            rows.append((job_id, asset_id, node_id, str(path), digest, "active", now, None))
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            job = connection.execute(
                "SELECT state,assigned_node FROM jobs WHERE job_id=?", (job_id,)
            ).fetchone()
            if job is None:
                connection.rollback()
                raise ValueError(f"Unknown job ID: {job_id}")
            if job["state"] != "queued" or job["assigned_node"] != node_id:
                connection.rollback()
                raise ValueError("Cache leases require a queued job reserved on the target node")
            connection.execute(
                "UPDATE cache_leases SET state='released',released_at=? WHERE job_id=? AND state='active'",
                (now, job_id),
            )
            connection.executemany(
                "INSERT INTO cache_leases(job_id,asset_id,node_id,cache_path,sha256,state,created_at,released_at) "
                "VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(job_id,asset_id) DO UPDATE SET "
                "node_id=excluded.node_id,cache_path=excluded.cache_path,sha256=excluded.sha256,"
                "state='active',created_at=excluded.created_at,released_at=NULL",
                rows,
            )
            connection.commit()
        return self.cache_leases(job_id)

    def release_cache_leases(self, job_id):
        now = time.time()
        with self._connect() as connection:
            connection.execute(
                "UPDATE cache_leases SET state='released',released_at=? WHERE job_id=? AND state='active'",
                (now, job_id),
            )
        return self.cache_leases(job_id)

    def cache_leases(self, job_id=None, active_only=False):
        conditions, values = [], []
        if job_id is not None:
            conditions.append("job_id=?")
            values.append(job_id)
        if active_only:
            conditions.append("state='active'")
        where = " WHERE " + " AND ".join(conditions) if conditions else ""
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT job_id,asset_id,node_id,cache_path,sha256,state,created_at,released_at "
                "FROM cache_leases" + where + " ORDER BY created_at,job_id,asset_id", values,
            ).fetchall()
        return [dict(row) for row in rows]

    def set_artifact_archive(self, job_id, status, run_id=None, error=None):
        allowed = ("pending", "uploading", "uploaded", "failed", "not_requested")
        if status not in allowed:
            raise ValueError("Invalid artifact archive state: " + status)
        with self._connect() as connection:
            now = time.time()
            cursor = connection.execute(
                "UPDATE jobs SET artifact_archive_status=?,artifact_archive_updated_at=?,artifact_run_id=?,artifact_error=?,updated_at=? WHERE job_id=?",
                (status, now, run_id, error, now, job_id),
            )
            if cursor.rowcount != 1:
                raise ValueError(f"Unknown job ID: {job_id}")
        return self.get(job_id)

    def set_mlflow_sync(self, job_id, status, run_id=None, error=None):
        allowed = ("pending", "syncing", "synced", "failed", "skipped", "not_configured")
        if status not in allowed:
            raise ValueError("Invalid MLflow sync state: " + status)
        with self._connect() as connection:
            cursor = connection.execute(
                "UPDATE jobs SET mlflow_status=?,mlflow_run_id=COALESCE(?,mlflow_run_id),mlflow_error=?,updated_at=? WHERE job_id=?",
                (status, run_id, error, time.time(), job_id),
            )
            if cursor.rowcount != 1:
                raise ValueError(f"Unknown job ID: {job_id}")
        return self.get(job_id)

    def claim_artifact_archive(self, job_id, stale_after_seconds=900):
        now = time.time()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT state,artifact_archive_status,"
                "COALESCE(artifact_archive_updated_at,updated_at) AS archive_updated_at "
                "FROM jobs WHERE job_id=?",
                (job_id,),
            ).fetchone()
            if row is None:
                connection.rollback()
                raise ValueError(f"Unknown job ID: {job_id}")
            claimable = row["state"] == "succeeded" and row["artifact_archive_status"] != "uploaded"
            lease_active = (
                row["artifact_archive_status"] == "uploading"
                and now - row["archive_updated_at"] < stale_after_seconds
            )
            if not claimable or lease_active:
                connection.commit()
                return False
            connection.execute(
                "UPDATE jobs SET artifact_archive_status='uploading',artifact_archive_updated_at=?,artifact_error=NULL,updated_at=? WHERE job_id=?",
                (now, now, job_id),
            )
            connection.commit()
            return True

    def fail_launch(self, job_id, error):
        now = time.time()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(
                "UPDATE jobs SET state='failed',error=?,updated_at=? WHERE job_id=? AND state='queued' AND assigned_node IS NOT NULL",
                (error, now, job_id),
            )
            if cursor.rowcount == 1:
                connection.execute("DELETE FROM reservations WHERE job_id=?", (job_id,))
                connection.execute(
                    "UPDATE cache_leases SET state='released',released_at=? WHERE job_id=? AND state='active'",
                    (now, job_id),
                )
                spec_row = connection.execute(
                    "SELECT spec_json,assigned_node FROM jobs WHERE job_id=?", (job_id,),
                ).fetchone()
                spec = json.loads(spec_row["spec_json"])
                workspace = spec.get("source_workspace")
                if spec.get("source_inputs") or (
                    isinstance(workspace, dict) and workspace.get("node_id") != spec_row["assigned_node"]
                ):
                    connection.execute(
                        "UPDATE jobs SET source_input_cleanup_status='pending' WHERE job_id=?",
                        (job_id,),
                    )
            row = connection.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            connection.commit()
        if row is None:
            raise ValueError(f"Unknown job ID: {job_id}")
        return self._record(row)

    def reserve_next(
        self, cluster, input_locations=None, max_shared_gpu_utilization_percent=50,
        environment_launchers=None,
    ):
        """Atomically assign the oldest feasible queued job and reserve its GPUs."""
        if (
            not isinstance(max_shared_gpu_utilization_percent, int)
            or isinstance(max_shared_gpu_utilization_percent, bool)
            or not 0 <= max_shared_gpu_utilization_percent <= 100
        ):
            raise ValueError("max_shared_gpu_utilization_percent must be an integer from 0 to 100")
        now = time.time()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                "SELECT * FROM jobs WHERE state='queued' AND assigned_node IS NULL ORDER BY priority DESC, created_at, job_id"
            ).fetchall()
            job_states = self._dependency_snapshot(connection)
            occupied = {}
            for reservation in connection.execute(
                "SELECT reservations.node_id,reservations.gpu_indices_json,jobs.spec_json "
                "FROM reservations JOIN jobs USING(job_id)"
            ).fetchall():
                node_resources = occupied.setdefault(
                    reservation["node_id"], {"gpus": set(), "cpu_count": 0, "ram_mib": 0, "scratch_gib": 0}
                )
                node_resources["gpus"].update(json.loads(reservation["gpu_indices_json"]))
                request = json.loads(reservation["spec_json"]).get("resources", {})
                for field in ("cpu_count", "ram_mib", "scratch_gib"):
                    node_resources[field] += request.get(field, 0)
            for row in rows:
                spec = json.loads(row["spec_json"])
                dependencies = spec.get("depends_on", [])
                if not isinstance(dependencies, list) or any(
                    not isinstance(dependency, str) for dependency in dependencies
                ):
                    continue
                if any(
                    dependency not in job_states
                    or job_states[dependency]["state"] != "succeeded"
                    or (
                        job_states[dependency]["requires_archive"]
                        and job_states[dependency]["archive_status"] != "uploaded"
                    )
                    for dependency in dependencies
                ):
                    continue
                selected = _select_node(
                    spec, cluster, occupied, input_locations,
                    max_shared_gpu_utilization_percent=max_shared_gpu_utilization_percent,
                    environment_launchers=environment_launchers,
                )
                if selected is None:
                    continue
                node_id, gpu_indices, resource_request = selected
                environment_command = None
                required_environment = spec.get("required_environment")
                if required_environment:
                    environment_command = _environment_launcher(
                        environment_launchers or {}, node_id, required_environment,
                    )
                connection.execute(
                    "INSERT INTO reservations(job_id,node_id,gpu_indices_json,resources_json,created_at) VALUES(?,?,?,?,?)",
                    (row["job_id"], node_id, json.dumps(gpu_indices), json.dumps(resource_request), now),
                )
                connection.execute(
                    "UPDATE jobs SET assigned_node=?,environment_command_json=?,updated_at=? "
                    "WHERE job_id=? AND state='queued' AND assigned_node IS NULL",
                    (node_id, json.dumps(environment_command) if environment_command else None, now, row["job_id"]),
                )
                result = connection.execute(
                    "SELECT * FROM jobs WHERE job_id=?", (row["job_id"],)
                ).fetchone()
                result = self._with_dependency_status(self._record(result), job_states)
                result["reserved_gpu_indices"] = gpu_indices
                result["reserved_resources"] = resource_request
                connection.commit()
                return result
            connection.commit()
        return None



def _finite_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _validate_spec(spec):
    if not isinstance(spec, dict):
        raise ValueError("Experiment specification must be an object")
    name = spec.get("name")
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Experiment specification requires a non-empty name")
    priority = spec.get("priority", 0)
    if not isinstance(priority, int) or isinstance(priority, bool) or not -1000 <= priority <= 1000:
        raise ValueError("priority must be an integer between -1000 and 1000")
    git_revision = spec.get("git_revision")
    if git_revision is not None and (
        not isinstance(git_revision, str)
        or not re.fullmatch(r"(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})", git_revision)
    ):
        raise ValueError("git_revision must be a full Git commit ID")
    working_directory = spec.get("working_directory")
    source_workspace = spec.get("source_workspace")
    if source_workspace is None:
        if working_directory is not None and (
            not isinstance(working_directory, str) or not Path(working_directory).is_absolute()
        ):
            raise ValueError("working_directory must be absolute")
    else:
        if working_directory is not None:
            raise ValueError("Set source_workspace or working_directory, not both")
        if (not isinstance(source_workspace, dict)
                or set(source_workspace) != {"path", "node_id"}
                or not isinstance(source_workspace.get("path"), str)
                or not Path(source_workspace["path"]).is_absolute()
                or not isinstance(source_workspace.get("node_id"), str)):
            raise ValueError("source_workspace must be resolved to an absolute path and node_id before queue insertion")
        if git_revision is None:
            raise ValueError("source_workspace requires a full git_revision commit ID")
    resources = spec.get("resources", {})
    if not isinstance(resources, dict):
        raise ValueError("resources must be an object")
    if "gpu_type" in resources and resources["gpu_type"] is not None and (
        not isinstance(resources["gpu_type"], str) or not resources["gpu_type"].strip()
    ):
        raise ValueError("resources.gpu_type must be a non-empty string")
    if "node_restrictions" in resources and (
        not isinstance(resources["node_restrictions"], list)
        or any(not isinstance(node_id, str) or not node_id.strip() for node_id in resources["node_restrictions"])
    ):
        raise ValueError("resources.node_restrictions must be a list of non-empty node IDs")
    for field in ("gpu_count", "min_gpu_memory_mib", "cpu_count", "ram_mib", "scratch_gib"):
        if field in resources and (
            not isinstance(resources[field], int)
            or isinstance(resources[field], bool)
            or resources[field] < 0
        ):
            raise ValueError(f"resources.{field} must be a non-negative integer")
    required_environment = spec.get("required_environment")
    if required_environment is not None and (
        not isinstance(required_environment, str)
        or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.+-]*", required_environment)
    ):
        raise ValueError("required_environment must be a valid environment ID")
    inputs = spec.get("inputs", [])
    if not isinstance(inputs, list) or any(not isinstance(asset, str) or not asset for asset in inputs):
        raise ValueError("inputs must be a list of asset IDs")
    if spec.get("input_requirements"):
        raise ValueError("input_requirements must be resolved against the asset catalog before queue insertion")
    if spec.get("file_requirements"):
        raise ValueError("file_requirements must be resolved against the file index before queue insertion")
    source_inputs = spec.get("source_inputs", [])
    if not isinstance(source_inputs, list):
        raise ValueError("source_inputs must be a list of server path declarations")
    source_names = set()
    for item in source_inputs:
        if (not isinstance(item, dict) or set(item) != {"name", "node_id", "path"}
                or any(not isinstance(item.get(key), str) or not item[key] for key in ("name", "node_id", "path"))):
            raise ValueError("source_inputs must contain name, node_id and path strings")
        name, node_id, source_path = item["name"], item["node_id"], item["path"]
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name) or name in source_names or name in inputs:
            raise ValueError("source_inputs names must be safe, unique and distinct from asset IDs")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", node_id):
            raise ValueError("source_inputs node_id is invalid")
        source = Path(source_path)
        if not source.is_absolute() or ".." in source.parts or str(source) != source_path or source_path == "/":
            raise ValueError("source_inputs paths must be normalized absolute paths below a root")
        source_names.add(name)
    if "input_resolution" in spec and (
        not isinstance(spec["input_resolution"], list)
        or any(not isinstance(item, dict) for item in spec["input_resolution"])
    ):
        raise ValueError("input_resolution must be a list of resolved asset records")
    outputs = spec.get("outputs", [])
    if not isinstance(outputs, list) or any(not isinstance(path, str) for path in outputs):
        raise ValueError("outputs must be a list of relative file paths")
    for output in outputs:
        path = Path(output)
        if path.is_absolute() or ".." in path.parts or not path.parts:
            raise ValueError(f"output must be a safe relative path: {output}")
    cleanup_paths = spec.get("cleanup_paths", [])
    if not isinstance(cleanup_paths, list) or any(not isinstance(path, str) for path in cleanup_paths):
        raise ValueError("cleanup_paths must be a list of relative file paths")
    if len(cleanup_paths) != len(set(cleanup_paths)):
        raise ValueError("cleanup_paths must not contain duplicates")
    for cleanup_path in cleanup_paths:
        path = Path(cleanup_path)
        if path.is_absolute() or ".." in path.parts or not path.parts or str(path) in (".", ""):
            raise ValueError(f"cleanup_path must be a safe relative file path: {cleanup_path}")
    dependencies = spec.get("depends_on", [])
    if not isinstance(dependencies, list) or any(
        not isinstance(job_id, str) or not job_id.strip() for job_id in dependencies
    ):
        raise ValueError("depends_on must be a list of existing job IDs")
    if len(dependencies) != len(set(dependencies)):
        raise ValueError("depends_on must not contain duplicate job IDs")
    return spec

def _environment_launcher(environment_launchers, node_id, environment_id):
    node_environments = environment_launchers.get(node_id, {})
    if not isinstance(node_environments, dict):
        return None
    command = node_environments.get(environment_id)
    if not isinstance(command, list) or not command or any(
        not isinstance(part, str) or not part for part in command
    ):
        return None
    return list(command)


def _select_node(
    spec, cluster, occupied=None, input_locations=None,
    max_shared_gpu_utilization_percent=50, environment_launchers=None,
):
    occupied = occupied or {}
    requirements = spec.get("resources", {})
    required_environment = spec.get("required_environment")
    environment_launchers = environment_launchers or {}
    restrictions = set(requirements.get("node_restrictions", []))
    input_locations = input_locations or {}
    local_inputs = set()
    if input_locations:
        inputs = spec.get("inputs", [])
        if not isinstance(inputs, list) or any(not isinstance(asset, str) for asset in inputs):
            return None
        local_inputs = {
            input_locations[asset_id] for asset_id in inputs if asset_id in input_locations
        }
    required_gpus = requirements.get("gpu_count", 0)
    for node_id, node in cluster.items():
        if node.get("status") != "online":
            continue
        if restrictions and node_id not in restrictions:
            continue
        if required_environment and not _environment_launcher(
            environment_launchers, node_id, required_environment,
        ):
            continue
        if local_inputs and local_inputs != {node_id}:
            continue
        if requirements.get("gpu_type") and not any(
            requirements["gpu_type"].lower() in gpu["name"].lower()
            for gpu in node.get("gpus", [])
        ):
            continue
        memory = node.get("memory", {})
        reservations = occupied.get(node_id, {})
        reserved_cpu = reservations.get("cpu_count", 0)
        load = (node.get("load_average") or [0])[0] or 0
        available_cpu = max(0, node.get("cpu_count", 0) - load - reserved_cpu)
        if requirements.get("cpu_count", 0) > available_cpu:
            continue
        available_memory = max(
            0,
            memory.get("MemAvailable", 0) - reservations.get("ram_mib", 0) * 1024 * 1024,
        )
        if requirements.get("ram_mib", 0) * 1024 * 1024 > available_memory:
            continue
        available_scratch = max(
            0,
            sum(disk.get("available_bytes", 0) for disk in node.get("disks", []))
            - reservations.get("scratch_gib", 0) * 1024 ** 3,
        )
        if requirements.get("scratch_gib", 0) * 1024 ** 3 > available_scratch:
            continue
        free = []
        for gpu in node.get("gpus", []):
            if gpu.get("index") in reservations.get("gpus", set()):
                continue
            utilization = gpu.get("utilization_percent")
            if (
                not _finite_number(utilization)
                or utilization >= max_shared_gpu_utilization_percent
            ):
                continue
            free.append(gpu)
        if len(free) >= required_gpus:
            requested = {
                "cpu_count": requirements.get("cpu_count", 0),
                "ram_mib": requirements.get("ram_mib", 0),
                "scratch_gib": requirements.get("scratch_gib", 0),
            }
            return node_id, [gpu["index"] for gpu in free[:required_gpus]], requested
    return None
