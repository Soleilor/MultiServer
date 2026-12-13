"""Persistent local SQLite queue for experiment submissions."""

import json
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
                assigned_node TEXT,
                worker_pid INTEGER,
                error TEXT
            )""")
            connection.execute("CREATE INDEX IF NOT EXISTS jobs_state_created ON jobs(state, created_at)")
            columns = {row["name"] for row in connection.execute("PRAGMA table_info(jobs)")}
            for name, kind in (
                ("remote_state_path", "TEXT"), ("log_path", "TEXT"),
                ("artifact_archive_status", "TEXT NOT NULL DEFAULT 'not_requested'"),
                ("artifact_run_id", "TEXT"), ("artifact_error", "TEXT"),
                ("execution_backend", "TEXT NOT NULL DEFAULT 'ssh'"),
                ("backend_job_id", "TEXT"), ("backend_source_pin", "TEXT"),
                ("execution_working_directory", "TEXT"),
                ("source_snapshot_path", "TEXT"),
                ("source_snapshot_status", "TEXT NOT NULL DEFAULT 'not_requested'"),
                ("source_snapshot_error", "TEXT"),
            ):
                if name not in columns:
                    connection.execute(f"ALTER TABLE jobs ADD COLUMN {name} {kind}")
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

    @staticmethod
    def _record(row):
        if row is None:
            return None
        record = dict(row)
        record["spec"] = json.loads(record.pop("spec_json"))
        return record

    def submit(self, spec, parent_job_id=None):
        parents = [parent_job_id]
        return self.submit_many([spec], parent_job_ids=parents)[0]

    def submit_many(self, specs, parent_job_ids=None):
        if not isinstance(specs, list) or not specs or len(specs) > 1000:
            raise ValueError("Submit between one and 1000 jobs at a time")
        validated_specs = [_validate_spec(spec) for spec in specs]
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
                    "INSERT INTO jobs(job_id,parent_job_id,name,spec_json,state,created_at,updated_at) VALUES(?,?,?,?,?,?,?)",
                    (job_id, parent_job_id, spec["name"].strip(), json.dumps(spec, sort_keys=True), "queued", now, now),
                )
        return [self.get(job_id) for job_id in job_ids]

    def list(self, state=None, limit=100, project_id=None):
        if state is not None and state not in STATES:
            raise ValueError(f"Unknown job state: {state}")
        if not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        conditions, values = [], []
        if state:
            conditions.append("state=?")
            values.append(state)
        if project_id is not None:
            conditions.append("json_extract(spec_json, '$.project')=?")
            values.append(project_id)
        where = " WHERE " + " AND ".join(conditions) if conditions else ""
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT * FROM jobs" + where + " ORDER BY created_at DESC LIMIT ?",
                (*values, limit),
            ).fetchall()
            states = self._dependency_snapshot(connection)
        return [self._with_dependency_status(self._record(row), states) for row in rows]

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

    def cancel(self, job_id):
        now = time.time()
        with self._connect() as connection:
            cursor = connection.execute(
                "UPDATE jobs SET state='cancelled',updated_at=? WHERE job_id=? AND state='queued'",
                (now, job_id),
            )
            if cursor.rowcount == 1:
                connection.execute("DELETE FROM reservations WHERE job_id=?", (job_id,))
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

    def start(self, job_id, node_id, worker_pid, state_path, log_path,
              execution_backend="ssh", backend_job_id=None, backend_source_pin=None,
              execution_working_directory=None, source_snapshot_path=None):
        now = time.time()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(
                "UPDATE jobs SET state='running',assigned_node=?,worker_pid=?,remote_state_path=?,log_path=?,execution_backend=?,backend_job_id=?,backend_source_pin=?,execution_working_directory=?,source_snapshot_path=?,source_snapshot_status=?,source_snapshot_error=NULL,updated_at=? WHERE job_id=? AND state='queued' AND assigned_node=?",
                (node_id, worker_pid, state_path, log_path, execution_backend, backend_job_id, backend_source_pin,
                 execution_working_directory, source_snapshot_path,
                 "ready" if source_snapshot_path else "not_requested",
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

    def finish(self, job_id, state, error=None):
        if state not in ("succeeded", "failed", "cancelled"):
            raise ValueError(f"Invalid terminal job state: {state}")
        now = time.time()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(
                "UPDATE jobs SET state=?,error=?,updated_at=? WHERE job_id=? AND state='running'",
                (state, error, now, job_id),
            )
            if cursor.rowcount == 1:
                connection.execute("DELETE FROM reservations WHERE job_id=?", (job_id,))
            row = connection.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            connection.commit()
        if row is None:
            raise ValueError(f"Unknown job ID: {job_id}")
        return self._record(row)

    def set_artifact_archive(self, job_id, status, run_id=None, error=None):
        allowed = ("pending", "uploading", "uploaded", "failed", "not_requested")
        if status not in allowed:
            raise ValueError("Invalid artifact archive state: " + status)
        with self._connect() as connection:
            cursor = connection.execute(
                "UPDATE jobs SET artifact_archive_status=?,artifact_run_id=?,artifact_error=?,updated_at=? WHERE job_id=?",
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
                "SELECT state,artifact_archive_status,updated_at FROM jobs WHERE job_id=?",
                (job_id,),
            ).fetchone()
            if row is None:
                connection.rollback()
                raise ValueError(f"Unknown job ID: {job_id}")
            claimable = row["state"] == "succeeded" and row["artifact_archive_status"] != "uploaded"
            lease_active = (
                row["artifact_archive_status"] == "uploading"
                and now - row["updated_at"] < stale_after_seconds
            )
            if not claimable or lease_active:
                connection.commit()
                return False
            connection.execute(
                "UPDATE jobs SET artifact_archive_status='uploading',artifact_error=NULL,updated_at=? WHERE job_id=?",
                (now, job_id),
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
            row = connection.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            connection.commit()
        if row is None:
            raise ValueError(f"Unknown job ID: {job_id}")
        return self._record(row)

    def reserve_next(self, cluster, input_locations=None):
        """Atomically assign the oldest feasible queued job and reserve its GPUs."""
        now = time.time()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                "SELECT * FROM jobs WHERE state='queued' AND assigned_node IS NULL ORDER BY created_at, job_id"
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
                selected = _select_node(spec, cluster, occupied, input_locations)
                if selected is None:
                    continue
                node_id, gpu_indices, resource_request = selected
                connection.execute(
                    "INSERT INTO reservations(job_id,node_id,gpu_indices_json,resources_json,created_at) VALUES(?,?,?,?,?)",
                    (row["job_id"], node_id, json.dumps(gpu_indices), json.dumps(resource_request), now),
                )
                connection.execute(
                    "UPDATE jobs SET assigned_node=?,updated_at=? WHERE job_id=? AND state='queued' AND assigned_node IS NULL",
                    (node_id, now, row["job_id"]),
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



def _validate_spec(spec):
    if not isinstance(spec, dict):
        raise ValueError("Experiment specification must be an object")
    name = spec.get("name")
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Experiment specification requires a non-empty name")
    git_revision = spec.get("git_revision")
    if git_revision is not None and (
        not isinstance(git_revision, str)
        or not re.fullmatch(r"(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})", git_revision)
    ):
        raise ValueError("git_revision must be a full Git commit ID")
    resources = spec.get("resources", {})
    if not isinstance(resources, dict):
        raise ValueError("resources must be an object")
    for field in ("gpu_count", "min_gpu_memory_mib", "cpu_count", "ram_mib", "scratch_gib"):
        if field in resources and (not isinstance(resources[field], int) or resources[field] < 0):
            raise ValueError(f"resources.{field} must be a non-negative integer")
    inputs = spec.get("inputs", [])
    if not isinstance(inputs, list) or any(not isinstance(asset, str) or not asset for asset in inputs):
        raise ValueError("inputs must be a list of asset IDs")
    outputs = spec.get("outputs", [])
    if not isinstance(outputs, list) or any(not isinstance(path, str) for path in outputs):
        raise ValueError("outputs must be a list of relative file paths")
    for output in outputs:
        path = Path(output)
        if path.is_absolute() or ".." in path.parts or not path.parts:
            raise ValueError(f"output must be a safe relative path: {output}")
    dependencies = spec.get("depends_on", [])
    if not isinstance(dependencies, list) or any(
        not isinstance(job_id, str) or not job_id.strip() for job_id in dependencies
    ):
        raise ValueError("depends_on must be a list of existing job IDs")
    if len(dependencies) != len(set(dependencies)):
        raise ValueError("depends_on must not contain duplicate job IDs")
    return spec

def _select_node(spec, cluster, occupied=None, input_locations=None):
    occupied = occupied or {}
    requirements = spec.get("resources", {})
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
    min_memory = requirements.get("min_gpu_memory_mib", 0)
    for node_id, node in cluster.items():
        if node.get("status") != "online":
            continue
        if restrictions and node_id not in restrictions:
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
        processes = {process.get("gpu_uuid") for process in node.get("gpu_processes", [])}
        free = [
            gpu for gpu in node.get("gpus", [])
            if gpu.get("uuid") not in processes
            and gpu.get("index") not in reservations.get("gpus", set())
            and gpu.get("memory_total_mib", 0) - gpu.get("memory_used_mib", 0) >= min_memory
        ]
        if len(free) >= required_gpus:
            requested = {
                "cpu_count": requirements.get("cpu_count", 0),
                "ram_mib": requirements.get("ram_mib", 0),
                "scratch_gib": requirements.get("scratch_gib", 0),
            }
            return node_id, [gpu["index"] for gpu in free[:required_gpus]], requested
    return None
