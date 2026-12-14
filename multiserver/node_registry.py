"""Persistent, atomic management of configured worker nodes."""

import fcntl
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile


NODE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
ENVIRONMENT_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.+-]*")
NODE_FIELDS = {
    "ssh_host", "audit_paths", "usage_paths", "worker_state_dir",
    "worker_asset_cache", "worker_fetch_launcher", "weft_host",
    "managed_temporary_roots", "asset_source_roots", "file_index_roots", "ssh_password_env", "environments",
}


class ActiveNodeJobsError(ValueError):
    """Raised when queued or running work still references a node."""


class NodeAlreadyExistsError(ValueError):
    """Raised when a node ID is already present in the registry."""


class NodeRegistry:
    def __init__(self, config_path, database):
        self.config_path = Path(config_path).expanduser().resolve(strict=True)
        self.database = Path(database).expanduser()
        self.lock_path = self.config_path.with_name(self.config_path.name + ".lock")

    def list(self):
        with self._locked_config() as config:
            return [
                {
                    "node_id": node_id,
                    "ssh_host": node.get("ssh_host"),
                    "enabled": node.get("enabled", True),
                    "audit_paths": list(node.get("audit_paths", [])),
                    "managed_temporary_roots": list(node.get("managed_temporary_roots", [])),
                    "asset_source_roots": list(node.get("asset_source_roots", [])),
                    "file_index_roots": list(node.get("file_index_roots", [])),
                    "environments": sorted(node.get("environments", {})),
                }
                for node_id, node in sorted(config.get("nodes", {}).items())
            ]

    def add(self, node_id, node):
        self._validate_node(node_id, node)
        with self._locked_config() as config:
            if node_id in config["nodes"]:
                raise NodeAlreadyExistsError("Node already exists; use enable to reactivate it: " + node_id)
            config["nodes"][node_id] = dict(node, enabled=True)
            self._write_config(config)
        result = {key: value for key, value in node.items() if key != "environments"}
        result["environments"] = sorted(node.get("environments", {}))
        return {"node_id": node_id, "enabled": True, **result}

    def disable(self, node_id):
        self._validate_id(node_id)
        with self._locked_config() as config:
            node = config.get("nodes", {}).get(node_id)
            if node is None:
                raise ValueError("Unknown node ID: " + node_id)
            active_jobs = self._active_jobs(node_id)
            if active_jobs:
                raise ActiveNodeJobsError(
                    "Cannot deactivate a node with queued or running jobs: "
                    + ", ".join(active_jobs)
                )
            node["enabled"] = False
            self._write_config(config)
        return {"node_id": node_id, "enabled": False}

    def enable(self, node_id):
        self._validate_id(node_id)
        with self._locked_config() as config:
            node = config.get("nodes", {}).get(node_id)
            if node is None:
                raise ValueError("Unknown node ID: " + node_id)
            node.pop("enabled", None)
            self._write_config(config)
        return {"node_id": node_id, "enabled": True}

    @staticmethod
    def _validate_id(node_id):
        if not isinstance(node_id, str) or not NODE_ID.fullmatch(node_id):
            raise ValueError("node_id must contain only letters, numbers, dot, underscore or hyphen")

    @classmethod
    def _validate_node(cls, node_id, node):
        cls._validate_id(node_id)
        if not isinstance(node, dict):
            raise ValueError("Node configuration must be an object")
        if not set(node).issubset(NODE_FIELDS):
            unknown = sorted(set(node) - NODE_FIELDS)
            raise ValueError("Unsupported node setting(s): " + ", ".join(unknown))
        if not isinstance(node.get("ssh_host"), str) or not NODE_ID.fullmatch(node["ssh_host"]):
            raise ValueError("ssh_host must be an SSH alias or host name without spaces")
        for field in ("audit_paths", "usage_paths", "managed_temporary_roots", "asset_source_roots", "file_index_roots"):
            values = node.get(field, [] if field == "usage_paths" else None)
            if field == "audit_paths" and (not isinstance(values, list) or not values):
                raise ValueError("audit_paths must contain at least one absolute path")
            if field != "audit_paths" and field not in node:
                continue
            if not isinstance(values, list) or any(
                not isinstance(path, str) or not Path(path).is_absolute() or ".." in Path(path).parts
                for path in values
            ):
                raise ValueError(field + " must contain absolute paths without traversal")
        environments = node.get("environments", {})
        if not isinstance(environments, dict):
            raise ValueError("environments must map environment IDs to command prefixes")
        for name, command in environments.items():
            if not isinstance(name, str) or not ENVIRONMENT_ID.fullmatch(name):
                raise ValueError("environments must use valid environment IDs")
            if not isinstance(command, list) or not command or any(
                not isinstance(part, str) or not part for part in command
            ):
                raise ValueError("each environment must have a non-empty string-array command prefix")
        for field in ("worker_state_dir", "worker_asset_cache", "worker_fetch_launcher"):
            if field in node and (
                not isinstance(node[field], str)
                or not Path(node[field]).is_absolute()
                or ".." in Path(node[field]).parts
            ):
                raise ValueError(field + " must be an absolute path without traversal")
        if "ssh_password_env" in node and (
            not isinstance(node["ssh_password_env"], str)
            or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", node["ssh_password_env"])
        ):
            raise ValueError("ssh_password_env must be a valid environment variable name")
        if "weft_host" in node and (
            not isinstance(node["weft_host"], str) or not NODE_ID.fullmatch(node["weft_host"])
        ):
            raise ValueError("weft_host must be an SSH alias or host name without spaces")
    def _active_jobs(self, node_id):
        if not self.database.is_file():
            return []
        with sqlite3.connect(str(self.database), timeout=10) as connection:
            columns = {row[1] for row in connection.execute("PRAGMA table_info(jobs)")}
            if not {"job_id", "assigned_node", "state", "created_at"}.issubset(columns):
                return []
            rows = connection.execute(
                "SELECT job_id FROM jobs WHERE assigned_node=? AND state IN ('queued','running') ORDER BY created_at",
                (node_id,),
            ).fetchall()
        return [row[0] for row in rows]

    class _LockedConfig:
        def __init__(self, registry):
            self.registry = registry
            self.stream = None
            self.config = None

        def __enter__(self):
            self.stream = self.registry.lock_path.open("a+")
            try:
                fcntl.flock(self.stream.fileno(), fcntl.LOCK_EX)
                self.config = json.loads(self.registry.config_path.read_text())
                if not isinstance(self.config, dict):
                    raise ValueError("Cluster configuration must be a JSON object")
                if not isinstance(self.config.setdefault("nodes", {}), dict):
                    raise ValueError("Cluster nodes must be a JSON object")
                return self.config
            except Exception:
                self.stream.close()
                self.stream = None
                raise

        def __exit__(self, exc_type, exc_value, traceback):
            fcntl.flock(self.stream.fileno(), fcntl.LOCK_UN)
            self.stream.close()

    def _locked_config(self):
        return self._LockedConfig(self)

    def _write_config(self, config):
        mode = self.config_path.stat().st_mode & 0o777
        descriptor, temporary_name = tempfile.mkstemp(
            prefix="." + self.config_path.name + ".", dir=str(self.config_path.parent),
        )
        try:
            with os.fdopen(descriptor, "w") as stream:
                json.dump(config, stream, ensure_ascii=False, indent=2)
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
            os.chmod(temporary_name, mode)
            os.replace(temporary_name, self.config_path)
            directory = os.open(str(self.config_path.parent), os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            if os.path.exists(temporary_name):
                os.unlink(temporary_name)
