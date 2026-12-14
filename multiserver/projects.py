"""Project metadata registry and project IDs derived from jobs and assets."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
import time


class ProjectRegistry:
    def __init__(self, database):
        self.database = Path(database)
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as connection:
            connection.execute("""CREATE TABLE IF NOT EXISTS projects (
                project_id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                repository TEXT,
                documentation_path TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )""")
            connection.commit()

    def _connect(self):
        connection = sqlite3.connect(str(self.database), timeout=30)
        connection.row_factory = sqlite3.Row
        return connection

    def register(self, project_id, name=None, repository=None, documentation_path=None):
        project_id = _required_text(project_id, "project_id", 200)
        name = _required_text(project_id if name is None else name, "name", 200)
        repository = _optional_text(repository, "repository", 2048)
        documentation_path = _optional_text(documentation_path, "documentation_path", 2048)
        now = time.time()
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT project_id FROM projects WHERE project_id=?", (project_id,)
            ).fetchone()
            if row is None:
                connection.execute(
                    "INSERT INTO projects(project_id,name,repository,documentation_path,created_at,updated_at) "
                    "VALUES(?,?,?,?,?,?)",
                    (project_id, name, repository, documentation_path, now, now),
                )
            else:
                connection.execute(
                    "UPDATE projects SET name=?,repository=COALESCE(?,repository), "
                    "documentation_path=COALESCE(?,documentation_path),updated_at=? WHERE project_id=?",
                    (name, repository, documentation_path, now, project_id),
                )
            connection.commit()
        return self.get(project_id)

    def list_ids(self):
        with closing(self._connect()) as connection:
            rows = connection.execute(
                "SELECT project_id FROM projects ORDER BY project_id"
            ).fetchall()
        return [row["project_id"] for row in rows]

    def get(self, project_id, known_projects=()):
        project_id = _required_text(project_id, "project_id", 200)
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT * FROM projects WHERE project_id=?", (project_id,)
            ).fetchone()
            if row is None:
                if project_id not in known_projects:
                    raise ValueError("Unknown project ID: " + project_id)
                result = {
                    "project_id": project_id,
                    "name": project_id,
                    "repository": None,
                    "documentation_path": None,
                    "registered": False,
                    "created_at": None,
                    "updated_at": None,
                }
            else:
                result = dict(row)
                result["registered"] = True
            result["job_count"] = connection.execute(
                "SELECT COUNT(*) FROM jobs WHERE json_extract(spec_json, '$.project')=?",
                (project_id,),
            ).fetchone()[0]
            result["asset_count"] = connection.execute(
                "SELECT COUNT(*) FROM assets WHERE project_id=?", (project_id,)
            ).fetchone()[0]
        return result


def list_projects(queue, registry, project_registry=None):
    with closing(registry._connect()) as connection:
        projects = {
            row["project_id"] for row in connection.execute(
                "SELECT DISTINCT project_id FROM assets WHERE project_id IS NOT NULL"
            )
            if row["project_id"].strip()
        }
    with closing(queue._connect()) as connection:
        for row in connection.execute("SELECT DISTINCT spec_json FROM jobs"):
            project = json.loads(row["spec_json"]).get("project")
            if isinstance(project, str) and project.strip():
                projects.add(project)
    if project_registry is not None:
        projects.update(project_registry.list_ids())
    return sorted(projects)


def _required_text(value, field, limit):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(field + " must be a non-empty string")
    value = value.strip()
    if len(value) > limit:
        raise ValueError(field + " exceeds the maximum length of " + str(limit))
    return value


def _optional_text(value, field, limit):
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(field + " must be a string")
    value = value.strip()
    if len(value) > limit:
        raise ValueError(field + " exceeds the maximum length of " + str(limit))
    return value or None
