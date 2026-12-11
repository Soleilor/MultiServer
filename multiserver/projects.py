"""Read project IDs from persisted experiments and archived assets."""

import json
from contextlib import closing


def list_projects(queue, registry):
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
    return sorted(projects)
