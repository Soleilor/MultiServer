"""Resolve exact Git workspaces declared by a task submitter."""

from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import PurePosixPath
import re


REVISION = re.compile(r"(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})")


def validate_source_workspace(spec, config):
    workspace = spec.get("source_workspace")
    working_directory = spec.get("working_directory")
    if workspace is None:
        if not isinstance(working_directory, str) or not working_directory.startswith("/"):
            raise ValueError("Set exactly one of working_directory or source_workspace")
        if ".." in PurePosixPath(working_directory).parts:
            raise ValueError("working_directory must not contain parent-directory components")
        return dict(spec)
    if working_directory is not None:
        raise ValueError("Set exactly one of working_directory or source_workspace")
    if isinstance(workspace, str):
        workspace = {"path": workspace}
    if not isinstance(workspace, dict) or set(workspace) - {"path", "node_id"} or "path" not in workspace:
        raise ValueError("source_workspace must be an absolute path or an object with path and optional node_id")
    path_text = workspace["path"]
    if not isinstance(path_text, str) or not path_text.startswith("/"):
        raise ValueError("source_workspace path must be an absolute POSIX path")
    path = PurePosixPath(path_text)
    if path_text == "/" or ".." in path.parts or str(path) != path_text:
        raise ValueError("source_workspace path must be normalized and must not be a filesystem root")
    revision = spec.get("git_revision")
    if not isinstance(revision, str) or not REVISION.fullmatch(revision):
        raise ValueError("source_workspace requires a full git_revision commit ID")

    node_id = workspace.get("node_id")
    nodes = config.get("nodes", {})
    if node_id is not None and (not isinstance(node_id, str) or node_id not in nodes):
        raise ValueError("source_workspace references an unknown node: " + str(node_id))
    if node_id is not None:
        roots = nodes[node_id].get("asset_source_roots", [])
        if not any(_within(path, PurePosixPath(root)) for root in roots):
            raise ValueError("source_workspace path is outside node {} asset_source_roots".format(node_id))
    normalized = dict(spec)
    normalized["source_workspace"] = {"path": path_text, "node_id": node_id}
    return normalized


def resolve_source_workspace(spec, config, password=None, probe=None):
    """Resolve a code directory by checking its exact Git revision on candidate nodes."""
    validated = validate_source_workspace(spec, config)
    workspace = validated.get("source_workspace")
    if workspace is None:
        return validated
    if probe is None:
        from .cli import call_endpoint
        from .credentials import password_for_node

        def probe(node_id, node, path, revision):
            host = node.get("ssh_host")
            if not host:
                raise RuntimeError("Node has no SSH endpoint")
            return call_endpoint(
                host, "verify_git_revision",
                password=password_for_node(config, node_id, password),
                working_directory=path, git_revision=revision, timeout=75,
            )

    path = PurePosixPath(workspace["path"])
    if workspace["node_id"] is not None:
        candidates = [(workspace["node_id"], config["nodes"][workspace["node_id"]])]
    else:
        candidates = [
            (node_id, node) for node_id, node in config.get("nodes", {}).items()
            if node.get("enabled", True)
            and node.get("ssh_host")
            and any(_within(path, PurePosixPath(root)) for root in node.get("asset_source_roots", []))
        ]

    matches = []
    failures = []
    with ThreadPoolExecutor(max_workers=max(1, min(16, len(candidates)))) as executor:
        futures = {
            executor.submit(probe, node_id, node, workspace["path"], validated["git_revision"]): node_id
            for node_id, node in candidates
        }
        for future in as_completed(futures):
            node_id = futures[future]
            try:
                result = future.result()
                if result.get("revision", "").lower() != validated["git_revision"].lower():
                    raise ValueError("Git revision does not match the requested commit")
                matches.append(node_id)
            except Exception as exc:
                failures.append((node_id, str(exc)))

    if not matches:
        details = "; ".join("{}: {}".format(node, error) for node, error in failures)
        suffix = " Probe errors: " + details if details else ""
        raise ValueError("No configured server has a clean source workspace at the requested revision.{}".format(suffix))
    if len(matches) > 1:
        raise ValueError(
            "Source workspace exists with the requested revision on multiple configured servers ({}). Add node_id to select one.".format(
                ", ".join(sorted(matches)),
            )
        )

    normalized = dict(validated)
    normalized["source_workspace"] = {"path": workspace["path"], "node_id": matches[0]}
    return normalized


def _within(path, root):
    return path == root or root in path.parents
