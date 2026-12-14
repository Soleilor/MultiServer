"""Validation and normalization for task-declared server-side input paths."""

from pathlib import Path, PurePosixPath
import re


INPUT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")


def validate_source_inputs(spec, config):
    """Validate exact input locations against per-node configured source roots."""
    sources = spec.get("source_inputs", [])
    if sources and config.get("scheduler", {}).get("backend", "ssh") == "weft":
        raise ValueError("source_inputs currently require the SSH execution backend")
    if not isinstance(sources, list):
        raise ValueError("source_inputs must be a list of server path declarations")
    names = set()
    resolved = []
    existing_assets = set(spec.get("inputs", []))
    nodes = config.get("nodes", {})
    for index, source in enumerate(sources):
        if not isinstance(source, dict) or set(source) != {"name", "node_id", "path"}:
            raise ValueError("Each source_inputs entry must contain exactly name, node_id and path (entry {})".format(index))
        name, node_id, path_text = source["name"], source["node_id"], source["path"]
        if not isinstance(name, str) or not INPUT_NAME.fullmatch(name):
            raise ValueError("source_inputs name must be a safe identifier")
        if name in names or name in existing_assets:
            raise ValueError("source_inputs names must be unique and distinct from asset IDs: " + name)
        names.add(name)
        if not isinstance(node_id, str) or node_id not in nodes:
            raise ValueError("source_inputs references an unknown node: " + str(node_id))
        if not isinstance(path_text, str) or not path_text.startswith("/"):
            raise ValueError("source_inputs path must be an absolute POSIX path")
        path = PurePosixPath(path_text)
        if ".." in path.parts or str(path) != path_text or path_text == "/":
            raise ValueError("source_inputs path must be normalized and must not be a filesystem root")
        roots = nodes[node_id].get("asset_source_roots", [])
        if not isinstance(roots, list) or not roots:
            raise ValueError("Node {} has no asset_source_roots configured".format(node_id))
        if not any(_within(path, PurePosixPath(root)) for root in roots):
            raise ValueError("source_inputs path is outside node {} asset_source_roots".format(node_id))
        resolved.append({"name": name, "node_id": node_id, "path": path_text})
    normalized = dict(spec)
    if "source_inputs" in spec:
        normalized["source_inputs"] = resolved
    return normalized


def _within(path, root):
    return path == root or root in path.parents
