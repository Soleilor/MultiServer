"""Validation and normalization for task-declared server-side input paths."""

from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import PurePosixPath
import re


INPUT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")


def validate_source_inputs(spec, config):
    """Validate exact input locations against per-node configured source roots."""
    sources = spec.get("source_inputs", [])
    if not isinstance(sources, list):
        raise ValueError("source_inputs must be a list of server path declarations")
    names = set()
    resolved = []
    existing_assets = set(spec.get("inputs", []))
    nodes = config.get("nodes", {})
    for index, source in enumerate(sources):
        if isinstance(source, str):
            source = {"path": source}
        if not isinstance(source, dict) or set(source) - {"name", "node_id", "path"} or "path" not in source:
            raise ValueError("Each source_inputs entry must provide a path and may include name and node_id (entry {})".format(index))
        path_text = source["path"]
        explicit_name = source.get("name")
        name = explicit_name or _default_name(path_text, index)
        if not explicit_name:
            base_name = name
            suffix = 2
            while name in names:
                name = "{}_{}".format(base_name, suffix)
                suffix += 1
        node_id = source.get("node_id")
        if not isinstance(name, str) or not INPUT_NAME.fullmatch(name):
            raise ValueError("source_inputs name must be a safe identifier")
        if name in names or name in existing_assets:
            raise ValueError("source_inputs names must be unique and distinct from asset IDs: " + name)
        names.add(name)
        if node_id is not None and (not isinstance(node_id, str) or node_id not in nodes):
            raise ValueError("source_inputs references an unknown node: " + str(node_id))
        if not isinstance(path_text, str) or not path_text.startswith("/"):
            raise ValueError("source_inputs path must be an absolute POSIX path")
        path = PurePosixPath(path_text)
        if ".." in path.parts or str(path) != path_text or path_text == "/":
            raise ValueError("source_inputs path must be normalized and must not be a filesystem root")
        if node_id is not None:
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


def resolve_source_inputs(spec, config, password=None, probe=None):
    """Resolve path-only inputs by probing the exact path on configured nodes."""
    validated = validate_source_inputs(spec, config)
    pending = [item for item in validated.get("source_inputs", []) if item["node_id"] is None]
    if not pending:
        return validated
    if probe is None:
        from .cli import call_endpoint
        from .credentials import password_for_node

        def probe(node_id, node, path):
            host = node.get("ssh_host") or node.get("weft_host")
            if not host:
                raise RuntimeError("Node has no SSH endpoint")
            return call_endpoint(
                host, "resolve_source_path",
                password=password_for_node(config, node_id, password),
                path=path, allowed_roots=node.get("asset_source_roots", []), timeout=20,
            )

    resolved = []
    for source in validated.get("source_inputs", []):
        if source["node_id"] is not None:
            resolved.append(source)
            continue
        path = PurePosixPath(source["path"])
        candidates = [
            (node_id, node) for node_id, node in config.get("nodes", {}).items()
            if node.get("enabled", True)
            and any(_within(path, PurePosixPath(root)) for root in node.get("asset_source_roots", []))
        ]
        matches = []
        failures = []
        with ThreadPoolExecutor(max_workers=max(1, min(16, len(candidates)))) as executor:
            futures = {
                executor.submit(probe, node_id, node, source["path"]): node_id
                for node_id, node in candidates
            }
            for future in as_completed(futures):
                node_id = futures[future]
                try:
                    result = future.result()
                    matches.append((node_id, result))
                except Exception as exc:
                    failures.append((node_id, str(exc)))
        if not matches:
            details = "; ".join("{}: {}".format(node_id, error) for node_id, error in failures)
            suffix = " Probe errors: " + details if details else ""
            raise ValueError("No configured server contains source path {} under its allowed roots.{}".format(source["path"], suffix))
        if len(matches) > 1:
            node_ids = ", ".join(sorted(node_id for node_id, _ in matches))
            raise ValueError("Source path exists on multiple configured servers ({}). Add node_id to select the intended copy.".format(node_ids))
        node_id, _ = matches[0]
        resolved.append(dict(source, node_id=node_id))
    normalized = dict(validated)
    normalized["source_inputs"] = resolved
    return normalized


def _default_name(path_text, index):
    basename = PurePosixPath(path_text).name if isinstance(path_text, str) else ""
    name = re.sub(r"[^A-Za-z0-9_.-]", "_", basename).strip("_.-")
    if not name or not re.match(r"[A-Za-z0-9]", name):
        return "input_{}".format(index + 1)
    return name
