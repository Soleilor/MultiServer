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
            roots = source_roots_for_node(config, node_id)
            if not roots:
                raise ValueError("Node {} has no configured file source roots".format(node_id))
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
    pending = [
        item for item in validated.get("source_inputs", [])
        if item["node_id"] is None or item["name"] in {
            result.get("name") for result in validated.get("file_resolution", [])
        }
    ]
    if not pending:
        return validated
    if probe is None:
        from .cli import call_endpoint
        from .credentials import password_for_node

        def probe(node_id, node, path):
            host = source_host_for_node_path(config, node_id, path)
            return call_endpoint(
                host, "resolve_source_path",
                password=password_for_node(config, node_id, password),
                path=path, allowed_roots=source_roots_for_node(config, node_id), timeout=20,
            )

    resolved = [
        item for item in validated.get("source_inputs", [])
        if item["node_id"] is not None and item not in pending
    ]
    file_resolutions = {
        item.get("name"): item
        for item in validated.get("file_resolution", [])
        if isinstance(item, dict) and isinstance(item.get("name"), str)
    }
    for source in validated.get("source_inputs", []):
        resolution = file_resolutions.get(source["name"])
        if resolution:
            locations = list(resolution.get("replicas", []))
            selected = resolution.get("selected", {})
            locations.sort(key=lambda item: (
                item.get("node_id") != selected.get("node_id")
                or item.get("path") != selected.get("path"),
                item.get("node_id", ""), item.get("path", ""),
            ))
        else:
            locations = [{"node_id": source["node_id"], "path": source["path"]}]
        candidates = []
        seen_locations = set()
        for location in locations:
            location_node = location.get("node_id")
            if not isinstance(location_node, str) or location_node not in config.get("nodes", {}):
                continue
            node = config["nodes"][location_node]
            path = PurePosixPath(location.get("path", ""))
            if (source["node_id"] is not None and resolution is None
                    and location_node != source["node_id"]):
                continue
            if not node.get("enabled", True):
                continue
            if not any(_within(path, PurePosixPath(root)) for root in source_roots_for_node(config, location_node)):
                continue
            key = (location_node, location["path"])
            if key not in seen_locations:
                candidates.append((location_node, node, location["path"]))
                seen_locations.add(key)
        if resolution is None and source["node_id"] is None:
            path = PurePosixPath(source["path"])
            for candidate_id, node in config.get("nodes", {}).items():
                if (node.get("enabled", True)
                        and any(_within(path, PurePosixPath(root)) for root in source_roots_for_node(config, candidate_id))):
                    key = (candidate_id, source["path"])
                    if key not in seen_locations:
                        candidates.append((candidate_id, node, source["path"]))
                        seen_locations.add(key)
        matches = []
        failures = []
        with ThreadPoolExecutor(max_workers=max(1, min(16, len(candidates)))) as executor:
            futures = {
                executor.submit(probe, candidate_id, node, candidate_path):
                    (candidate_id, candidate_path)
                for candidate_id, node, candidate_path in candidates
            }
            for future in as_completed(futures):
                candidate_id, candidate_path = futures[future]
                try:
                    result = future.result()
                    if resolution and not _matches_index_snapshot(result, resolution):
                        failures.append((candidate_id, "indexed metadata changed; refresh or try another replica"))
                        continue
                    matches.append((candidate_id, candidate_path, result))
                except Exception as exc:
                    failures.append((candidate_id, str(exc)))
        if not matches:
            details = "; ".join("{}: {}".format(candidate_id, error) for candidate_id, error in failures)
            suffix = " Probe errors: " + details if details else ""
            raise ValueError("No configured server contains source path {} under its allowed roots.{}".format(
                source["path"], suffix,
            ))
        if len(matches) > 1 and resolution is None:
            node_ids = ", ".join(sorted({node_id for node_id, _, _ in matches}))
            raise ValueError("Source path exists on multiple configured servers ({}). Add node_id to select the intended copy.".format(node_ids))
        chosen_node, chosen_path, _ = min(
            matches,
            key=lambda item: next((
                position for position, location in enumerate(locations)
                if location.get("node_id") == item[0] and location.get("path") == item[1]
            ), len(locations)),
        )
        resolved.append(dict(source, node_id=chosen_node, path=chosen_path))
    normalized = dict(validated)
    normalized["source_inputs"] = resolved
    return normalized


def _default_name(path_text, index):
    basename = PurePosixPath(path_text).name if isinstance(path_text, str) else ""
    name = re.sub(r"[^A-Za-z0-9_.-]", "_", basename).strip("_.-")
    if not name or not re.match(r"[A-Za-z0-9]", name):
        return "input_{}".format(index + 1)
    return name


def source_roots_for_node(config, node_id):
    from .archive_storage import storage_targets

    node = config.get("nodes", {}).get(node_id, {})
    roots = list(node.get("asset_source_roots", []))
    roots.extend(node.get("file_index_roots", []))
    host = node.get("ssh_host") or node.get("weft_host")
    targets = list(storage_targets(config))
    backup = config.get("backup")
    if isinstance(backup, dict) and backup.get("root"):
        targets.append(backup)
    for target in targets:
        target_node = target.get("node_id")
        if target_node == node_id or (target_node is None and host and target.get("ssh_host") == host):
            roots.append(target["root"])
    return list(dict.fromkeys(roots))


def _matches_index_snapshot(result, resolution):
    if result.get("kind") != resolution.get("kind"):
        return False
    expected_size = resolution.get("size_bytes")
    if expected_size is not None and result.get("size_bytes") != expected_size:
        return False
    expected_mtime = resolution.get("mtime_ns")
    return expected_mtime is None or result.get("mtime_ns") == expected_mtime


def source_host_for_node_path(config, node_id, path):
    from .archive_storage import storage_targets

    candidate = PurePosixPath(path)
    node = config.get("nodes", {}).get(node_id, {})
    host = node.get("ssh_host") or node.get("weft_host")
    targets = list(storage_targets(config))
    backup = config.get("backup")
    if isinstance(backup, dict) and backup.get("root"):
        targets.append(backup)
    for target in targets:
        target_node = target.get("node_id")
        if target_node == node_id or (
            target_node is None and host and target.get("ssh_host") == host
        ):
            root = PurePosixPath(target["root"])
            if candidate == root or root in candidate.parents:
                return target.get("ssh_host")
    return host
