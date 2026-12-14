"""Resolve task file selectors against the shared metadata-only file index."""

from pathlib import PurePosixPath
import re

from .archive_storage import storage_targets


_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*\Z")
_FIELDS = {"name", "filename", "path", "node_id", "kind", "size_bytes", "mtime_ns"}


def resolve_file_requirements(spec, index, config):
    requirements = spec.get("file_requirements", [])
    if not isinstance(requirements, list):
        raise ValueError("file_requirements must be a list")
    if not requirements:
        return dict(spec)

    existing_sources = list(spec.get("source_inputs", []))
    used_names = {
        item.get("name") for item in existing_sources if isinstance(item, dict)
    }
    used_names.update(spec.get("inputs", []))
    resolved = []
    for position, requirement in enumerate(requirements):
        if not isinstance(requirement, dict) or set(requirement) - _FIELDS:
            raise ValueError("Each file_requirements entry contains unsupported fields")
        selector = dict(requirement)
        filename = selector.get("filename")
        path = selector.get("path")
        if filename is None and path is None:
            raise ValueError("Each file requirement needs filename or path")
        if filename is not None and (not isinstance(filename, str) or not filename.strip() or "/" in filename):
            raise ValueError("file requirement filename must be a non-empty basename")
        if path is not None:
            if not isinstance(path, str) or not path.startswith("/") or ".." in PurePosixPath(path).parts:
                raise ValueError("file requirement path must be an absolute normalized path")
        node_id = selector.get("node_id")
        if node_id is not None and (not isinstance(node_id, str) or node_id not in config.get("nodes", {})):
            raise ValueError("file requirement references an unknown node")
        kind = selector.get("kind", "file")
        if kind not in ("file", "directory"):
            raise ValueError("file requirement kind must be file or directory")
        for field in ("size_bytes", "mtime_ns"):
            value = selector.get(field)
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
                raise ValueError("file requirement {} must be a non-negative integer".format(field))

        query = index.search(
            node_id=node_id, filename=filename, path=path, kind=kind,
            min_size=selector.get("size_bytes"), max_size=selector.get("size_bytes"),
            limit=1000,
        )
        matches = [
            item for item in query["items"]
            if selector.get("mtime_ns") is None or item["mtime_ns"] == selector["mtime_ns"]
        ]
        if query["total"] > 1000:
            raise ValueError("File requirement matches more than 1000 indexed entries; add node_id or an exact path")
        if not matches:
            roots = index.roots(node_id=node_id)
            state = "; ".join(
                "{} {}".format(
                    root["node_id"],
                    (index.effective_root_status(root["node_id"], root["root_path"]) or {}).get(
                        "scan_status", "never_scanned",
                    ),
                )
                for root in roots
            ) or "no file-index roots are configured"
            raise ValueError(
                "No indexed {} matches this file requirement. Index state: {}".format(kind, state)
            )
        identities = {
            (item["name"], item["kind"], item["size_bytes"], item["mtime_ns"])
            for item in matches
        }
        if len(identities) != 1:
            candidates = [
                "{}:{} ({} bytes, mtime_ns {})".format(
                    item["node_id"], item["path"], item["size_bytes"], item["mtime_ns"],
                )
                for item in matches[:20]
            ]
            raise ValueError(
                "File requirement is ambiguous. Add node_id, size_bytes or mtime_ns. Candidates: "
                + "; ".join(candidates)
            )
        selected = _choose_location(matches, config)
        name = selector.get("name")
        if name is None:
            base_name = filename or PurePosixPath(path).name
            name = re.sub(r"[^A-Za-z0-9_.-]", "_", base_name).strip("_.-")
            if not name or not re.match(r"[A-Za-z0-9]", name):
                name = "input_{}".format(position + 1)
        if not isinstance(name, str) or not _NAME.fullmatch(name) or name in used_names:
            raise ValueError("File requirement name must be unique and match the safe identifier format")
        used_names.add(name)
        source = {"name": name, "node_id": selected["node_id"], "path": selected["path"]}
        existing_sources.append(source)
        resolved.append({
            "name": name,
            "selected": source,
            "replicas": [
                {"node_id": item["node_id"], "path": item["path"]}
                for item in matches
            ],
            "size_bytes": selected["size_bytes"],
            "mtime_ns": selected["mtime_ns"],
            "kind": selected["kind"],
            "index_status": selected["root_scan"],
        })

    normalized = dict(spec)
    normalized.pop("file_requirements", None)
    normalized["source_inputs"] = existing_sources
    normalized["file_resolution"] = resolved
    return normalized


def _choose_location(matches, config):
    targets = list(storage_targets(config))
    backup = config.get("backup")
    if isinstance(backup, dict) and backup.get("root"):
        targets.append(backup)
    for target in targets:
        target_root = PurePosixPath(target["root"])
        node_id = target.get("node_id")
        for match in matches:
            if node_id is not None and match["node_id"] != node_id:
                continue
            candidate = PurePosixPath(match["path"])
            if candidate == target_root or target_root in candidate.parents:
                return match
    return sorted(matches, key=lambda item: (item["node_id"], item["path"]))[0]
