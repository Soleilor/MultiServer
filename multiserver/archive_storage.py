"""Resolve configured archive roots and choose a safe destination for new runs."""

from pathlib import Path


def storage_targets(config):
    storage = config.get("storage", {})
    if not isinstance(storage, dict) or not storage.get("root"):
        return []
    primary = {
        "root": str(Path(storage["root"]).expanduser()),
        "ssh_host": storage.get("ssh_host"),
        "minimum_free_bytes": int(storage.get("minimum_free_bytes", 0)),
        "node_id": storage.get("node_id"),
    }
    targets = [primary]
    for fallback in storage.get("fallbacks", []):
        if not isinstance(fallback, dict) or not fallback.get("root"):
            raise ValueError("Each archive fallback needs an absolute root")
        targets.append({
            "root": str(Path(fallback["root"]).expanduser()),
            "ssh_host": fallback.get("ssh_host"),
            "minimum_free_bytes": int(fallback.get("minimum_free_bytes", 0)),
            "node_id": fallback.get("node_id"),
        })
    roots = [target["root"] for target in targets]
    if len(roots) != len(set(roots)):
        raise ValueError("Archive roots must be unique")
    for target in targets:
        path = Path(target["root"])
        if not path.is_absolute() or ".." in path.parts:
            raise ValueError("Archive roots must be absolute paths without traversal")
        if target["minimum_free_bytes"] < 0:
            raise ValueError("Archive minimum_free_bytes cannot be negative")
    return targets


def target_for_path(targets, path):
    canonical = Path(path).expanduser()
    matches = []
    for target in targets:
        root = Path(target["root"])
        try:
            relative = canonical.relative_to(root)
        except ValueError:
            continue
        matches.append((len(root.parts), target, relative))
    if not matches:
        raise ValueError("Registered asset is outside the storage root or configured archive roots")
    _, target, relative = max(matches, key=lambda match: match[0])
    return target, relative


def choose_target(targets, required_bytes, free_by_root):
    for target in targets:
        free = free_by_root.get(target["root"])
        if free is not None and free - required_bytes >= target["minimum_free_bytes"]:
            return target
    capacity = ", ".join(
        "{} has {} bytes free and requires {} bytes reserved".format(
            target["root"],
            free_by_root.get(target["root"], "unavailable"),
            target["minimum_free_bytes"],
        )
        for target in targets
    )
    raise ValueError("No archive target can hold this run while preserving its free-space reserve: " + capacity)
