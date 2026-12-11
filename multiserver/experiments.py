"""Compare recorded experiment configurations and archived numeric metrics."""

import math
from pathlib import Path

METRIC_FILENAME_HINTS = ("metric", "eval", "score", "summary", "result")


def compare_experiments(experiment_ids, config, queue, assets, password=None):
    if len(experiment_ids) < 2:
        raise ValueError("Provide at least two experiment or job IDs")
    experiments = []
    metric_rows = []
    for experiment_id in experiment_ids:
        try:
            job = queue.get(experiment_id)
        except ValueError:
            job = None
        records = assets.search(experiment_id=experiment_id, limit=1000)
        if job is None and not records:
            raise ValueError("Unknown experiment or job ID: " + experiment_id)
        spec = job["spec"] if job else {}
        source_metadata = records[0] if records else {}
        detail = {
            "experiment_id": experiment_id,
            "name": job["name"] if job else experiment_id,
            "state": job["state"] if job else "archived",
            "project_id": spec.get("project") or source_metadata.get("project_id"),
            "git_revision": spec.get("git_revision") or source_metadata.get("git_revision"),
            "seed": spec.get("seed"),
            "dataset_version": source_metadata.get("dataset_version"),
            "configuration": spec,
            "assets": records,
        }
        metrics, failures = _read_metrics(experiment_id, records, config, password=password)
        detail["metrics"] = metrics
        detail["metric_read_errors"] = failures
        experiments.append(detail)
        metric_rows.append({"experiment_id": experiment_id, **metrics})
    keys = sorted({key for row in metric_rows for key in row if key != "experiment_id"})
    table = [{"experiment_id": row["experiment_id"], **{key: row.get(key) for key in keys}} for row in metric_rows]
    return {"experiments": experiments, "metric_columns": keys, "metric_table": table}


def _read_metrics(experiment_id, records, config, password=None):
    metrics, failures = {}, []
    storage = config.get("storage", {})
    root_value = storage.get("root")
    host = storage.get("ssh_host")
    for asset in records:
        name = Path(asset["canonical_path"]).name.lower()
        if Path(name).suffix != ".json" or not any(hint in name for hint in METRIC_FILENAME_HINTS):
            continue
        if not root_value:
            failures.append({"asset_id": asset["asset_id"], "error": "Storage root is not configured"})
            continue
        try:
            from .cli import call_endpoint
            path = Path(asset["canonical_path"])
            relative = path.relative_to(Path(root_value)).as_posix()
            content = call_endpoint(
                host, "read_json_asset", root=str(Path(root_value)),
                relative_path=relative, max_bytes=2 * 1024 * 1024,
                password=password,
            )
            values = content.get("metrics", content) if isinstance(content, dict) else {}
            for key, value in values.items():
                if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
                    metrics[key] = value
        except (ValueError, OSError, KeyError, TypeError, RuntimeError) as exc:
            failures.append({"asset_id": asset["asset_id"], "error": str(exc)})
    return metrics, failures
