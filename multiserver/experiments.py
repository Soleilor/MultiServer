"""Compare recorded experiment configurations and archived numeric metrics."""

import math
from pathlib import Path

METRIC_FILENAME_HINTS = ("metric", "eval", "score", "summary", "result")
MAX_CURVE_METRICS = 50
MAX_CURVE_POINTS = 1000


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
        metrics, curves, failures = _read_metrics(experiment_id, records, config, password=password)
        detail["metrics"] = metrics
        detail["metric_curves"] = curves
        detail["metric_read_errors"] = failures
        experiments.append(detail)
        metric_rows.append({"experiment_id": experiment_id, **metrics})
    keys = sorted({key for row in metric_rows for key in row if key != "experiment_id"})
    table = [{"experiment_id": row["experiment_id"], **{key: row.get(key) for key in keys}} for row in metric_rows]
    return {"experiments": experiments, "metric_columns": keys, "metric_table": table}


def _read_metrics(experiment_id, records, config, password=None):
    metrics, curves, failures = {}, {}, []
    from .archive_storage import storage_targets, target_for_path
    targets = storage_targets(config)
    for asset in records:
        name = Path(asset["canonical_path"]).name.lower()
        if Path(name).suffix != ".json" or not any(hint in name for hint in METRIC_FILENAME_HINTS):
            continue
        if not targets:
            failures.append({"asset_id": asset["asset_id"], "error": "Storage root is not configured"})
            continue
        try:
            from .cli import call_endpoint, _archive_password
            path = Path(asset["canonical_path"])
            target, relative = target_for_path(targets, path)
            content = call_endpoint(
                target.get("ssh_host"), "read_json_asset", root=target["root"],
                relative_path=relative.as_posix(), max_bytes=2 * 1024 * 1024,
                password=_archive_password(config, target, password),
            )
            if not isinstance(content, dict):
                continue
            values = content.get("metrics", content)
            if isinstance(values, dict):
                for key, value in values.items():
                    if _finite_number(value):
                        metrics[key] = value
            raw_curves = content.get("curves", {})
            if isinstance(raw_curves, dict):
                for key in sorted(raw_curves)[:MAX_CURVE_METRICS]:
                    if isinstance(key, str):
                        points = _curve_points(raw_curves[key])
                        if points:
                            curves[key] = points
        except (ValueError, OSError, KeyError, TypeError, RuntimeError) as exc:
            failures.append({"asset_id": asset["asset_id"], "error": str(exc)})
    return metrics, curves, failures


def _curve_points(series):
    points = []
    if isinstance(series, dict):
        steps = series.get("steps", series.get("step"))
        values = series.get("values", series.get("value"))
        if isinstance(steps, list) and isinstance(values, list) and len(steps) == len(values):
            points = [
                {"step": step, "value": value}
                for step, value in zip(steps, values)
                if _finite_number(step) and _finite_number(value)
            ]
    elif isinstance(series, list):
        if all(_finite_number(value) for value in series):
            points = [{"step": index, "value": value} for index, value in enumerate(series)]
        else:
            points = [
                {"step": point["step"], "value": point["value"]}
                for point in series
                if isinstance(point, dict) and _finite_number(point.get("step"))
                and _finite_number(point.get("value"))
            ]
    points.sort(key=lambda point: point["step"])
    if len(points) > MAX_CURVE_POINTS:
        last_index = len(points) - 1
        points = [points[round(index * last_index / (MAX_CURVE_POINTS - 1))]
                  for index in range(MAX_CURVE_POINTS)]
    return points


def _finite_number(value):
    return (
        isinstance(value, (int, float)) and not isinstance(value, bool)
        and math.isfinite(value)
    )
