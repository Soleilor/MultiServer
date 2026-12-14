"""Expand bounded parameter grids into persistent experiment jobs."""

import itertools
import math
import re
import uuid


PARAMETER_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
PLACEHOLDER = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
MAX_SWEEP_JOBS = 1000


def expand_parameter_sweep(spec):
    if not isinstance(spec, dict):
        raise ValueError("Sweep specification must be an object")
    parameters = spec.get("parameters")
    if not isinstance(parameters, dict) or not parameters:
        raise ValueError("parameters must be a non-empty object of value lists")
    if not isinstance(spec.get("command"), list) or not spec["command"] or any(
        not isinstance(argument, str) for argument in spec["command"]
    ):
        raise ValueError("A sweep requires command as a non-empty list of strings")
    if not isinstance(spec.get("name"), str) or not spec["name"].strip():
        raise ValueError("Sweep specification requires a non-empty name")
    if not isinstance(spec.get("env", {}), dict) or any(
        not isinstance(value, str) for value in spec.get("env", {}).values()
    ):
        raise ValueError("env must map strings to strings")

    if any(not isinstance(name, str) or not PARAMETER_NAME.fullmatch(name) for name in parameters):
        raise ValueError("Parameter names must be valid identifiers")
    names = sorted(parameters)
    total = 1
    for name in names:
        values = parameters[name]
        if not isinstance(values, list) or not values:
            raise ValueError(f"Parameter {name} must have a non-empty value list")
        if any(
            isinstance(value, (dict, list)) or value is None
            or not isinstance(value, (str, int, float, bool))
            or (isinstance(value, float) and not math.isfinite(value))
            for value in values
        ):
            raise ValueError(f"Parameter {name} values must be finite JSON scalars")
        total *= len(values)
        if total > MAX_SWEEP_JOBS:
            raise ValueError(f"Parameter sweep exceeds the {MAX_SWEEP_JOBS}-job limit")

    sweep_id = str(uuid.uuid4())
    base = {key: value for key, value in spec.items() if key != "parameters"}
    value_lists = [parameters[name] for name in names]
    expanded = []
    for index, combination in enumerate(itertools.product(*value_lists), start=1):
        values = dict(zip(names, combination))
        rendered = dict(base)
        rendered["name"] = f"{base['name'].strip()}-sweep-{index:04d}"
        rendered["command"] = [
            _render(argument, values) for argument in base["command"]
        ]
        rendered["env"] = {
            key: _render(value, values) for key, value in base.get("env", {}).items()
        }
        rendered["sweep_id"] = sweep_id
        rendered["sweep_index"] = index
        rendered["sweep_size"] = total
        rendered["sweep_parameters"] = values
        expanded.append(rendered)
    return sweep_id, expanded


def _render(value, parameters):
    def replace(match):
        name = match.group(1)
        if name not in parameters:
            raise ValueError(f"Unknown sweep parameter placeholder: {name}")
        item = parameters[name]
        if isinstance(item, bool):
            return "true" if item else "false"
        return str(item)

    rendered = PLACEHOLDER.sub(replace, value)
    if "${" in rendered:
        raise ValueError("Sweep placeholders must use ${parameter_name} syntax")
    return rendered


def sweep_status(sweep_id, config, queue, assets, password=None):
    if not isinstance(sweep_id, str) or not sweep_id.strip():
        raise ValueError("sweep_id must be a non-empty string")
    jobs = queue.list(sweep_id=sweep_id, limit=MAX_SWEEP_JOBS)
    if not jobs:
        raise ValueError("Unknown sweep ID: " + sweep_id)
    counts = {state: 0 for state in ("queued", "running", "succeeded", "failed", "cancelled")}
    for job in jobs:
        counts[job["state"]] += 1
    comparable = [
        job for job in jobs
        if job["state"] == "succeeded"
        and (not job["spec"].get("outputs") or job.get("artifact_archive_status") == "uploaded")
    ]
    comparison = None
    if len(comparable) >= 2:
        from .experiments import compare_experiments
        comparison = compare_experiments(
            [job["job_id"] for job in comparable], config, queue, assets, password=password,
        )
    return {
        "sweep_id": sweep_id,
        "job_count": len(jobs),
        "state_counts": counts,
        "jobs": jobs,
        "comparison": comparison,
    }
