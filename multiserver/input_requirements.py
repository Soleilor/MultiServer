"""Resolve declarative experiment inputs against the registered asset catalog."""

import re
from pathlib import PurePosixPath


SELECTOR_FIELDS = {
    "filename", "sha256", "asset_type", "project_id", "experiment_id",
    "dataset_version", "git_revision",
}


class InputResolutionError(ValueError):
    """A job input selector did not resolve to one verified registered asset."""

    def __init__(self, issues):
        self.payload = {
            "code": "input_resolution_failed",
            "message": "Input requirements did not resolve uniquely. No jobs were queued.",
            "issues": issues,
        }
        super().__init__(self.payload["message"])


def resolve_job_inputs(spec, assets):
    """Replace input requirements with stable asset IDs before queue insertion."""
    requirements = spec.get("input_requirements", [])
    if not isinstance(requirements, list):
        raise ValueError("input_requirements must be a list of asset selectors")
    if not requirements:
        resolved = dict(spec)
        resolved.pop("input_requirements", None)
        return resolved

    issues = []
    matches = []
    resolutions = []
    for index, requirement in enumerate(requirements):
        issue = _validate_requirement(requirement, index)
        if issue:
            issues.append(issue)
            continue

        candidates = assets.match_input_requirement(requirement)
        verified = [asset for asset in candidates if asset["verification_status"] == "verified"]
        if len(verified) == 1:
            asset = verified[0]
            matches.append(asset["asset_id"])
            resolutions.append({
                "requirement": dict(requirement),
                "asset_id": asset["asset_id"],
                "sha256": asset["sha256"],
                "size_bytes": asset["size_bytes"],
            })
            continue

        if not verified and candidates:
            reason = "unverified"
            message = "Matching assets exist, but none has passed archive verification."
        elif len(verified) > 1:
            reason = "ambiguous"
            message = "Multiple verified assets match. Add project, experiment, version or SHA-256 to select one."
        else:
            reason = "missing"
            message = "No registered asset matches this requirement. Register or publish the file, then retry."
        issues.append({
            "index": index,
            "reason": reason,
            "message": message,
            "requirement": dict(requirement),
            "candidates": [_candidate_summary(asset) for asset in (verified or candidates)[:10]],
        })

    if issues:
        raise InputResolutionError(issues)

    resolved = dict(spec)
    resolved.pop("input_requirements", None)
    resolved["inputs"] = list(dict.fromkeys(list(spec.get("inputs", [])) + matches))
    resolved["input_resolution"] = resolutions
    return resolved


def _validate_requirement(requirement, index):
    def failure(message):
        return {
            "index": index,
            "reason": "invalid",
            "message": message,
            "requirement": requirement if isinstance(requirement, dict) else None,
            "candidates": [],
        }

    if not isinstance(requirement, dict):
        return failure("Each input requirement must be an object.")
    unknown = sorted(set(requirement) - SELECTOR_FIELDS)
    if unknown:
        return failure("Unsupported selector fields: " + ", ".join(unknown))
    for field, value in requirement.items():
        if not isinstance(value, str) or not value.strip():
            return failure(field + " must be a non-empty string.")
    filename = requirement.get("filename")
    sha256 = requirement.get("sha256")
    if not filename and not sha256:
        return failure("Each input requirement must include filename or sha256.")
    if filename and (
        PurePosixPath(filename).name != filename
        or filename in (".", "..")
        or "\\" in filename
    ):
        return failure("filename must be a basename without path components.")
    if sha256 and not re.fullmatch(r"[0-9a-f]{64}", sha256):
        return failure("sha256 must be a lowercase 64-character hexadecimal digest.")
    return None


def _candidate_summary(asset):
    return {
        key: asset.get(key)
        for key in (
            "asset_id", "asset_type", "project_id", "experiment_id",
            "dataset_version", "git_revision", "canonical_path", "sha256",
            "size_bytes", "verification_status",
        )
    }
