"""Optional MLflow Tracking REST API integration."""

import json
import math
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit, urlunsplit
from urllib.request import ProxyHandler, Request, build_opener, urlopen


class MlflowClient:
    def __init__(self, config):
        base_url = config.get("tracking_uri")
        parsed = urlsplit(base_url or "")
        if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
            raise ValueError("MLflow tracking_uri must be an HTTP(S) URL without credentials, query or fragment")
        self.base_url = urlunsplit((parsed.scheme, parsed.netloc, parsed.path.rstrip("/"), "", ""))
        self.experiment_name = config.get("experiment_name", "ResearchHub")
        if not isinstance(self.experiment_name, str) or not self.experiment_name.strip():
            raise ValueError("MLflow experiment_name must be a non-empty string")
        self.timeout = config.get("timeout_seconds", 10)
        if not isinstance(self.timeout, (int, float)) or self.timeout <= 0:
            raise ValueError("MLflow timeout_seconds must be positive")
        use_system_proxy = config.get("use_system_proxy", False)
        if not isinstance(use_system_proxy, bool):
            raise ValueError("MLflow use_system_proxy must be a boolean")
        self.opener = urlopen if use_system_proxy else build_opener(ProxyHandler({}))
        self.headers = {}
        auth_header_env = config.get("auth_header_env")
        if auth_header_env:
            import os
            value = os.environ.get(auth_header_env)
            if not value:
                raise ValueError("MLflow authorization environment variable is not set: " + auth_header_env)
            self.headers["Authorization"] = value

    def _request(self, endpoint, payload=None, method="POST", params=None):
        url = self.base_url + "/api/2.0/mlflow/" + endpoint
        if params:
            url += "?" + urlencode(params)
        body = json.dumps(payload).encode() if payload is not None else None
        headers = dict(self.headers)
        if body is not None:
            headers["Content-Type"] = "application/json"
        request = Request(url, data=body, headers=headers, method=method)
        try:
            response_context = (
                self.opener(request, timeout=self.timeout)
                if self.opener is urlopen
                else self.opener.open(request, timeout=self.timeout)
            )
            with response_context as response:
                return json.loads(response.read().decode())
        except HTTPError as exc:
            detail = exc.read(4096).decode("utf-8", "replace")
            raise RuntimeError(f"MLflow HTTP {exc.code} for {endpoint}: {detail}") from exc
        except (URLError, TimeoutError, OSError) as exc:
            raise RuntimeError(f"MLflow request failed for {endpoint}: {exc}") from exc

    def ensure_experiment(self):
        try:
            result = self._request(
                "experiments/get-by-name", method="GET",
                params={"experiment_name": self.experiment_name},
            )
            return result["experiment"]["experiment_id"]
        except RuntimeError as exc:
            if "RESOURCE_DOES_NOT_EXIST" not in str(exc):
                raise
        try:
            result = self._request("experiments/create", {"name": self.experiment_name})
            return result["experiment_id"]
        except RuntimeError as exc:
            if "RESOURCE_ALREADY_EXISTS" not in str(exc):
                raise
            result = self._request(
                "experiments/get-by-name", method="GET",
                params={"experiment_name": self.experiment_name},
            )
            return result["experiment"]["experiment_id"]

    def find_run(self, experiment_id, job_id):
        result = self._request("runs/search", {
            "experiment_ids": [experiment_id],
            "filter": f"tags.researchhub.job_id = '{job_id}'",
            "max_results": 2,
        })
        runs = result.get("runs", [])
        if len(runs) > 1:
            raise RuntimeError("Multiple MLflow runs have the same ResearchHub job ID")
        return runs[0]["info"]["run_id"] if runs else None

    def create_run(self, experiment_id, name, tags):
        result = self._request("runs/create", {
            "experiment_id": experiment_id,
            "run_name": name,
            "start_time": int(time.time() * 1000),
            "tags": [{"key": key, "value": str(value)[:250]} for key, value in tags.items() if value is not None],
        })
        return result["run"]["info"]["run_id"]

    def log_run(self, run_id, params, metrics, tags):
        clean_params = []
        for key, value in params.items():
            if value is None or isinstance(value, (dict, list)):
                continue
            clean_params.append({"key": str(key)[:250], "value": str(value)[:250]})
        clean_metrics = [
            {"key": str(key)[:250], "value": float(value), "timestamp": int(time.time() * 1000), "step": 0}
            for key, value in metrics.items()
            if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
        ]
        clean_tags = [{"key": str(key)[:250], "value": str(value)[:250]} for key, value in tags.items() if value is not None]
        for offset in range(0, max(len(clean_params), len(clean_metrics), len(clean_tags)), 100):
            self._request("runs/log-batch", {
                "run_id": run_id,
                "params": clean_params[offset:offset + 100],
                "metrics": clean_metrics[offset:offset + 100],
                "tags": clean_tags[offset:offset + 100],
            })

    def finish_run(self, run_id, state):
        status = {"succeeded": "FINISHED", "failed": "FAILED", "cancelled": "KILLED"}[state]
        self._request("runs/update", {
            "run_id": run_id,
            "status": status,
            "end_time": int(time.time() * 1000),
        })
