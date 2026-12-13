"""Subprocess adapter for the pinned Weft CLI."""

import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess


JOB_ID = re.compile(r"wj[0-9]+\Z")


class WeftBackend:
    def __init__(self, config, password=None, runner=subprocess.run):
        settings = config.get("weft", {})
        self.settings = settings
        self.binary = settings.get("binary", "weft")
        profile_root = Path(settings.get(
            "profile_root", "~/.local/share/multiserver/weft-profile",
        )).expanduser()
        self.config_home = Path(settings.get("config_home", profile_root / "config")).expanduser()
        self.state_home = Path(settings.get("state_home", profile_root / "state")).expanduser()
        self.cache_home = Path(settings.get("cache_home", profile_root / "cache")).expanduser()
        self.wrapper_dir = Path(settings.get("ssh_wrapper_dir", "~/.local/share/multiserver/weft-bin")).expanduser()
        self.password = password
        self.sshpass = settings.get("sshpass_bin") or os.environ.get("MULTISERVER_SSHPASS_BIN")
        self.runner = runner

    def _environment(self):
        environment = os.environ.copy()
        environment["XDG_CONFIG_HOME"] = str(self.config_home)
        environment["XDG_STATE_HOME"] = str(self.state_home)
        environment["XDG_CACHE_HOME"] = str(self.cache_home)
        if self.password:
            if not self.sshpass or not Path(self.sshpass).is_file():
                raise RuntimeError("Weft password SSH requires a configured sshpass executable")
            for wrapper in ("ssh", "scp"):
                if not (self.wrapper_dir / wrapper).is_file():
                    raise RuntimeError("Install the Weft password SSH wrappers with deploy/install-weft-ssh-wrappers.sh")
            environment["MULTISERVER_SSH_PASSWORD"] = self.password
            environment["MULTISERVER_SSHPASS_BIN"] = self.sshpass
        environment["PATH"] = str(self.wrapper_dir) + os.pathsep + environment.get("PATH", "")
        return environment

    def _call(self, arguments, extra_environment=None):
        environment = self._environment()
        if extra_environment:
            environment.update(extra_environment)
        process = self.runner(
            [self.binary, *arguments], check=False, text=True,
            capture_output=True, env=environment,
        )
        if process.returncode:
            detail = process.stderr.strip() or process.stdout.strip()
            raise RuntimeError(f"Weft command failed ({process.returncode}): {detail}")
        return process.stdout

    def submit(self, spec, host, job_id, gpu_indices=None):
        command = spec.get("command")
        if not isinstance(command, list) or not command or any(not isinstance(part, str) for part in command):
            raise ValueError("Weft execution requires a non-empty string-array command")
        working_directory = Path(spec["working_directory"]).expanduser()
        if not working_directory.is_absolute():
            raise ValueError("Weft execution requires an absolute working_directory")
        arguments = [
            "run", "--host", host, "--directory", str(working_directory),
            "--no-wait", "--json",
            "--idempotency-key", "multiserver:" + job_id,
        ]
        resources = spec.get("resources", {})
        if resources.get("gpu_count", 0) > 0:
            arguments.extend(("--gpus", str(resources["gpu_count"])))
        if resources.get("gpu_type"):
            arguments.extend(("--gpu", str(resources["gpu_type"])))
        if resources.get("min_gpu_memory_mib"):
            gpu_memory_gib = (int(resources["min_gpu_memory_mib"]) + 1023) // 1024
            arguments.extend(("--gpu-mem", str(gpu_memory_gib)))
        if gpu_indices:
            selected_devices = ",".join(str(index) for index in gpu_indices)
            arguments.extend(("--env", "CUDA_VISIBLE_DEVICES=" + selected_devices))
        if resources.get("cpu_count", 0) > 0:
            arguments.extend(("--cpu-reserve", str(resources["cpu_count"])))
        if resources.get("ram_mib"):
            arguments.extend(("--cpu-mem", str(max(1, (int(resources["ram_mib"]) + 1023) // 1024))))
        if spec.get("project"):
            arguments.extend(("--project", str(spec["project"])))
        if spec.get("name"):
            arguments.extend(("--message", str(spec["name"])))
        secret_environment = {}
        input_assets = spec.get("inputs", [])
        asset_names = self.settings.get("asset_names", {})
        for asset_id in input_assets:
            asset_name = asset_names.get(asset_id)
            if not asset_name:
                raise ValueError(f"ResearchHub asset {asset_id!r} has no Weft checkpoint mapping")
            arguments.extend(("--input", "asset:" + asset_name))
        for output in spec.get("outputs", []):
            arguments.extend(("--produces", output))
        for key, value in sorted(spec.get("env", {}).items()):
            if re.search(r"(TOKEN|PASSWORD|PASSWD|SECRET|API.?KEY|CREDENTIAL)", key, re.IGNORECASE):
                secret_environment[key] = value
                arguments.extend(("--secret", f"{key}=env:{key}"))
            else:
                arguments.extend(("--env", f"{key}={value}"))
        arguments.append(shlex.join(command))
        try:
            receipt = json.loads(self._call(arguments, secret_environment))
        except json.JSONDecodeError as exc:
            raise RuntimeError("Weft returned an invalid JSON submission receipt") from exc
        if receipt.get("api_version") != "weft.run.receipt.v1" or not receipt.get("accepted_immediately"):
            raise RuntimeError("Weft did not immediately accept the job")
        remote_job_id = receipt.get("job_id")
        if not isinstance(remote_job_id, str) or not JOB_ID.fullmatch(remote_job_id):
            raise RuntimeError("Weft returned an invalid job ID")
        return receipt

    def status(self, remote_job_id):
        self._validate_job_id(remote_job_id)
        try:
            value = json.loads(self._call(["status", remote_job_id, "--json"]))
        except json.JSONDecodeError as exc:
            raise RuntimeError("Weft returned invalid status JSON") from exc
        if isinstance(value, list):
            if len(value) != 1:
                raise RuntimeError("Weft returned an unexpected number of job statuses")
            value = value[0]
        if not isinstance(value, dict) or value.get("job_id") != remote_job_id:
            raise RuntimeError("Weft status response does not match the requested job")
        return value

    def cancel(self, remote_job_id):
        self._validate_job_id(remote_job_id)
        self._call(["cancel", remote_job_id])
        return {"job_id": remote_job_id, "requested": True}

    def logs(self, remote_job_id):
        self._validate_job_id(remote_job_id)
        return self._call(["log", remote_job_id])

    def fetch_artifact(self, remote_job_id, relative_path, destination):
        self._validate_job_id(remote_job_id)
        path = Path(relative_path)
        if path.is_absolute() or ".." in path.parts or not path.parts:
            raise ValueError("Artifact path must be a safe relative path")
        self._call([
            "artifact", "get", remote_job_id, path.as_posix(),
            "--output", str(destination),
        ])
        return Path(destination)

    @staticmethod
    def _validate_job_id(remote_job_id):
        if not isinstance(remote_job_id, str) or not JOB_ID.fullmatch(remote_job_id):
            raise ValueError("Invalid Weft job ID")
