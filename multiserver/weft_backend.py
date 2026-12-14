"""Subprocess adapter for the pinned Weft CLI."""

import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import tempfile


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
        self.home = Path(settings["home"]).expanduser() if settings.get("home") else None
        self.sshpass = settings.get("sshpass_bin") or os.environ.get("MULTISERVER_SSHPASS_BIN")
        self.runner = runner

    def _environment(self):
        environment = os.environ.copy()
        environment["XDG_CONFIG_HOME"] = str(self.config_home)
        environment["XDG_STATE_HOME"] = str(self.state_home)
        if self.home is not None:
            environment["HOME"] = str(self.home)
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
            # Weft defaults to a memory floor, so explicitly disable it.
            arguments.extend(("--gpu-mem", "0"))
        if resources.get("gpu_type"):
            arguments.extend(("--gpu", str(resources["gpu_type"])))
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
        if receipt.get("api_version") != "weft.run.receipt.v1":
            raise RuntimeError("Weft returned an unsupported submission receipt")
        if receipt.get("placement_decision") == "not_accepted" or receipt.get("rejection"):
            raise RuntimeError("Weft rejected the job: " + str(receipt.get("rejection")))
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

    def cleanup_preview(self, host, retention_days):
        if not isinstance(retention_days, int) or isinstance(retention_days, bool) or retention_days < 1:
            raise ValueError("Weft cleanup retention must be at least one day")
        try:
            manifest = json.loads(self._call([
                "researchhub-cleanup", "preview", host,
                "--older-than", str(retention_days),
            ]))
        except json.JSONDecodeError as exc:
            raise RuntimeError("Weft returned an invalid cleanup preview") from exc
        if (
            not isinstance(manifest, dict)
            or manifest.get("api_version") != "weft.researchhub.cleanup.v1"
            or manifest.get("host") != host
            or manifest.get("retention_days") != retention_days
            or not isinstance(manifest.get("cutoff_unix"), int)
            or not isinstance(manifest.get("candidates"), list)
        ):
            raise RuntimeError("Weft cleanup preview does not match the request")
        for candidate in manifest["candidates"]:
            if (
                not isinstance(candidate, dict)
                or candidate.get("host") != host
                or candidate.get("kind") not in ("session", "log")
            ):
                raise RuntimeError("Weft cleanup preview contains an invalid candidate")
        return manifest

    def cleanup_apply(self, host, manifest):
        if (
            not isinstance(manifest, dict)
            or manifest.get("api_version") != "weft.researchhub.cleanup.v1"
            or manifest.get("host") != host
            or not isinstance(manifest.get("candidates"), list)
        ):
            raise ValueError("Invalid Weft cleanup manifest")
        manifest_directory = Path(self.settings.get(
            "cleanup_manifest_dir", self.state_home / "cleanup-manifests",
        )).expanduser()
        manifest_directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(manifest_directory, 0o700)
        temporary_path = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", suffix=".json",
                dir=str(manifest_directory), delete=False,
            ) as stream:
                temporary_path = Path(stream.name)
                os.chmod(temporary_path, 0o600)
                json.dump(manifest, stream, ensure_ascii=False, sort_keys=True)
                stream.write("\n")
            try:
                response = json.loads(self._call([
                    "researchhub-cleanup", "apply", host, str(temporary_path),
                ]))
            except json.JSONDecodeError as exc:
                raise RuntimeError("Weft returned an invalid cleanup receipt") from exc
            if (
                not isinstance(response, dict)
                or response.get("api_version") != "weft.researchhub.cleanup.v1"
                or response.get("host") != host
                or not isinstance(response.get("results"), list)
                or len(response["results"]) != len(manifest["candidates"])
            ):
                raise RuntimeError("Weft cleanup receipt does not match the request")
            expected = manifest["candidates"]
            returned = [item.get("candidate") for item in response["results"] if isinstance(item, dict)]
            if len(returned) != len(expected) or any(candidate not in expected for candidate in returned):
                raise RuntimeError("Weft cleanup receipt contains unexpected candidates")
            return response
        finally:
            if temporary_path is not None:
                temporary_path.unlink(missing_ok=True)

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
