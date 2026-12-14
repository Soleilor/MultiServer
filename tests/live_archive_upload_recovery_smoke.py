"""Verify artifact-transfer failure blocks cleanup and a retry recovers."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import shlex
import shutil
import sys
import time
import uuid
from unittest.mock import patch

from live_weft_api_smoke import dispatch_asgi
from multiserver.api import create_app
from multiserver.assets import AssetRegistry
from multiserver.cli import call_endpoint, refresh_job, run_ssh, transfer as transfer_artifacts
from multiserver.jobs import JobQueue


HOME = Path.home()
DEFAULT_TMPDIR = HOME / ".local" / "share" / "multiserver" / "tmp"
DEFAULT_TMPDIR.mkdir(parents=True, exist_ok=True)
os.environ.setdefault("TMPDIR", str(DEFAULT_TMPDIR))


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=os.environ.get("MULTISERVER_CONFIG"))
    parser.add_argument("--node-id", default="37")
    parser.add_argument("--timeout-seconds", type=int, default=120)
    return parser.parse_args()


def create_isolated_config(production_path, root, node_id, remote_root):
    if production_path is None:
        raise ValueError("Pass --config or set MULTISERVER_CONFIG")
    production = json.loads(production_path.expanduser().read_text(encoding="utf-8"))
    if node_id not in production.get("nodes", {}):
        raise ValueError(f"Node {node_id} is missing from the private cluster config")

    node = dict(production["nodes"][node_id])
    node["enabled"] = True
    node["worker_state_dir"] = str(remote_root / "worker")
    if "/tmp" not in node.get("managed_temporary_roots", []):
        raise ValueError("The worker must explicitly allow /tmp cleanup for this smoke test")

    storage = dict(production["storage"])
    storage.pop("ssh_host", None)
    storage["root"] = str(root / "archive")
    config = {
        "nodes": {node_id: node},
        "scheduler": {"backend": "ssh"},
        "storage": storage,
        "task_database": str(root / "jobs.sqlite3"),
        "artifact_staging_dir": str(root / "archive-staging"),
        "managed_cache_roots": [],
    }
    config_path = root / "cluster.json"
    config_path.write_text(json.dumps(config), encoding="utf-8")
    config_path.chmod(0o600)
    return config, config_path


def remove_remote_smoke_state(node, remote_root, password):
    allowed_parent = HOME / ".local" / "state" / "multiserver" / "archive-upload-smoke"
    if remote_root.parent != allowed_parent or not remote_root.name.startswith("run-"):
        raise ValueError("Refusing to remove a remote path outside the isolated smoke root")
    code = (
        "from pathlib import Path; import shutil; "
        f"p=Path({str(remote_root)!r}); "
        f"parent=Path({str(allowed_parent)!r}); "
        "assert p.parent == parent and p.name.startswith('run-'); "
        "shutil.rmtree(p) if p.exists() else None"
    )
    run_ssh(
        node["ssh_host"], shlex.join(["python3", "-c", code]),
        password=password, timeout=30,
    )


async def run(args):
    if not os.environ.get("MULTISERVER_SSH_PASSWORD"):
        raise ValueError("MULTISERVER_SSH_PASSWORD must be loaded from the private runtime environment")
    sshpass = HOME / ".local" / "opt" / "sshpass-1.06" / "root" / "usr" / "bin" / "sshpass"
    if not os.environ.get("MULTISERVER_SSHPASS_BIN") and sshpass.is_file():
        os.environ["MULTISERVER_SSHPASS_BIN"] = str(sshpass)
    if not os.environ.get("MULTISERVER_SSHPASS_BIN") and shutil.which("sshpass") is None:
        raise ValueError("MULTISERVER_SSHPASS_BIN must point to the installed sshpass binary")
    if args.timeout_seconds < 30:
        raise ValueError("--timeout-seconds must be at least 30")

    run_name = "run-" + time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]
    root = HOME / ".local" / "state" / "multiserver" / "archive-upload-smoke" / run_name
    root.mkdir(parents=True, mode=0o700)
    remote_root = root
    config, config_path = create_isolated_config(
        args.config, root, args.node_id, remote_root,
    )
    app = create_app(config_path)
    queue = JobQueue(config["task_database"])
    node = config["nodes"][args.node_id]
    filename = "multiserver-archive-retry-" + uuid.uuid4().hex + ".json"
    expected = '{"archive_retry_smoke":"ok"}\n'
    project_id = "multiserver-archive-retry-" + run_name[-8:]
    submitted = await dispatch_asgi(app, "POST", "/api/jobs", {
        "name": "archive-upload-failure-recovery-smoke",
        "command": [
            "python3", "-c",
            "from pathlib import Path; "
            f"Path({filename!r}).write_text({expected!r}, encoding='utf-8')",
        ],
        "working_directory": "/tmp",
        "project": project_id,
        "outputs": [filename],
        "resources": {
            "gpu_count": 0,
            "cpu_count": 1,
            "ram_mib": 128,
            "node_restrictions": [args.node_id],
        },
    })
    job_id = submitted["job_id"]
    started = await dispatch_asgi(app, "POST", "/api/jobs/run-next")
    if started.get("job_id") != job_id or started.get("state") != "running":
        raise RuntimeError("The isolated API did not start the SSH Worker task")
    if started.get("assigned_node") != args.node_id:
        raise RuntimeError("The task was assigned outside the requested Worker")

    deadline = time.monotonic() + args.timeout_seconds
    failed_archive = None
    staging_paths = []
    archive_upload_targets = []
    original_interruption_injected = False

    def capture_endpoint(host, operation, password=None, timeout=25, **data):
        result = call_endpoint(
            host, operation, password=password, timeout=timeout, **data,
        )
        if operation == "prepare":
            staging_paths.append(Path(result))
        return result

    def interrupt_first_storage_upload(
        source, target, *, host=None, upload=False, resume=False, password=None,
    ):
        nonlocal original_interruption_injected
        if host is None and upload:
            archive_upload_targets.append(Path(target).parent)
            if not original_interruption_injected:
                original_interruption_injected = True
                raise OSError("injected one-time archive staging transfer interruption")
        return transfer_artifacts(
            source, target, host=host, upload=upload, resume=resume, password=password,
        )

    while time.monotonic() < deadline:
        with patch("multiserver.cli.call_endpoint", side_effect=capture_endpoint), patch(
            "multiserver.cli.transfer", side_effect=interrupt_first_storage_upload,
        ):
            job = refresh_job(
                config, queue, queue.get(job_id),
                password=os.environ["MULTISERVER_SSH_PASSWORD"],
            )
        if job["state"] in ("failed", "cancelled"):
            raise RuntimeError("The Worker task failed before archive recovery")
        if job["artifact_archive_status"] == "failed":
            failed_archive = job
            break
        time.sleep(1)
    if failed_archive is None:
        raise TimeoutError("The injected artifact-transfer failure was not observed")
    if failed_archive["cleanup_status"] != "pending":
        raise RuntimeError("Cleanup advanced after the archive transfer failed")
    if not staging_paths or not archive_upload_targets:
        raise RuntimeError("The failure did not reach the archive staging upload")
    failed_stage = staging_paths[-1]
    if failed_stage != archive_upload_targets[-1] or not (failed_stage / ".expected.json").is_file():
        raise RuntimeError("The failed upload did not preserve its staged archive manifest")

    remote_output = call_endpoint(
        node["ssh_host"], "inspect_job_output",
        password=os.environ["MULTISERVER_SSH_PASSWORD"],
        working_directory="/tmp", relative_path=filename,
    )
    if remote_output["size_bytes"] != len(expected.encode("utf-8")):
        raise RuntimeError("The Worker result changed during the failed archive attempt")

    with patch("multiserver.cli.call_endpoint", side_effect=capture_endpoint):
        recovered = refresh_job(
            config, queue, queue.get(job_id),
            password=os.environ["MULTISERVER_SSH_PASSWORD"],
        )
    if len(staging_paths) < 2 or staging_paths[-1] != failed_stage:
        raise RuntimeError("The retry did not reuse the interrupted archive staging directory")
    if failed_stage.exists():
        raise RuntimeError("The committed archive left its staging directory behind")
    staging_run_parent = root / "archive" / ".staging" / ("job-" + job_id)
    if staging_run_parent.exists():
        raise RuntimeError("The committed archive left an empty staging run directory")
    if recovered["artifact_archive_status"] != "uploaded":
        raise RuntimeError("The artifact did not archive after transfer recovery")
    if recovered["cleanup_status"] != "cleaned":
        raise RuntimeError("The Worker output was not cleaned after verified archival")

    records = AssetRegistry(config["task_database"]).search(
        project_id=project_id, experiment_id="job-" + job_id,
    )
    if len(records) != 1:
        raise RuntimeError("Expected one registered result after archive retry")
    record = records[0]
    archived = Path(record["canonical_path"])
    if not archived.is_file() or archived.read_text(encoding="utf-8") != expected:
        raise RuntimeError("The archived result content does not match the Worker output")
    if (
        AssetRegistry.checksum(archived) != record["sha256"]
        or record["verification_status"] != "verified"
    ):
        raise RuntimeError("The recovered archive failed asset checksum verification")
    receipt = recovered.get("cleanup_receipt") or {}
    if receipt.get("deleted_count") != 1:
        raise RuntimeError("The cleanup receipt does not confirm exactly one deleted result")

    remove_remote_smoke_state(
        node, remote_root, os.environ["MULTISERVER_SSH_PASSWORD"],
    )
    result = {
        "job_id": job_id,
        "assigned_node": recovered["assigned_node"],
        "failed_archive_status": failed_archive["artifact_archive_status"],
        "cleanup_after_failure": failed_archive["cleanup_status"],
        "worker_output_retained_after_failure": True,
        "staging_path_reused": True,
        "recovered_archive_status": recovered["artifact_archive_status"],
        "cleanup_after_recovery": recovered["cleanup_status"],
        "asset_size_bytes": record["size_bytes"],
        "asset_sha256": record["sha256"],
        "cleanup_deleted_count": receipt["deleted_count"],
        "isolated_archive_root": str(root / "archive"),
    }
    shutil.rmtree(root)
    print(json.dumps(result, sort_keys=True))
    print("SMOKE_TEMP_CLEANED")


def main():
    asyncio.run(run(parse_args()))


if __name__ == "__main__":
    main()
