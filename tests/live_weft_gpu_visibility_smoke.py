"""Verify one Weft job sees exactly its ResearchHub-reserved GPU."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import shutil
import textwrap
import time
import uuid

from live_weft_api_smoke import dispatch_asgi, temporary_config, temporary_project
from multiserver.api import create_app
from multiserver.assets import AssetRegistry
from multiserver.jobs import JobQueue


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=os.environ.get("MULTISERVER_CONFIG"))
    parser.add_argument("--node-id", default="37")
    parser.add_argument("--weft-host", required=True)
    parser.add_argument("--weft-binary", type=Path, required=True)
    parser.add_argument("--profile-root", type=Path, required=True)
    parser.add_argument("--ssh-wrapper-dir", type=Path, required=True)
    parser.add_argument("--sshpass-bin", type=Path, required=True)
    parser.add_argument("--timeout-seconds", type=int, default=180)
    return parser.parse_args()


GPU_PROBE = textwrap.dedent("""
    import ctypes
    import json
    import os
    import subprocess

    report = {"cuda_visible_devices": os.environ.get("CUDA_VISIBLE_DEVICES")}
    try:
        cuda = ctypes.CDLL("libcudart.so.11.0")
        count = ctypes.c_int(-1)
        result = cuda.cudaGetDeviceCount(ctypes.byref(count))
        report["cuda_error_code"] = result
        if result == 0:
            report["device_count"] = count.value
            if count.value:
                bus_id = ctypes.create_string_buffer(32)
                result = cuda.cudaDeviceGetPCIBusId(bus_id, len(bus_id), 0)
                report["bus_query_error_code"] = result
                if result == 0:
                    report["runtime_pci_bus_id"] = bus_id.value.decode("ascii")
        output = subprocess.check_output([
            "nvidia-smi", "--query-gpu=index,pci.bus_id",
            "--format=csv,noheader,nounits",
        ], universal_newlines=True)
        report["physical_gpus"] = [
            [part.strip() for part in line.split(",", 1)]
            for line in output.splitlines() if line.strip()
        ]
    except Exception as error:
        report["probe_error"] = str(error)
    with open("gpu-visibility.json", "w") as stream:
        json.dump(report, stream, sort_keys=True)
    print(json.dumps(report, sort_keys=True))
""").strip()


def normalize_bus_id(value):
    return ":".join(value.lower().split(":")[-2:])


async def run(args):
    if not os.environ.get("MULTISERVER_SSH_PASSWORD"):
        raise ValueError("MULTISERVER_SSH_PASSWORD must be loaded from the private runtime environment")
    if args.timeout_seconds < 30:
        raise ValueError("--timeout-seconds must be at least 30")

    root = (
        Path.home() / ".local/state/multiserver/weft-gpu-visibility-smoke"
        / (time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8])
    )
    root.mkdir(parents=True, mode=0o700)
    project = root / "project"
    temporary_project(project)
    config, config_path = temporary_config(args, root)
    app = create_app(config_path)
    project_id = "multiserver-weft-gpu-visibility-" + root.name[-8:]

    job_id = None
    try:
        submitted = await dispatch_asgi(app, "POST", "/api/jobs", {
            "name": "weft-gpu-visibility-smoke",
            "command": ["python3", "-c", GPU_PROBE],
            "working_directory": str(project),
            "project": project_id,
            "outputs": ["gpu-visibility.json"],
            "resources": {
                "gpu_count": 1, "cpu_count": 1, "ram_mib": 256,
                "node_restrictions": [args.node_id],
            },
        })
        job_id = submitted["job_id"]
        started = await dispatch_asgi(app, "POST", "/api/jobs/run-next")
        if (
            started.get("job_id") != job_id
            or started.get("state") != "running"
            or started.get("execution_backend") != "weft"
        ):
            raise RuntimeError("ResearchHub did not start the isolated GPU task through Weft")
        reservation = JobQueue(config["task_database"]).reservation(job_id)
        reserved = reservation["gpu_indices"] if reservation else []
        if len(reserved) != 1:
            raise RuntimeError("ResearchHub did not reserve exactly one GPU: " + json.dumps(reserved))

        deadline = time.monotonic() + args.timeout_seconds
        while time.monotonic() < deadline:
            job = await dispatch_asgi(app, "GET", "/api/jobs/" + job_id)
            if job["state"] in ("failed", "cancelled"):
                raise RuntimeError("Weft GPU probe ended " + job["state"] + ": " + str(job.get("error")))
            if job["state"] == "succeeded" and job.get("artifact_archive_status") == "uploaded":
                break
            await asyncio.sleep(1)
        else:
            raise TimeoutError("Weft GPU probe did not archive before the timeout")

        records = AssetRegistry(config["task_database"]).search(
            project_id=project_id, experiment_id="job-" + job_id,
        )
        if len(records) != 1:
            raise RuntimeError("Expected one archived GPU visibility report")
        asset = records[0]
        report_path = Path(asset["canonical_path"])
        report = json.loads(report_path.read_text(encoding="utf-8"))
        visible = [int(value) for value in (report.get("cuda_visible_devices") or "").split(",") if value]
        if visible != reserved:
            raise RuntimeError(
                f"CUDA_VISIBLE_DEVICES {visible} differs from reserved GPUs {reserved}"
            )
        if report.get("cuda_error_code") != 0 or report.get("device_count") != 1:
            raise RuntimeError("CUDA Runtime did not expose exactly one device: " + json.dumps(report))
        physical = dict(report.get("physical_gpus", []))
        expected_bus = physical.get(str(reserved[0]))
        actual_bus = report.get("runtime_pci_bus_id")
        if not expected_bus or not actual_bus or normalize_bus_id(expected_bus) != normalize_bus_id(actual_bus):
            raise RuntimeError(
                f"CUDA runtime PCI device {actual_bus!r} differs from reserved GPU "
                f"{reserved[0]} at {expected_bus!r}"
            )
        if asset["verification_status"] != "verified" or not AssetRegistry.checksum(report_path) == asset["sha256"]:
            raise RuntimeError("Archived GPU visibility report failed registry checksum verification")

        print(json.dumps({
            "job_id": job_id,
            "backend_job_id": job.get("backend_job_id"),
            "node_id": job.get("assigned_node"),
            "reserved_gpu_indices": reserved,
            "cuda_visible_devices": report["cuda_visible_devices"],
            "cuda_device_count": report["device_count"],
            "runtime_pci_bus_id": actual_bus,
            "expected_pci_bus_id": expected_bus,
            "asset_sha256": asset["sha256"],
            "artifact_archive_status": job["artifact_archive_status"],
        }, sort_keys=True))
    except Exception:
        if job_id:
            try:
                current = await dispatch_asgi(app, "GET", "/api/jobs/" + job_id)
                if current["state"] in ("queued", "running"):
                    await dispatch_asgi(app, "POST", "/api/jobs/" + job_id + "/cancel")
                    cancel_deadline = time.monotonic() + 45
                    while time.monotonic() < cancel_deadline:
                        current = await dispatch_asgi(app, "GET", "/api/jobs/" + job_id)
                        if current["state"] not in ("queued", "running"):
                            break
                        await asyncio.sleep(1)
                    if current["state"] in ("queued", "running"):
                        print("SMOKE_CANCEL_PENDING=" + job_id)
            except Exception as cleanup_error:
                print("SMOKE_CANCEL_ERROR=" + str(cleanup_error))
        print("ISOLATED_SMOKE_STATE=" + str(root))
        raise
    else:
        shutil.rmtree(root)
        print("SMOKE_TEMP_CLEANED")


def main():
    asyncio.run(run(parse_args()))


if __name__ == "__main__":
    main()
