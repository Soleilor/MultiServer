#!/usr/bin/env bash
set -euo pipefail
umask 077

runtime_dir="${HOME}/.local/share/multiserver"
config="${MULTISERVER_CONFIG:-${HOME}/.config/multiserver/cluster.json}"
mkdir -p "${runtime_dir}/logs"

# The preview persists its full manifest. Keep the daily log to one summary per run.
"${runtime_dir}/venv/bin/multiserver" --config "$config" storage cleanup --dry-run |
    "${runtime_dir}/venv/bin/python" -c '
import datetime
import json
import sys

plan = json.load(sys.stdin)
print(json.dumps({
    "time": datetime.datetime.now().astimezone().isoformat(),
    "plan_id": plan["plan_id"],
    "candidates": len(plan["candidates"]),
    "candidate_bytes": sum(item["bytes"] for item in plan["candidates"]),
    "skipped": len(plan["skipped"]),
}))
' >> "${runtime_dir}/logs/cleanup-preview.log"
