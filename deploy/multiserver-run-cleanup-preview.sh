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

credentials="$HOME/.config/multiserver/credentials.env"
if [[ -r "$credentials" ]]; then
    set -a
    source "$credentials"
    set +a
fi

if [[ -z "${MULTISERVER_SSHPASS_BIN:-}" && -x "$HOME/.local/opt/sshpass-1.06/root/usr/bin/sshpass" ]]; then
    export MULTISERVER_SSHPASS_BIN="$HOME/.local/opt/sshpass-1.06/root/usr/bin/sshpass"
fi

"$runtime_dir/venv/bin/multiserver" --config "$config" storage cache-inventory |
    "$runtime_dir/venv/bin/python" -c '
import json
import os
from pathlib import Path
import sys
import tempfile

report = json.load(sys.stdin)
target = Path(sys.argv[1])
with tempfile.NamedTemporaryFile(mode="w", dir=target.parent, delete=False) as stream:
    json.dump(report, stream, ensure_ascii=False, indent=2)
    stream.write("\n")
os.replace(stream.name, target)
' "$runtime_dir/logs/worker-cache-inventory.json"
