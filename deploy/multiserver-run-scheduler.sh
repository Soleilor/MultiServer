#!/usr/bin/env bash
set -euo pipefail
runtime_dir="${HOME}/.local/share/multiserver"
set -a
source "${HOME}/.config/multiserver/credentials.env"
set +a
export MULTISERVER_CONFIG="${HOME}/.config/multiserver/cluster.json"
export MULTISERVER_SSHPASS_BIN="${HOME}/.local/opt/sshpass-1.06/root/usr/bin/sshpass"
export PYTHONUNBUFFERED=1
mkdir -p "${runtime_dir}/logs" "${runtime_dir}/tmp"
export TMPDIR="${runtime_dir}/tmp"
while true; do
  "${runtime_dir}/venv/bin/multiserver" --config "${MULTISERVER_CONFIG}" scheduler run --interval 30 >>"${runtime_dir}/logs/scheduler.log" 2>&1 || true
  sleep 5
done
