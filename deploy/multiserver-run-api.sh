#!/usr/bin/env bash
set -euo pipefail
runtime_dir="${HOME}/.local/share/multiserver"
set -a
source "${HOME}/.config/multiserver/credentials.env"
source "${HOME}/.config/multiserver/runtime.env"
set +a
: "${MULTISERVER_API_HOST:?Set MULTISERVER_API_HOST in ~/.config/multiserver/runtime.env}"
export MULTISERVER_CONFIG="${HOME}/.config/multiserver/cluster.json"
export MULTISERVER_API_PORT="${MULTISERVER_API_PORT:-8766}"
export MULTISERVER_SSHPASS_BIN="${HOME}/.local/opt/sshpass-1.06/root/usr/bin/sshpass"
mkdir -p "${runtime_dir}/logs" "${runtime_dir}/tmp"
export TMPDIR="${runtime_dir}/tmp"
while true; do
  "${runtime_dir}/venv/bin/multiserver-api" >>"${runtime_dir}/logs/api.log" 2>&1 || true
  sleep 5
done
