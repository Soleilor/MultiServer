#!/usr/bin/env bash
set -euo pipefail
runtime_dir="${HOME}/.local/share/multiserver"
config_file="${MULTISERVER_MIHOMO_CONFIG:-${HOME}/.config/mihomo/config.yaml}"
binary="${MULTISERVER_MIHOMO_BIN:-${HOME}/.local/bin/mihomo}"
mkdir -p "${runtime_dir}/logs" "${runtime_dir}/tmp"
export TMPDIR="${HOME}/.local/share/multiserver/tmp"
while true; do
  "${binary}" -d "$(dirname "${config_file}")" -f "${config_file}" >>"${runtime_dir}/logs/mihomo.log" 2>&1 || true
  sleep 5
done
