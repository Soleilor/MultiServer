#!/usr/bin/env bash
set -euo pipefail
runtime_dir="${HOME}/.local/share/multiserver"
mkdir -p "${runtime_dir}/logs"
if ! tmux -L multiserver has-session -t api 2>/dev/null; then
  tmux -L multiserver new-session -d -s api "${runtime_dir}/source/deploy/multiserver-run-api.sh"
fi
if ! tmux -L multiserver has-session -t scheduler 2>/dev/null; then
  tmux -L multiserver new-session -d -s scheduler "${runtime_dir}/source/deploy/multiserver-run-scheduler.sh"
fi
mihomo_bin="${HOME}/.local/bin/mihomo"
mihomo_config="${HOME}/.config/mihomo/config.yaml"
if [[ -x "${mihomo_bin}" && -f "${mihomo_config}" ]] && ! tmux -L multiserver has-session -t mihomo 2>/dev/null; then
  tmux -L multiserver new-session -d -s mihomo "${runtime_dir}/source/deploy/multiserver-run-mihomo.sh"
fi

mlflow_bin="${HOME}/.local/share/multiserver-mlflow/venv/bin/mlflow"
mlflow_config="${HOME}/.config/multiserver/mlflow.env"
if [[ -x "${mlflow_bin}" && -f "${mlflow_config}" ]] && ! tmux -L multiserver has-session -t mlflow 2>/dev/null; then
  tmux -L multiserver new-session -d -s mlflow "${runtime_dir}/source/deploy/multiserver-run-mlflow.sh"
fi
