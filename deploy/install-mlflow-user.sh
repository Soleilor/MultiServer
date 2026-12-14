#!/usr/bin/env bash
set -euo pipefail
if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "Usage: $0 <private-server-host> [port]" >&2
  exit 2
fi
server_host="$1"
server_port="${2:-5000}"
if [[ ! "${server_host}" =~ ^[A-Za-z0-9.-]+$ ]]; then
  echo "Server host must be a private IPv4 address or DNS name" >&2
  exit 2
fi
if [[ ! "${server_port}" =~ ^[0-9]+$ ]] || ((server_port < 1 || server_port > 65535)); then
  echo "Port must be between 1 and 65535" >&2
  exit 2
fi
python_bin="${MULTISERVER_PYTHON:-$(command -v python3)}"
if ! "${python_bin}" -c 'import sys; raise SystemExit(sys.version_info < (3, 10))'; then
  echo "MLflow requires Python 3.10 or newer" >&2
  exit 1
fi
runtime_dir="${HOME}/.local/share/multiserver-mlflow"
config_dir="${HOME}/.config/multiserver"
mkdir -p "${runtime_dir}" "${config_dir}"
if [[ ! -x "${runtime_dir}/venv/bin/mlflow" ]]; then
  "${python_bin}" -m venv "${runtime_dir}/venv"
  "${runtime_dir}/venv/bin/python" -m pip --disable-pip-version-check install "mlflow==3.18.1"
fi
if [[ ! -e "${config_dir}/mlflow.env" ]]; then
  umask 077
  cat > "${config_dir}/mlflow.env" <<CONFIG
MLFLOW_SERVER_HOST=${server_host}
MLFLOW_SERVER_PORT=${server_port}
MLFLOW_SERVER_ALLOWED_HOSTS=${server_host}:${server_port}
MLFLOW_SERVER_DATABASE=${runtime_dir}/backend/mlflow.db
MLFLOW_SERVER_ARTIFACTS=${runtime_dir}/artifacts
CONFIG
fi
chmod 600 "${config_dir}/mlflow.env"
printf 'Installed MLflow %s\n' "$("${runtime_dir}/venv/bin/mlflow" --version)"
printf 'Config: %s\n' "${config_dir}/mlflow.env"
printf 'Start with: tmux -L multiserver new-session -d -s mlflow %q\n' "${HOME}/.local/share/multiserver/source/deploy/multiserver-run-mlflow.sh"
