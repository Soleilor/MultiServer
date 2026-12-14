#!/usr/bin/env bash
set -euo pipefail
runtime_dir="${HOME}/.local/share/multiserver-mlflow"
config_file="${HOME}/.config/multiserver/mlflow.env"
if [[ ! -r "${config_file}" ]]; then
  echo "Missing MLflow server config: ${config_file}" >&2
  exit 1
fi
set -a
source "${config_file}"
set +a
: "${MLFLOW_SERVER_HOST:?Set MLFLOW_SERVER_HOST in ${config_file}}"
MLFLOW_SERVER_PORT="${MLFLOW_SERVER_PORT:-5000}"
MLFLOW_SERVER_ALLOWED_HOSTS="${MLFLOW_SERVER_ALLOWED_HOSTS:-${MLFLOW_SERVER_HOST}:${MLFLOW_SERVER_PORT}}"
MLFLOW_SERVER_DATABASE="${MLFLOW_SERVER_DATABASE:-${runtime_dir}/backend/mlflow.db}"
MLFLOW_SERVER_ARTIFACTS="${MLFLOW_SERVER_ARTIFACTS:-${runtime_dir}/artifacts}"
export NO_PROXY="${MLFLOW_SERVER_HOST},${NO_PROXY:-${no_proxy:-}}"
export no_proxy="${NO_PROXY}"
umask 077
mkdir -p "$(dirname "${MLFLOW_SERVER_DATABASE}")" "${MLFLOW_SERVER_ARTIFACTS}" "${runtime_dir}/logs"
exec "${runtime_dir}/venv/bin/mlflow" server \
  --backend-store-uri "sqlite:///${MLFLOW_SERVER_DATABASE}" \
  --default-artifact-root "file://${MLFLOW_SERVER_ARTIFACTS}" \
  --host "${MLFLOW_SERVER_HOST}" \
  --port "${MLFLOW_SERVER_PORT}" \
  --allowed-hosts "${MLFLOW_SERVER_ALLOWED_HOSTS}"
