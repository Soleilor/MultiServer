#!/usr/bin/env bash
set -euo pipefail

home=${HOME:?HOME must be set}
config_dir="$home/.config/multiserver-garage"
state_dir="$home/.local/share/multiserver-garage"
mkdir -p "$state_dir/tmp"
export TMPDIR="$state_dir/tmp"

set -a
. "$config_dir/garage.env"
set +a
export GARAGE_CONFIG_FILE="$config_dir/garage.toml"

exec "$home/.local/bin/garage" server --single-node --default-bucket \
  >> "$state_dir/logs/server.log" 2>&1
