#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  printf 'Usage: %s <server-lan-ipv4> [s3-port]\n' "$0" >&2
  exit 2
fi

bind_address=$1
s3_port=${2:-3900}
version=2.6.0
expected_sha256=c270bd65431ca32f0b0d5df23bab71e3b64a08517fdf9037968f146ed17c51c7
release_url="https://garagehq.deuxfleurs.fr/_releases/v${version}/x86_64-unknown-linux-musl/garage"

python3 - "$bind_address" "$s3_port" <<'PY'
import ipaddress
import sys

address = ipaddress.ip_address(sys.argv[1])
if address.version != 4 or address.is_loopback or address.is_unspecified or address.is_multicast:
    raise SystemExit("bind address must be a non-loopback IPv4 address")
port = int(sys.argv[2])
if not 1 <= port <= 65535:
    raise SystemExit("S3 port must be between 1 and 65535")
PY

home=${HOME:?HOME must be set}
install_dir="$home/.local/opt/multiserver-garage/$version"
config_dir="$home/.config/multiserver-garage"
state_dir="$home/.local/share/multiserver-garage"
binary="$install_dir/garage"

install -d -m 755 "$install_dir" "$home/.local/bin"
install -d -m 700 "$config_dir" "$state_dir/meta" "$state_dir/data" "$state_dir/logs"

if [[ ! -x $binary ]]; then
  temporary=$(mktemp "$install_dir/garage.XXXXXX")
  trap 'rm -f "$temporary"' EXIT
  curl -fL --retry 3 --connect-timeout 15 --max-time 180 "$release_url" -o "$temporary"
  actual_sha256=$(sha256sum "$temporary" | awk '{print $1}')
  if [[ $actual_sha256 != "$expected_sha256" ]]; then
    printf 'Garage release checksum mismatch\n' >&2
    exit 1
  fi
  chmod 755 "$temporary"
  mv "$temporary" "$binary"
  trap - EXIT
fi

actual_sha256=$(sha256sum "$binary" | awk '{print $1}')
if [[ $actual_sha256 != "$expected_sha256" ]]; then
  printf 'Installed Garage binary checksum mismatch\n' >&2
  exit 1
fi
"$binary" --version | grep -F "garage v${version} " >/dev/null
ln -sfn "$binary" "$home/.local/bin/garage"

config_file="$config_dir/garage.toml"
env_file="$config_dir/garage.env"
if [[ ! -e $config_file && ! -e $env_file ]]; then
  python3 - "$bind_address" "$s3_port" <<'PY'
import socket
import sys

address = sys.argv[1]
for requested_port in (int(sys.argv[2]), 3901, 3903):
    with socket.socket() as listener:
        listener.bind((address, requested_port))
PY
  rpc_secret=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
  admin_token=$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')
  metrics_token=$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')
  access_key="GK$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
  secret_key=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
  temporary_config=$(mktemp "$config_dir/garage.toml.XXXXXX")
  temporary_env=$(mktemp "$config_dir/garage.env.XXXXXX")
  cat > "$temporary_config" <<CONFIG
metadata_dir = "$state_dir/meta"
data_dir = "$state_dir/data"
db_engine = "lmdb"
replication_factor = 1
rpc_bind_addr = "$bind_address:3901"
rpc_public_addr = "$bind_address:3901"
rpc_secret = "$rpc_secret"

[s3_api]
api_bind_addr = "$bind_address:$s3_port"
s3_region = "us-east-1"
root_domain = ".s3.researchhub.internal"
public_endpoint = "http://$bind_address:$s3_port"
public_endpoint_path_style = true

[admin]
api_bind_addr = "$bind_address:3903"
admin_token = "$admin_token"
metrics_token = "$metrics_token"
metrics_require_token = true
CONFIG
  cat > "$temporary_env" <<ENV
GARAGE_DEFAULT_ACCESS_KEY="$access_key"
GARAGE_DEFAULT_SECRET_KEY="$secret_key"
GARAGE_DEFAULT_BUCKET="researchhub-weft"
ENV
  chmod 600 "$temporary_config" "$temporary_env"
  mv "$temporary_config" "$config_file"
  mv "$temporary_env" "$env_file"
  trap 'rm -f "$temporary_config" "$temporary_env"' EXIT
else
  if [[ ! -f $config_file || ! -f $env_file ]]; then
    printf 'Both private Garage configuration files must exist together\n' >&2
    exit 1
  fi
  python3 - "$config_file" "$bind_address" "$s3_port" <<'PY'
import re
import sys
from pathlib import Path

text = Path(sys.argv[1]).read_text()
section = re.search(r"(?ms)^\[s3_api\]\s*$(.*?)(?=^\[|\Z)", text)
entry = re.search(r'^api_bind_addr = "([^"]+):(\d+)"$', section.group(1)) if section else None
if not entry or entry.group(1) != sys.argv[2] or entry.group(2) != sys.argv[3]:
    raise SystemExit("Existing Garage config has a different S3 bind address or port")
PY
fi
chmod 600 "$config_file" "$env_file"

script_directory=$(cd -- "$(dirname -- "$0")" && pwd)
install -m 755 "$script_directory/run-garage.sh" "$home/.local/bin/multiserver-garage-run"
install -m 755 "$script_directory/start-garage.sh" "$home/.local/bin/multiserver-garage-start"

cron_line="@reboot $home/.local/bin/multiserver-garage-start # MultiServer Garage"
current_crontab=$(crontab -l 2>/dev/null || true)
if ! printf '%s\n' "$current_crontab" | grep -Fq '# MultiServer Garage'; then
  temporary_crontab=$(mktemp "$state_dir/garage-crontab.XXXXXX")
  trap 'rm -f "$temporary_crontab"' EXIT
  printf '%s\n' "$current_crontab" > "$temporary_crontab"
  printf '%s\n' "$cron_line" >> "$temporary_crontab"
  crontab "$temporary_crontab"
  rm -f "$temporary_crontab"
  trap - EXIT
fi

"$home/.local/bin/multiserver-garage-start"
printf 'Garage %s installed. S3 endpoint: http://%s:%s\n' "$version" "$bind_address" "$s3_port"
printf 'Private config: %s\n' "$config_file"
printf 'Private credentials: %s\n' "$env_file"
