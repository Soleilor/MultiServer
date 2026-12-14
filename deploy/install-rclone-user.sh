#!/usr/bin/env bash
set -euo pipefail

version=1.76.1
expected_sha256=76e009a1d5d9325eeec3f9e0f6140c48f7b06a8cc66cec4d8ce8f1024ffa6c31
archive_name="rclone-v${version}-linux-amd64.zip"
release_url="https://github.com/rclone/rclone/releases/download/v${version}/${archive_name}"
home=${HOME:?HOME must be set}
install_dir="$home/.local/opt/rclone/$version"
binary="$install_dir/rclone"

install -d -m 755 "$install_dir" "$home/.local/bin"
if [[ ! -x $binary ]]; then
  archive=$(mktemp "$install_dir/rclone.XXXXXX.zip")
  temporary_binary=$(mktemp "$install_dir/rclone-bin.XXXXXX")
  trap 'rm -f "$archive" "$temporary_binary"' EXIT
  curl -fL --retry 3 --connect-timeout 15 --max-time 180 "$release_url" -o "$archive"
  actual_sha256=$(sha256sum "$archive" | awk '{print $1}')
  if [[ $actual_sha256 != "$expected_sha256" ]]; then
    printf 'rclone release checksum mismatch\n' >&2
    exit 1
  fi
  unzip -p "$archive" "rclone-v${version}-linux-amd64/rclone" > "$temporary_binary"
  chmod 755 "$temporary_binary"
  mv "$temporary_binary" "$binary"
  rm -f "$archive"
  trap - EXIT
fi
"$binary" version | head -1 | grep -F "rclone v${version}" >/dev/null
ln -sfn "$binary" "$home/.local/bin/rclone"
printf 'rclone %s installed at %s\n' "$version" "$binary"
