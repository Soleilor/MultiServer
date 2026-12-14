#!/usr/bin/env bash
set -euo pipefail

version=1.27.1
archive_name="go${version}.linux-amd64.tar.gz"
release_url="https://go.dev/dl/${archive_name}"
expected_sha256=63d339f0da5ab53635a56f2490a7984dfe12dfcff22ad749f63edaf590168445
home=${HOME:?HOME must be set}
parent="$home/.local/opt/go"
install_dir="$parent/$version"

install -d -m 755 "$parent" "$home/.local/bin"
if [[ ! -x $install_dir/bin/go ]]; then
  archive=$(mktemp "$parent/${archive_name}.XXXXXX")
  temporary_dir=$(mktemp -d "$parent/go-${version}.XXXXXX")
  trap 'rm -f "$archive"; rm -rf "$temporary_dir"' EXIT
  curl -fL --retry 3 --connect-timeout 15 --max-time 180 "$release_url" -o "$archive"
  actual_sha256=$(sha256sum "$archive" | awk '{print $1}')
  if [[ $actual_sha256 != "$expected_sha256" ]]; then
    printf 'Go release checksum mismatch\n' >&2
    exit 1
  fi
  tar -xzf "$archive" --strip-components=1 -C "$temporary_dir"
  if ! "$temporary_dir/bin/go" version | grep -F "go${version} " >/dev/null; then
    printf 'Downloaded Go version does not match the pin\n' >&2
    exit 1
  fi
  mv "$temporary_dir" "$install_dir"
  rm -f "$archive"
  trap - EXIT
fi
"$install_dir/bin/go" version | grep -F "go${version} " >/dev/null
ln -sfn "$install_dir/bin/go" "$home/.local/bin/go"
ln -sfn "$install_dir/bin/gofmt" "$home/.local/bin/gofmt"
printf 'Go %s installed at %s\n' "$version" "$install_dir"
