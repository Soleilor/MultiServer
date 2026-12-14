#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  printf 'Usage: %s <ssh-host-alias> [archive-root]\n' "$0" >&2
  exit 2
fi

ssh_host=$1
archive_root=${2:-/home/Liq/Code/ResearchHub-archive/MultiServer/docs}
if [[ ! $ssh_host =~ ^[A-Za-z0-9_.-]+$ ]]; then
  printf 'SSH host must be an alias or hostname without shell metacharacters\n' >&2
  exit 2
fi
if [[ ! $archive_root =~ ^/[A-Za-z0-9._/-]+$ ]]; then
  printf 'Archive root must be an absolute path using letters, digits, dots, underscores, slashes or hyphens\n' >&2
  exit 2
fi

repo_root=$(cd -- "$(dirname -- "$0")/.." && pwd)
date_part=$(date +%Y-%m-%d)
time_part=$(date +%H%M%S)
target="$archive_root/$date_part/$time_part"
state_root="${XDG_STATE_HOME:-$HOME/.local/state}/multiserver/doc-archive"
mkdir -p "$state_root"
stage=$(mktemp -d "$state_root/snapshot.XXXXXX")
trap 'rm -rf "$stage"' EXIT

snapshot="$stage/snapshot"
mkdir -p "$snapshot"
cd "$repo_root"
while IFS= read -r -d '' source_file; do
  mkdir -p "$snapshot/$(dirname "$source_file")"
  cp -p "$source_file" "$snapshot/$source_file"
done < <(find . \
  -type d \( -name .git -o -name .venv -o -name node_modules -o -name __pycache__ -o -name '*.egg-info' \) -prune -o \
  -type f \( -iname '*.md' -o -iname '*.rst' -o -iname '*.adoc' -o -iname '*.txt' \) -print0)

file_count=$(find "$snapshot" -type f | wc -l | tr -d ' ')
if [[ $file_count -eq 0 ]]; then
  printf 'No project documents were found\n' >&2
  exit 1
fi
(
  cd "$snapshot"
  find . -type f -print0 | while IFS= read -r -d '' file; do
    shasum -a 256 "$file"
  done
) > "$stage/MANIFEST.sha256"
cp "$stage/MANIFEST.sha256" "$snapshot/MANIFEST.sha256"

ssh "$ssh_host" "mkdir -p '$target'"
rsync -a -- "$snapshot/" "$ssh_host:$target/"
ssh "$ssh_host" "cd '$target' && sha256sum -c MANIFEST.sha256"
printf 'Archived %s documents to %s:%s\n' "$file_count" "$ssh_host" "$target"
