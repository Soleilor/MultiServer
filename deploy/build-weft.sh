#!/bin/sh
set -eu

weft_commit=9e574b66fccd4d7bb9d6b2d80ec390386725d11a
weft_repository="${MULTISERVER_WEFT_REPOSITORY:-https://github.com/osteele/weft.git}"
output="${MULTISERVER_WEFT_OUTPUT:-$HOME/.local/bin/weft}"
script_directory=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
work_directory=$(mktemp -d "${TMPDIR:-/tmp}/multiserver-weft-build.XXXXXX")
trap 'rm -rf "$work_directory"' EXIT HUP INT TERM

if ! command -v git >/dev/null 2>&1; then
    echo "git is required to build Weft" >&2
    exit 1
fi
if ! command -v go >/dev/null 2>&1; then
    echo "Go 1.27.1 or newer is required to build the pinned Weft revision" >&2
    exit 1
fi

output_directory=$(dirname "$output")
mkdir -p "$output_directory"
output_directory=$(CDPATH= cd -- "$output_directory" && pwd)
output="$output_directory/$(basename "$output")"
git -C "$work_directory" init -q
git -C "$work_directory" remote add origin "$weft_repository"
git -C "$work_directory" fetch --depth 1 origin "$weft_commit"
git -C "$work_directory" checkout --detach FETCH_HEAD
actual_commit=$(git -C "$work_directory" rev-parse HEAD)
if [ "$actual_commit" != "$weft_commit" ]; then
    echo "Fetched Weft revision does not match the pinned commit" >&2
    exit 1
fi
git -C "$work_directory" apply --check "$script_directory/patches/weft-s3-compatible-endpoint.patch"
git -C "$work_directory" apply "$script_directory/patches/weft-s3-compatible-endpoint.patch"
(
    cd "$work_directory"
    CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o "$output" .
)
printf 'Built Weft %s at %s\n' "$actual_commit" "$output"
