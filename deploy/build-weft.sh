#!/bin/sh
set -eu

weft_commit=9e574b66fccd4d7bb9d6b2d80ec390386725d11a
weft_repository="${MULTISERVER_WEFT_REPOSITORY:-https://github.com/osteele/weft.git}"
output="${MULTISERVER_WEFT_OUTPUT:-$HOME/.local/bin/weft}"
build_root="${MULTISERVER_WEFT_BUILD_ROOT:-$HOME/.local/state/multiserver/weft-build}"
agent_cache="${MULTISERVER_WEFT_CACHE_HOME:-${XDG_CACHE_HOME:-$HOME/.cache}}"
script_directory=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)

if ! command -v git >/dev/null 2>&1; then
    echo "git is required to build Weft" >&2
    exit 1
fi
if ! command -v go >/dev/null 2>&1; then
    echo "Go 1.27.1 or newer is required to build the pinned Weft revision" >&2
    exit 1
fi

mkdir -p "$build_root/work" "$build_root/tmp" "$build_root/gocache" "$build_root/gomodcache" "$agent_cache"
work_directory=$(mktemp -d "$build_root/work/pinned-weft.XXXXXX")
trap 'rm -rf "$work_directory"' EXIT HUP INT TERM

export TMPDIR="$build_root/tmp"
export GOCACHE="${MULTISERVER_GO_BUILD_CACHE:-$build_root/gocache}"
export GOMODCACHE="${MULTISERVER_GO_MODULE_CACHE:-$build_root/gomodcache}"
export XDG_CACHE_HOME="$agent_cache"

if ! command -v go >/dev/null 2>&1; then
    echo "Go is unavailable in PATH" >&2
    exit 1
fi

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
git -C "$work_directory" apply --check "$script_directory/patches/weft-cleanup-active-session.patch"
git -C "$work_directory" apply "$script_directory/patches/weft-cleanup-active-session.patch"
git -C "$work_directory" apply --check "$script_directory/patches/weft-researchhub-cleanup-manifest.patch"
git -C "$work_directory" apply "$script_directory/patches/weft-researchhub-cleanup-manifest.patch"
(
    cd "$work_directory"
    gofmt -w cmd/cleanup.go cmd/cleanup_test.go cmd/researchhub_cleanup.go internal/ssh/ssh.go
    go test ./cmd -run 'TestIsFinishedSession|TestIsInteractiveShell|TestResearchHubTerminalStatus|TestResearchHubAllowedLogPath|TestResearchHubCleanupManifestEncodesEmptyCandidatesAsArray'
)

version_helper="$work_directory/.multiserver-agent-version"
mkdir -p "$version_helper"
cat > "$version_helper/main.go" <<'GO'
package main

import (
    "fmt"
    "os"

    "github.com/osteele/weft/internal/agentdeploy"
)

func main() {
    version, err := agentdeploy.LocalAgentSourceVersion()
    if err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
    fmt.Println(version)
}
GO
agent_version=$(cd "$work_directory" && go run ./.multiserver-agent-version)
agent_binary="$agent_cache/weft/builds/$agent_version/linux-amd64/weft-agent"
mkdir -p "$(dirname "$agent_binary")"

output_directory=$(dirname "$output")
mkdir -p "$output_directory"
output_directory=$(CDPATH= cd -- "$output_directory" && pwd)
output="$output_directory/$(basename "$output")"
(
    cd "$work_directory"
    CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o "$output" .
    GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath \
        -ldflags="-s -w -X main.version=$agent_version" \
        -o "$agent_binary" ./cmd/agent
    chmod 755 "$agent_binary"
    "$output" build-agents --targets linux-amd64 --from-source --record-installed-identity
)

agent_identity="$output.agent-version.json"
if [ ! -s "$agent_identity" ]; then
    echo "Weft agent identity metadata was not generated" >&2
    exit 1
fi
printf 'Built Weft %s at %s\n' "$actual_commit" "$output"
printf 'Prepared matching Linux worker agent and identity at %s\n' "$agent_identity"
printf 'Agent version: %s\n' "$agent_version"
printf 'Agent binary: %s\n' "$agent_binary"
