#!/usr/bin/env bash
set -euo pipefail

session=multiserver-garage
if tmux has-session -t "$session" 2>/dev/null; then
  exit 0
fi

tmux new-session -d -s "$session" "$HOME/.local/bin/multiserver-garage-run"
