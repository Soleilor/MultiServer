#!/bin/sh
set -eu

install_dir="${MULTISERVER_WEFT_WRAPPER_DIR:-$HOME/.local/share/multiserver/weft-bin}"
script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
mkdir -p "$install_dir"
install -m 755 "$script_dir/weft-ssh-wrapper.py" "$install_dir/weft-ssh-wrapper.py"
ln -sf weft-ssh-wrapper.py "$install_dir/ssh"
ln -sf weft-ssh-wrapper.py "$install_dir/scp"
printf '%s\n' "$install_dir"
