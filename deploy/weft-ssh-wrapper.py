#!/usr/bin/env python3
"""Allow Weft's non-interactive SSH calls to use the configured SSH password."""

import os
from pathlib import Path
import shutil
import sys

name = Path(sys.argv[0]).name
if name not in {"ssh", "scp"}:
    raise SystemExit("wrapper must be invoked as ssh or scp")

wrapper_directory = str(Path(sys.argv[0]).resolve().parent)
search_path = os.pathsep.join(
    entry for entry in os.environ.get("PATH", "").split(os.pathsep)
    if entry and str(Path(entry).resolve()) != wrapper_directory
)
real_command = shutil.which(name, path=search_path)
if not real_command:
    raise SystemExit(f"Could not locate system {name}")

arguments = sys.argv[1:]
password = os.environ.get("MULTISERVER_SSH_PASSWORD")
if not password:
    os.execv(real_command, [real_command, *arguments])

sshpass = os.environ.get("MULTISERVER_SSHPASS_BIN") or shutil.which("sshpass", path=search_path)
if not sshpass or not Path(sshpass).is_file():
    raise SystemExit("Password SSH requires sshpass")

rewritten = []
index = 0
while index < len(arguments):
    argument = arguments[index]
    if argument == "-o" and index + 1 < len(arguments):
        option = arguments[index + 1]
        if option.lower().startswith("batchmode="):
            index += 2
            continue
        rewritten.extend((argument, option))
        index += 2
        continue
    if argument.startswith("-oBatchMode="):
        index += 1
        continue
    rewritten.append(argument)
    index += 1

authentication_options = [
    "-o", "BatchMode=no",
    "-o", "PreferredAuthentications=password,keyboard-interactive",
    "-o", "PubkeyAuthentication=no",
    "-o", "StrictHostKeyChecking=yes",
]
os.environ["SSHPASS"] = password
os.execv(sshpass, [sshpass, "-e", real_command, *authentication_options, *rewritten])
