#!/usr/bin/env bash
set -euo pipefail

home=${HOME:?HOME must be set}
architecture=$(dpkg --print-architecture)
version=$(apt-cache policy quota | awk '/Candidate:/ {print $2}')
if [[ -z $version || $version == '(none)' ]]; then
  printf 'No quota package candidate is available in the configured APT indexes\n' >&2
  exit 1
fi

package_details=$(python3 - "$version" "$architecture" <<'PY'
import subprocess
import sys

version, architecture = sys.argv[1:]
result = subprocess.run(
    ["apt-cache", "show", "quota"], check=True,
    stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True,
)
for paragraph in result.stdout.split("\n\n"):
    fields = {}
    for line in paragraph.splitlines():
        if line and not line[0].isspace() and ": " in line:
            key, value = line.split(": ", 1)
            fields[key] = value
    if fields.get("Version") == version and fields.get("Architecture") == architecture:
        checksum = fields.get("SHA256")
        filename = fields.get("Filename")
        if checksum and filename:
            print(checksum, filename.rsplit("/", 1)[-1])
            break
else:
    raise SystemExit("Could not find the package checksum in the configured APT indexes")
PY
)
expected_sha256=${package_details%% *}
package_name=${package_details#* }
package_dir="$home/.local/state/multiserver/packages/quota-$version"
temporary_root="$home/.local/share/multiserver/tmp"
install_root="$home/.local/opt/quota/$version/root"
package_file="$package_dir/$package_name"

install -d -m 700 "$package_dir" "$temporary_root" "$install_root" "$home/.local/bin"
if [[ ! -f $package_file ]]; then
  (cd "$package_dir" && TMPDIR="$temporary_root" apt-get download "quota=$version")
fi
actual_sha256=$(sha256sum "$package_file" | awk '{print $1}')
if [[ $actual_sha256 != "$expected_sha256" ]]; then
  printf 'Quota package checksum mismatch\n' >&2
  exit 1
fi

dpkg-deb -x "$package_file" "$install_root"
quota_binary="$install_root/usr/bin/quota"
if [[ ! -x $quota_binary ]]; then
  printf 'Quota binary was not found in the extracted package\n' >&2
  exit 1
fi
if ldd "$quota_binary" | grep -q 'not found'; then
  printf 'Quota has a missing runtime library dependency\n' >&2
  exit 1
fi
ln -sfn "$quota_binary" "$home/.local/bin/quota"
"$home/.local/bin/quota" --version >/dev/null
printf 'Installed quota %s for %s at %s/.local/bin/quota\n' "$version" "$architecture" "$home"
printf 'Package SHA-256 %s\n' "$actual_sha256"
