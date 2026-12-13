# MultiServer on node 45

Deployment snapshot: 2026-12-13.

- On 2026-12-13, the clean user-space checkout was fast-forwarded from `c73c9ca` through `6a6e6cf` to `ccb2e47`. The API and scheduler sessions were restarted with no queued or running jobs. Mihomo remained running. The health check passed, the node registry returned six configured servers, and telemetry reported all six online.
- The live node registry was exercised on 2026-12-13 with an empty task queue. Node 36 was disabled through REST, the scheduler logged a reload containing the other five enabled nodes, and REST telemetry omitted node 36. The node was re-enabled through REST, the scheduler logged the six-node configuration, and all six nodes returned online. No task was active before or after the check.

- Control plane, SQLite state and canonical artifact store run as user `liq` on `gpu45`.
- REST API and Dashboard bind to `10.10.0.45:8766`. Port 8765 is occupied by another user's service and was left untouched.
- `/home/Liq/MultiServer-archive` is readable to other accounts and writable only by `liq`. `.staging` remains private to `liq`.
- Private cluster configuration: `/home/Liq/.config/multiserver/cluster.json`, mode 0600.
- Credentials: `/home/Liq/.config/multiserver/credentials.env`, mode 0600. It stores only the Worker SSH password for CLI-to-worker authentication. It is outside Git.
- Python environment: `/home/Liq/.local/share/multiserver/venv`.
- SSH aliases and host keys for all six workers live in `~/.ssh/config` and `~/.ssh/known_hosts` on node 45. Host keys for 36, 37 and 213 were copied only after matching the control Mac's already-trusted fingerprints. Password authentication is used when key authentication is unavailable.
- `sshpass` 1.06 is unpacked in user space at `~/.local/opt/sshpass-1.06/root/usr/bin/sshpass` because `liq` has no sudo access.
- Mihomo v1.19.34 runs as a user-space tmux service. Its private config was migrated from the local Clash Verge profile to `~/.config/mihomo/config.yaml` with mode 0600. The mixed HTTP/SOCKS port is bound to `10.10.0.45:17890` for cluster-side outbound access. No external controller is enabled.

The user systemd manager reports `Linger=no`, and `liq` is not a sudoer. The user systemd units are disabled. The persistent services run in tmux sessions `api`, `scheduler`, and `mihomo`; `deploy/multiserver-start-tmux.sh` starts them and is installed as an `@reboot` entry in `liq`'s crontab. The server has an active cron daemon. To inspect the sessions, run `tmux -L multiserver ls`. Logs are under `~/.local/share/multiserver/logs/`.

The Dashboard URL is `http://10.10.0.45:8766/`. The Dashboard and REST API do not require account login or bearer tokens. Any client that can reach this address can submit, run and cancel jobs, and can access the API operations available to the cluster. The API health endpoint and cluster query returned all six configured nodes online. A smoke experiment submitted through the API was assigned to node 37 and completed successfully.

Storage remains provisional. `/home` has roughly 1.79 TB free and reports no quota enabled. Node 36 is configured as an independent backup target for checkpoints and critical or publication assets, subject to a 100 GiB free-space reserve. Historical data was not moved or deleted.
