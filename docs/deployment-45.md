# MultiServer on node 45

Deployment snapshot: 2026-12-11.

- Control plane, SQLite state and canonical artifact store run as user `liq` on `gpu45`.
- REST API and Dashboard bind to `10.10.0.45:8766`. Port 8765 is occupied by another user's service and was left untouched.
- `/home/Liq/MultiServer-archive` is readable to other accounts and writable only by `liq`. `.staging` remains private to `liq`.
- Private cluster configuration: `/home/Liq/.config/multiserver/cluster.json`, mode 0600.
- Credentials: `/home/Liq/.config/multiserver/credentials.env`, mode 0600. It stores only the Worker SSH password for CLI-to-worker authentication. It is outside Git.
- API and Dashboard do not require account login or bearer tokens, as requested. Any client that can reach `10.10.0.45:8766` can submit, run and cancel jobs.
- Python environment: `/home/Liq/.local/share/multiserver/venv`.
- SSH aliases and host keys for all six workers live in `~/.ssh/config` and `~/.ssh/known_hosts` on node 45. Host keys for 36, 37 and 213 were copied only after matching the control Mac's already-trusted fingerprints. Password authentication is used when key authentication is unavailable.
- `sshpass` 1.06 is unpacked in user space at `~/.local/opt/sshpass-1.06/root/usr/bin/sshpass` because `liq` has no sudo access.

The user systemd manager reports `Linger=no`, and `liq` is not a sudoer. The user systemd units are disabled. The persistent services run in tmux sessions `api` and `scheduler`; `deploy/multiserver-start-tmux.sh` starts them and is installed as an `@reboot` entry in `liq`'s crontab. The server has an active cron daemon. To inspect the sessions, run `tmux -L multiserver ls`. Logs are under `~/.local/share/multiserver/logs/`.

The Dashboard URL is `http://10.10.0.45:8766/`. API routes require bearer tokens. The read and write tokens are in the server's private credentials file and a local copy at `~/.config/multiserver/dashboard.tokens`, mode 0600. The local copy excludes the SSH password. API health and authenticated cluster queries returned all six nodes online. A smoke experiment submitted through the API was assigned to node 37 and completed successfully.

Storage remains provisional. `/home` has roughly 1.79 TB free and reports no quota enabled. No independent backup is configured. Historical data was not moved or deleted.
