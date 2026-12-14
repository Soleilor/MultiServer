# MultiServer documentation and Garage on node 37

Node 37 is the archive destination for all project documentation. The editable source remains the MultiServer Git checkout. From its root, run `deploy/archive-docs-to-37.sh <ssh-host-alias>` after creating or editing documentation. The script gathers Markdown, RST, AsciiDoc and TXT files, keeps their repository-relative paths, creates a new date-and-time snapshot under `/home/Liq/Code/ResearchHub-archive/MultiServer/docs/`, and checks the SHA-256 manifest on node 37. It transfers files from the current repository directly to node 37. It does not pull data from other servers through the local machine.

The documentation archive is separate from FRB experiment data and is not part of the ResearchHub artifact registry. The dated archive filesystem was observed mounted at `/home` with 943 GiB free on 2026-12-13. Capacity changes over time, so check it before adding large files.

## Garage

Node 37 also runs the optional Weft S3-compatible store as the `liq` user. Garage 2.6.0 runs in single-node mode. Its data and metadata are under `~/.local/share/multiserver-garage/`, its private configuration and generated keys are under `~/.config/multiserver-garage/`, and its logs are under the user data directory. Private configuration files use mode 0600. Data is on `/home`; the service and its temporary directory use home-directory storage, not SSD paths.

The S3 API binds to the configured node LAN address on port 3900. Garage RPC uses port 3901 and the admin API uses port 3903. The Weft profile on node 45 uses bucket `researchhub-weft`. The endpoint and keys are private deployment settings and must not be committed.

Install or repair the user-level deployment from the repository root with the node 37 LAN address: `deploy/install-garage-user.sh <node37-lan-ipv4> 3900`. The script pins and verifies Garage 2.6.0, writes mode-0600 credentials, starts the service in tmux and adds a user crontab entry for reboot startup without replacing existing entries. The start and run commands are `~/.local/bin/multiserver-garage-start` and `~/.local/bin/multiserver-garage-run`.

Garage reported a healthy node on 2026-12-13 with about 942 GiB available to its data store. Its `replication_factor = 1` and single-node mode provide no data replication. Keep this endpoint for Weft source staging and the tested artifact path until a separate backup/replication design is established.


## Quota inspection

The user-space `quota` CLI is installed at `~/.local/bin/quota`. On node 37, the verified Ubuntu 18.04 package is `4.04-2ubuntu0.1`. The command reports that `/home` has no quota enabled. Its ext4 mount options do not include quota configuration, and the filesystem root has no quota database files. The installer adds only the user-owned executable and package files. It does not change filesystem settings. See [`storage-quota.md`](storage-quota.md) for the six-node result.
