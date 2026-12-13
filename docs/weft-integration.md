# Weft execution backend

MultiServer can delegate execution to a pinned Weft CLI while keeping the ResearchHub SQLite queue as the submission record and artifact registry as the durable archive. SSH remains the default backend. Select Weft only after installing and configuring its per-user host agents on the control node and worker nodes.

The adapter sends the selected ResearchHub node, resource request, exact GPU indices, mapped named asset inputs, output allowlist, and an idempotency key. The Weft source snapshot and returned source pin are associated with the ResearchHub job. ResearchHub polls status, routes cancellation and log requests, retrieves declared outputs with `weft artifact get`, verifies the files during archive publication, and records the archive result in its own registry.

The pinned upstream Weft revision requires object storage when `weft run` pins a source snapshot. `--no-sync` skips immediate on-prem synchronization but does not skip source snapshot upload. MultiServer's build script now applies `patches/weft-s3-compatible-endpoint.patch` to the pinned revision. The patch adds an optional S3-compatible endpoint to the Weft R2 configuration, uses path-style requests and the `us-east-1` signing region for custom endpoints, and configures each worker's rclone remote from the same settings. With this patched build, source snapshots can use an on-prem S3-compatible store. The endpoint and bucket must be reachable from both the node 45 control process and every enabled Weft worker.

Configure the store under `[vastai.r2]` in Weft's isolated `config.toml`:

```toml
[vastai.r2]
endpoint = "http://10.10.0.37:9000"
access_key_id = "<store access key>"
secret_access_key = "<store secret key>"
bucket = "researchhub"
```

`account_id` may remain empty when `endpoint` is set. Keep the credentials in Weft's private configuration and ensure the bucket already exists. The example endpoint and bucket are placeholders. The active node 45 deployment has not been configured with an S3-compatible store, and the patched binary has not yet been built or used for a source-pin smoke run. A read-only check of node 37 on 2026-12-13 found no MinIO, MinIO client, or rclone executable, no listener on ports 9000, 9001, or 9100, and about 943 GB free on the archive filesystem. An S3-compatible service still needs to be selected and deployed before the smoke run.

The adapter targets upstream Weft commit `9e574b66fccd4d7bb9d6b2d80ec390386725d11a`, which has no published release tag. Build the pinned, patched binary with `deploy/build-weft.sh`. The script verifies the fetched commit, checks and applies the local patch, then places the binary at `~/.local/bin/weft` by default.

## Control-node setup

Install the reviewed Weft binary in the control user's PATH. Install the password SSH wrappers from the repository with `deploy/install-weft-ssh-wrappers.sh`. The wrapper uses `MULTISERVER_SSH_PASSWORD` and `MULTISERVER_SSHPASS_BIN` from the long-running scheduler process. It does not store credentials on disk. Keep ResearchHub's sshpass path and Weft's wrapper directory in the private cluster configuration.

Configure the Weft CLI under its isolated profile root. It uses `<profile_root>/config/weft` for configuration, `<profile_root>/state/weft` for its job database, and `<profile_root>/cache/weft` for cache data. Do not point its XDG directories at an unrelated Weft installation. Configure each worker with an SSH host alias that uses the existing SSH config's username and address. Weft itself must be able to run its user-space host agent and queue runner without sudo. The adapter does not execute `weft host setup` automatically.

Example private configuration fragment:

```json
{
  "scheduler": {"backend": "weft"},
  "weft": {
    "binary": "/home/liq/.local/bin/weft",
    "profile_root": "/home/liq/.local/share/multiserver/weft-profile",
    "ssh_wrapper_dir": "/home/liq/.local/share/multiserver/weft-bin",
    "sshpass_bin": "/home/liq/.local/opt/sshpass-1.06/root/usr/bin/sshpass",
    "asset_names": {
      "researchhub-asset-id": "researchhub/datasets/asset-name"
    }
  },
  "nodes": {
    "45": {"weft_host": "CVAILab45-liq"}
  }
}
```

Map each ResearchHub input asset ID to a Weft named asset in `weft.asset_names`. Named assets use Weft's R2 backed `asset:` mechanism, so configure Weft's object storage before submitting jobs with ResearchHub inputs. A Weft `checkpoint:` registration only records locality. It does not stage bytes to a worker. The current node 45 deployment has not configured Weft object storage, so input-bearing Weft jobs are not ready for production use yet.

## Readiness limits

This integration is a code path, not a production deployment. It has only been exercised with a mocked CLI receipt. Before enabling it on node 45, the pinned Weft version must be installed there, every configured host must be registered and reachable through the password wrapper, and a temporary-directory pilot must prove source sync, exact GPU visibility, status recovery, cancellation, log retrieval, and output retrieval. The pilot must not use an active research project or historical asset.

Weft source sync sends the project's selected source closure. Large datasets and output directories must be excluded from that closure. ResearchHub assets are passed as Weft named assets, which require Weft's configured R2 store for transfer. ResearchHub's output allowlist remains authoritative for permanent archival. The ResearchHub scheduler retains node and resource reservations, while Weft's host agent also checks its local resources. An unmanaged process can still race the reservation because the SSH and Weft user-space agents do not enforce kernel-level isolation.
