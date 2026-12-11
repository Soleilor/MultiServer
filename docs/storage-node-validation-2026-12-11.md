# Provisional storage node validation

Date: 2026-12-11, Asia/Shanghai

## Candidate

Node 45 (`liq@10.10.0.45`, existing SSH alias `CVAILab45-liq`) is the current provisional central artifact store. It was selected from observed capacity only. Its `/home` filesystem is ext4, 6.5 TB total, approximately 4.6 TB used and 1.79 TB available. The storage user had about 211 million free inodes at inspection. The `quota` utility is not installed and the mount options did not show user quota enforcement. This does not independently establish an administrator-enforced quota or guarantee future capacity.

## Write and transfer probe

MultiServer published a 32 MiB temporary payload through its normal `rsync` path, checked SHA-256 at the destination, fetched it back, and checked SHA-256 again. Observed transfer rates were 18.8 MiB/s upload and 22.5 MiB/s download from the control Mac. A second end-to-end smoke run used `publish`, `verify`, and `fetch` with a small JSON artifact. Both remote smoke artifacts were removed after validation, and the smoke asset row was removed from the local test registry.

The canonical root is `/home/Liq/MultiServer-archive`, owned by `liq:cvlab`, mode 0700. The `runs` and `.staging` directories are also mode 0700. No historical research data has been moved there.

## Remaining storage checks

- No independent backup target has been tested or configured.
- The free-space observation is a filesystem-level snapshot, not reserved capacity.
- Multi-node connectivity to node 45 currently depends on each node's own SSH credentials. A read-only probe from worker nodes did not find non-interactive key access.
- The store is appropriate for selected artifacts only. The full 2.1 TB node 37 project tree cannot fit in the observed 1.79 TB free space.

Until an independent backup is validated, irreplaceable raw data, unique checkpoints and publication results must retain their source copies.
