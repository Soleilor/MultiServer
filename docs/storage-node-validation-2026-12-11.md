# Provisional storage node validation

Date: 2026-12-11, Asia/Shanghai

## Candidate

Node 45 (`liq@10.10.0.45`, existing SSH alias `CVAILab45-liq`) is the current provisional central artifact store. It was selected from observed capacity only. Its `/home` filesystem is ext4, 6.5 TB total, approximately 4.6 TB used and 1.79 TB available. The storage user had about 211 million free inodes at inspection. The Ubuntu `quota` package was unpacked into `/home/Liq/.local/opt/quota-4.05/root` without root access. `repquota -s /home` reports that `/home` has no quota enabled, so this confirms the filesystem is not reporting an enforced quota. It does not reserve the observed free space or guarantee future capacity.

## Write and transfer probe

MultiServer published a 32 MiB temporary payload through its normal `rsync` path, checked SHA-256 at the destination, fetched it back, and checked SHA-256 again. Observed transfer rates were 18.8 MiB/s upload and 22.5 MiB/s download from the control Mac. A second end-to-end smoke run used `publish`, `verify`, and `fetch` with a small JSON artifact. Both remote smoke artifacts were removed after validation, and the smoke asset row was removed from the local test registry.

The canonical root is `/home/Liq/MultiServer-archive`, owned by `liq:cvlab`, mode 0755. Final `runs` are mode 0755 so other accounts can read archived artifacts. The `.staging` directory is mode 0700 and remains accessible only to `liq`. This lets workers read published artifacts without making the canonical root writable to other accounts. No historical research data has been moved there.

## Remaining storage checks

- The free-space observation is a filesystem-level snapshot, not reserved capacity.
- Multi-node connectivity to node 45 currently depends on each node's own SSH credentials. A read-only probe from worker nodes did not find non-interactive key access.
- The store is appropriate for selected artifacts only. The full 2.1 TB node 37 project tree cannot fit in the observed 1.79 TB free space.

Until an independent backup is validated, irreplaceable raw data, unique checkpoints and publication results must retain their source copies.

## Independent backup node

Node 36 `/home` has about 529 GB available and accepts writes as `liq`. An 8 MiB payload was sent from node 45 to `/home/Liq/MultiServer-backup` and its SHA-256 was verified. The test file was removed. A separate live checkpoint smoke artifact from job `f97815f7-6219-4b98-b13b-a5c2bc37fd38` was found on both node 45 and node 36. The registry SHA-256 matched the primary file and the backup file. MultiServer is configured to back up checkpoint assets and assets marked `critical` or `publication` to this node. It enforces a 100 GiB minimum free-space reserve and marks backup status verified only after the destination checksum matches. Ordinary artifacts are not copied by default.

The full 620 GB historical archive cannot fit on node 36's current free space while respecting that reserve. The backup root is a selected-artifact target, not a full mirror.
