# PES retirement record

Date: December 13, 2026  
Control node: server 37  
Replacement: MultiServer on server 45

## Runtime shutdown

A read-only audit found no PES scheduler process, PES tmux session, PES cron entry, or PES user-systemd unit on server 37. The existing `multiserver-garage` and `weft-queue-default` sessions and FRB storage-queue cron entries were left in place. The PES `pes` and `run-service.sh` launchers now print a retirement notice and exit. Direct execution of `scheduler.py` and `worker.py` is disabled. The FRB repository's `AGENTS.md`, PES README and historical operation guides now direct new jobs to MultiServer.

The current PES database at `/home/Liq/Code/FRB信号检测/data/research_hub/pes_state/experiments.sqlite` and `pes_live_snapshot.sqlite` were byte-identical when inspected. The current task ledger contained 130 `COMPLETED`, 14 `BLOCKED`, 8 `NEEDS_REVIEW`, 1 `NEEDS_IMPLEMENTATION` and 2 `NOT_REQUIRED` tasks, with no queued or running task. Its older copy at `experiment_scheduler/state/experiments.sqlite` had 126 completed tasks and one pending cleanup smoke entry. The current database records that smoke task as completed and points to its archived result. Both ledgers remain available for history.

The pre-retirement source snapshot, current ledger and task-ledger JSON are preserved at `/home/Liq/Code/ResearchHub-archive/MultiServer/retired-pes/2026-12-13/`. `MANIFEST.sha256` verifies the source snapshot, three canonical state files and duplicate-cleanup receipt. The older 528 KiB ledger and 177 MiB `experiment_scheduler/state/archive/` were not removed because the database references that archive and the files include experiment outputs.

## Exact duplicate cleanup

The worker-state tree `/home/Liq/.local/state/pes` contained 71 output files. Twenty-eight had a matching archive file at the same relative path with equal size and nanosecond modification time. Each corresponding attempt was terminal and unlocked, and each file was a single-link regular file. Those 28 worker copies were removed. Their archived copies remain. The receipt records every path and outcome at `/home/Liq/Code/ResearchHub-archive/MultiServer/retired-pes/2026-12-13/worker-output-dedup-cleanup.json`.

The removal reclaimed 8,954,823 logical bytes. Forty-three output files without a matching path, size and timestamp remain in the worker-state tree, along with its task metadata and logs. The remaining scientific files were kept to protect unregistered experiment results.

## Process audit boundary

Server 37 had no live PES execution. Direct SSH process checks found no PES processes on servers 39, 43, 45 or 213. A direct server-37 SSH check to server 36 timed out. The current PES ledger has no running or queued work, so no remote PES task was scheduled there. The live MultiServer snapshot showed high CPU load and GPU memory use on server 36 and four fully utilized GPUs on server 213, with no matching MultiServer queued or running jobs. Those processes were left untouched. No processes were terminated during this retirement.

PES history has not been imported into the MultiServer artifact registry. Scientific tasks left `BLOCKED`, `NEEDS_REVIEW` or `NEEDS_IMPLEMENTATION` remain scientifically unresolved. Future execution should be submitted and tracked through MultiServer.
