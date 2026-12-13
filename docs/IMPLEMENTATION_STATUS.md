# ResearchHub implementation status

Updated: 2026-12-11 (Asia/Shanghai)
Repository: `Soleilor/MultiServer`, active branch `codex/multiserver-v0`

This document tracks the full ResearchHub objective. The current platform is a usable early control plane, not a complete V1. Status terms describe implementation and evidence, not aspirational plans.

## Milestones

| Area | Status | Evidence and remaining work |
|---|---|---|
| Six-node read-only audit | Complete snapshot | [`server-audit-2026-12-11.md`](server-audit-2026-12-11.md). Refresh before any migration or deletion because capacities and running processes change. |
| Node 45 control plane and storage | Running, provisional | [`deployment-45.md`](deployment-45.md) and [`storage-node-validation-2026-12-11.md`](storage-node-validation-2026-12-11.md). API, scheduler, dashboard and Mihomo run as `liq` user processes. Node 36 is the selected-artifact backup target. Historical data has not been migrated. |
| Cluster telemetry and dashboard | Working, partial | Live API telemetry covers configured hosts, CPU, memory, NVIDIA GPU and disk capacity. Dashboard includes overview, cluster, jobs, assets and storage pages. Historical charts, inode and per-process views, project pages and Codex Gateway page remain incomplete. |
| Persistent jobs and scheduler | Working, partial | SQLite queue, atomic GPU/CPU/RAM/scratch reservations, SSH workers, logs, cancellation, retry, and reconciliation are implemented. Dependencies now gate on upstream success and verified output archival. SSH reservations do not isolate unmanaged processes. Dynamic node management and Slurm backend are absent. |
| Parameter sweeps | Working, initial | Cartesian grids expand to at most 1,000 jobs and submit atomically. CLI, API, MCP, Dashboard and `examples/sweep.example.yaml` support the feature. Sweep records retain a shared ID and parameter values. Sweep-level comparison and richer scheduling controls remain absent. |
| Artifact registry and archive | Working, partial | SQLite provenance, SHA-256 verification, explicit output allowlists, restartable transfer, artifact fetch, pinning, and selected independent backup are implemented. The archive is run-addressed rather than content-addressed. Worker-side automatic input staging and cache leases/reference counts remain absent. |
| Archive retry consistency | Fixed and covered | A retry now completes asset registration and backup verification when the primary run already exists. The regression test covers a failed backup followed by a successful retry. |
| Storage lifecycle | Working, restricted scope | Cleanup scans only configured managed cache roots and creates an exact manifest with checksums, active-reference checks, canonical-copy verification, and audit events. There is no daily 04:00 schedule. Historical project directories are not automatically eligible. |
| MCP and CLI | Working, partial | CLI emits JSON results and supports cluster, jobs, sweeps, assets, experiments, storage cleanup, fetch, publish and verify. MCP exposes cluster, jobs, sweeps, assets, experiment comparison, archive and cleanup tools. A CLI project registry/list command and project-level registry are absent. |
| Codex integration | Partial | `skills/researchhub-operations/SKILL.md` and repository `AGENTS.md` guide use of the platform. A maintained MCP setup example exists in README. A separately installable Codex package and task-submission history page remain absent. |
| Open-source evaluation | Complete as a fit review | [`OPEN_SOURCE_EVALUATION_2026-12-11.md`](OPEN_SOURCE_EVALUATION_2026-12-11.md) compares all eight requested projects from official repositories and documents a Weft pilot gate. Weft is now integrated as an opt-in execution backend in the codebase. |
| Weft execution backend | Adapter implemented, execution blocked by source storage | [`weft-integration.md`](weft-integration.md). The ResearchHub queue stores Weft job IDs and source pins, routes status, cancellation and logs, and retrieves declared outputs. The pinned binary, password SSH wrapper, isolated host inventory and matching agent are installed on node 45. The Weft runner was started with an empty queue, then stopped. A temporary CPU-only submission failed before queue acceptance because Weft requires Cloudflare R2 to pin source snapshots, and no R2 credentials are configured. No production job was submitted and the ResearchHub backend remains SSH. |
| MLflow integration | Not implemented | No MLflow tracking client or import/export path exists. |
| Immutable code revisions and shared projects | Not implemented | Jobs record `git_revision` but workers do not enforce a clean checkout at that revision. Shared code and document synchronization are not provided. |
| Integration and deployment validation | Partial | The current local suite has 51 tests. Live checks have verified all six nodes, a node 37 smoke job, archive round trips, a node 36 backup checksum, password SSH through the Weft wrapper, and Weft agent installation with a stopped empty runner. Weft task execution and failure-injection integration tests remain. |

## Current operating constraints

- REST API and Dashboard intentionally have no account or token login. Any client that can reach `10.10.0.45:8766` can use the API, including write and cleanup operations.
- Mihomo v1.19.34 uses the migrated Clash Verge profile on `10.10.0.45:17890`. The prior node-local config and binary were preserved under user-owned backup paths.
- Node 45 has no configured filesystem quota. Reported free capacity is not reserved capacity.
- Node 36 has about 529 GB available. It is for selected artifacts, not a mirror of node 37's historical archive.
- Server credentials and real inventories remain outside Git.

## Next implementation steps

1. Extend Weft source pinning to use a configurable on-prem S3-compatible endpoint, or implement an equivalent immutable source archive path that does not require Cloudflare R2.
2. Stage ResearchHub input assets by immutable asset ID and checksum, reuse a node-local cache, and provide lease/reference-safe cleanup.
3. Make every job use a verified Git revision or immutable source snapshot, and report dirty or unavailable revisions before launch.
4. Add project and experiment views, historical telemetry and the remaining dashboard pages on top of real API data.
5. Add scheduled cleanup only for configured managed caches, then verify restart, upload failure, backup failure and stale-worker recovery end to end.
