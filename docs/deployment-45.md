# MultiServer on node 45

Latest deployed code: December 14, 2026, commit `7aa67de`.

## Current deployment

The editable checkout at `/home/Liq/.local/share/multiserver/source` is clean at `7aa67de` on `codex/multiserver-v0`. The Python environment imports the package from that checkout. Before the December 14 placement-preflight update, affected API, CLI, MCP, queue and Dashboard files were backed up at `~/.local/share/multiserver/backups/pre-placement-preflight-20261214/`. Earlier snapshots are retained at `~/.local/share/multiserver/backups/source-pre-c563d6f-20261214/source` and `~/.local/share/multiserver/backups/source-pre-319e93a-20261214/source`. No dependencies changed.

On December 14, 2026, the Dashboard/API and scheduler updates were deployed while the queue had no queued or running jobs. The initial scheduler launch exposed a SQL binding-count error in cleanup retry selection. Commit `319e93a` corrected it, and the scheduler process remained alive on a subsequent check. API health returned `ok`; all eight configured nodes (198, 213, 36, 37, 39, 43, 45 and bed0) reported online. `/api/jobs?limit=1000` returned HTTP 200 in about 0.11 seconds. The cluster endpoint returns the latest cached telemetry immediately and refreshes node telemetry in the background. The live queue contains 93 cancelled, 61 failed and 145 succeeded records, with no queued or running tasks.

The Dashboard job-list routes now read SQLite without performing remote reconciliation. The scheduler owns worker polling and cleanup. Source-input cleanup attempts default to a 15-second timeout, failed attempts wait five minutes before retrying, and each scheduler cycle reconciles all running jobs plus at most one terminal follow-up. The initial rollout recorded five failed source-cache cleanup attempts. After the follow-up fix below, the live database reports no failed source-input cleanup records.

## Job input cache cleanup — December 14, 2026

Commit `dc083c2` was deployed after confirming the production queue had no queued or running jobs. API health returned `ok`, the scheduler stayed active, and the live reconciliation-candidate query completed successfully. Cleanup of a per-job source-input cache no longer starts `fuser` once per file. The scheduler only requests this cleanup before worker launch or after a terminal job state. On node 43, all three affected terminal job records now show `source_input_cleanup_status=cleaned`; their task-specific cache directories are absent. The check found zero `lsof` and zero `fuser` processes. Their removed cache files totaled about 2.50 GiB by the earlier directory-size measurements. Node 43 still reports 91 GiB free on `/home`.

## Worker output cleanup and recovered archive — December 14, 2026

Commit `7aa67de` was deployed with no queued or running jobs. Task output cleanup no longer starts `lsof` or `fuser` for each output file. It still requires a succeeded task, verified archival, no active job references, exact path containment, matching device/inode/size/mtime, single-link ownership, and the archived SHA-256. Node 43 had zero `lsof` and `fuser` processes after cleanup.

The scheduler had marked job `1ff13fa2-bd8f-402a-adcc-3f117807343e`'s declared output paths absent because its command wrote them beneath `/tmp/v43_neighborhood_local16_r3/`. The four files were recovered into archive run `job-1ff13fa2-bd8f-402a-adcc-3f117807343e-path-recovery` on node 37, preserving the declared relative names. The archive manifest and all four registry records were verified. The checkpoint is 399,753,359 bytes and has a verified backup. Exact worker copies were deleted with recorded SHA-256 values; the production job now reports archive `uploaded` and cleanup `cleaned`.

Job `aa31bf92-f8c7-4ea0-9e09-2b274fd6005f` remains incomplete because `v43_runs/e04-l1-pool-v1/preflight/audit.json` is absent at its declared execution path. Seven other files are verified in supplemental run `job-aa31bf92-f8c7-4ea0-9e09-2b274fd6005f-recovered` on node 37, totaling 183,258,430 bytes. The original job's archive status was `uploading` at the latest check.

## Remaining workflow gaps

Commit `34fe1ec` adds `source_workspace` staging through REST, MCP, CLI and the Dashboard. An isolated task from a temporary Git repository on node 37 ran on node 45, observed its pinned commit, archived a declared result with a verified SHA-256, and removed the worker cache. The source directory was confirmed present before its temporary fixture was removed after the run. Node 45's Node.js runtime is too old for the Dashboard script's existing syntax, so JavaScript syntax was checked locally. The live page and API health endpoint were verified after restart.

The private node 45 configuration uses `/home/Liq/MultiServer-archive` as its primary root and node 37 `/home/Liq/Code/ResearchHub-archive/MultiServer/artifacts` as a fallback. Both preserve 300 GiB of free space. At the December 14 recovery, node 45 had about 149 GiB available and node 37 about 999 GiB, so the verified supplemental archive was published to node 37. Existing asset paths were not moved.

## Previous deployment notes before 319e93a

The API health endpoint returned `ok`. Live OpenAPI showed `source_inputs` as a union of an absolute string path or a structured object with required `path` and optional `name` and `node_id`. The Dashboard served the path-only example. API, scheduler, Mihomo and MLflow tmux sessions were present. The API was restarted for the schema-only follow-up while the scheduler session remained running.

At 17:50 CST, four jobs were queued and two were running. Their source-input cleanup markers are pending until those tasks terminate. No terminal source-input cleanup was pending. Node 45 had about 182.7 GB free on `/home`, which contains the canonical artifact root. A read-only `df` check on node 37 reported about 1.0 TB free on `/home`. MultiServer does not yet fail over new artifact publication to node 37 or resolve existing asset paths across multiple archive roots. The scheduler recovery changed the former one-hour cleanup wait to a configurable 60-second timeout and launches feasible queued work before terminal reconciliation. Two older source-cache cleanup records still show SSH timeouts to node 43 after 60 seconds. Their cache removal is unverified. They no longer block scheduling.

The scheduler and API restart preserved queued records. No Worker was running at the pre-restart database check. After recovery the scheduler started queued work; it was not restarted during the later OpenAPI update. A read-only live path-resolution probe through node 45 found the archived README at node 37 and created no queue record. No production task was submitted to test automatic path discovery together with staging, so verification combines that live lookup with the 78 passing targeted local tests, live OpenAPI and Dashboard checks, and the earlier isolated live source-staging smoke from node 37 to bed0.

## Archive capacity failover code — December 14, 2026

Commit `7f7a493` on `codex/multiserver-v0` adds ordered archive roots, per-root live free-space checks, a configurable post-write reserve, resumable publication across configured roots, and path-based routing for existing assets, metric JSON, archive verification and staging previews. The primary target can retain 300 GiB and new runs can fall back to node 37. The archive root `/home/Liq/Code/ResearchHub-archive/MultiServer/artifacts` was created on node 37. At the latest read-only check, node 45 had about 172 GB free on `/home`, node 37 had about 982 GB free, and the queue had seven queued jobs, no running jobs, no pending archive follow-ups, and one pending cleanup follow-up. The implementation is deployed in commit `319e93a`; the live cluster configuration remains unchanged and has no fallback target. The API and scheduler remain running while queued work is present. The full local suite passed 293 tests. A production path-only submit and archive failover check is still outstanding.

## Earlier deployment record — 115ac40

## Historical source-parity checks before the 9f3fa21 rollout

At 16:43 CST on December 14, 2026, a read-only check on node 45 found the editable MultiServer checkout clean at `07c9150`. The installed `multiserver` package imports from that checkout. A fetch through node 45's existing Mihomo listener confirmed GitHub branch `codex/multiserver-v0` at `87a8b92`, four commits ahead of the deployed checkout. Thus the December 14 deployment record for `115ac40` is historical and included in `07c9150`, while later Dashboard input-path and CLI command updates are not deployed. API health returned `ok`, and API and scheduler tmux sessions were present. The last successful job-list request at 16:39 reported one queued job, no running jobs and no pending archive or cleanup follow-ups. A later full job-list read timed out, so the queue must be rechecked immediately before any deployment. No production files, queue records or service processes were changed during this parity check.

At 16:48 CST, a read-only node 45 SQLite query superseded the earlier queue snapshot: 4 jobs were queued, none were running, and one succeeded task had `mlflow_status=pending` alongside an older failed archive record. The REST filtered job list showed the same four queued IDs. Deployment remains deferred until a fresh queue and follow-up check is fully idle; no job was cancelled or modified.

## Scheduler stall diagnosed before the 9f3fa21 rollout

At 17:03 CST, a read-only process and database check found the scheduler waiting over 21 minutes for `sshpass` to complete the `cleanup_source_cache` request to node 43. The call corresponds to a failed terminal task whose source-input cleanup remains pending. No experiment Worker was running, four new jobs were queued, and the latest persisted cluster telemetry was from 16:41. Live telemetry and local `_select_node` evaluation showed node 43 met the queued jobs resource constraints at the configured 50% shared-GPU threshold.

The cleanup call explicitly requested a 3600-second SSH timeout, and the scheduler reconciled this terminal cleanup before trying queued jobs. The local fix changes that timeout to a configurable 60 seconds by default and attempts feasible queued work before terminal reconciliation. The separate process-group timeout handling remains as protection against SSH descendants that outlive a normal timeout. Four focused SSH/source-input tests pass. The full local suite passes 282 tests. At that time the scheduler fix had not yet been deployed. The later deployment and current follow-up state are recorded above.
Deployment snapshot: 2026-12-14. Dated entries below retain their original check dates.

- On 2026-12-13, the clean user-space checkout was fast-forwarded from `c73c9ca` through `6a6e6cf` to `ccb2e47`. The API and scheduler sessions were restarted with no queued or running jobs. Mihomo remained running. The health check passed, the node registry returned six configured servers, and telemetry reported all six online.
- Later on 2026-12-13, project-registry and Worker-cache lifecycle code from the local worktree was synced to the editable source checkout. Before restart, the queue had seven succeeded jobs and no queued or running jobs. The previous module files are backed up under `~/.local/share/multiserver/backups/source-multiserver-20261213-project-registry/`. API and scheduler sessions restarted. Health, project list/detail endpoints, the Dashboard script, and telemetry for all six nodes passed. The checkout's Git HEAD remains `3fa70ef`; the deployed module files are local worktree changes and currently appear as Git modifications.
- The existing daily 04:00 cleanup-preview cron is installed and has logged successful previews on December 12 and 13, 2026. The old log summary counted only control-node cache candidates and may omit Worker cache and failed-job snapshot candidates from its totals. The cron script also loaded SSH credentials after the cleanup preview, so password-only Worker checks could fail. On December 13, 2026, the summary helper and script were corrected to count all three candidate classes and their combined bytes, and to load SSH credentials before contacting Workers. A synthetic summary check and script syntax check passed after deployment, and the deployed script SHA-256 matches the local file. The next scheduled run will produce the first live log with corrected counts and authenticated Worker previews. Cleanup remains manual and requires the exact preview plan confirmation.
- A patched Weft Linux x86_64 binary for upstream commit `9e574b66fccd4d7bb9d6b2d80ec390386725d11a` is installed separately under `~/.local/opt/multiserver-weft/9e574b66fccd4d7bb9d6b2d80ec390386725d11a-s3-compatible-20261213/weft`. Its SHA-256 was checked against the local build. The active Weft configuration and runner were left unchanged.
- The live node registry was exercised on 2026-12-13 with an empty task queue. Node 36 was disabled through REST, the scheduler logged a reload containing the other five enabled nodes, and REST telemetry omitted node 36. The node was re-enabled through REST, the scheduler logged the six-node configuration, and all six nodes returned online. No task was active before or after the check.

- On 2026-12-14, bed0 was added to the private node registry from node 45. It uses SSH alias `bed0`, account `zyz`, port 2222, audit path `/mnt/yanglab-public/zyz/frb`, and the private environment-variable reference `MULTISERVER_SSH_PASSWORD_BED0`. The password itself remains in the mode-0600 credentials file and outside Git. A direct SSH check succeeded. The live API reports bed0 online as hostname `bed0` with eight RTX 3090 GPUs. The project path is on `/mnt/yanglab-public`; no SSD path, worker cache, worker state directory, input fetcher or managed temporary root was configured. No bed0 job was submitted. The scheduler backend remains SSH.
- After registration, `GET /api/health` returned `ok`, live cluster telemetry reported all seven nodes online, and the job list contained 15 succeeded and 3 failed historical jobs with no queued or running jobs. The scheduler log recorded a configuration reload with bed0 enabled.
- The updated Weft cleanup CLI was installed at its versioned user-space path after a successful focused Go test and read-only manifest check. ResearchHub's live cleanup preview returned zero Weft candidates and no preview error. No deletion was applied.
- Later on 2026-12-14, the API gained `POST /api/jobs/{job_id}/archive` for idempotent retry of a succeeded job's declared outputs. The API and MCP changes were staged with SHA-256 verification, and prior source files were backed up under `~/.local/share/multiserver/backups/mcp-archive-retry-20261214/`. The queue had no queued/running jobs or archive follow-ups before restarting only the API. Health and live OpenAPI checks passed. A live REST MCP Gateway call for already archived job `652b7781-7e3f-4827-93b4-7b109ca75b30` returned `succeeded`, `artifact_archive_status=uploaded` and `cleanup_status=not_requested`, with no new transfer or cleanup. The local full suite passed 183 tests.
- Control plane, SQLite state and canonical artifact store run as user `liq` on `gpu45`.
- REST API and Dashboard bind to the address supplied by `~/.config/multiserver/runtime.env` through `MULTISERVER_API_HOST`, with port `8766` by default. The live value is `10.10.0.45`. Port 8765 is occupied by another user's service and was left untouched.
- `/home/Liq/MultiServer-archive` is readable to other accounts and writable only by `liq`. `.staging` remains private to `liq`.
- Private cluster configuration: `/home/Liq/.config/multiserver/cluster.json`, mode 0600.
- Credentials: `/home/Liq/.config/multiserver/credentials.env`, mode 0600. It stores only the Worker SSH password for CLI-to-worker authentication. It is outside Git.
- Python environment: `/home/Liq/.local/share/multiserver/venv`.
- SSH aliases and host keys for the registered workers live in `~/.ssh/config` and `~/.ssh/known_hosts` on node 45. Host keys for 36, 37 and 213 were copied only after matching the control Mac's already-trusted fingerprints. Password authentication is used when key authentication is unavailable.
- `sshpass` 1.06 is unpacked in user space at `~/.local/opt/sshpass-1.06/root/usr/bin/sshpass` because `liq` has no sudo access.
- Mihomo v1.19.34 runs as a user-space tmux service. Its private config was migrated from the local Clash Verge profile to `~/.config/mihomo/config.yaml` with mode 0600. The mixed HTTP/SOCKS port is bound to `10.10.0.45:17890` for cluster-side outbound access. No external controller is enabled.

The user systemd manager reports `Linger=no`, and `liq` is not a sudoer. The user systemd units are disabled. The persistent services run in tmux sessions `api`, `scheduler`, and `mihomo`; `deploy/multiserver-start-tmux.sh` starts them and is installed as an `@reboot` entry in `liq`'s crontab. The server has an active cron daemon. To inspect the sessions, run `tmux -L multiserver ls`. Logs are under `~/.local/share/multiserver/logs/`.

The current Dashboard URL is `http://10.10.0.45:8766/`. Configure the bind host in the private `~/.config/multiserver/runtime.env` file. `deploy/multiserver-runtime.env.example` documents the required variables. Both the tmux runner and user systemd unit read this runtime setting, so the control host address is not embedded in the deploy templates. The Dashboard and REST API do not require account login or bearer tokens. Any client that can reach this address can submit, run and cancel jobs, and can access the API operations available to the cluster. Earlier API and cluster snapshots reported six configured nodes online; the latest December 14 check reported eight registered nodes online. A smoke experiment submitted through the API was assigned to node 37 and completed successfully.

Storage remains provisional. On 2026-12-13, `/home` had about 347 GB free and reports no quota enabled. The current node 45 configuration has no independent backup target. Node 36 was used for an earlier backup smoke check, and the user later chose to keep the central archive on node 45. The user confirmed on 2026-12-13 that historical FRB file consolidation is complete. The historical archive has not been imported into the ResearchHub asset registry.


## MLflow Tracking Server

MLflow 3.18.1 is installed in an isolated Python environment at `~/.local/share/multiserver-mlflow/venv`. Its user-level server binds to `10.10.0.45:5000`, uses `~/.local/share/multiserver-mlflow/backend/mlflow.db` and stores any MLflow artifacts under its separate user directory. It runs in tmux session `mlflow`. The optional startup hook creates that session after reboot when the binary and private config are present. A systemd user unit is also included for hosts with user lingering enabled. The server uses no account login, matching the cluster preference.

The private ResearchHub cluster config points at the Tracking Server and sets `sync_jobs_created_after` to the time of activation, preventing old queue entries from being imported. The MLflow client bypasses system proxies for this internal endpoint. Worker data and job output transfers continue directly between cluster servers.

Live checks confirmed that node 37 can reach the MLflow health endpoint and UI. Three new ResearchHub jobs produced three `FINISHED` MLflow runs. One run contains `metric_sync_accuracy=0.937` and `metric_sync_count=3`. A service outage test made a task sync fail without changing its succeeded job state. Restarting MLflow allowed the same task ID to sync successfully. Nine existing jobs remained outside the configured cutoff.


## Worker input prefetch behavior

On 2026-12-13, the control-plane CLI was updated in the editable source tree and the API and scheduler were restarted with no queued or running ResearchHub jobs. The new behavior rejects launch when a task declares nonresident asset IDs but the selected worker has no `worker_fetch_launcher`. The node 45 API health endpoint returned `ok`, and all six configured nodes remained enabled after restart. A backup of the prior `cli.py` and the new MLflow client module is stored under `~/.local/share/multiserver/backups/source-multiserver-20261213-input-prefetch-fail-closed/`.


## Worker cache leases

The control SQLite schema now includes `cache_leases`, keyed by job and asset. Each active row records worker node, cache path and content digest. The scheduler records leases after verified input prefetch and before worker launch. Job completion, cancellation, or launch failure releases them. Cleanup checks active lease digests when creating and applying a plan. Existing databases receive the table automatically when the updated `JobQueue` initializes. This change has passed local lifecycle and queue tests.


The cache-lease update was deployed on 2026-12-13 after confirming the task queue was idle. The API and scheduler restarted from the editable source tree. The `cache_leases` table appeared in the live task database, `/api/health` returned `ok`, all six nodes were enabled, and no active tasks were present at the post-deployment check. A backup of the prior files is at `~/.local/share/multiserver/backups/source-multiserver-20261213-cache-leases/`. Live asset-prefetch lease creation was validated after rollout with two small node 37 jobs using an existing 157-byte registered asset. The asset was fetched into the default `/home` cache, and its content hash and size matched the registry. A separate ten-second task showed an active lease in the node 45 SQLite database while running, then a released lease after success. Both jobs succeeded, and the queue returned to zero active jobs. The cache copy remains in place. A live cleanup-preview race check has not been run.


## MLflow terminal-state refresh

On 2026-12-13, the scheduler was updated to refresh failed and cancelled jobs when MLflow is configured, so terminal-run synchronization is retried by the resident scheduler. Before restart, the job queue was empty and MLflow was not configured. After restart, `/api/health` returned `ok` and all six nodes remained enabled. The previous CLI source was backed up under `~/.local/share/multiserver/backups/source-multiserver-20261213-mlflow-terminal-sync/`.

## Live asset and lease checks

Job `fd74402e-aebc-4e8c-b1ad-23419b47b969` fetched the registered 157-byte asset `b025a269-88bf-4f8c-ba77-eb093f27b378` onto node 37 and verified its registered SHA-256 in the job command. Job `90d7c2dd-f8f7-48ec-a270-48c9701fcdd6` reused the cache. While it ran, a read-only query showed its lease in `active` state on the node 45 database. After successful completion, the lease state was `released`, and the task log showed `leased-cache-still-readable`. The cache file remains on node 37.


## systemd scheduler template

The optional user-systemd Scheduler unit template was corrected to use the installed `~/.local/share/multiserver/venv`, load the private credentials environment file and set the SSH password-helper path, matching the API unit and tmux deployment. Node 45 continues to use tmux because user lingering is disabled. A local regression test checks the unit paths and required environment entries.


The MLflow outage-retry test left the Tracking Server running after restart, and the tmux startup hook was exercised by removing and recreating only the MLflow session. The temporary worker output was removed from `/tmp` only after its archived copy had a matching size and SHA-256. The verified archive entry and MLflow run remain registered.


## Refreshed service check

On 2026-12-13, the API and MLflow health endpoints both returned `ok`. The `api`, `scheduler`, `mihomo` and `mlflow` tmux sessions were present on node 45. `/home` had 347 GB available. The private cluster configuration remained mode 0600 and listed six nodes. Its audit paths now include only each account home directory. The former `/ssd` entries and node 213 `/data` entry were removed after confirming `/data` is on a full NVMe filesystem. Node 37 had 943 GB available, and the dated documentation archive directory existed.


## Weft object-store smoke check

On 2026-12-13, the patched Weft profile on node 45 reported `weft r2 status: ok` against the user-level Garage service on node 37. Direct Weft job `wj2` fetched its source snapshot and returned a declared artifact. Node 45 fetched the 24-byte artifact and its content and SHA-256 matched the expected value. The previous independent smoke job `wj1` failed due to a malformed newline in its temporary test command. The direct Weft-to-Garage path was followed by the isolated ResearchHub ASGI route test below. Cancellation through the API also passed as Weft job `wj4` and reached the cancelled remote state. At this stage, service-restart reconciliation and outage recovery remained to be validated. A later isolated scheduler-process recovery check is recorded below. See [`weft-integration.md`](weft-integration.md) and [`deployment-37.md`](deployment-37.md).


## User-space temporary files

The API and scheduler now direct `TMPDIR` to `~/.local/share/multiserver/tmp` on `/home`. Output archive staging uses `~/.local/state/multiserver/archive-staging`, configured in the private cluster file. The API and scheduler were restarted with no active jobs, both health and queue checks passed, and their process environments showed the `/home` temporary path. The live cluster view now reports node 37's configured `/home/Liq` path without an SSD path. The MLflow service also uses a temporary directory under its `/home` runtime directory. Keep these locations on `/home` and do not redirect them to `/tmp` or SSD mounts.


## Weft through ResearchHub ASGI routes

On 2026-12-13, the in-process ASGI smoke test submitted a temporary job through `POST /api/jobs`, ran it through `POST /api/jobs/run-next`, and polled `GET /api/jobs/{id}`. ResearchHub job `42540d0e-fce7-4fba-9889-cad7053e62cd` completed as Weft job `wj3` on node 37. Its declared output was fetched into `/home` staging, registered with status `verified`, and matched SHA-256 `fe6b489527fc04efcc467a008b270d7fbc134d8b06fcf81a690062f262850a2a`. The test used an isolated queue and archive and removed its temporary project after verification. It opened no network port and did not change the production scheduler backend.

## Persistent cluster telemetry

On 2026-12-13, six runtime source files were updated from the MultiServer checkout after the node 45 queue showed no queued or running jobs. Previous copies are under `~/.local/share/multiserver/backups/cluster-history-20261213-152455/`. The update adds the `cluster_telemetry` table to the existing SQLite database and samples from the resident scheduler at one-minute intervals. The default retention is 30 days. The settings `telemetry_sample_interval_seconds` and `telemetry_retention_days` can change those defaults in the private cluster configuration.

The API endpoint `GET /api/cluster/history?hours=24` returns downsampled history for all nodes. Add `node_id=37` to select one node. The Cluster Dashboard plots CPU load divided by logical core count, mean GPU utilization, memory use, and `/home` filesystem use over 1 hour, 6 hours, 24 hours or 7 days. CPU load is a load-average measure, not instantaneous CPU utilization.

The deployed API returned `ok`, and its history endpoint returned samples for all six nodes, each online, after restart. Two samples per node were present during the rollout check. The live Dashboard served the updated HTML, JavaScript and CSS. The ResearchHub queue had zero active jobs after deployment. The history table starts empty on rollout and accumulates samples as the resident scheduler runs.

## Task priority scheduling

On 2026-12-13, task priority support was deployed after the queue check reported zero queued or running jobs and 12 total historical jobs. The prior five runtime files and an online SQLite backup are stored at `~/.local/share/multiserver/backups/job-priority-20261213-153541/`. The additive migration added `jobs.priority INTEGER NOT NULL DEFAULT 0`, so existing tasks use priority 0.

Task specifications accept an integer priority from -1000 to 1000. The queue atomically reserves the highest-priority feasible task, keeps submission order for ties, and continues to lower-priority candidates when a higher-priority task cannot currently run. CLI YAML, REST, MCP, parameter sweeps and the Dashboard submission form carry this field.

The node 45 API health check passed after restart. Its OpenAPI schema exposes the bounds, a Boolean priority submission returned HTTP 422 without creating a job, and the live dashboard JavaScript contains the priority display. The task database still had zero queued or running jobs after deployment. The local suite passes 129 tests, including higher-priority ordering, FIFO ties, infeasible-task skipping, bounds and migration of an older database.

## Dashboard job retry controls

On 2026-12-13, the Dashboard was updated to filter queued, running, failed, succeeded and cancelled jobs. Failed and cancelled tasks now show a `重新提交` action that calls the existing retry API, creates a linked attempt and returns the list to the all-jobs view. The current attempt's original priority is preserved.

The three static Dashboard files were backed up at `~/.local/share/multiserver/backups/dashboard-job-retry-20261213-154129/` and synchronized to the editable source tree without restarting the API. Live HTTP reads confirmed both new terminal-state filters, the retry control and mobile filter styling. API health remained `ok`. The full local suite passes 130 tests, including the retry API creating a linked queued attempt.

## Incremental live job logs

On 2026-12-13, `/api/jobs/{job_id}/logs` gained bounded `offset`, `max_bytes` and `tail` parameters. SSH worker logs are read from the requested byte offset. Weft log output is windowed by the API. The Dashboard starts from the last 64 KiB, appends new bytes every two seconds while the job remains running, and stops polling when the dialog closes. The CLI keeps its default last-64-KiB output. The UI labels older content when that initial window was truncated.

The node 45 API was restarted after confirming there were no queued or running jobs. Its health endpoint passed, OpenAPI lists all log cursor parameters, and the live Dashboard script includes the polling behavior. A read-only check on a retained succeeded SSH task returned 26 log bytes at offset 26, and the next offset query returned zero additional bytes while preserving offset 26. Source backups are under `~/.local/share/multiserver/backups/live-job-logs-20261213-154734/`. The local suite passes 132 tests, including endpoint byte-windowing and API offset forwarding.


## Experiment learning curves

On 2026-12-13, the experiment comparison service gained JSON learning-curve extraction. It accepts numeric arrays with implicit steps, objects containing matching `steps` and `values` arrays, or lists of `{step, value}` points. Non-finite and Boolean values are ignored, points are sorted by step, and each metric is limited to 1,000 sampled points. Up to 50 metrics are read from each JSON file. The Dashboard draws a shared-scale comparison for each metric across the selected experiments.

The local test suite passes 134 tests, including malformed point filtering, long-series downsampling and the comparison-query route. Before updating the API, the queue contained 12 succeeded jobs and no queued or running jobs. The old `api.py` is backed up at `~/.local/share/multiserver/backups/experiment-compare-query-20261213-160503/multiserver/api.py`; the curve module and Dashboard assets are backed up at `~/.local/share/multiserver/backups/experiment-curves-20261213-160034/`. The API restarted and returned `{"status":"ok"}`. Its OpenAPI now exposes repeated `experiment_ids` query parameters with no request body. A live comparison returned two historical job records and no errors, although neither job had a metrics JSON asset, so the new chart has not yet plotted real archived curves. The Dashboard served both the curve renderer and its CSS. At rollout, node 45 `/home` showed 346 GB free (95% used).


## Pinned submodule and Git LFS source snapshots

On 2026-12-13, the worker endpoint gained recursive staging for initialized Git submodules and Git LFS v1 payloads. The main repository and every submodule must have a clean working tree and the exact commits recorded by the parent tree. For an LFS pointer, the endpoint reads the materialized working-tree file and verifies its SHA-256 and size before writing it into the snapshot. LFS extension pointers and missing or mismatched payloads are rejected. Failed-snapshot cleanup now checks that each recorded component commit and each staged LFS payload can still be reconstructed.

The updated `endpoint.py` was backed up at `~/.local/share/multiserver/backups/git-snapshot-components-refresh-20261213-163337/multiserver/endpoint.py` and synchronized to the node 45 editable source tree after confirming the API health endpoint and an idle task queue with 12 succeeded jobs. The scheduler and API do not need a restart for this endpoint update because `call_endpoint` reads the endpoint source from disk for each SSH operation. The local suite passes 136 tests.

A synthetic repository on node 37 contained one pinned submodule and one materialized LFS v1 payload. The node 45 controller launched a worker task over direct SSH to node 37. The task read the expected submodule file and verified the LFS payload digest, completed successfully, and removed its source snapshot. The test repository and its generated worker state were then removed after checking the test ownership marker and terminal job state. No experiment files were moved.

## Fair job reconciliation rollout

On 2026-12-13, the scheduler reconciliation update was deployed to node 45 after the queue showed 12 succeeded jobs and no queued or running jobs. The previous `jobs.py` and `cli.py` are backed up at `~/.local/share/multiserver/backups/fair-job-reconciliation-20261213-164711/`. The scheduler restarted successfully and applied the additive `last_reconciled_at` database migration. The API health endpoint returned `ok` after the scheduler restart. Reconciliation now selects running jobs and terminal jobs with pending artifact, source-snapshot or MLflow work, rotates candidates by the oldest reconciliation checkpoint, and records per-job remote errors without stopping the rest of the pass. The local suite passed 141 tests before deployment. At that rollout, project documents were edited in Git and archived to node 37 after each update. The current workflow batches documentation and archives once per day.


## Weft scheduler restart recovery

On 2026-12-13, an isolated ResearchHub Weft task was started on node 37 through the ASGI submission and run-next routes using a separate temporary SQLite queue and archive. While the Weft job was still running, a fresh scheduler process reopened that queue, queried the persisted `backend_job_id`, confirmed the task remained running and stored `last_reconciled_at`. The task completed afterward and ResearchHub fetched and registered its 30-byte output with SHA-256 `fe6b489527fc04efcc467a008b270d7fbc134d8b06fcf81a690062f262850a2a`.
The smoke job was Weft job `wj5`; its isolated state and output directory were removed after registry verification. This verifies scheduler-process recovery for a running Weft task. It does not exercise restarting the deployed API or scheduler service sessions. The updated smoke command is `tests/live_weft_api_smoke.py --reconcile-after-scheduler-restart`.


## Isolated API and scheduler process restart

On 2026-12-13, a ResearchHub job was submitted through an actual Uvicorn process using a private Unix-domain socket and an isolated SQLite queue. With Weft job `wj7` running on node 37, the test stopped the API process, started a fresh scheduler process against the same queue, and then started a fresh API process. The restarted API returned the job as `running` with the same backend job ID. The scheduler reconciled the persisted Weft job; the job subsequently succeeded and its 31-byte output was fetched, SHA-256 verified as `35fa88365a28e425831df1dbf09ac7b47df72ed99921aedb8b282ca8e73459b6`, and registered with status `verified`. The smoke directory was removed after checking the terminal state and asset content. No TCP port was opened, and the resident production API and scheduler tmux sessions and their configuration were left unchanged. The reusable test is `tests/live_weft_process_restart_smoke.py`.


## Post-archive temporary-file cleanup

On December 13, 2026, the SSH worker path gained an explicit `cleanup_paths` allowlist. The worker records device, inode, size and mtime for each declared path at successful exit. After declared outputs are archived and registered, the controller checks active task references, the configured per-node `managed_temporary_roots`, ownership, link count, file identity and open handles before unlinking. When a cleanup target is also an archived output, the worker rechecks its SHA-256 against the canonical asset before deletion. Per-job status, error and receipt are persisted. Failed and cancelled jobs retain their files. Weft jobs now use a terminal-state worker manifest captured after successful archival, then follow these same checks.

The node 45 API and scheduler loaded the updated source after the queue was idle. The node 37 private config now allows `/tmp` for explicitly declared cleanup paths. A unique 26-byte CPU smoke output was archived to the central asset store and automatically removed from node 37 `/tmp`. The first cleanup request found that node 37 uses Python 3.6 and could not accept `subprocess.run(capture_output=...)`; the compatibility fix uses `stdout=PIPE` and `universal_newlines` for `lsof`. The persisted cleanup failure was reconciled through the normal API path, the file was deleted, and the receipt reported one deletion. The earlier task `652b7781-7e3f-4827-93b4-7b109ca75b30` has `cleanup_status=not_requested` because its submitted specification did not include `cleanup_paths`; its temporary file was manually removed during that test. A previous report noted an MLflow metric-sync error for this task, while the current job row reports `mlflow_status=synced` and `mlflow_error=null`. The later cleanup smoke task verified automatic removal for an explicitly declared path. The full local test suite passes 162 tests. The previous runtime source files are backed up under `~/.local/share/multiserver/backups/`, and the private cluster config was backed up beside its original file before adding the node 37 temporary root.


## Local control-node worker operations

On December 13, 2026, the editable node 45 source was updated so registered local nodes without an SSH alias can be refreshed, cancelled, and included in worker-cache and failed-snapshot lifecycle operations. Source backups are under `~/.local/share/multiserver/backups/local-node-cleanup-20261213-191700/`. The API and scheduler were restarted while the queue had no queued or running jobs. API health returned `ok`, and the `api`, `scheduler`, `mihomo` and `mlflow` sessions were present afterward.

The read-only cleanup preview then scanned Worker caches on nodes 37, 43 and 45. Nodes 36, 39 and 213 had no configured default cache directory. The resulting plan contained zero candidates, zero candidate bytes and zero skipped items. No files were removed by this preview.


## Cleanup history and follow-up verification

On December 13, 2026, the node 45 API and Dashboard were updated to expose cleanup-plan history. Before restarting the API, the task queue had no queued or running jobs. The previous `api.py`, `lifecycle.py`, `app.js`, `index.html` and `style.css` files were backed up under `~/.local/share/multiserver/backups/storage-cleanup-history-20261213/`. After restart, `/api/health` returned `ok`, `/api/storage/cleanup/history` returned 13 plan summaries with zero cumulative reclaimed bytes and zero unreadable entries, and the Dashboard served the cleanup-history panel. These plans were previews and removed no files.

The three-step CPU task `652b7781-7e3f-4827-93b4-7b109ca75b30` completed on node 37, exposed its logs through MultiServer and automatically archived the declared output at `/home/Liq/MultiServer-archive/runs/job-652b7781-7e3f-4827-93b4-7b109ca75b30`. Its temporary output was manually removed because the task did not declare `cleanup_paths`. The current node 45 job record shows `succeeded`, `artifact_archive_status=uploaded`, `mlflow_status=synced` and `mlflow_error=null`. A previous report noted a transient MLflow metric-sync error. The two earlier incorrectly configured test attempts remain in queue history.

The Weft adapter GPU visibility smoke passed on node 37 as ResearchHub job `98f59d6c-30ed-489e-99a9-58f2db767035` / Weft job `wj17`. GPU 0 was reserved and visible alone to CUDA, the runtime PCI ID matched the node's physical GPU 0, and the declared output was archived and SHA-256 verified. A Weft 20 GB default memory request had rejected an earlier task before worker startup, so the adapter now passes 0 when the ResearchHub task specifies no minimum GPU memory.


## Artifact transfer failure and recovery

On December 13, 2026, an isolated API job ran on node 37 through the SSH Worker. The smoke test injected one failure at the worker-to-controller artifact transfer boundary after the worker task succeeded. ResearchHub recorded `artifact_archive_status=failed` and kept `cleanup_status=pending`; the worker output remained present. A subsequent reconciliation retried the real transfer, verified and registered the 29-byte result with SHA-256 `d7b9ac1ea1ce6c2563efd8c747ab10cf931e9498c6f625f5017b931be2bc853a`, then removed the declared temporary output. The cleanup receipt recorded one deletion. Job `99445fae-2406-4028-abd7-96b4e9da78c4` used an isolated task database, archive root and worker-state directory. The smoke script removed those temporary directories after completion. It did not use or restart the production API, scheduler or job queue. The deployment continues to use node 45 as its only artifact storage target.


## Dashboard output allowlist

On December 13, 2026, the Dashboard job form was updated with a per-line archive-output allowlist. Job and sweep submissions now send those relative paths through the existing API field. Existing cleanup paths remain a separate allowlist and the server continues to validate both. The job dialog now constrains its height to the viewport and styles both textareas for scrolling on smaller displays. The updated `index.html`, `app.js` and `style.css` were backed up under `~/.local/share/multiserver/backups/` and deployed to the editable node 45 source tree. Live HTTP reads confirmed the served page contains the output field, the served script includes the output list in its request and the cleanup list is still included. The focused API test and full 163-test local suite passed.


## Retryable archive staging

The archive publisher previously keyed staging directories with the temporary source directory, which changes on each retry. On December 13, 2026, the staging key was changed to derive from the canonical storage root and run ID, allowing a retry to resume the same staging directory while the manifest check still rejects conflicting content. The local regression test interrupts the first upload, invokes a second attempt from a different temporary source directory, verifies that the destination path is identical, commits the archive and confirms the staging directory is gone.

The live smoke used an isolated API, database and archive on node 45 and a real SSH Worker on node 37. It injected an interruption during transfer to the central staging directory. The first reconciliation reported archive `failed` and cleanup `pending`. The retry reused the same stage path, verified and registered the 29-byte output, then deleted the declared Worker file with a one-file receipt. ResearchHub job `5a6e688a-e8f7-4d0e-a58d-f3d8eedf9d3e` completed with SHA-256 `d7b9ac1ea1ce6c2563efd8c747ab10cf931e9498c6f625f5017b931be2bc853a`. The isolated test paths were removed.

Before loading the updated source, the production queue had zero queued or running jobs and zero pending archive, cleanup or source-snapshot follow-ups. The prior `cli.py` is backed up under `~/.local/share/multiserver/backups/archive-staging-retry-20261213/`. The API and scheduler tmux sessions were restarted, both sessions returned, and `/api/health` returned `ok`. Mihomo and MLflow sessions were left running. The full local test suite passes 164 tests.


## Central staging directory audit

The node 45 archive staging tree contained 33 run directories and 363 bytes. Thirty-two run directories were empty, had no active publish lock and contained no files. They were removed individually with `rmdir`, and the exact paths, inode and modification time were recorded in `~/.local/state/multiserver/archive-staging-cleanup/cleanup-20261213-1797167327.json`. The remaining 363-byte `.expected.json` belongs to `frb-d442f-dataset-metadata-node37-20261212`. Its final archive and asset record are verified, but the marker's same-named output has a different size and SHA-256 from the canonical manifest. That conflict record was kept for review. No artifact payload was deleted and no bytes were reclaimed by removing the empty directories.

After deploying the endpoint change that removes an empty run parent after commit, the API and scheduler were restarted again after confirming zero queued, running or archive-followup jobs. Both sessions returned, `/api/health` returned `ok`, and the isolated live retry smoke confirmed the committed archive left no run staging directory.


## Automatic cleanup of archived outputs

On December 13, 2026, the SSH worker path was updated so a declared output is added to the exact-path cleanup manifest when its resolved location falls under that node's configured `managed_temporary_roots`. This applies to non-Git SSH jobs and does not require `cleanup_paths`. Cleanup still waits for successful job completion and successful archival, then checks the worker manifest, active job references, root containment, ownership, link count, open handles and unchanged file identity. For output files, the registered canonical asset SHA-256 must also match. Files outside configured roots and Git source snapshots are retained. Additional intermediate files that are not declared outputs still require explicit `cleanup_paths`. Weft cleanup uses a terminal-state manifest captured through the worker endpoint after successful archival.

Local archive, jobs and endpoint cleanup tests passed (46 tests), and Python compilation and `git diff --check` passed. The isolated live transfer-failure smoke on node 45 used a real SSH worker on node 37 and omitted `cleanup_paths`. On its first attempt, the output remained on the worker while archival was failed. Retry reused staging, registered the 29-byte output with SHA-256 `d7b9ac1ea1ce6c2563efd8c747ab10cf931e9498c6f625f5017b931be2bc853a`, then automatically removed the worker output. Job `0eacaf89-04bd-4bd6-85b4-d3b45f7b7bc3` recorded one deletion. Isolated test directories were removed.

The node 45 production queue had no queued or running jobs or pending archive, cleanup, source-snapshot or MLflow follow-ups before rollout. Updated `cli.py` and the smoke script were backed up under `~/.local/share/multiserver/backups/automatic-output-cleanup-20261213/`; deployed source hashes matched the local files and remote Python compilation passed. API and scheduler sessions restarted, `/api/health` returned `ok`, and both sessions were present. Mihomo, MLflow and the Weft service were left running.


## Project asset storage summary and catalog pagination

On December 14, 2026, the Dashboard and API gained a read-only project summary backed by the existing asset registry. It groups verified and unverified asset records, reports logical registered bytes, and estimates repeated content only from verified SHA-256 metadata. It does not traverse project directories or report allocated filesystem space. The local full suite passed 185 tests after this change.

The rollout gate found one running and six queued jobs submitted from another Codex conversation. The deploy script stopped before replacing production source, backing up live files, or restarting services. The API and Dashboard change therefore remains local and awaits an idle-queue deployment window. The staged candidate files are under `~/.local/share/multiserver/deploy-staging/storage-summary-20261214-011457/` on node 45.


On December 14, 2026, the asset summary endpoint was already deployed, while the full catalog remained limited to the first 100 records in the Dashboard. The node 45 API now supports opt-in totals for filtered asset searches, and the Dashboard loads 50 records per page with server-side search, type and pinned filters. The legacy API response remains a list unless `include_total=true` is requested. Existing production files were backed up under `~/.local/share/multiserver/backups/dashboard-asset-pagination-20261214-043050/`. Only `api.py`, `assets.py`, and the three Dashboard files were updated. API health returned `ok`; live requests returned 1,531 total assets, 50 records at offsets 0 and 50, and one exact match for an asset located at offset 500. The API tmux session restarted while E10 job `07fa4591-2d1c-41f7-93cf-38e60b6a8bac` continued on node 43. The scheduler session remained running, and the queued E10 v3 task remained blocked on its failed dependency. Focused registry and API tests, JavaScript syntax validation, remote Python compilation and deployment hash comparisons passed.


## GPU OOM diagnostics

On December 14, 2026, the node 45 API, CLI, MCP gateway and Dashboard gained read-only GPU OOM analysis. The endpoint reads up to 256 KiB from a failed task log, extracts reported allocation and capacity values, and lists larger-memory GPU groups with enough low-utilization, unreserved cards. It reports restrictions or resource changes that a retry would need. It never retries a task. Existing `api.py`, `cli.py`, `mcp_server.py` and `dashboard/app.js` files were backed up under `~/.local/share/multiserver/backups/gpu-oom-diagnostics-20261214-043650/`; `oom.py` was added to the source checkout. The API restarted while the queue had no running task and one blocked queued task; the scheduler session remained running. Health returned `ok`, OpenAPI exposed `GET /api/jobs/{job_id}/diagnostics/oom`, the CLI showed `jobs diagnose-oom`, and the remote MCP source exposed `diagnose_gpu_oom`. A live read-only diagnosis of failed job `07fa4591-2d1c-41f7-93cf-38e60b6a8bac` returned `detected=false`; its log showed a checkpoint state-dictionary mismatch on key `cross_gates`, not a GPU OOM. The positive branch against an actual OOM log and a rendered Dashboard click remain unverified. Remote Python compilation and staged-to-live SHA-256 comparisons passed.


## OOM action and source parity follow-up

A post-rollout source comparison on December 14, 2026 found that the Dashboard displayed the OOM analysis button but its click handler still routed the action through the cancel branch. The handler now calls the read-only diagnosis endpoint. The CLI also records remote worker exit codes in failed job state, and the MCP direct-gateway mode now supports local workers without an `ssh_host`. The previous `cli.py`, `mcp_server.py` and `dashboard/app.js` were backed up under `~/.local/share/multiserver/backups/dashboard-oom-click-20261214-044200/`. The three deployed files match the current local files by SHA-256; remote Python compilation and JavaScript syntax validation passed. Only the API session restarted. At that time E10 checkpoint evaluation `e07bff94-52b8-4cbf-8f17-18b9b5482a51` was running on node 43 and remained running afterward. The scheduler session stayed active, API health returned `ok`, the served JavaScript contains the OOM action handler, and the diagnosis endpoint continued to return `detected=false` for the known non-OOM checkpoint schema failure.


## Directory output archive failure

On December 14, 2026, SSH artifact archiving was updated to expand declared output directories into regular files and verify every transferred file by size and SHA-256. Symlinks and special files fail closed. After deployment, succeeded job `e07bff94-52b8-4cbf-8f17-18b9b5482a51` on node 43 reached `artifact_archive_status=uploaded`. The registry contains 39 verified files totaling 211,159,084 bytes, including all 36 files under `evaluation/`, the run log, training audit and checkpoint. Its `cleanup_status` is `not_requested`, and the worker outputs were not deleted. The API health endpoint returned `ok`, source hashes matched the deployed files, and the scheduler continues reconciling a running Worker task on node 37.

## Node 45 local worker launch failure

On December 14, 2026, job `e13-data-ready-v1` (`e356ffdd-1180-48fe-bdac-3e6336a6cef6`) was assigned to node 45 because its resource restriction named only node 45. The job failed with `KeyError: 'ssh_host'` before a worker PID, remote state path or log path was created. A read-only check of `/home/Liq/.config/multiserver/cluster.json` showed that the node 45 entry contains `audit_paths` and `usage_paths`, with no `ssh_host` key. The SSH launch path in `multiserver/cli.py` indexes `node["ssh_host"]` before calling the local dispatcher, so it raises before executing `verify_e13_staging.sh`. This was a configuration/code-path mismatch, not a failed SSH connection or a task command failure. No retry or service restart was performed. The later `e13-data-ready-v2` job is running on node 43. Node 45 remains the control-plane host for now.

The local source now reads `ssh_host` as optional in worker launch, job status, cancellation, log, output inspection and cleanup endpoint calls. When the node has no SSH host, `call_endpoint` dispatches to the local Worker. Input prefetch runs the configured fetch launcher on that same host and applies the usual cache path and asset ID checks; remote Workers continue to use SSH. An integration regression starts a short CPU process through the local dispatcher and observes its terminal state and log. Another test fetches a fixture asset into an isolated local cache and verifies its registered path. The local-node cancellation test uses the same omitted-field configuration seen on node 45. The full local suite passes 187 tests. These source changes have not been deployed or exercised against the live queue.

At the latest live check, `e13-frozen-r50-v2` was running on bed0 and two E13 jobs were queued. The frozen and unfrozen r0 v3 runs both succeeded and uploaded their declared outputs. `e13-data-ready-v2` succeeded on node 43 and uploaded its outputs. Node 45 services remain untouched while queued or running work exists. The local Worker updates, Dashboard compact-list styling and project asset storage summary are pending rollout together.

## Low-utilization GPU sharing

On December 14, 2026, the node 45 scheduler and API were updated with the GPU sharing policy from the local MultiServer worktree. The rollout used targeted edits against the deployed source and backed up the previous `jobs.py`, `cli.py` and `api.py` under `~/.local/share/multiserver/backups/gpu-sharing-20261214/`. It did not replace complete files or deploy the other pending local changes. The queue had no queued or running jobs and no pending artifact, cleanup or source-snapshot follow-ups before restart. The API and scheduler tmux sessions restarted, `/api/health` returned `ok`, and both sessions were present afterward.

The default sharing threshold is strictly below 50% GPU utilization. GPU memory use and the legacy `resources.min_gpu_memory_mib` field do not exclude a GPU from placement. Every candidate GPU must report utilization below the configured threshold. Low-utilization external workloads may share it, while MultiServer reservations remain exclusive. The December 14 policy change was validated locally with cases below and at the 50% boundary, high VRAM occupancy, high utilization without a visible process, and missing utilization telemetry. The scheduler and Weft adapter updates were deployed to node 45 from a targeted backup on December 14. API health passed after the scheduler reloaded, and the node registry loaded all seven enabled workers. No production training job was submitted solely to test the policy.

After restart, live telemetry reported nodes 36 and 37 online. Node 36 had eight GPUs at 0% utilization, with 6,654–24,575 MiB free. Node 37 had ten GPUs at 0% utilization, with 11,260–11,261 MiB free. Both nodes reported no external GPU process entries, so occupied memory is also treated as evidence of external use. These memory readings are point-in-time scheduling inputs and cannot guarantee that another process will not allocate more memory after assignment.

## Project asset storage summary rollout

On December 14, 2026, the previously staged registry summary and Dashboard panel were deployed after `/api/jobs` showed no queued or running jobs and no pending archival, cleanup or source-snapshot follow-ups. The deploy used the staged `assets.py`, `dashboard/app.js` and `dashboard/index.html`, the current local `style.css`, and a narrow addition of the summary route to the already deployed API. It did not replace the full API file, preserving the GPU-sharing changes. Previous files are backed up under `~/.local/share/multiserver/backups/storage-summary-gpu-rollout-20261214/`. The API alone was restarted. `/api/health` and `/api/storage/assets-summary` returned HTTP 200. The summary reported 1,435 verified assets, 230,267,364,409 registered logical bytes, 230,267,122,329 unique verified content bytes and 242,080 estimated duplicate verified bytes. `/dashboard/app.js`, `/dashboard/index.html` and `/dashboard/style.css` all returned HTTP 200 and contained the deployed summary panel and styles. The local `tests.test_assets` and `tests.test_api` suites passed 40 tests. The Python `api.py` and `assets.py` modules compiled successfully. Local Node syntax validation passed for the Dashboard script.

## Node 45 local Worker dispatch

On December 14, 2026, `cli.py` and `api.py` were patched so configured nodes without `ssh_host` use the existing local Worker dispatcher for launch, status, cancellation, logs, output inspection and cleanup. Local asset prefetch now invokes its configured launcher on the control host. Previous source files are backed up under `~/.local/share/multiserver/backups/local-worker-dispatch-20261214/`. The deployment guard confirmed an idle queue and no pending archival, cleanup or snapshot follow-ups before restart. API and scheduler tmux sessions restarted, and API health returned `ok`.

A real CPU smoke job, `a1dae0f3-03d5-48f5-b1ba-3698166a5bc8`, was submitted through the production API with `node_restrictions: [45]`, no GPU and no output files. It was assigned to node 45, reached `succeeded`, and its API log contained `multiserver-node45-local-worker-ok`. This confirms the local execution path that previously failed with `KeyError: 'ssh_host'`. The smoke task had no inputs, so production local input-asset prefetch remains unverified. The normal local unit suite covers both local worker execution and local cache prefetch.

## Node 45 local asset prefetch

On December 14, 2026, node 45 gained a user-owned fetch wrapper at `~/.local/bin/multiserver-fetch-asset`. Its private node config now points `worker_fetch_launcher` at that wrapper and `worker_asset_cache` at `~/.cache/multiserver/assets`. The config backup is `~/.local/share/multiserver/backups/node45-local-asset-fetch-20261214/cluster.json`. Before configuration, the installed MultiServer CLI fetched and SHA-256 verified an isolated 26-byte registered asset in a temporary cache, which was then removed. The API was restarted while the queue was idle; the persistent scheduler reloaded the changed node registry.

Production smoke task `40b250a6-ea15-4483-9a4a-6e89443ef573` declared registered asset `99e99dfa-3477-4f83-bb03-a16d2968e734`, ran on node 45, read the resolved path from `MULTISERVER_INPUTS_JSON`, and succeeded after verifying the expected 26-byte size and SHA-256. The asset appeared in the configured digest-addressed cache. The job's cache lease transitioned to `released`, and the verified cache copy remained for reuse. This validates the local worker fetch and environment path for a small asset. It does not measure large dataset transfer throughput.


## Dashboard overview accuracy update

On December 14, 2026, a live browser check found two incorrect overview values. The registered-asset card counted only the first 100 rows returned for the asset preview, and the bed0 node card showed no disk value because it searched only for `/home` mounts. The overview now reads the complete `/api/storage/assets-summary` totals, including a new `pinned_asset_count` field, and falls back to the first reported mount when a node has no `/home` mount.

The node 45 source backup is `~/.local/share/multiserver/backups/dashboard-accurate-overview-20261214-040825/`. Only the summary field in `assets.py` and the targeted overview code in `dashboard/app.js` were deployed. The existing remote OOM action and failure-detail changes in `app.js` were preserved. No running jobs were present before restart. One queued E10 job remained blocked on a failed dependency. Only the API process was restarted, and the scheduler session remained up. The first health probe briefly encountered the API restart window. A subsequent check returned HTTP 200, and the Dashboard loaded successfully. The live registry summary reported 1,529 verified assets and one pinned asset. After a browser refresh, the overview displayed those totals and 3.0 TB available on bed0. Two focused local tests passed for asset summary and API output. Python compilation, JavaScript syntax validation and `git diff --check` also passed.

## Archive staging conflict preview

On December 14, 2026, a live read-only cleanup preview found that the retained 363-byte staging marker for `frb-d442f-dataset-metadata-node37-20261212` describes a different file manifest from the already published run. The initial preview classified it only as recent because it checked age before comparing manifests. The endpoint now checks valid staging and published manifests regardless of age, reports this entry as `manifest_conflict`, and leaves it outside cleanup candidates. The replacement was backed up at `~/.local/share/multiserver/backups/archive-staging-conflict-20261214/endpoint.py`. The API process alone was restarted; the scheduler and training workers remained running. Health returned `ok`, and a fresh live preview reports `manifest_conflict` with `preview_candidate=false`. No cleanup was applied.

## Archive recovery across API and scheduler restarts

On December 14, 2026, `tests/live_archive_process_restart_smoke.py` ran an isolated API process on node 45 over a Unix socket and submitted one CPU-only SSH Worker job to node 39. A temporary `sitecustomize` hook interrupted the first local archive publish after the worker output reached staging. The persisted job remained `succeeded` with archive `failed` and cleanup `pending`, while the 38-byte worker output and its staging manifest remained present. The API process stopped, a fresh scheduler process reopened the same SQLite queue and retried the upload, then a fresh API process returned archive `uploaded` and cleanup `cleaned`. The registered asset content and SHA-256 matched, the exact Worker output was deleted, and the staging directory was removed. Job `a08702b5-0ebe-4af3-a65c-351dd9b40704` produced SHA-256 `b4de902cf40614c54f53f8a02f290c937d7bcfe1f78e872082bcd303ab810246`. The temporary config granted `/tmp` only within this isolated test and the script removed both local and remote smoke state. Production services and queue were not used.


## Experiment search implementation staged locally

On December 14, 2026, the local source added `/api/experiments` filters for text, project, state, dataset version, Git revision, seed and assigned node. The REST-backed and direct MCP `search_experiments` tools now share the persistent queue query and do not poll Workers. The Dashboard has matching filters and multi-select comparison. The full local suite passed 211 tests, including search coverage, and `node --check` passed. Production deployment could not be checked because SSH to node 45 timed out from the workstation. No production files or queue entries were changed by this update.


## Declarative input requirements

On December 14, 2026, node 45 gained pre-enqueue resolution for job inputs. The API accepts `input_requirements`, matches exact filename and optional metadata or SHA-256 against registered assets, and stores resolved asset IDs plus provenance on the task. Only uniquely matched `verified` assets resolve. Missing, unverified and ambiguous matches return structured HTTP 422 errors without inserting jobs. The CLI uses the same catalog resolver. Only the API service restarted; the scheduler session and worker processes remained running. Before restart, the queue had no queued or running jobs. The previous API, asset registry, queue and CLI modules are backed up at `~/.local/share/multiserver/backups/input-requirements-20261214-132502/`.

After restart, `/api/health` returned `ok`, and live OpenAPI included `input_requirements`. A REST submission with a unique nonexistent filename returned `input_resolution_failed` with reason `missing`; queued and running counts remained zero. A non-mutating lookup resolved a unique verified SHA-256 through the production catalog. The production CLI rejected another missing-file request without changing the queue. A fresh local REST-backed MCP process advertised the new selector schema and forwarded a structured missing-asset error. The local full Python suite passed 251 tests. No production experiment was submitted. The node 45 MCP server is the REST API; Codex starts its MCP adapter locally from the repository.

## Configurable API bind address

On December 14, 2026, commit `1ac6bf4` removed the live control host address from the API runner and user systemd template. The API runner and unit now read `MULTISERVER_API_HOST` from the private `~/.config/multiserver/runtime.env`; port defaults to `8766`. Node 45 has a mode-0600 runtime file setting `10.10.0.45:8766`. Only the API session restarted. The health endpoint returned `ok`, and the listener remained reachable on the configured address. The scheduler and currently running experiment workers were not restarted. The deployment-template tests passed.

## Scheduler rollout and concurrent cancellations

On December 14, 2026, four node 45 jobs and one queued job were cancelled at 15:17:17 CST. Their Worker state files report exit code `-15`; the API log records matching `POST /api/jobs/{job_id}/cancel` requests from `10.10.0.45`. Scheduler source `faa2ee1` was installed and only the scheduler tmux session was restarted at 15:17:55 CST, after these requests. The rollout session issued GET status requests and no cancel requests. Current API logs do not identify the local client process that made those POST requests. The cancelled attempts were left unchanged and were not retried.

## Server path inputs

The MultiServer code supports declaring exact server-side input locations with `source_inputs`. The live node 45 configuration allows `/home/Liq` on nodes 36/37/39/43/45, `/home/liqing` on 213, `/home/liq` on 198 and `/mnt/yanglab-public/zyz/frb` on bed0. The API exposes the `source_inputs` field and checks the declared location against these roots before queue insertion.

The deployed SSH scheduler streams a declared input from its source host to the selected worker through an SSH tar pipeline. The current source also supports this path with Weft when the selected worker has a configured SSH host and shares that filesystem with Weft. The Codex workstation and controller disk do not hold a staging copy. MultiServer records source metadata, exposes the staged path through `MULTISERVER_INPUTS_JSON`, preserves the original, and removes only that job's worker cache after terminal completion. The SSH source-input flow is deployed. The later scheduler source-input integration commit `d5d77f6` is included in live source checkout `faa2ee1`. An isolated production helper smoke staged a 30-byte temporary file from node 37 onto node 45, matched size and second-resolution modification time, and returned a successful cleanup result for the job-specific cache. The temporary source fixture was removed. No GPU task or queue record was created. A full queued training task using `source_inputs` has not yet been observed. Scheduler source `faa2ee1` is deployed and the live backend is configured for SSH. The Weft source-input dispatch code is installed, but production Weft source-input execution has not been run.


## Server-path submission and worker cleanup

On December 14, 2026, commit `d7ff236` documented the Codex workflow for submitting registered assets by `input_requirements` or exact server paths by `source_inputs`. It also fixed output cleanup for worker roots that are mounted only on a remote node. The controller now normalizes configured roots lexically and sends them to the Worker. The Worker still resolves the actual remote roots, rejects path escapes and verifies each file's device, inode, size, modification time, ownership, link count and archived SHA-256 before deletion.

The isolated end-to-end task `648e15ae-f6c8-4e3c-9bb6-dad8e98f7ea1` used the normal `run_next_job` and `refresh_job` entry points with a separate SQLite queue and archive on node 45. It read `/home/Liq/Code/ResearchHub-archive/MultiServer/docs/2026-12-14/152329/README.md` from node 37, staged it to a unique bed0 project-directory cache, and wrote one JSON output. The result was archived and registered as verified, size 316 bytes, SHA-256 `7f0a86a557a5d866d385464c686a53a27c2bd1641822d7c989e22aeeccdbefcf`. Source-input cache cleanup and output cleanup both completed after retrying the cleanup step with `d7ff236`. The original README remained in place. The isolated archive, SQLite database, bed0 cache and working tree were removed after evidence collection.

The first cleanup attempt failed because node 45 tried to resolve bed0's `/mnt/yanglab-public` root locally, where that mount does not exist. The output remained present while archival was already successful. After the code update, a normal job refresh completed cleanup and recorded `cleanup_status=cleaned`. The API and scheduler were restarted at 15:54 CST only after the production queue had no queued or running jobs. `/api/health` returned `ok`, and both tmux sessions were present.


Bed0's private node configuration now places its worker state, per-job input cache and managed output root on the project filesystem the user designated for that server. The configured project directory was verified as owned by the worker account on an ext4 filesystem with about 2.9 TB free. Before updating the node configuration, MultiServer confirmed bed0 had no queued or running jobs and saved a mode-0600 backup of `cluster.json`. The API was restarted to load the configuration, `/api/health` returned `ok`, the REST node record showed the managed root, and the scheduler logged its node-registry reload. A unique production-config cache directory was prepared and removed successfully. No source data or experiment output was changed.


The worker-output policy was then narrowed to each task's own working directory. A task's declared output files are eligible for deletion only after their archive has uploaded and its verified asset record is present. The Worker rechecks path containment, device, inode, size, modification time, ownership, link count and open handles. Before deleting a path it also checks queued and running tasks for overlapping absolute inputs or `source_inputs` paths on that node. This removes the need to configure a broad home directory as a temporary root. Additional `cleanup_paths` remain exact relative paths and are deleted only after successful task completion.

Commit `07c9150` was deployed to node 45. API and scheduler sessions restarted while retaining the active production job records, and `/api/health` returned `ok`. The isolated task `ee83d538-34ab-4d5a-8cb8-545be0e32ded` used `run_next_job` and `refresh_job`, sourced the archived README from node 37, ran on bed0, registered a verified 316-byte JSON output with SHA-256 `1dad08d37d76624af6249fb9b058973d11dd7e5ac46e5330e85e2787242e4e6a`, and recorded both input-cache and output cleanup as `cleaned`. The worker output was confirmed absent and the original source remained. The isolated configuration intentionally had no broad managed root, so the task working directory constrained output cleanup. The isolated database, archive and worker tree were removed afterward.


## Submission placement preflight — December 14, 2026

The local source now returns a placement report on REST, direct MCP, CLI and parameter-sweep submissions. It rejects a request when the latest known online nodes cannot satisfy its fixed GPU count or model, node restriction, required environment, CPU total, memory total, or input-asset locality. Offline or stale nodes remain `unverified` so transient reachability does not produce a false rejection. Current GPU utilization, task reservations, CPU load, available memory and scratch space are reported as temporary wait reasons. The Dashboard job list reads the cached cluster snapshot and reservation table, then displays a summary and expandable per-node reasons. It does not perform remote reconciliation or add a per-node SSH probe to refresh the queue.

The update was syntax-checked locally on December 14, 2026. The Python test suite was not run. Commit `88c91bc` was deployed to node 45 after confirming the queue had no queued or running tasks. Only the API tmux pane was restarted; scheduler PID `747975` remained running. All eight enabled nodes reported online. API health returned `ok`; `/api/jobs?limit=1000` returned 299 records in about 0.27 seconds. A non-mutating submission with an impossible 1,000-GPU requirement returned HTTP 422 with `placement_impossible`, and queue counts were unchanged. The Dashboard serves the updated JavaScript. A queue containing an actually waiting task was not present, so the live rendered wait-reason state has not been observed. At that rollout, source-workspace location and staging were not yet implemented.

## Pinned source-workspace staging — December 14, 2026

Commit `34fe1ec` is deployed in `/home/Liq/.local/share/multiserver/source`. Before updating the checkout, the previous source tree was copied to `~/.local/share/multiserver/backups/source-pre-34fe1ec-20261214`. The production queue had no queued or running tasks at the restart check. API health returned `ok` after API and scheduler restart.

The live smoke task `c80fe28c-c6ea-4fb9-a2c0-857c6675436b` staged a clean pinned commit from node 37 onto node 45, ran the code, archived the declared output as a verified asset and cleaned the worker cache. The first REST placement result was `unverified` because the telemetry cache was cold immediately after restart. The scheduler launched the task after refreshing telemetry.
