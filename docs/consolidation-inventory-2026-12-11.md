# Experiment code and data consolidation inventory

Inventory generated: 2026-12-11 (Asia/Shanghai). Active-process check repeated: 2026-12-12.

This is a read-only, first-pass inventory for consolidating the distributed experiment workspaces. It records paths and Git state observed through the configured SSH aliases. No experiment files were moved, copied, renamed, or removed during this pass.

## Current capacity and activity

| Node | Account | `/home` available | Other volume available | GPU busy at live check | Initial finding |
|---|---|---:|---:|---:|---|
| 36 | liq | 528 GiB | `/ssd` 1,062 GiB | 7/8 | `/home/Liq/Code/FRB信号检测` is 515 GiB; `.cache` is 20 GiB |
| 37 | liq | 3 GiB | `/ssd` 732 GiB | 0/10 | `/home/Liq/Code` is 2.1 TiB; FRB project is 1.5 TiB; experiments subtree is 1.4 TiB |
| 39 | liq | 43 GiB | `/ssd` 249 GiB | 10/10 | FRB project is 721 GiB; `Code/Dataset` is 205 GiB; `FRB_V41_STAGE2` is 17 GiB |
| 43 | liq | 102 GiB | `/ssd` 710 GiB | 0/8 | Prior audit recorded `Code/Dataset` at 123 GiB; no FRB project path confirmed in this pass |
| 45 | liq | 1,670 GiB | `/ssd` 472 GiB | 0/8 | Prior validation established `/home/Liq/MultiServer-archive` as the canonical artifact root |
| 213 | liqing | 10 GiB | `/data` 2 GiB | 6/8 | `/data/cvailab` contains multiple unrelated projects and unreadable subdirectories |

The live GPU values are a point-in-time check. Nodes 39 and 213 have externally occupied GPUs. Do not schedule consolidation work on their GPUs. The `/home` free-space values rule out using nodes 37, 39, or 213 as a central write target. Node 45 has the largest available home volume, but the 1.67 TiB available space cannot hold the full 2.1 TiB node-37 tree and its verified independent backup is selective rather than a full mirror.

## Node 37 Git source

Candidate source: `/home/Liq/Code/FRB信号检测`

- Git root: `/home/Liq/Code/FRB信号检测`
- HEAD: `e4fe9b5d620c599d9d637d518b80213741fd7e1e`
- Git branch output was empty and no remote was listed, so this checkout appears detached and has no configured remote.
- 17 tracked files have local modifications.
- 248,744 untracked, non-ignored paths were reported by Git.
- The untracked path inventory is dominated by `experiments/controllable_frb_diffusion` (237,691 paths), followed by `research/experiments` (6,047 paths). These counts mix source, reports, generated outputs, and data and are not a safe copy allowlist.
- `data_raw` is 1.4 GiB, `bank` is 17 MiB, `experiments/checkpoints` is 113 MiB, and the broader `experiments` tree is 1.4 TiB.
- `/home/Liq/Code` is larger than the current free space on node 45. A whole-tree copy is not feasible.
- FRB archive synchronization and consolidation processes were still running on node 37 when rechecked on 2026-12-12. Existing receipts for the 2026-12-02 archive batch had stopped updating on 2026-12-02. These processes target `/nas/liq/frb/20261202` through node 36. After the NAS outage was confirmed by the user, the five associated process groups on node 37 were stopped, including the retry loop. A follow-up process scan returned zero matches and the user crontab had no matching entries. On node 36, the matching server-side processes were signalled. One rsync worker remained blocked in NAS I/O with a termination signal pending.

The existing Git history and current worktree must be preserved separately. Do not publish a recursive `git add` from this checkout because its untracked tree contains experiment outputs and data. A read-only generated inventory now records path, byte size, suffix, tracked state, and preliminary class for 249,696 files. It is stored on node 45 at `/home/Liq/.local/share/multiserver/consolidation/manifests/node37-FRB-20261211.jsonl.gz` with mode 0600. The compressed manifest is 1.6 MiB. It classifies 55,316 source/document/config candidates totaling 4,773,322,876 bytes, 35,052 generated/data paths totaling 188,880,528,385 bytes, and 159,328 binary/unknown paths totaling 1,128,171,001,285 bytes. The code/document class is a broad suffix-and-directory filter, so it still needs review before copying.

## Initial stable snapshot on node 45

A read-only `git archive HEAD` snapshot from node 37 was copied to `/home/Liq/MultiServer-archive/incoming/node37-FRBsignal-detection-HEAD-e4fe9b5-20261211`. It contains 957 files and 67,308,107 bytes of file content. The source commit is `e4fe9b5d620c599d9d637d518b80213741fd7e1e`. The source archive stream SHA-256 was `3c71994c1b708a40af380754416e73e72fcb285234c1b1ffeab69d13a65b9b0f`. A second read of the source archive matched that digest, and all 957 destination files passed the recorded SHA-256 checks. This is a committed baseline snapshot only. It does not contain the 17 tracked modifications or the untracked experiment worktree.

## Filtered current-worktree snapshot on node 45

The current node-37 worktree was copied to `/home/Liq/MultiServer-archive/incoming/node37-FRB-working-code-docs-filtered-20261211` using a NUL-delimited file list derived from the saved inventory. The filter selected 17,448 source and documentation files (206,195,495 bytes), excluded generated/data path components, and omitted `.json` files because they make up 4.56 GB of mixed configuration, result, and data files that need a separate review. The transfer completed successfully. A subsequent `rsync --checksum --dry-run` reported no differences, and a per-file SHA-256 manifest was written inside the destination. The source files remain in place. Both staging directories and their files are readable by other cluster accounts so workers can access the snapshots. The full path inventory remains in the mode-0600 user-private directory. This is a staged snapshot, not yet a merged Git branch or a registered ResearchHub asset.

## Other observed project copies

- Node 36: `/home/Liq/Code/FRB信号检测`, 515 GiB.
- Node 39: `/home/Liq/Code/FRB信号检测`, 721 GiB; `/home/Liq/Code/Dataset`, 205 GiB; `/home/Liq/Code/FRB_V41_STAGE2`, 17 GiB.
- Node 43 and node 213 need a more focused per-project inventory. Node 213's `/data/cvailab` is a mixed-project root, and some subdirectories return permission errors.
- Node 37 also has `/home/Liq/FRB_ARCHIVE_20261029`, previously measured at approximately 620 GiB. Its contents have not been proven complete against their sources.

Matching directory names or similar sizes do not establish that copies are identical. No source copy is eligible for cleanup based on the evidence collected so far.

## Safe consolidation sequence

1. Review and refine the saved node-37 file inventory. Split the 55,316 broad source/document/config candidates into a smaller allowlist, keeping active synchronization and consolidation inputs out of the first copy.
2. Compare source-file identities and Git history with nodes 36, 39, 43, 45, and 213 using repository metadata and checksums for stable candidate files.
3. Copy selected uncommitted code and documentation into a new versioned staging directory on node 45. Keep source paths intact and verify the manifest and hashes before registering the snapshot.
4. Inventory datasets, unique weights, and publication results as separate assets. Copy only selected assets that fit the canonical store and the independent backup policy.
5. Create exact deletion candidates only after active references, canonical-copy verification, and backup state are recorded.

## Current decision

The first consolidation step is complete: node 37's committed baseline and a filtered current code/documentation snapshot are staged on node 45, and the full first-pass file inventory is saved there. The 4.56 GB of JSON files and the 188.9 GB data/generated group remain unclassified. The 17 tracked modifications and 248,744 untracked paths are still present on node 37, along with a 1.4 TiB experiments subtree. No source file has been deleted or modified. Dataset and result migration and further checkpoint selection remain open.

## First historical checkpoint batch (2026-12-12)

Selected two regular `best.pt` files from node 37’s segmentation checkpoint directory. SHA-256 was checked on node 37 before and after the transfer, and matched both staged files. The batch was published through ResearchHub as `frb-node37-yolo26-seg-best-20261212`. ResearchHub verified the primary copies on node 45 and the independent copies on node 36’s local backup volume. The archive manifest records the source node and relative paths. The training Git revision and dataset version are unknown. Existing source copies were retained.

## Publication and CRAFTS checkpoint batches (2026-12-12)

- `frb-node37-nc-review-round1-20261125` contains five files from the 37 review package, totaling 39,875,553 bytes. The files are the manuscript PDF, LaTeX ZIP, source-data ZIP, figure and table audit, and phase summary. Both ZIP files passed CRC checks on the source. Each selected file passed source and destination SHA-256 checks and has a verified independent backup on the local volume of node 36.
- `frb-crafts-warmhead-v2-final-20261212` contains eight final checkpoints for the CRAFTS warmhead v2 pilot, totaling 225,944,824 bytes. The checkpoints came from node 43 through the existing bootstrap archive on node 45. Their SHA-256 hashes matched the bootstrap receipt before publication. ResearchHub verified all eight primary copies and independent backups. Training Git revisions and input dataset versions remain unconfirmed.

## Cross-node code consolidation (2026-12-12)

The comparison used SHA-256 for top-level Python and project documentation and selected source and documentation files under `scripts` and `experiment_scheduler`. Relative to node 37, node 36 had 364 matching files, seven additional scripts, and one same-path variant. Node 213 had 364 matches and 23 additional scripts. Nodes 39, 43, and 45 had 366, 365, and 364 matches respectively and no additions or differences within this scan. The scan excludes other parts of the project tree.

Git bundle verification and ancestry checks showed that the node 39 HEAD `6fb7cdd` is an ancestor of node 37 HEAD `e4fe9b5`. Node 37 has 39 additional commits. Node 45 now hosts the private FRB Git repository with `main` at the node 37 baseline, `node39-baseline` at the node 39 revision, and `codex/consolidate-worker-scripts` at `7296ebb`, which adds 30 checked scripts. An SSH clone of the integration branch succeeded. All 30 added Python and shell files passed syntax checks. Experiment runtime validation is pending. The same-path cleanup-script variant is preserved in the variant archive with its node provenance.

ResearchHub verified the source variant batch and full Git bundle on both the primary volume and the independent local backup volume. The code snapshot from the node 37 working tree remains a separate artifact. No experiment repository history was published externally.

## Node 37 tracked working-tree edits (2026-12-12)

The central FRB integration branch `codex/consolidate-node37-tracked-edits` includes 16 tracked changes from node 37 and three existing files recovered from the verified working-tree snapshot. The recovered files supply the scheduler's asset registry dependency and its tests. The node 37 production cluster configuration was excluded from the new commits. The resulting revision `2ca2a4192c5c12e5331aea7be54bf2a76501f14a` passed eight scheduler tests and two asset registry tests from an isolated clone on node 45. The complete Git bundle was published as `frb-integrated-source-2ca2a41` and verified on the primary archive and independent local backup. Full experiment runtime and the remaining untracked experiments require separate verification.

## FAST-FREX converted dataset

The node 37 snapshot `frb-fast-frex-converted-node37-20261212` includes 603 converted NumPy arrays and 15 accompanying metadata, manifest, report, and conversion script files. The selected source files total 1,442,718,396 bytes. Every tar member matched the node 37 SHA-256 manifest. ResearchHub verified the tar and manifest on node 45 and the independent local backup on node 36. On node 39, all 1,600 original FITS files were found and their sizes matched the download manifest. Their combined size is 442,205,683,200 bytes. The user designated node 39 as the storage location and excluded the raw FITS from migration. This check covered file presence and size. The private storage-location record is on the control node.

## FAST-FREX locality in ResearchHub

The control node maps the input ID `fast-frex-raw-fits` to the existing dataset on node 39. In an isolated queue using the deployed configuration, ResearchHub assigned a CPU-only smoke job to node 39, and the job successfully counted 1,600 local FITS files. The original FITS remain on node 39. The dashboard cluster API reported all six nodes online after deployment.

## Node 37 regression outputs pending cleanup review

Two prior-coverage regression output arrays were matched by SHA-256 to the legacy archive and published in ResearchHub with independently verified backups. Together the two single-link source files occupy 1,029,459,968 bytes. At review time the file-open check found no references and the unfinished-task checks found no matching legacy PES task or unfinished ResearchHub job. The private review manifest records exact source paths, inode and modification time, checksums, canonical and backup paths, and asset IDs. Historical deletion requires approval of this manifest and a fresh pre-deletion check.

## Approved cleanup and archive concurrency

- The two explicitly approved prior-coverage regression copies were removed from node 37 after the primary and pre-existing backup were reverified and the local access and task reference checks passed. Their allocated size was 1,029,459,968 bytes. The cleanup receipt is in the private source project receipts directory.
- Node 45 now handles all new archives without the optional node 36 backup target. Previously verified backups were retained. The separate Kolmogorov array has a verified primary copy and remains on node 37 because a related project process was observed.
- Commit `859ea3e` limits manifest hashing, file upload and destination verification to four parallel workers per phase. Deployment on node 45 passed an eight-file archive, verification and idempotent retry smoke test. No production throughput benchmark was run.

## Node 37 historical checkpoints from the legacy archive

ResearchHub published seven checkpoints originally from node 37 in the run frb-node37-important-weights-20261212. They total 3,375,179,856 bytes. Each file matched the SHA-256 in the legacy archive receipt and passed ResearchHub verification on node 45. The live asset API returned seven verified records under the node-45-only storage policy. Training revisions and dataset versions remain unconfirmed. The source files were retained.

## Legacy worker and D4.38 weight receipts

ResearchHub published 68 unique verified weight files (22,955,409,451 bytes) from 68 legacy receipt entries. The archive includes provenance mapping every receipt to its corresponding SHA-256-keyed file. The batch was verified on node 45. Original files were retained.

## Semantic pilot and D4.10 assets

ResearchHub verified one generated spectrum array and two D4.10 checkpoints on node 45 in frb-semantic-pilot-and-d410-20261212. The three files total 1,286,490,616 bytes and match their legacy receipt SHA-256 values. The archived provenance manifest records source locations. Source files were retained.

## Remaining verified legacy receipt objects

The reconciliation batch frb-legacy-reconciliation-final-20261212 published 5 files totaling 10,006,300,970 bytes plus a provenance manifest. All archived files passed SHA-256 verification and the asset API confirmed their registration on node 45. Source files were retained.

## Worker asset-fetch verification

Workers 39, 43 fetched the pinned YOLO26 checkpoint from node 45 by asset ID and verified the SHA-256. The second request reused the verified cache. The smoke check used temporary worker configuration and a temporary user-space password helper.

## Persistent worker asset fetch

Workers 39, 43 have a revision-pinned user-space fetch launcher and private storage configuration. The installed launcher passed fetch and cache checks. SSH credentials are supplied at runtime.

## Worker fetch rollout to nodes 36, 37 and 213

The installed launcher on 36, 37 fetched a registered publication artifact from node 45, verified its SHA-256, and re-used the verified cache on the second fetch. The launcher validates the storage host key. SSH credentials are provided at runtime.

## Node 213 asset fetch

The installed user-space launcher on node 213 fetched a registered publication artifact from node 45, matched its SHA-256 and reused the local cache on the second fetch. The launcher ships the pure-Python dependency and pins the verified storage host key.

## Scheduled asset prefetch and output round trip

Revision 979018a enables SSH job input prefetch on the five configured workers. The production API assigned smoke job 74e356eb-dc67-417d-9b1d-06ff0e700c90 to worker 43. The job checked the SHA-256 of its input from the central archive and wrote one allowlisted result. The archive manifest recorded the input asset ID and exactly that result, and the archived result matched its SHA-256. The test uses a small publication artifact and a CPU-only workload.

## Large input prefetch on node 43

Two production-queue smoke jobs on node 43 read the already-archived 1,443,276,800-byte FAST-FREX converted dataset. Both succeeded. Submission-to-completion times were 29.78 seconds on first use and 8.86 seconds on second use, including scheduling and polling. Both jobs observed the same cache inode, modification timestamp, and size, confirming reuse. The original FITS dataset remains on node 39.

## Worker cache inventory and cleanup preview

A read-only inventory of the configured Worker cache locations found two cache files on node 43 totaling 1,443,287,040 allocated bytes, both within retention. The cache location on node 45 was empty. The default cache directory did not exist on nodes 36, 37, 39 and 213. The detailed inventory is stored privately on the control node. Revision c9c5bbc deferred archive checksum verification until a cache candidate matches in size and SHA-256. The node 45 CLI preview returned zero candidates in 0.09 seconds. Cache inventory across Workers is currently separate from the local cleanup preview.

## Daily managed cache preview

Revision 95837f8 was deployed on node 45. The user crontab schedules a local cache preview at 04:00 server time (UTC+8). An immediate run verified that the full preview manifest and log summary were persisted, with zero candidates. The scheduled command is preview-only and covers the control node’s configured cache roots. Worker cache inventory remains separate.

## Daily cluster cache inventory

Revision 3968207 adds a read-only cache usage and age inventory to the existing 04:00 schedule. An immediate run on node 45 reported all six nodes. Node 43 held two cache files totaling 1,443,287,040 allocated bytes, both within retention. Node 45 had an empty cache and the four remaining cache directories were absent. The inventory report is private. The existing cleanup plan still covers the configured local roots on node 45 only.

## Deployed cleanup API verification

The node 45 API was restarted with revision 1d316c3 after verifying that the ResearchHub queue had no unfinished jobs. The health endpoint recovered and the dashboard cleanup preview endpoint persisted plan dd9fd43f-f658-4837-9009-110891ef8d88 with zero candidates. The apply endpoint rejected invalid confirmation and the saved plan remained in preview state.

## Dashboard project view

Revision 38ebf7f added the dashboard project selector and live project-filtered job and asset lists. The deployed dashboard HTML and JavaScript were checked on node 45. The FRB project query returned 20 recent assets and no matching ResearchHub jobs. Historical experiments represented only by archived assets do not populate the job queue. Browser interaction was not exercised in this verification.

## FRB archive and registry reconciliation

The live FRB project catalog contained 142 verified registry records. All 141 entries across 14 formal run manifests, totaling 50,691,281,258 bytes, matched the registered sizes and SHA-256 metadata and had regular files at the recorded sizes. The remaining entry is the pinned working-tree archive in incoming; its 48,027,791-byte file passed a fresh SHA-256 checksum. The formal run reconciliation used file metadata and did not rehash every payload. The detailed report resides in the controller’s private consolidation manifests directory.

## Full SHA-256 recheck of the formal FRB archive

All 141 files from the 14 reconciled run manifests were reread on node 45. Their SHA-256 values matched the manifests, and file identity and metadata remained stable during each read. The verified files total 50,691,281,258 bytes. The per-file report is stored privately on the control node. This recheck covers existing formal archives.

## D4.42F shard metadata

ResearchHub verified the D4.42F metadata archive aceea7cb-5c83-46bf-873d-d34da7aaa8a6 on node 45. The 996 members include the full shard hash index and historical receipts. Of 496 expected shards, 271 were present on node 37 and 225 were represented by completion receipts. Receipt hashes matched the shard index. This batch transferred metadata only. The NAS payloads were not read or verified.

## D4.42F validation shards from node 37

The four validation shards present on node 37 were copied to node 45 with four parallel transfers. All matched the frozen shard SHA-256 values after transfer and publication. The four registry records total 2,147,484,160 bytes and reference the archived shard metadata. The 267 training shards on node 37 remain in place. The 225 shards represented by legacy NAS receipts remain unverified against live payloads.

## D4.42F training shard migration

Node 45 has 267 of 267 training shards and 4 of four validation shards from node 37, totaling 145,492,051,840 bytes. The registered verification records, archive manifests and on-disk sizes match the frozen SHA-256 index. All 11 files in the final batch also passed a fresh SHA-256 readback. The controller’s private availability index maps archived shards to their asset IDs. The other 225 shards remain documented by historical NAS receipts and their payloads have not been verified. Source copies on node 37 were retained.

## D4.42F legacy shard local-copy inventory

The controller saved a private inventory of the 225 legacy shard names across the six configured project locations. The filesystem inventory found 0 regular-file candidates requiring SHA-256 verification and 225 NAS link entries. Incomplete node probes: none. Symbolic links were not followed. A missing file in a checked project location does not rule out a copy elsewhere.

## Cross-node final checkpoint archive

ResearchHub verified 12 final checkpoints on node 45, totaling 412,964,038 bytes. The two batches cover FRB LM v12a (2 files from node 37), CRAFTS reconstruction (2 from node 43), D3.9 broad-direct fits (4 from node 39), and noise-curriculum retention (4 from node 213). A four-worker readback confirmed each file's SHA-256, size, and verified registry record. The private manifests preserve source paths and nearby run metadata. Training Git revisions and dataset versions remain unconfirmed. The source files were retained.

## Node 36 and 37 checkpoint and dataset split reconciliation

The checkpoint migration closure reconciled all 852 distinct contents from the selected node 36 and node 37 inventory with verified assets and canonical files of matching size. The final transfer batch independently recorded SHA-256 checks for its 486 objects.

All 30 dataset split source records in the follow-up inventory were matched to verified assets. 9 were newly registered (4,208,158 bytes) and 21 reused existing content, including repeats within the batch. A four-worker readback recomputed the canonical SHA-256 for all mapped records, which correspond to 9 distinct asset IDs. Sources were retained. The audit verifies file identity and content, while dataset version and experiment references still need separate provenance checks.

## Current D4.42F operating scope

The 45 archive supplies 271 verified D4.42F shards. The 225 entries backed only by legacy receipts remain historical and outside current migration and job inputs. Work continues with assets on reachable cluster nodes. The CPU smoke job ran on the designated worker and reported uploaded output. The archived result bytes and SHA-256 were independently reconciled.

## Online-node metadata migration

The four-lane incremental transfer moved 1,692 reports, configurations and results to the central archive (node 39: 611, node 43: 168, node 213: 913), totaling 184,520,928 bytes. The final audit confirmed the relative path, size and nanosecond modification time of each file. File contents were not hashed. The scan deferred 7,698 entries modified within its preceding 24 hours. The original files were retained. Offline NAS and FAST-FREX paths were excluded.

## Follow-up migration of recently modified online-node files

The four-lane transfer copied 7,698 additional reports, configurations and results (1,435,540,775 bytes) from nodes 39, 43 and 213. Source metadata was checked before and after each copy. All 9,390 files in the current selection matched relative path, size and nanosecond modification time on node 45. No payload hashes were calculated. Source birth times were recorded where available. Sources were retained.

## File identity for incremental migration

Treat files with the same exact basename, size in bytes, and modification timestamp at recorded precision as equivalent for migration. Record source creation time where available as provenance. The comparison uses the three fields above even when creation times differ or are unavailable. Preserve source node and relative path in the receipts. Skip repeat transfers without reading the file contents for hashing. Handle source cleanup separately through the approved file manifest.
