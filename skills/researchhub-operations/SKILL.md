---
name: researchhub-operations
description: Use MultiServer for research cluster status, experiment submission and monitoring, versioned asset retrieval, verified artifact archiving, experiment comparison, and cache cleanup previews. Trigger when a user asks Codex to run or manage research experiments across registered servers.
---

# ResearchHub operations

1. Load the private cluster configuration through the installed MultiServer CLI. Do not copy host passwords or private server paths into Git.
2. Read `cluster status` before selecting resources. Treat externally occupied GPUs as unavailable. SSH scheduling reserves resources but cannot enforce isolation from unmanaged processes.
3. Submit experiments with a fixed working directory, command argument array, project, Git revision, seed, input asset IDs, output allowlist, and explicit GPU, CPU, memory, and scratch requirements.
4. Start one feasible job with `jobs run-next`. Poll `jobs status`, inspect `jobs logs`, and only cancel when cancellation is requested.
5. Fetch registered assets by version and verify their SHA-256 before use. Reuse the worker cache instead of making uncontrolled dataset copies.
6. If `outputs` is configured, successful job polling automatically fetches only those files, verifies size and SHA-256, publishes them centrally and registers provenance. Review `artifact_archive_status` and its error when polling. Manual archive remains available for completed jobs without an output allowlist.
7. Compare experiments through `experiments compare`. Report which metrics were actually read and preserve missing metric errors.
8. Begin cleanup with `storage cleanup --dry-run`. Review the exact manifest, active references, pin state, verified canonical copy and backup status. Apply only an explicitly approved plan ID and verify the audit record.
9. Historical project directories, raw observations, annotations, unique checkpoints and unknown files are outside managed cache cleanup unless a specific migration manifest and approval cover them.

Use the REST API for Dashboard-backed operations and MCP tools when available. Keep read-only queries separate from write actions. Do not claim job isolation that the SSH backend cannot enforce.
