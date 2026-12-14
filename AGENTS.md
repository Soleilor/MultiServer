# MultiServer

- Keep production SSH aliases, paths, credentials, inventory and experiment data outside Git.
- Retired PES on 2026-12-13. Submit new FRB experiments through MultiServer's configured Codex MCP/API on node 45. Never start `experiment_scheduler/pes`, `run-service.sh`, `scheduler.py` or `worker.py`. Keep historical PES ledgers and scientific outputs read-only unless a specific migration is requested.
- Use the configured SSH identities and audit only configured paths.
- Record the code revision, input asset versions and output allowlist for every experiment.
- Publish stable copies of completed result files and verify the archive before considering local cleanup.
- Check active task dependencies and backup status before proposing historical deletion. Present exact paths for approval.
- For cluster research work, use the `researchhub-operations` skill and the installed `multiserver` CLI/API/MCP entry points.
- Follow [`docs/CODEX_MULTISERVER_GUIDE.md`](docs/CODEX_MULTISERVER_GUIDE.md) when preparing task files, resources, monitoring and archival. Prefer `file_requirements` for indexed files so MultiServer resolves locations centrally.
- Keep real SSH aliases, host addresses and storage paths in private configuration. Never add passwords or live inventories to this repository.
- Keep Git as the editable source. Batch all documentation changes and archive them to server 37 once per day with `deploy/archive-docs-to-37.sh <ssh-host-alias>`. The script creates `/home/Liq/Code/ResearchHub-archive/MultiServer/docs/<YYYY-MM-DD>/<HHMMSS>/`, preserves repository-relative paths, and verifies `MANIFEST.sha256` remotely. Keep this documentation archive separate from the FRB data tree.
- Submit explicit resource requests and output allowlists, and register provenance for verified artifacts.
- Use cleanup only for configured cache roots and an exact reviewed manifest.
