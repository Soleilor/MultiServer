# MultiServer

- Keep production SSH aliases, paths, credentials, inventory and experiment data outside Git.
- Use the configured SSH identities and audit only configured paths.
- Record the code revision, input asset versions and output allowlist for every experiment.
- Publish stable copies of completed result files and verify the archive before considering local cleanup.
- Check active task dependencies and backup status before proposing historical deletion. Present exact paths for approval.
- For cluster research work, use the `researchhub-operations` skill and the installed `multiserver` CLI/API/MCP entry points.
- Keep real SSH aliases, host addresses and storage paths in private configuration. Never add passwords or live inventories to this repository.
- Submit explicit resource requests and output allowlists, and register provenance for verified artifacts.
- Use cleanup only for configured cache roots and an exact reviewed manifest.
