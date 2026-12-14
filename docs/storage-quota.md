# User-space quota inspection

The `quota` inspection binary is installed under `~/.local/bin/quota` on nodes 36, 37, 39, 43, 45 and 213. The repository installer is `deploy/install-quota-user.sh`. It selects the package candidate from the server's configured APT indexes, verifies the package SHA-256, extracts it into the current user's home directory, and does not call `sudo` or modify system package state. Temporary files and package downloads stay under `/home`.

Installed package versions on 2026-12-13 were:

| Node | Ubuntu | Quota package |
|---|---|---|
| 36 | 22.04 | 4.06-1build2 |
| 37, 39 | 18.04 | 4.04-2ubuntu0.1 |
| 43, 45, 213 | 20.04 | 4.05-1 |

Run `quota --version` to confirm the user-space installation. To query only the `/home` filesystem for the current user, use `quota -s -f /home`. Do not omit `-f /home`, because that could query quota-enabled filesystems beyond the permitted home path.

Installing the command does not enable disk quotas. The inspected `/home` mount on node 36 is XFS with `noquota`. Nodes 37, 39, 43, 45 and 213 use ext4 without quota mount options. Node 37 also has no quota database files at the `/home` filesystem root. The quota query on node 37, 39, 45 and 213 reported that `/home` has no quota enabled. The bounded query on nodes 36 and 43 did not return within four seconds, although their mount options also show quotas disabled or unconfigured.

Enabling limits requires administrator-controlled filesystem configuration. Non-XFS quota formats require quota files at the filesystem root and quota activation. XFS quota accounting must be enabled through mount configuration. The user-space install script deliberately does not change those settings. See the Ubuntu `quotaon(8)` manual for the filesystem-specific requirements.
