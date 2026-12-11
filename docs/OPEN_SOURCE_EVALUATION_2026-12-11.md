# Open-source components for ResearchHub

Evaluation date: 2026-12-11. Sources were the projects' own repositories, release metadata and documentation. Feature descriptions below are vendor/project claims unless they are conclusions about compatibility with the audited cluster. This is an implementation-fit review, not an independent performance benchmark.

## Questions

1. Which named projects can directly serve six heterogeneous, already-running Linux GPU hosts where the operator has SSH and ordinary-user access but no sudo on node 45?
2. Which tools fill distinct scheduler, experiment-tracking, portal and artifact roles, and what infrastructure or license constraints do they bring?
3. Which components should be piloted before adding more custom scheduling, source-staging and tracking code?

## Finding

The projects divide into four different layers. Slurm is a full administrator-managed scheduler. Slurm-web and Open OnDemand sit above existing HPC infrastructure. SkyPilot and ClearML provide broader orchestration, with different assumptions about clouds, Kubernetes, service deployment and identity. MLflow provides experiment tracking rather than GPU scheduling. **Weft is the closest direct match to this cluster's ordinary-user, SSH-connected, independent-filesystem workflow, but its GitHub repository has no published release and only two stars as of the evaluation date.** Its author reports the matching features, so it should receive an isolated pilot before replacing the running ResearchHub control plane or before ResearchHub builds another source and input staging subsystem.

## Method

I checked each named project's official repository, README or deployment documentation, license file and GitHub release metadata. I compared them against six observed conditions from the server audit and deployment record: heterogeneous existing nodes, ordinary-user operation, no system-wide scheduler, SSH/password access, independent host filesystems, and the current need to preserve active jobs. I did not install the evaluated systems on research nodes or treat project-authored feature claims as independently benchmarked results.

## Comparison

| Project | Role and relevant capabilities | Deployment and permission fit | License | Assessment for this cluster |
|---|---|---|---|---|
| [Slurm](https://github.com/SchedMD/slurm) | Cluster resource manager with centralized controller, per-node daemons, accounting, partitions, dependencies and scheduler-managed allocations. | Strongest option for enforced GPU/CPU reservations when administrators can configure daemons, authentication, cgroups and node policy. It is a site-level installation, so the current `liq` account alone cannot make it a safe drop-in. | GNU GPL, with some contrib tools separately licensed. | Keep as a future backend if the lab administrator offers a managed Slurm installation. Do not deploy it across the current nodes from an ordinary account. |
| [Slurm-web](https://github.com/rackslab/slurm-web) | Dashboard and API views for Slurm jobs, accounts, QOS, reservations and utilization; supports time-series visualization through Prometheus integration. | Requires an operating Slurm environment and its REST interface. It uses Slurm REST interfaces such as `slurmrestd`, adds a UI layer, and does not schedule independent SSH workers. | MIT. | Reconsider only if Slurm becomes available. It could replace some dashboard views, not the current job backend by itself. |
| [SkyPilot](https://github.com/skypilot-org/skypilot) | Unified submission across Kubernetes, Slurm and supported clouds, with provisioning, resource selection and cloud-cost features. | Best suited when the compute inventory includes supported clouds or an existing Kubernetes/Slurm cluster. The current project is a set of pre-existing SSH hosts without those control planes, so adoption would add infrastructure assumptions. | Apache-2.0. | Keep as an option for cloud bursting or a future K8s/Slurm integration, not as the first backend for these six nodes. |
| [ClearML](https://github.com/clearml/clearml) and [ClearML Agent](https://github.com/clearml/clearml-agent) | Experiment tracking, queues, remote execution, pipeline orchestration and artifact storage. The agent README describes virtualenv and Docker execution and bare-metal deployment. | A central ClearML Server can run through Docker, cloud images or Kubernetes. Its documented ports and service containers add a separately operated control plane. ClearML has its own server authentication and API credential model. It would need a separate identity and access decision before being used as a direct UI/API replacement. | Python SDK and Agent repositories are Apache-2.0. The [ClearML Server license](https://github.com/clearml/clearml-server/blob/master/LICENSE) is SSPL-1.0. | Consider SDK-level tracking or a separate pilot only after deciding whether the server's SSPL terms and identity model fit. It is not a rootless drop-in for the current node 45 service. |
| [MLflow](https://github.com/mlflow/mlflow) | Experiment parameters, metrics, tags, model/artifact tracking and comparison through a tracking API. | Can complement the existing scheduler and storage plane. It does not choose nodes, reserve GPUs, or launch workers. A tracking server still needs a database and artifact location with an explicit backup policy. | Apache-2.0. | Best near-term reuse candidate for experiment tracking, after the platform has stable job and asset provenance fields. Integrate it as an optional sink, not a replacement scheduler. |
| [Weft](https://github.com/osteele/weft) | The project README describes an SSH/agent orchestrator with a local ledger, persistent host agents and queues, dependency handling, data-locality-aware placement, source/input staging, host caches, per-job artifacts, and CLI/TUI/browser views. Its comparison document positions it for unmanaged hosts and independent filesystems. | The documented host setup uses SSH and installs prerequisites with `apt-get`/`sudo` or Homebrew unless the required tools already exist and setup uses `--skip-prerequisites`. It requires Go 1.27.1 or newer for agent builders. Node 45 lacks sudo, and the repo has no published release. | MIT. | Best functional-fit candidate for a contained prototype. GitHub reported two stars on 2026-12-11, its latest push was 2026-11-28, and the repository had no published GitHub release. Its feature claims overlap with missing ResearchHub input staging and source snapshots, but adoption and release evidence are insufficient to replace the working platform without a controlled pilot. |
| [Open OnDemand](https://github.com/OSC/ondemand) | Browser portal, interactive applications, shell access and multi-cluster views for established HPC sites. | It is an access layer built around existing cluster services and site authentication; it does not replace the scheduler or provide ResearchHub's artifact lifecycle. | MIT. | Useful if the lab wants a supported HPC portal around Slurm or another site scheduler. Not a standalone multi-server worker manager here. |

## Fit to the current platform

### Scheduling and enforcement

Slurm remains the clearest route to strict resource isolation because it is designed around an administrator-managed controller and node daemons. That benefit depends on administrator participation. The current SSH backend and Weft-style host agents work within ordinary user privileges, but neither can prevent unrelated processes from using a GPU after it has been observed as free. ResearchHub documents this limitation and should continue to report reservations as cooperative rather than enforced.

### Experiments and artifacts

ClearML and MLflow overlap with experiment tracking but do not have identical operating costs. ClearML combines tracking and agent orchestration but introduces a separate server, deployment requirements and SSPL server code. MLflow is narrower and can complement the existing queue without replacing it. Weft claims built-in source/input staging and host caches, which are the largest data-plane gaps in the current implementation, but these capabilities have not yet been validated on the six-node environment.

### Portal and API

Slurm-web and Open OnDemand both assume an underlying HPC environment. Slurm-web visualizes Slurm state, while Open OnDemand provides broader interactive access to compute resources. Neither is a direct replacement for the current API, queue and artifact registry when no Slurm service exists.

## Decision and pilot gate

1. Keep the current SSH backend as the operational path while it continues to pass live cluster and archive checks. Its deployed API, scheduler, artifact archive and selected backup currently work on node 45.
2. Prototype Weft in a disposable workspace before implementing another source-sync or input-cache engine. Use only a mock worker or an explicitly disposable test directory, `--skip-prerequisites` when its tools are already installed, and no active research working directories.
3. Compare the prototype against ResearchHub on one representative task, a dependency chain, an upload interruption/retry, independent filesystems, node-local cache reuse, and a disconnected host. Record whether the agent can be built and run without root on the target versions of Ubuntu and Go.
4. Keep MLflow as a separate tracking integration candidate. First map ResearchHub's `job_id`, `sweep_id`, Git revision, dataset version, metrics files, artifact IDs and backup status to MLflow run and artifact fields.
5. Add a Slurm backend only after the site administrator confirms installation and resource-isolation policy. Add Slurm-web or Open OnDemand only if that managed service exists and their views materially reduce duplicate work.

## Limitations

The capability comparison is based on primary-source documentation, not head-to-head execution tests. The Weft documentation is self-reported, its repository had two GitHub stars and no published GitHub release on 2026-12-11, and its recent push date does not establish production maturity. GitHub star counts and release state change over time. The ClearML server license statement is a repository metadata and license-file check, not legal advice.

## Primary sources

- [Slurm repository and license](https://github.com/SchedMD/slurm), [Slurm administrator quick start](https://slurm.schedmd.com/quickstart_admin.html)
- [Slurm-web repository](https://github.com/rackslab/slurm-web), [Slurm-web documentation](https://docs.rackslab.io/slurm-web/)
- [SkyPilot repository](https://github.com/skypilot-org/skypilot), [SkyPilot supported infrastructure](https://docs.skypilot.co/en/latest/)
- [ClearML SDK](https://github.com/clearml/clearml), [ClearML Agent](https://github.com/clearml/clearml-agent), [ClearML Server deployment repository](https://github.com/clearml/clearml-server)
- [MLflow repository and license](https://github.com/mlflow/mlflow), [MLflow self-hosting documentation](https://mlflow.org/docs/latest/self-hosting/)
- [Weft repository](https://github.com/osteele/weft), [Weft comparison to Slurm](https://github.com/osteele/weft/blob/main/docs/design/comparison-to-slurm.md)
- [Open OnDemand repository and installation documentation](https://github.com/OSC/ondemand)
