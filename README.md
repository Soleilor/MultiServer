# MultiServer

通过 SSH 盘点科研服务器，用 rsync 和 SHA-256 管理数据、权重与实验产物。计算节点使用自己的运行目录，按版本取输入，完成后按清单回传。

## 历史 PES 调度器

PES 已于 2026-12-13 退役。所有新实验统一通过 MultiServer 的 Codex MCP/API 提交到 node 45 控制端。PES 的代码快照、数据库和历史科研输出保留在 node 37 的退役归档中，旧任务状态不代表新的任务队列状态。详见 [`PES 退役记录`](docs/pes-retirement-2026-12-13.md)。

## 项目文档归档

项目文档以 Git 仓库为编辑源。每天集中将当天新增或修改的 README、AGENTS.md、docs、skills 及仓库内其他 Markdown、RST、AsciiDoc、TXT 文档归档到 37 服务器一次，减少频繁传输。归档保留仓库相对路径，每次运行创建独立时间快照，并在 37 上校验 SHA-256。归档位于 `/home/Liq/Code/ResearchHub-archive/MultiServer/docs/`，与 FRB 实验数据分开。

在已配置到 37 的 SSH 客户端上，从仓库根目录运行：

```bash
deploy/archive-docs-to-37.sh <ssh-host-alias>
```

脚本只从当前仓库向 37 上传文档，不读取或中转其他服务器上的实验数据。

## Codex 使用指南

面向 Codex 的任务编写、索引查找、提交预检、运行监控和产物归档流程见 [`docs/CODEX_MULTISERVER_GUIDE.md`](docs/CODEX_MULTISERVER_GUIDE.md)。日常使用时优先通过 `file_requirements` 让 MultiServer 从中央目录索引解析文件位置。

## 用户配额检查

需要查询用户配额时，可在服务器用户目录中安装 `quota` 检查工具：

```bash
deploy/install-quota-user.sh
quota --version
quota -s -f /home
```

该脚本只在用户 home 下安装命令，不启用或修改文件系统配额。六台现有服务器上的 `/home` 当前没有启用 quota。详情见 [`storage-quota.md`](docs/storage-quota.md)。

## 架构选择与适用边界

控制端使用 FastAPI、SQLite 和 SSH。SQLite 与控制服务一起运行，部署不需要单独维护 PostgreSQL。Dashboard 使用静态 HTML、CSS 和 JavaScript，由 FastAPI 提供；实验折线图使用原生 SVG。SSH Worker 由调度器按任务启动，适合当前无需管理员权限的服务器环境。集群 API 按用户要求不设账号密码或令牌，部署在可信内网中使用。

这套架构不提供 Slurm 或 cgroup 级别的资源隔离。SQLite 数据库和 Garage 对象存储都没有跨服务器复制，Garage 当前是单节点部署。控制端或 node 37 故障时，需要从其他位置恢复数据。若需要严格 GPU 隔离、服务高可用或副本容灾，需要后续增加管理员配置和独立备份目标。

## 部署

控制端和参与传输的计算节点需要 Python 3.9+、OpenSSH 客户端和 rsync 3.x。密码登录还需安装 `sshpass`。存储端需要 Python 3.9+、SSH 服务和 rsync 3.x。SSH 别名配置在执行命令的机器上。首次连接先核对主机指纹。仅做远程盘点时，远端需要 Python 和系统的 `df`、`du`。

```bash
git clone https://github.com/Soleilor/MultiServer.git
cd MultiServer
python3 -m venv .venv
.venv/bin/python -m pip install .
mkdir -p "$HOME/.config/multiserver"
cp examples/cluster.example.json "$HOME/.config/multiserver/cluster.json"
```

安装后提供 `researchhub` 和 `multiserver` 两个同义命令入口。新部署可使用规格命名 `researchhub`，已有脚本继续使用 `multiserver`。

修改私有配置中的 SSH 别名、存储目录和资产清单。将资产登记为稳定路径和实际 SHA-256，同一资产内容变更时使用新的版本 ID。省略某个节点或存储项的 `ssh_host` 表示该项在命令执行的本机。控制机的 `nodes` 可以列出整个集群。计算节点只需存储配置及本次所需资产。

存储根目录应当由实验账号管理，暂存目录与正式归档目录须在同一文件系统，且两者都应能由该账号写入。通过 Git 管理通用工具与研究代码，通过存储端归档数据和权重。

## 盘点

```bash
MS="$PWD/.venv/bin/multiserver"
CFG="$HOME/.config/multiserver/cluster.json"
"$MS" --config "$CFG" audit > inventory.json
```

若节点使用密码认证，在子命令前添加 `--password-auth`。CLI 会在终端提示输入密码，并通过 `sshpass` 的环境传递方式调用 SSH 和 rsync，密码不写入配置文件或进程参数：

```bash
"$MS" --config "$CFG" --password-auth audit
```

`audit_paths` 返回容量、可用空间、可用 inode 和挂载信息。`usage_paths` 可选，逐个运行限定在同一文件系统内的 `du`，用于盘点归档、项目副本和缓存等已知目录。大目录扫描有额外 I/O 开销，建议按需配置。部分路径或节点失败时仍输出可读取结果，退出码为 1。

读取实时集群遥测：

```bash
"$MS" --config "$CFG" cluster status
```

该命令报告在线状态、主机名、CPU 数量与负载、`/proc/meminfo` 内存数据、GPU 利用率与显存、GPU 计算进程和配置的磁盘容量。GPU 数据通过 `nvidia-smi` 读取。节点没有 NVIDIA GPU、未安装驱动或查询超时时，GPU 列表为空，其他遥测仍可返回。

服务器注册表可通过 CLI、REST、MCP 或 Cluster 页面维护。`cluster remove` 会停用节点，保留其配置以供历史任务查询，并在存在排队或运行任务时拒绝停用。要重新启用使用 `cluster enable`。调度器会在每轮读取最新配置。不同节点使用不同 SSH 密码时，可在控制端私有节点配置中设置 `ssh_password_env`，由服务启动脚本从私有凭据文件载入对应环境变量。该字段只通过控制端本地 CLI 配置，REST、MCP 和网页注册接口不接受它。密码值不会写入节点配置、任务规格或 API 响应。

```bash
"$MS" --config "$CFG" cluster list
"$MS" --config "$CFG" cluster add node-46 --ssh-host CVAILab46 \
  --audit-path /home/liq/Code --usage-path /home/liq/Code \
  --environment-launcher 'frb-py310-cuda12=["conda","run","--no-capture-output","-n","frb-py310-cuda12"]'
"$MS" --config "$CFG" cluster remove node-46
"$MS" --config "$CFG" cluster enable node-46
```

REST 提供 `GET /api/cluster/nodes`、`POST /api/cluster/nodes`、`DELETE /api/cluster/nodes/{node_id}` 和 `POST /api/cluster/nodes/{node_id}/enable`。MCP 提供对应的 `list_cluster_nodes`、`add_cluster_node`、`remove_cluster_node` 和 `enable_cluster_node` 工具。节点配置只接受 SSH 别名及绝对路径，不接受密码或密钥。节点配置中的 `environments` 将环境 ID 映射到启动命令参数数组，例如 `{"frb-py310-cuda12":["conda","run","--no-capture-output","-n","frb-py310-cuda12"]}`。只有确实安装并能运行该环境的节点才应登记它。任务填写 `required_environment` 后，调度器只考虑登记了相同 ID 的节点，并在原任务命令前加上该命令前缀。调度时会把解析后的命令前缀存入任务记录，后续环境配置变化不会改写已分配任务的启动方式。

常驻某个 Worker 的数据可在私有集群配置中登记，例如 `"input_locations": {"raw-data-v1": "worker-a"}`。任务在 `inputs` 声明该 ID 后，只会在数据所在节点符合资源条件时分配。任务命令使用该节点上的数据路径。多个常驻输入必须能在同一个节点读取。

在 Worker 的私有配置中设置 `"asset_registry_url": "http://lab-control:8766"` 后，`multiserver fetch ASSET_ID` 可查询控制端资产库，再通过 `storage.ssh_host` 和 `storage.root` 读取归档。已配置的静态资产 ID 仍优先匹配。已登记资产必须通过校验并位于归档根目录内。首次下载会校验 SHA-256，后续取用复用已校验的本地缓存。

SSH Worker 可在控制端私有节点配置中设置 worker_fetch_launcher（指向已安装的取用命令）和可选的 worker_asset_cache。调度器在启动前预取任务 inputs 中声明的归档资产，将其缓存路径以 JSON 映射写入 MULTISERVER_INPUTS_JSON。预取失败时，任务进入启动失败状态。非节点常驻输入如果没有配置取用器，也会拒绝启动，避免任务在缺少输入数据时运行。控制端会把 worker cache 中实际取用的资产登记为持久租约，任务完成或启动失败时释放，清理流程会保护仍有租约的摘要。节点常驻输入仍使用其原有本地路径。

## 持久化任务队列

任务以 SQLite 存储在控制端 `~/.local/share/multiserver/jobs.sqlite3`，也可在配置中指定 `task_database`。提交 YAML 文件，至少包含 `name`。可选字段包含 `command`、`priority`、`project`、`git_revision`、`seed`、`inputs`、`outputs`、`cleanup_paths`、`depends_on` 和 `resources`。`priority` 是 -1000 到 1000 的整数，默认 0。调度器先尝试较高优先级任务，同优先级按提交顺序处理；当前不可运行的任务会让位给其他可行任务。资源字段包括 `gpu_type`、`gpu_count`、`cpu_count`、`ram_mib`、`scratch_gib` 和 `node_restrictions`。旧任务中的 `min_gpu_memory_mib` 仍可读取，但调度器不使用它或实时显存占用排除节点。每张 GPU 都必须有利用率遥测且低于 `scheduler.max_shared_gpu_utilization_percent`（默认 50%）才可分配。已有外部进程或显存占用超过 64 MiB 的 GPU，也按同一个利用率阈值判断是否可共享。利用率达到 50% 或遥测缺失时，GPU 不参与调度。MultiServer 自身预留的 GPU 始终保持独占。任务启动后若发生 OOM，可用 `jobs diagnose-oom JOB_ID` 读取日志并列出更大显存节点候选。诊断为只读操作，不会自动重试，也不代表候选节点上的代码、数据和环境已经就绪。对于显存卡数充足的候选，诊断结果会给出可直接用于重试的 `retry_resource_overrides`。确认节点的代码和数据可用后，可在重试时应用该资源覆盖并保留父任务谱系，例如 `jobs retry JOB_ID --resources '{"node_restrictions":["43","bed0"],"gpu_type":"RTX 3090"}'`。未指定的资源字段沿用原任务。Dashboard 的 OOM 分析面板也可选择满足 GPU 数量的候选节点并发起同样的重试，提交前需要确认该节点的代码、数据、检查点和环境已就绪。

```bash
"$MS" --config "$CFG" jobs submit experiment.yaml
"$MS" --config "$CFG" jobs list --state queued
"$MS" --config "$CFG" jobs status JOB_ID
"$MS" --config "$CFG" jobs cancel JOB_ID
"$MS" --config "$CFG" jobs retry JOB_ID
"$MS" --config "$CFG" jobs retry JOB_ID --resources '{"node_restrictions":["43","bed0"],"gpu_type":"RTX 3090"}'
"$MS" --config "$CFG" jobs diagnose-oom JOB_ID
"$MS" --config "$CFG" jobs schedule
```

比较已保存的任务配置和归档指标：

```bash
"$MS" --config "$CFG" experiments compare EXPERIMENT_ID_A EXPERIMENT_ID_B
```

比较会读取注册表中的来源字段，并仅从文件名包含 `metrics`、`eval`、`score`、`summary` 或 `result` 的 JSON 资产提取有限大小的数值指标。找不到可读指标时会返回来源信息和读取错误，不会推断数值。

`depends_on` 接受已存在任务的 ID。调度器只会在所有依赖任务成功后预留并启动后续任务；依赖任务声明了 outputs 时，还会等待产物校验归档完成。依赖任务仍在排队或运行时，任务保持排队；依赖失败或取消时，任务保持排队并在 Dashboard 标记为“依赖任务失败”；取消该任务并使用已成功的依赖 ID 重新提交。任务提交时拒绝不存在或重复的依赖 ID。`schedule` 读取实时集群状态，按 GPU 型号与数量、GPU 利用率阈值、CPU、可用内存、临时盘、节点限制、环境 ID 和数据位置选择节点，并在 SQLite 事务中预留 GPU。已被外部 GPU 进程占用或已由队列预留的 GPU 不会重复分配。SSH 后端无法阻止未登记进程在预留后启动，因此共享集群的严格隔离仍需管理员配置 Slurm/cgroup。

CPU、内存和 scratch 需求也会在同一 SQLite 原子事务中累计预留，任务结束或取消后释放。调度时 CPU 可用量按节点逻辑核心减去系统 1 分钟 load 和本平台预留量估算，内存和磁盘用实时 available 值扣除平台预留。SSH 后端无法为外部程序做强隔离。

任务提供 `git_revision` 时，值必须是完整的 40 或 64 位 Git commit ID。启动前 Worker 会检查工作目录属于 Git 仓库、当前 `HEAD` 与指定提交一致，并且主仓库和每个子模块都没有未提交或未跟踪文件。初始化过的子模块必须处于主仓库记录的固定提交，Worker 会递归把这些提交加入任务专属源码快照。Git LFS v1 指针要求工作树中存在已物化的内容，Worker 会按指针中的 SHA-256 和大小校验后加入快照。带扩展字段的 LFS 指针、缺失或校验失败的内容会在启动前拒绝。任务在快照中的对应工作目录运行，产物也从这个目录归档。成功且无需归档产物，或产物已成功归档后，Worker 会删除任务快照。失败或取消的快照保留到配置的保留期限，只有原始代码、子模块和 LFS 内容仍可重建时才进入精确清理计划。任务日志和状态保留在 `worker_state_dir`。未提供 `git_revision` 的旧工作流继续在原始工作目录运行，来源状态不会被标记为已验证。快照任务进程可通过 `MULTISERVER_GIT_REVISION` 与 `MULTISERVER_SOURCE_SNAPSHOT` 环境变量读取固定版本和快照路径。

任务 YAML 的执行字段使用参数数组，避免 shell 字符串拼接：

```yaml
name: frb-evaluation
priority: 0
required_environment: frb-py310-cuda12
working_directory: /home/research/Code/FRB信号检测
command: [python, evaluate.py, --config, config.yaml]
env:
  OMP_NUM_THREADS: "4"
resources:
  gpu_type: A100
  gpu_count: 1
  cpu_count: 4
  ram_mib: 16000
  scratch_gib: 20
input_requirements:
  - filename: events-v4.h5
    asset_type: dataset
    project_id: frb-v42
    dataset_version: v4
outputs: [metrics.json, checkpoint.pt]
```

`input_requirements` lets the submitter name registered files without first searching the asset catalog. At submission, MultiServer matches each selector against registered asset metadata and resolves it to an asset ID. A selector must identify exactly one asset marked `verified`; a missing, unverified or ambiguous match rejects the whole submission before any job is queued and returns candidate records where available. Selectors support `filename`, `sha256`, `asset_type`, `project_id`, `experiment_id`, `dataset_version` and `git_revision`; include enough fields to identify the intended version. This reads the catalog and does not crawl server filesystems. Existing explicit `inputs` asset IDs remain supported. The resolved asset IDs and provenance are stored with the job, then the scheduler uses the registered locations and worker cache to fetch the files.

For an unregistered file or directory, Codex can give its absolute server path in `source_inputs`, or describe it with `file_requirements` to look it up in the central directory index. Exact `source_inputs` paths keep their existing behavior. Index-based selectors can locate files without Codex searching server directories:

```yaml
name: frb-evaluation
project: frb-v42
required_environment: frb-py310-cuda12
working_directory: /home/Liq/Code/FRB信号检测
command: [python, train.py]
source_inputs:
  - /home/Liq/Code/ResearchHub-archive/FRB/events-v4.h5
outputs: [metrics.json, checkpoint.pt]
resources:
  gpu_count: 1
  cpu_count: 4
```

提交中也可以用索引查找尚未登记为资产的文件：

```yaml
file_requirements:
  - filename: events-v4.h5
    name: events
    kind: file
    node_id: "37" # 可选，用于限定服务器
```

MultiServer 在控制端 SQLite 中只索引各服务器 `file_index_roots` 明确配置的目录，保存路径、类型、大小、修改时间和权限元数据，不复制文件内容，也不计算内容哈希。`asset_source_roots`、通用归档根目录和备份根目录不会自动纳入索引。索引扫描使用深度优先方式读取目录项，并行扫描多个服务器根目录。全量刷新会合并同一节点上互相包含的根目录，避免重复遍历；指定根目录时只扫描该根。完整扫描才会把未出现的旧路径标为不存在；遇到权限错误的部分扫描会保留旧记录。用 `storage index scan` 初始化或刷新索引，用 `storage index search` 搜索，用 `storage index status` 查看各根状态。Dashboard 的“存储”页也可查看和刷新索引。

任务完成后，声明的输出、归档和备份位置会增量写入索引；按任务清理的路径会从索引中标为不存在。索引命中的位置在取件前会重新读取该路径的元数据，若位置已变化便尝试同一文件的其他副本。相同文件名、大小和纳秒修改时间的副本可作为同一候选；同名但元数据不同且没有足够筛选条件时，提交会返回歧义和候选位置。服务器上由人工或其他程序直接改动的文件不会被实时监视，需要重新扫描对应根目录来更新。

```bash
"$MS" --config "$CFG" storage index status
"$MS" --config "$CFG" storage index scan --node-id 37
"$MS" --config "$CFG" storage index search --filename events-v4.h5
```

The command should normally load `MULTISERVER_INPUTS_JSON` in its code and read the path mapped by the input name. A path-only entry gets a default name from its basename, so the example input can be read as `json.loads(os.environ["MULTISERVER_INPUTS_JSON"])["events-v4.h5"]`. Add an optional `name` only when the program expects a different key. The matching node must list the path under `asset_source_roots` or `file_index_roots`. If more than one node contains the same exact path, submission returns the matching node IDs so the intended copy can be selected with an optional `node_id`. Missing paths and inaccessible candidates are reported before a job is queued. MultiServer validates the declared path, then stages it directly from the source server to the selected worker over SSH, without storing the input payload on the Codex workstation or controller disk. If the selected worker already hosts the input, the scheduler passes its original path in place. Otherwise, it creates a job-specific cache copy, records a cleanup receipt, and removes that copy after the job reaches a terminal state. Failed cleanup is retried by scheduler reconciliation. Source files remain intact. Source-cache cleanup uses `source_input_cleanup_timeout_seconds` from the private cluster configuration, defaulting to 15 seconds and accepting 1–3600. Failed cleanup retries back off for five minutes by default. Failed artifact archives also wait five minutes by default before retrying, configurable with `artifact_archive_retry_seconds`. An interrupted `uploading` archive attempt is retried after at least 15 minutes. A failed archive attempt waits for the configured retry interval unless a user explicitly triggers the archive API or MCP action. The scheduler checks all running jobs and handles at most one terminal cleanup or archive follow-up per cycle so unreachable Workers cannot delay fresh queue dispatch. The scheduler launches currently feasible queued work before reconciling terminal follow-ups, so a slow cleanup does not prevent a ready task from starting. After successful execution, declared `outputs` are transferred to the central archive and registered. Worker output cleanup follows the existing archive-before-delete rules. The selected worker must expose an SSH host for staging, and its Weft execution must use the same worker filesystem.

For code that needs to run on a different worker, submit the source repository path and full Git commit. MultiServer resolves the source node and dispatches the pinned snapshot with the task. Dataset and checkpoint locations can be declared in `source_inputs` in the same request:

```yaml
name: frb-evaluation
project: frb-v42
source_workspace:
  path: /home/Liq/Code/FRB信号检测
  node_id: "37" # optional when the path and commit identify one node
git_revision: 0123456789abcdef0123456789abcdef01234567
command: [python, train.py, --config, configs/eval.yaml]
source_inputs:
  - name: events
    path: /home/Liq/Code/ResearchHub-archive/FRB/events-v4.h5
outputs: [metrics.json, checkpoint.pt]
resources:
  gpu_count: 1
  cpu_count: 4
```

`git_revision` must be the full commit ID. The source worktree must be clean, including submodules. Set `source_workspace.path` to the repository subdirectory that should serve as the task working directory. Worker-local snapshots are removed after successful archival; cross-node staged workspaces and Weft exports are removed after the job reaches a terminal state. A failed cleanup is retried by scheduler reconciliation. The source repository remains unchanged. Submission fails before queue insertion when the path is outside configured source roots, the commit is unavailable or dirty, or the source is ambiguous.

When the source is registered as a verified asset, use `input_requirements`. Use `file_requirements` when a file needs to be found by name or path in the central directory index. Use `source_inputs` when Codex already knows the exact path. The standard Codex request contains the task command, resource needs, each input as an absolute server path, and important relative output paths. An optional input name can be supplied when the program expects a specific `MULTISERVER_INPUTS_JSON` key. Submit that declaration through `submit_experiment` (MCP) or `POST /api/jobs`; MultiServer handles worker placement, temporary input copies, result archival and eligible cleanup. Codex should not manually move datasets or intermediate files between servers. The Dashboard submission form accepts the same `source_inputs` JSON array.

At submission, the REST API, direct MCP gateway and CLI now return a placement report. Fixed node, GPU model/count and registered environment requirements are checked against the latest cluster snapshot. A request that cannot fit any known online node is rejected with per-node reasons. If a candidate node is offline or its snapshot is stale, MultiServer keeps the job queued and marks the result as unverified. Queued-job API responses and the Dashboard show whether the task is currently runnable, waiting on load or reservations, or still unverified, with expandable node-level reasons. This report uses cached telemetry for REST requests and does not add SSH probes to Dashboard refreshes.


通过 `jobs run-next` 为一个可行任务预留资源并启动远程 worker。Worker 在服务器用户态独立运行，日志和状态保存在节点的 `worker_state_dir`，默认位于 `~/.local/state/multiserver/jobs`。用 `jobs status` 轮询状态、`jobs logs` 读取日志、`jobs cancel` 显式发送终止信号。
参数扫描使用独立 YAML 文件和 `parameters` 网格。命令参数及环境变量中以 `${parameter_name}` 引用扫描值。扫描最多展开 1000 个组合，并在一个 SQLite 事务中全部提交或全部回滚。每个任务保留共同的 `sweep_id`、组合序号和参数值，可从 API、MCP 或队列记录追踪。

```bash
"$MS" --config "$CFG" jobs sweep examples/sweep.example.yaml
```

API 使用 `POST /api/jobs/sweep` 提交相同结构，使用 `GET /api/sweeps/{sweep_id}` 查询整组任务状态，并在至少两个成员成功后返回它们的配置与归档指标对比。CLI 可用 `sweeps status SWEEP_ID` 查看同一汇总。MCP 提供 `submit_parameter_sweep` 和只读的 `get_sweep_status` 工具。命令数组会直接作为进程参数执行，模板值不会经 shell 求值。

持续自动调度可在持有集群 SSH 凭据的控制主机运行 `multiserver --config "$CFG" scheduler run`。若主机管理员已启用 systemd user lingering，可安装 `deploy/multiserver-api.service` 与 `deploy/multiserver-scheduler.service`。没有 lingering 或 root 权限时，可用 `deploy/multiserver-start-tmux.sh`、`multiserver-run-api.sh` 和 `multiserver-run-scheduler.sh`，并在该用户的 `crontab` 添加 `@reboot $HOME/.local/share/multiserver/source/deploy/multiserver-start-tmux.sh`。脚本从 mode 0600 的 `~/.config/multiserver/credentials.env` 读取凭据，并从 `~/.config/multiserver/runtime.env` 读取 `MULTISERVER_API_HOST` 和可选端口，不将控制主机地址写死在部署模板中。可参考 `deploy/multiserver-runtime.env.example`。部署后确认控制主机能通过 SSH 登录 Worker 和存储端，否则相应任务无法调度或归档。

若配置 `outputs`，任务成功后 `jobs status`、`jobs list`、API 或 MCP 查询会按该相对路径清单从 Worker 拉回产物。SSH Worker 的目录产物会递归展开为普通文件，每个文件单独核对大小和 SHA-256，再发布到配置的归档存储并登记来源。符号链接和特殊文件会使该目录归档失败。Weft 任务通过其逐文件产物接口归档。归档失败会保留 `artifact_archive_status=failed` 和错误信息，后续状态查询会重试。没有 `outputs` 的任务不会自动归档文件。

归档存储可配置一个首选根目录和按顺序排列的 `fallbacks`。MultiServer 先检查已有的发布目录和可续传暂存目录，再按本次剩余文件大小、各目标实时可用空间和 `minimum_free_bytes` 选择位置。首选空间不足时会自动切换到下一个目标。新资产登记的是实际归档路径，因此取回权重、读取指标和验证归档时会自动路由到对应服务器。部署在多台服务器上的控制端和 Worker 取用器都需要包含该资产所在的归档目标配置。

```json
{
  "storage": {
    "root": "/archive/primary",
    "minimum_free_bytes": 322122547200,
    "fallbacks": [
      {
        "root": "/archive/secondary",
        "ssh_host": "archive-node",
        "node_id": "archive-node"
      }
    ]
  }
}
```

`minimum_free_bytes` 是归档写入后要保留的可用空间，以上示例为 300 GiB。首选根目录可在控制端本机，也可通过 `ssh_host` 指向远程归档节点。每个根目录必须唯一。新增归档目标不会移动已有资产，资产仍按登记的原路径读取。

普通 SSH 和 Weft 任务成功且声明的输出文件全部归档后，会自动清理这些文件在任务工作目录中的 Worker 副本，无需把整个项目目录配置为可清理范围。清理前会核对任务结束时记录的设备号、inode、大小和修改时间，并针对归档输出比对已登记资产的 SHA-256；还会检查活跃任务引用、硬链接、文件所有权及 Worker 端的实际路径。当前活动任务通过 `source_inputs` 引用某文件或目录时，重叠的输出会被保护。失败或取消任务的输出保留，Git 源码快照按其独立生命周期处理。额外中间文件必须逐项写入 `cleanup_paths`，只会在任务成功后删除。未声明的文件不会被扫描或删除。

```yaml
outputs: [metrics.json]
cleanup_paths:
  - metrics.json
  - temp/last-batch.bin
```

任务会先归档并登记 `metrics.json`，再删除 Worker 上的 `metrics.json` 和明确列出的中间文件。未列入 `outputs` 或 `cleanup_paths` 的文件保持原样。

共享集群上 SSH 资源预留无法阻止未登记进程在预留之后启动。Worker 心跳超时不会触发重复执行。调度器会检查 Worker 状态和实际进程，仍存活的孤儿任务继续保持运行；只有 Worker 和任务进程都不存在时才将任务标记失败并释放资源预留与缓存租约。节点暂时不可达或状态文件无法读取时，任务保持运行，需先核对进程状态再手动重试。

## 实验工作流

在选定计算节点上安装本工具并使用同样的命令变量。v0.1 由使用者按资源和任务状态选择节点，并在该节点用现有的方式启动实验。

```bash
"$MS" --config "$CFG" fetch dataset-v1 --cache "$HOME/.cache/multiserver/assets"
```

`fetch` 返回经过校验的本地文件路径。运行实验时固定 Git 提交，将配置、日志、指标和权重写入该次实验独立目录。任务结束、文件写入停止后，准备私有的发布清单。清单以 `examples/run.example.json` 为例，逐项指定要回传的相对文件路径，在 `metadata` 中填写代码提交、种子与输入资产版本。

```bash
"$MS" --config "$CFG" publish project-run-001 /absolute/path/to/run /absolute/path/to/run.json
"$MS" --config "$CFG" archive verify project-run-001
"$MS" --config "$CFG" assets fetch dataset-v1 --cache "$HOME/.cache/multiserver/assets"
```

`archive verify` 和 `assets fetch` 是规格中的分组命令。兼容旧脚本的顶层形式 `verify RUN_ID` 和 `fetch ASSET_ID --cache DIR` 仍然可用。

为每次实验使用全局唯一的 run ID。发布端按清单把文件写入存储端暂存目录，逐个核对 SHA-256 后原子发布到 `runs/<run-id>/`。同一计算节点上重新执行相同的发布命令即可复用暂存文件。已发布的相同清单可以重复验证，冲突清单会报错。如果进程被强制终止并留下本机锁目录，确认该 run 已无发布进程后可用 `rmdir` 移除空锁目录，再重试。归档成功后，可将权重路径及 `verify` 返回的校验值登记为资产，供以后按版本拉取。

历史数据清理与独立备份仍由使用者管理。首次迁移历史文件前，应盘点活跃任务依赖和唯一副本。

## 项目索引

项目 ID 可从任务和资产记录自动汇总，也可登记仓库与文档元数据。`projects list` 保持返回项目 ID 列表，`projects register` 写入项目资料，`projects get` 返回资料和任务、资产计数。REST 提供 `GET /api/projects`、`GET /api/projects/{project_id}` 和 `POST /api/projects`，MCP 的 `list_projects` 同时包含登记项目。科研项目页面展示仓库、文档位置和项目资产概况。可用 `assets search --project PROJECT_ID` 查询归档。

```bash
"$MS" --config "$CFG" projects register frb-search \
  --name "FRB Search" \
  --repository "git@example.org:group/frb-search.git" \
  --documentation-path "/home/liq/Code/FRBSearch/docs"
"$MS" --config "$CFG" projects get frb-search
```

## Managed cache cleanup

在运行控制端的账户下，可将下面一行加入 crontab。默认每天按服务器本地时间 04:00 生成预览清单，预览先读取密码登录凭据，再扫描 Worker 缓存；摘要分别统计控制端缓存、Worker 缓存和失败任务快照，并写入用户运行目录下的 `logs/cleanup-preview.log`。跨节点缓存用量和超过保留期的文件数保存在 logs/worker-cache-inventory.json，也可用 multiserver storage cache-inventory 立即查询。过期计数仅依据文件时间。清理预览扫描配置的控制端 `managed_cache_roots` 和各节点 `worker_asset_cache`。执行清理仍需使用已审核的计划 ID。

```cron
0 4 * * * /usr/bin/flock -n "$HOME/.local/share/multiserver/cleanup-preview.lock" "$HOME/.local/share/multiserver/source/deploy/multiserver-run-cleanup-preview.sh"
```


控制端缓存清理只遍历私有配置中明确列出的 `managed_cache_roots`。Worker 缓存从每个已配置节点的 `worker_asset_cache` 路径中筛选。文件必须超过 `cleanup_retention_days`（默认 30 天），与已验证 canonical asset 校验值相同，且没有任务或 pin 引用。Worker 缓存还必须是所属用户创建的普通文件，不能是硬链接或符号链接。清理计划包含精确节点、路径、大小、inode、mtime 和 SHA-256，执行前会重新检查文件、资产副本及活跃引用，并在对应节点用 `lsof` 或 `fuser` 确认文件没有打开句柄。相同计划也会列出超过保留期的失败或取消任务源码快照，但仅当 Worker 确认进程已退出且原 Git 提交仍可读取时才允许列入。快照清理会重新核对任务状态、路径、提交和保留时间，并保留任务日志与状态。

```bash
"$MS" --config "$CFG" storage cleanup --dry-run
"$MS" --config "$CFG" storage cleanup --apply PLAN_ID
```

执行命令后，终端会要求输入精确的 `DELETE PLAN_ID` 确认。清理仅对配置的缓存目录生效，不会将历史项目目录当作缓存。每次删除前后都会将清单事件同步写入本地审计日志。API 与 MCP 也提供预览和带计划 ID 确认的执行接口。

## REST API

API 与 Dashboard 不要求账户、密码或 Token。服务器部署默认绑定本机回环地址：

```bash
export MULTISERVER_CONFIG="$HOME/.config/multiserver/cluster.json"
multiserver-api
```

提供 `/api/cluster`、集群节点注册与停用接口、`/api/cluster/history`、`/api/jobs`、任务状态、提交、取消、重试、日志、OOM 诊断、资源预留、执行和成功任务归档重试接口 `/api/jobs/{job_id}/archive`，以及 `/api/storage/cleanup/history` 清理计划历史查询和 `/api/storage/assets-summary` 项目资产登记汇总。资产汇总按项目显示已验证逻辑体积、唯一校验内容和重复内容估算，不遍历服务器文件树，也不等同于文件系统实际占用。任务日志支持 `offset` 增量读取，Dashboard 在任务运行时每 2 秒拉取新增内容，并在关闭窗口后停止轮询。MCP 提供只读的 `diagnose_gpu_oom` 工具。还提供 `/api/assets` 检索、登记、详情和 pin 接口。资产检索支持 `limit`、`offset`、名称或哈希查询、类型和固定状态筛选。默认响应仍是资产数组，增加 `include_total=true` 后返回 `items`、`total`、`limit` 和 `offset`，可用于服务端分页。常驻调度器每分钟采样各节点 CPU 负载、内存、GPU 利用率和 `/home` 用量，默认保留 30 天；可通过 `telemetry_sample_interval_seconds` 和 `telemetry_retention_days` 调整。Dashboard 的集群页提供 1 小时到 7 天的历史曲线。绑定集群网卡时，能访问该网卡的客户端可直接调用 API。实验记录可通过 `GET /api/experiments` 按名称或任务 ID、项目、状态、数据版本、Git 版本、seed 和执行节点筛选，MCP `search_experiments` 使用同一只读查询且不轮询 Worker。Dashboard 的“实验对比”页面提供这些筛选项，可勾选记录后比较归档数值指标、学习曲线、配置、来源版本和复现命令，也可手工输入至少两个任务或实验 ID。指标 JSON 可用 `curves` 保存训练曲线，支持数值数组、`steps`/`values` 对象或 `{step, value}` 点列表。每个指标最多保留 1000 个曲线点，每个 JSON 文件最多提取 50 个指标曲线。“Codex Gateway”页面展示 API 地址、CLI 与 MCP 配置、任务模板和最近提交记录。

在浏览器打开 `http://192.0.2.45:8766/` 使用 Dashboard。页面直接读取节点、任务和资产数据，不需要先登录。

## 资产注册

成功发布实验产物后，CLI 会把清单中的文件写入本地 SQLite 资产目录，保存 SHA-256、大小、项目和实验来源、代码版本、依赖、保留级别及备份与校验状态。检查点扩展名会被分类为 checkpoint。手工登记本地文件时 CLI 会先计算校验值：

```bash
"$MS" --config "$CFG" assets register /path/to/best.pt --type checkpoint --project frb --experiment run-001 --git-revision FULL_COMMIT
"$MS" --config "$CFG" assets search --project frb
"$MS" --config "$CFG" assets pin ASSET_ID
```

REST API 的资产登记接受调用者提供的校验值，并将校验状态记为 `unverified`；需在资产实际存储位置完成校验后，才能作为已验证归档对待。公开 API 支持检索、详情和 pin 状态维护。资产列表中的“来源”可查看依赖谱系，缺失的历史依赖会显示为未登记节点。REST 路由为 `GET /api/assets/{asset_id}/dependencies`，MCP 工具为只读的 `get_asset_dependency_graph`。图默认最多返回 500 个节点，支持将上限调至 5000，并用 `truncated` 标记达到上限的结果。

## MCP Server

`multiserver-mcp` exposes cluster status and node management, task, experiment and asset operations over MCP stdio. Read-only tools are annotated read-only. Task submission, execution, cancellation and exact-manifest cleanup are separate write tools. Cleanup previews the full manifest and requires an exact plan ID confirmation before removal.

For a Codex workstation, set `MULTISERVER_API_URL` so MCP forwards operations to the central ResearchHub API and uses its persistent queue. This avoids opening a second local database or requiring Codex to SSH into workers. The `archive_experiment` tool takes a succeeded job ID and retries transfer and registration for that job’s declared output allowlist. It returns the updated archive and cleanup states. Use the private API address reachable from the workstation:

```toml
[mcp_servers.researchhub]
command = "/path/to/python3"
args = ["-m", "multiserver.mcp_server"]
cwd = "/path/to/MultiServer"

[mcp_servers.researchhub.env]
MULTISERVER_API_URL = "http://<control-plane-host>:8766"
PYTHONPATH = "/path/to/MultiServer"
```

Alternatively, set `MULTISERVER_CONFIG` to a private cluster configuration to run the gateway directly on the control host. REST mode supports task submission, status, cleanup and archival retries. `archive_experiment` accepts a successful job ID and retries only the outputs already declared in that job. Direct gateway mode also supports publishing an explicit manifest from a local source directory.

## Direct migration of historical files

Run the migration on the destination server. It opens direct SSH connections to the sources and writes files locally on the destination. A private specification selects which source directories and file patterns to include. Keep the specification and generated plan outside Git.

~~~json
{
  "destination": "/absolute/path/to/destination",
  "sources": [
    {
      "id": "worker-a",
      "host": "worker-a-ssh-alias",
      "root": "/absolute/path/to/project",
      "include": ["*.md", "*best.pt", "*final.pt"],
      "exclude": [".git", ".cache", "nas", "*fast-frex*"]
    }
  ]
}
~~~

The destination directory must exist. Pattern matching accepts both project-relative paths and basenames. The plan groups files by exact basename, size and modification timestamp at nanosecond precision. Each group keeps every source path and transfers one copy. No content hash is required. Use the configured SSH identity or supply the password through the existing runtime environment variable.

~~~sh
multiserver-migrate plan private-spec.json private-plan.json
multiserver-migrate --workers 4 run private-plan.json --min-free-bytes 300000000000
multiserver-migrate status private-plan.json
multiserver-migrate verified private-plan.json private-verified.json
~~~

Keep the plan and rerun the same command after interruption. It skips complete matching copies and retries unfinished files from their start. A source that changes during the copy is left pending. A destination conflict is left in place. The optional free-space reserve is checked before starting the transfer. All-zero transfer blocks are written as sparse holes on compatible filesystems. Capacity planning still uses logical file size and the SSH stream still carries the full payload. The verified manifest maps each matching archive copy to its planned source paths and excludes missing or conflicting copies. Keep it private and use it as input to source-side review. Cleanup requires a separately reviewed manifest and a fresh check for active dependencies.


### Optional MLflow tracking

ResearchHub can run a user-level MLflow Tracking Server beside the control plane. Install it in its own Python 3.10 environment with `deploy/install-mlflow-user.sh <private-host> [port]`. The installer writes a mode 0600 configuration at `~/.config/multiserver/mlflow.env`. The MLflow server has a matching tmux startup hook and optional user-systemd unit. The deployment example is in [`mlflow.env.example`](examples/mlflow.env.example).

Add an `mlflow` object to the cluster JSON to sync terminal jobs after required output archival. ResearchHub reuses one MLflow run per job ID and stores retry state in its SQLite queue. If the tracking server is unavailable, job completion and artifact archival remain intact, and later refreshes retry the sync. The client connects directly by default, without using configured HTTP proxies.

```json
"mlflow": {
  "tracking_uri": "http://researchhub-master.example:5000",
  "experiment_name": "ResearchHub",
  "timeout_seconds": 10,
  "use_system_proxy": false,
  "sync_jobs_created_after": 1797137800.0
}
```

`sync_jobs_created_after` is an optional Unix timestamp that limits synchronization to newer jobs. Omit it when the existing queue should also be imported. An optional `auth_header_env` names an environment variable containing the complete Authorization header value. Omitting `mlflow` disables tracking. ResearchHub continues to archive model and result files in its artifact store. MLflow receives run metadata and numeric metrics from verified archived JSON outputs.
