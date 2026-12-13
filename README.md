# MultiServer

通过 SSH 盘点科研服务器，用 rsync 和 SHA-256 管理数据、权重与实验产物。计算节点使用自己的运行目录，按版本取输入，完成后按清单回传。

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

服务器注册表可通过 CLI、REST、MCP 或 Cluster 页面维护。`cluster remove` 会停用节点，保留其配置以供历史任务查询，并在存在排队或运行任务时拒绝停用。要重新启用使用 `cluster enable`。调度器会在每轮读取最新配置。

```bash
"$MS" --config "$CFG" cluster list
"$MS" --config "$CFG" cluster add node-46 --ssh-host CVAILab46 \
  --audit-path /home/liq/Code --usage-path /home/liq/Code
"$MS" --config "$CFG" cluster remove node-46
"$MS" --config "$CFG" cluster enable node-46
```

REST 提供 `GET /api/cluster/nodes`、`POST /api/cluster/nodes`、`DELETE /api/cluster/nodes/{node_id}` 和 `POST /api/cluster/nodes/{node_id}/enable`。MCP 提供对应的 `list_cluster_nodes`、`add_cluster_node`、`remove_cluster_node` 和 `enable_cluster_node` 工具。节点配置只接受 SSH 别名及绝对路径，不接受密码或密钥。

常驻某个 Worker 的数据可在私有集群配置中登记，例如 `"input_locations": {"raw-data-v1": "worker-a"}`。任务在 `inputs` 声明该 ID 后，只会在数据所在节点符合资源条件时分配。任务命令使用该节点上的数据路径。多个常驻输入必须能在同一个节点读取。

在 Worker 的私有配置中设置 `"asset_registry_url": "http://lab-control:8766"` 后，`multiserver fetch ASSET_ID` 可查询控制端资产库，再通过 `storage.ssh_host` 和 `storage.root` 读取归档。已配置的静态资产 ID 仍优先匹配。已登记资产必须通过校验并位于归档根目录内。首次下载会校验 SHA-256，后续取用复用已校验的本地缓存。

SSH Worker 可在控制端私有节点配置中设置 worker_fetch_launcher（指向已安装的取用命令）和可选的 worker_asset_cache。调度器在启动前预取任务 inputs 中声明的归档资产，将其缓存路径以 JSON 映射写入 MULTISERVER_INPUTS_JSON。预取失败时，任务进入启动失败状态。节点常驻输入仍使用其原有本地路径。

## 持久化任务队列

任务以 SQLite 存储在控制端 `~/.local/share/multiserver/jobs.sqlite3`，也可在配置中指定 `task_database`。提交 YAML 文件，至少包含 `name`。可选字段包含 `command`、`project`、`git_revision`、`seed`、`inputs`、`outputs`、`depends_on` 和 `resources`。资源字段包括 `gpu_type`、`gpu_count`、`min_gpu_memory_mib`、`cpu_count`、`ram_mib`、`scratch_gib` 和 `node_restrictions`。

```bash
"$MS" --config "$CFG" jobs submit experiment.yaml
"$MS" --config "$CFG" jobs list --state queued
"$MS" --config "$CFG" jobs status JOB_ID
"$MS" --config "$CFG" jobs cancel JOB_ID
"$MS" --config "$CFG" jobs retry JOB_ID
"$MS" --config "$CFG" jobs schedule
```

比较已保存的任务配置和归档指标：

```bash
"$MS" --config "$CFG" experiments compare EXPERIMENT_ID_A EXPERIMENT_ID_B
```

比较会读取注册表中的来源字段，并仅从文件名包含 `metrics`、`eval`、`score`、`summary` 或 `result` 的 JSON 资产提取有限大小的数值指标。找不到可读指标时会返回来源信息和读取错误，不会推断数值。

`depends_on` 接受已存在任务的 ID。调度器只会在所有依赖任务成功后预留并启动后续任务；依赖任务声明了 outputs 时，还会等待产物校验归档完成。依赖任务仍在排队或运行时，任务保持排队；依赖失败或取消时，任务保持排队并在 Dashboard 标记为“依赖任务失败”；取消该任务并使用已成功的依赖 ID 重新提交。任务提交时拒绝不存在或重复的依赖 ID。`schedule` 读取实时集群状态，按 GPU 型号与数量、空闲显存、CPU、可用内存、临时盘和节点限制选择节点，并在 SQLite 事务中预留 GPU。已被外部 GPU 进程占用或已由队列预留的 GPU 不会重复分配。SSH 后端无法阻止未登记进程在预留后启动，因此共享集群的严格隔离仍需管理员配置 Slurm/cgroup。

CPU、内存和 scratch 需求也会在同一 SQLite 原子事务中累计预留，任务结束或取消后释放。调度时 CPU 可用量按节点逻辑核心减去系统 1 分钟 load 和本平台预留量估算，内存和磁盘用实时 available 值扣除平台预留。SSH 后端无法为外部程序做强隔离。

任务提供 `git_revision` 时，值必须是完整的 40 或 64 位 Git commit ID。启动前 Worker 会检查工作目录属于 Git 仓库、当前 `HEAD` 与指定提交一致，并且 Git 工作区没有未提交或未跟踪文件。随后 Worker 从该提交生成任务专属源码快照，在快照中的对应工作目录执行，产物也从这个目录归档。成功且无需归档产物，或产物已成功归档后，Worker 会删除该任务快照。失败或取消的任务快照会保留以便排查，后续保留期清理尚未实现。任务日志和状态保留在 `worker_state_dir`。含 Git submodule 的提交或未展开的 Git LFS 指针暂不支持快照，任务会在启动前失败。未提供 `git_revision` 的旧工作流继续在原始工作目录运行，来源状态不会被标记为已验证。快照任务进程可通过 `MULTISERVER_GIT_REVISION` 与 `MULTISERVER_SOURCE_SNAPSHOT` 环境变量读取固定版本和快照路径。

任务 YAML 的执行字段使用参数数组，避免 shell 字符串拼接：

```yaml
name: frb-evaluation
working_directory: /home/research/Code/FRB信号检测
command: [python, evaluate.py, --config, config.yaml]
env:
  OMP_NUM_THREADS: "4"
resources:
  gpu_type: A100
  gpu_count: 1
  min_gpu_memory_mib: 16000
  cpu_count: 4
  ram_mib: 16000
  scratch_gib: 20
```

通过 `jobs run-next` 为一个可行任务预留资源并启动远程 worker。Worker 在服务器用户态独立运行，日志和状态保存在节点的 `worker_state_dir`，默认位于 `~/.local/state/multiserver/jobs`。用 `jobs status` 轮询状态、`jobs logs` 读取日志、`jobs cancel` 显式发送终止信号。
参数扫描使用独立 YAML 文件和 `parameters` 网格。命令参数及环境变量中以 `${parameter_name}` 引用扫描值。扫描最多展开 1000 个组合，并在一个 SQLite 事务中全部提交或全部回滚。每个任务保留共同的 `sweep_id`、组合序号和参数值，可从 API、MCP 或队列记录追踪。

```bash
"$MS" --config "$CFG" jobs sweep examples/sweep.example.yaml
```

API 使用 `POST /api/jobs/sweep` 提交相同结构。MCP 提供 `submit_parameter_sweep` 工具。命令数组会直接作为进程参数执行，模板值不会经 shell 求值。

持续自动调度可在持有集群 SSH 凭据的控制主机运行 `multiserver --config "$CFG" scheduler run`。若主机管理员已启用 systemd user lingering，可安装 `deploy/multiserver-api.service` 与 `deploy/multiserver-scheduler.service`。没有 lingering 或 root 权限时，可用 `deploy/multiserver-start-tmux.sh`、`multiserver-run-api.sh` 和 `multiserver-run-scheduler.sh`，并在该用户的 `crontab` 添加 `@reboot $HOME/.local/share/multiserver/source/deploy/multiserver-start-tmux.sh`。脚本从 mode 0600 的 `~/.config/multiserver/credentials.env` 读取凭据，不将密码放进命令行。部署后确认控制主机能通过 SSH 登录 Worker 和存储端，否则相应任务无法调度或归档。

若配置 `outputs`，任务成功后 `jobs status`、`jobs list`、API 或 MCP 查询会按该相对路径清单从 Worker 拉回文件，逐一核对大小和 SHA-256，再发布到配置的中心存储并登记来源。归档失败会保留 `artifact_archive_status=failed` 和错误信息，后续状态查询会重试。没有 `outputs` 的任务不会自动归档文件。

共享集群上 SSH 资源预留无法阻止未登记进程在预留之后启动。worker 不会因心跳超时自动重复执行任务。任务启动信息丢失时需要先在节点核对状态文件与进程，再人工恢复或重试。

## 实验工作流

在选定计算节点上安装本工具并使用同样的命令变量。v0.1 由使用者按资源和任务状态选择节点，并在该节点用现有的方式启动实验。

```bash
"$MS" --config "$CFG" fetch dataset-v1 --cache "$HOME/.cache/multiserver/assets"
```

`fetch` 返回经过校验的本地文件路径。运行实验时固定 Git 提交，将配置、日志、指标和权重写入该次实验独立目录。任务结束、文件写入停止后，准备私有的发布清单。清单以 `examples/run.example.json` 为例，逐项指定要回传的相对文件路径，在 `metadata` 中填写代码提交、种子与输入资产版本。

```bash
"$MS" --config "$CFG" publish project-run-001 /absolute/path/to/run /absolute/path/to/run.json
"$MS" --config "$CFG" verify project-run-001
```

为每次实验使用全局唯一的 run ID。发布端按清单把文件写入存储端暂存目录，逐个核对 SHA-256 后原子发布到 `runs/<run-id>/`。同一计算节点上重新执行相同的发布命令即可复用暂存文件。已发布的相同清单可以重复验证，冲突清单会报错。如果进程被强制终止并留下本机锁目录，确认该 run 已无发布进程后可用 `rmdir` 移除空锁目录，再重试。归档成功后，可将权重路径及 `verify` 返回的校验值登记为资产，供以后按版本拉取。

历史数据清理与独立备份仍由使用者管理。首次迁移历史文件前，应盘点活跃任务依赖和唯一副本。

## 项目索引

使用项目 ID 查询历史实验与归档资产。CLI 的 `projects list`、REST 的 `GET /api/projects` 和 MCP 的 `list_projects` 返回从持久化实验与资产记录汇总的项目 ID。可用 `assets search --project PROJECT_ID` 查询该项目的归档。

## Managed cache cleanup

在运行控制端的账户下，可将下面一行加入 crontab。默认每天按服务器本地时间 04:00 生成预览清单，摘要写入用户运行目录下的 `logs/cleanup-preview.log`。跨节点缓存用量和超过保留期的文件数保存在 logs/worker-cache-inventory.json，也可用 multiserver storage cache-inventory 立即查询。过期计数仅依据文件时间。清理预览的具体范围由控制端的 `managed_cache_roots` 决定。执行清理仍需使用已审核的计划 ID。

```cron
0 4 * * * /usr/bin/flock -n "$HOME/.local/share/multiserver/cleanup-preview.lock" "$HOME/.local/share/multiserver/source/deploy/multiserver-run-cleanup-preview.sh"
```


缓存文件清理只遍历私有配置中明确列出的 `managed_cache_roots`。文件必须超过 `cleanup_retention_days`（默认 30 天），与已验证 canonical asset 校验值相同，且没有任务或 pin 引用。清理计划包含精确路径、大小、inode、mtime 和 SHA-256，执行前会重新检查文件、资产副本及活跃引用，并用 `lsof` 或 `fuser` 确认文件没有打开句柄。相同计划也会列出超过保留期的失败或取消任务源码快照，但仅当 Worker 确认进程已退出且原 Git 提交仍可读取时才允许列入。快照清理会重新核对任务状态、路径、提交和保留时间，并保留任务日志与状态。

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

提供 `/api/cluster`、集群节点注册与停用接口、`/api/jobs`、任务状态、提交、取消、重试、日志、资源预留和执行接口，以及 `/api/experiments/compare` 和 `/api/assets` 检索、登记、详情和 pin 接口。绑定集群网卡时，能访问该网卡的客户端可直接调用 API。 Dashboard 的“实验对比”页面可输入至少两个任务或实验 ID，查看归档数值指标、配置、来源版本和复现命令。“Codex Gateway”页面展示 API 地址、CLI 与 MCP 配置、任务模板和最近提交记录。

在浏览器打开 `http://192.0.2.45:8766/` 使用 Dashboard。页面直接读取节点、任务和资产数据，不需要先登录。

## 资产注册

成功发布实验产物后，CLI 会把清单中的文件写入本地 SQLite 资产目录，保存 SHA-256、大小、项目和实验来源、代码版本、依赖、保留级别及备份与校验状态。检查点扩展名会被分类为 checkpoint。手工登记本地文件时 CLI 会先计算校验值：

```bash
"$MS" --config "$CFG" assets register /path/to/best.pt --type checkpoint --project frb --experiment run-001 --git-revision FULL_COMMIT
"$MS" --config "$CFG" assets search --project frb
"$MS" --config "$CFG" assets pin ASSET_ID
```

REST API 的资产登记接受调用者提供的校验值，并将校验状态记为 `unverified`；需在资产实际存储位置完成校验后，才能作为已验证归档对待。公开 API 支持检索、详情和 pin 状态维护。

## MCP Server

`multiserver-mcp` exposes cluster status and node management, task, experiment, asset and archive operations over MCP stdio. Set `MULTISERVER_CONFIG` in the MCP host environment to the private cluster configuration. Read-only tools are annotated read-only. Task submission, execution, cancellation, archive publishing and exact-manifest cleanup are separate write tools. Cleanup previews the full manifest and requires an exact plan ID confirmation before removal.

Example Codex MCP server entry:

```toml
[mcp_servers.multiserver]
command = "multiserver-mcp"
[mcp_servers.multiserver.env]
MULTISERVER_CONFIG = "/path/to/private/cluster.json"
```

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
