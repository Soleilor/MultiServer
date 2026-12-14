# Codex 使用 MultiServer 指南

本文用于指导 Codex 通过 MultiServer 提交、监控和归档科研任务。服务器信息由 MultiServer 私有配置和索引维护。Codex 在任务请求中说明代码位置、输入文件条件、资源需求和重要输出即可。

## 提交前

1. 读取当前集群状态，确认节点在线情况、GPU 利用率、任务预留和可用磁盘空间。不要根据旧对话里的节点状态推断当前状态。
2. 确认代码的服务器路径和完整 Git commit。需要调度到其他节点时，使用 `source_workspace`，让 MultiServer 检查干净工作区并准备任务快照。
3. 用 `input_requirements` 指定已登记的资产。用 `file_requirements` 按文件名、路径或元数据查找尚未登记为资产的文件。仅当用户已给出确切路径时，使用 `source_inputs`。
4. 写清 GPU 张数、GPU 型号（有要求时）、CPU、内存、临时空间和节点限制。不要用显存占用直接排除节点。当前调度规则按 GPU 利用率和已有预留判断是否可共享，启动后若 OOM，再分析日志并诊断候选节点。
5. 列出需要保留的输出相对路径。把可丢弃的中间文件逐项写进 `cleanup_paths`。不要要求清理整个项目或数据目录。

## 推荐提交结构

```json
{
  "name": "frb-evaluation",
  "project": "frb-v42",
  "source_workspace": {
    "path": "/home/Liq/Code/FRB信号检测"
  },
  "git_revision": "0123456789abcdef0123456789abcdef01234567",
  "command": ["python", "train.py", "--config", "configs/eval.yaml"],
  "required_environment": "frb-py310-cuda12",
  "resources": {
    "gpu_count": 1,
    "cpu_count": 4,
    "ram_mib": 16000,
    "scratch_gib": 40
  },
  "file_requirements": [
    {
      "filename": "events-v4.h5",
      "name": "events",
      "kind": "file",
      "node_id": "37"
    }
  ],
  "outputs": ["metrics.json", "checkpoint.pt"],
  "cleanup_paths": ["temporary-cache.bin"]
}
```

`node_id`、`name`、`kind`、`size_bytes` 和 `mtime_ns` 都可按需提供。若多个同名文件的大小或修改时间不同，MultiServer 会返回候选并拒绝模糊提交。相同文件名、大小和纳秒修改时间的条目视为同一候选副本。MultiServer 会优先选择归档或备份位置，并在暂存前重新检查路径元数据。

不要把 SSH 密码、令牌、私有配置或凭据写进任务字段、仓库文档或 Git。当前集群 API 按用户选择不要求账户或令牌登录。

## 目录索引

MultiServer 在控制端 SQLite 数据库中维护各节点已配置目录根的树索引。索引保存路径、文件类型、大小、修改时间和权限位等元数据，不读取文件内容或计算哈希。归档根和配置的备份根也纳入索引。`file_requirements` 会在提交时直接查索引，无须 Codex 先逐台服务器搜索或复制文件。

初次使用或新增目录根后，通过 MCP `list_file_index_roots` 查看根目录和扫描状态，用 `refresh_file_index` 启动扫描。全量刷新会合并同一节点上互相包含的目录根，避免重复遍历；指定 `root_path` 时只扫描该根。也可在 CLI 使用：

```bash
multiserver --config "$HOME/.config/multiserver/cluster.json" storage index status
multiserver --config "$HOME/.config/multiserver/cluster.json" storage index scan
multiserver --config "$HOME/.config/multiserver/cluster.json" storage index search --filename events-v4.h5
```

Dashboard 的“存储”页面提供相同的索引查看、搜索和刷新操作。任务完成时，MultiServer 会把声明的产物、归档和备份位置增量写入索引。任务清理成功后，相应路径会被标记为不存在。人工或其他程序在服务器上直接改动的内容不会实时监视，需要刷新受影响的根目录。完整扫描才会将未找到的旧条目标记为不存在，权限错误导致的部分扫描保留原有条目。

## 预检与错误处理

提交时 MultiServer 会解析文件需求并返回调度预检。遇到文件缺失、多个版本不明确、来源节点不可访问、代码提交不匹配或没有可用节点时，先读取错误中的状态和候选信息，再修正文件条件、路径、代码版本或资源需求。不要在预检失败后自行把数据搬到工作站或反复尝试相同请求。

若索引里没有目标文件，先查看对应根目录的扫描状态。状态为 `never_scanned`、`partial` 或 `interrupted` 时，刷新该根目录后再提交。若索引命中但服务器上的元数据已变化，MultiServer 会重新查验位置并尝试副本；没有匹配副本时会报错，保留源文件并等待索引刷新。

## 运行与完成

提交后保存任务 ID。使用 `get_experiment_status` 查看排队、运行、完成、归档和清理状态。运行中的任务可用 `get_experiment_logs` 查看日志。只在用户要求取消时取消任务。

任务成功后，MultiServer 只归档 `outputs` 声明的结果并登记来源。归档成功后才清理符合规则的 Worker 输出和 `cleanup_paths`。失败或取消的任务输出会保留。归档失败时保留任务产物和错误记录，修复原因后使用归档重试流程，不要手工删除源文件。

参数扫描保留返回的 `sweep_id`，用 `get_sweep_status` 查看全部组合。完成后按任务 ID、代码提交、输入版本、执行节点和归档指标核对结果。报告中区分成功、失败、未运行和未核验的结果，不把队列成功等同于科学结论成立。

## 文档归档节奏

把 MultiServer 文档先提交到 Git。每天集中运行一次 `deploy/archive-docs-to-37.sh <ssh-host-alias>`，将当天文档快照归档到 37，并检查远端清单校验结果。当天多次编辑时合并到同一次日归档，避免频繁传输。
