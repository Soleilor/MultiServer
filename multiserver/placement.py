"""Fast, read-only placement diagnostics based on the latest cluster snapshot."""

from math import isfinite


def placement_report(spec, cluster, config, input_locations=None, gpu_utilization_limit=50, occupied=None):
    resources = spec.get("resources", {})
    restrictions = set(resources.get("node_restrictions", []))
    required_environment = spec.get("required_environment")
    required_gpu_type = str(resources.get("gpu_type") or "").lower()
    required_gpus = resources.get("gpu_count", 0)
    required_cpus = resources.get("cpu_count", 0)
    required_ram = resources.get("ram_mib", 0) * 1024 * 1024
    input_locations = input_locations or {}
    input_nodes = {input_locations[item] for item in spec.get("inputs", []) if item in input_locations}

    occupied = occupied or {}
    candidates = []
    unknown_nodes = []
    node_reasons = {}
    for node_id, settings in config.get("nodes", {}).items():
        if not settings.get("enabled", True):
            continue
        if restrictions and node_id not in restrictions:
            node_reasons[node_id] = "不在任务指定的节点范围内"
            continue
        environment_command = settings.get("environments", {}).get(required_environment)
        if required_environment and (
            not isinstance(environment_command, list)
            or not environment_command
            or any(not isinstance(part, str) or not part for part in environment_command)
        ):
            node_reasons[node_id] = "未登记可用运行环境 " + required_environment
            continue
        if input_nodes and input_nodes != {node_id}:
            node_reasons[node_id] = "已登记输入资产要求在节点 " + ", ".join(sorted(input_nodes))
            continue

        node = cluster.get(node_id)
        if not node or node.get("status") != "online":
            unknown_nodes.append(node_id)
            node_reasons[node_id] = "节点离线或遥测尚未更新，暂时无法评估"
            continue

        gpus = [gpu for gpu in node.get("gpus", []) if isinstance(gpu, dict)]
        if required_gpu_type:
            gpus = [gpu for gpu in gpus if required_gpu_type in str(gpu.get("name", "")).lower()]
        if len(gpus) < required_gpus:
            node_reasons[node_id] = "符合型号的 GPU 只有 {} 张，需要 {} 张".format(len(gpus), required_gpus)
            continue
        if required_cpus > node.get("cpu_count", 0):
            node_reasons[node_id] = "CPU 总数 {} 核，少于需求 {} 核".format(
                node.get("cpu_count", 0), required_cpus,
            )
            continue
        total_memory = node.get("memory", {}).get("MemTotal")
        if required_ram and isinstance(total_memory, (int, float)) and required_ram > total_memory:
            node_reasons[node_id] = "内存总量 {} MiB，少于需求 {} MiB".format(
                int(total_memory / (1024 * 1024)), resources.get("ram_mib", 0),
            )
            continue
        if resources.get("scratch_gib", 0):
            total_scratch = sum(disk.get("capacity_bytes", 0) for disk in node.get("disks", []))
            if total_scratch and resources["scratch_gib"] * 1024 ** 3 > total_scratch:
                node_reasons[node_id] = "已监控磁盘总量小于任务临时空间需求"
                continue

        candidates.append((node_id, node, gpus))

    if not candidates:
        if unknown_nodes:
            status = "unverified"
            summary = "候选节点状态未知，任务可排队，节点恢复后调度器会重新评估"
        else:
            status = "impossible"
            summary = "当前已知节点均不满足固定资源、环境或节点限制"
        return {
            "status": status,
            "summary": summary,
            "compatible_nodes": [],
            "unknown_nodes": unknown_nodes,
            "node_reasons": node_reasons,
        }

    ready_nodes = []
    temporary_reasons = {}
    for node_id, node, gpus in candidates:
        reasons = []
        reservations = occupied.get(node_id, {})
        if required_cpus:
            load = (node.get("load_average") or [0])[0] or 0
            available_cpu = max(0, node.get("cpu_count", 0) - load - reservations.get("cpu_count", 0))
            if required_cpus > available_cpu:
                reasons.append("CPU 当前可用约 {} 核，需要 {} 核".format(int(available_cpu), required_cpus))
        if required_ram:
            available_ram = node.get("memory", {}).get("MemAvailable")
            if isinstance(available_ram, (int, float)):
                available_ram = max(0, available_ram - reservations.get("ram_mib", 0) * 1024 * 1024)
                if required_ram > available_ram:
                    reasons.append("内存当前可用 {} MiB，需要 {} MiB".format(
                        int(available_ram / (1024 * 1024)), resources.get("ram_mib", 0),
                    ))
        if resources.get("scratch_gib", 0):
            scratch = sum(disk.get("available_bytes", 0) for disk in node.get("disks", []))
            scratch = max(0, scratch - reservations.get("scratch_gib", 0) * 1024 ** 3)
            needed_scratch = resources["scratch_gib"] * 1024 ** 3
            if needed_scratch > scratch:
                reasons.append("临时磁盘当前可用 {} GiB，需要 {} GiB".format(
                    int(scratch / 1024 ** 3), resources["scratch_gib"],
                ))
        reserved_indices = set(reservations.get("gpus", []))
        free_gpus = []
        for gpu in gpus:
            if gpu.get("index") in reserved_indices:
                continue
            utilization = gpu.get("utilization_percent")
            if (isinstance(utilization, (int, float)) and not isinstance(utilization, bool)
                    and isfinite(utilization) and utilization < gpu_utilization_limit):
                free_gpus.append(gpu)
        if len(free_gpus) < required_gpus:
            reasons.append("GPU 利用率低于 {}% 且未被任务预留的卡有 {} 张，需要 {} 张".format(
                gpu_utilization_limit, len(free_gpus), required_gpus,
            ))
        if reasons:
            temporary_reasons[node_id] = "；".join(reasons)
        else:
            ready_nodes.append(node_id)

    if ready_nodes:
        status = "ready"
        summary = "满足当前快照资源条件的节点：" + ", ".join(ready_nodes)
    else:
        status = "waiting"
        summary = "固定资源条件满足，等待当前负载下降或资源释放"
    node_reasons.update(temporary_reasons)
    for node_id, _, _ in candidates:
        node_reasons.setdefault(node_id, "满足固定资源条件")
    return {
        "status": status,
        "summary": summary,
        "compatible_nodes": [node_id for node_id, _, _ in candidates],
        "ready_nodes": ready_nodes,
        "unknown_nodes": unknown_nodes,
        "node_reasons": node_reasons,
    }


def live_placement_report(spec, config, queue, password=None):
    """Preflight a direct CLI or MCP submission against one live cluster snapshot."""
    from .cli import cluster_status

    cluster = cluster_status(config, password=password)
    report = placement_report(
        spec, cluster, config, config.get("input_locations"),
        config.get("scheduler", {}).get("max_shared_gpu_utilization_percent", 50),
        queue.placement_reservations_by_node(),
    )
    if report["status"] == "impossible":
        raise ValueError(report["summary"] + ": " + "; ".join(
            "{}: {}".format(node_id, reason)
            for node_id, reason in report["node_reasons"].items()
        ))
    return report
