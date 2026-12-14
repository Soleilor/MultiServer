"""Read-only GPU out-of-memory log analysis and retry-node suggestions."""

import re


_SIZE_PATTERN = re.compile(
    r"(?P<value>\d+(?:\.\d+)?)\s*(?P<unit>bytes?|B|KiB|MiB|GiB|TiB|KB|MB|GB|TB)\b",
    re.IGNORECASE,
)


def _size_mib(match):
    if not match:
        return None
    value = float(match.group("value"))
    unit = match.group("unit").lower()
    factors = {
        "b": 1 / (1024 ** 2), "byte": 1 / (1024 ** 2), "bytes": 1 / (1024 ** 2),
        "kib": 1 / 1024, "mib": 1, "gib": 1024, "tib": 1024 ** 2,
        "kb": 1000 / (1024 ** 2), "mb": 1000 / 1024, "gb": 1000 ** 3 / (1024 ** 2),
        "tb": 1000 ** 4 / (1024 ** 2),
    }
    return round(value * factors[unit])


def _find_size(pattern, text):
    match = re.search(pattern + r"\s*" + _SIZE_PATTERN.pattern, text, re.IGNORECASE)
    if not match:
        return None
    return _size_mib(match)


def analyze_gpu_oom(job, log_text, cluster, reservations=None, utilization_limit=50):
    """Summarize common CUDA OOM messages and larger GPU candidates."""
    text = str(log_text or "")
    lowered = text.lower()
    detected = (
        "out of memory" in lowered
        or "torch.outofmemoryerror" in lowered
        or "resource_exhausted" in lowered
        or "cudnn_status_alloc_failed" in lowered
    )
    if not detected:
        return {
            "job_id": job["job_id"],
            "detected": False,
            "message": "日志中未识别到显存不足信息。",
            "evidence": {},
            "candidate_nodes": [],
        }

    requested = _find_size(r"Tried to allocate", text)
    capacity = _find_size(r"total capacity of", text)
    free = _find_size(r"of which", text)
    process_use = _find_size(r"this process has", text)
    if free is not None:
        free_match = re.search(
            r"of which\s+(?P<value>\d+(?:\.\d+)?)\s*(?P<unit>bytes?|B|KiB|MiB|GiB|TiB|KB|MB|GB|TB)\s+is free",
            text,
            re.IGNORECASE,
        )
        if free_match:
            free = _size_mib(free_match)
    assigned_node = job.get("assigned_node")
    failed_node = cluster.get(assigned_node, {})
    resources = job.get("spec", {}).get("resources", {})
    requested_gpu_type = resources.get("gpu_type")
    failed_gpus = failed_node.get("gpus", [])
    matching_failed_gpus = [
        gpu for gpu in failed_gpus
        if not requested_gpu_type or requested_gpu_type.lower() in gpu.get("name", "").lower()
    ]
    if capacity is None and matching_failed_gpus:
        capacities = [gpu.get("memory_total_mib") for gpu in matching_failed_gpus]
        capacities = [value for value in capacities if isinstance(value, (int, float))]
        if capacities:
            capacity = round(min(capacities))

    estimated_peak = process_use + requested if process_use is not None and requested is not None else None
    gpu_count = max(1, int(resources.get("gpu_count", 1) or 1))
    node_restrictions = set(resources.get("node_restrictions", []))
    reserved = reservations or {}
    candidates = []
    if capacity is not None:
        for node_id, node in cluster.items():
            if node_id == assigned_node or node.get("status") != "online":
                continue
            grouped = {}
            for gpu in node.get("gpus", []):
                total = gpu.get("memory_total_mib")
                name = gpu.get("name", "Unknown GPU")
                if not isinstance(total, (int, float)) or total <= capacity:
                    continue
                key = (name, round(total))
                group = grouped.setdefault(key, {"total": round(total), "name": name, "eligible": 0})
                index = gpu.get("index")
                utilization = gpu.get("utilization_percent")
                if (
                    index not in reserved.get(node_id, [])
                    and isinstance(utilization, (int, float))
                    and utilization < utilization_limit
                ):
                    group["eligible"] += 1
            for group in grouped.values():
                constraints = []
                if group["eligible"] < gpu_count:
                    constraints.append("当前低负载且未预留的卡数不足")
                if requested_gpu_type and requested_gpu_type.lower() not in group["name"].lower():
                    constraints.append("需要调整 gpu_type")
                if node_restrictions and node_id not in node_restrictions:
                    constraints.append("需要调整 node_restrictions")
                meets_gpu_count = group["eligible"] >= gpu_count
                meets_gpu_type = not requested_gpu_type or requested_gpu_type.lower() in group["name"].lower()
                allowed_by_restrictions = not node_restrictions or node_id in node_restrictions
                retry_overrides = None
                if meets_gpu_count:
                    retry_overrides = {"node_restrictions": [node_id]}
                    if not meets_gpu_type:
                        retry_overrides["gpu_type"] = group["name"]
                candidates.append({
                    "node_id": node_id,
                    "gpu_type": group["name"],
                    "memory_total_mib": group["total"],
                    "low_utilization_gpu_count": group["eligible"],
                    "required_gpu_count": gpu_count,
                    "meets_gpu_count": meets_gpu_count,
                    "meets_declared_gpu_type": meets_gpu_type,
                    "allowed_by_node_restrictions": allowed_by_restrictions,
                    "changes_needed": constraints,
                    "retry_resource_overrides": retry_overrides,
                })
    candidates.sort(key=lambda item: (bool(item["changes_needed"]), -item["memory_total_mib"], item["node_id"]))

    evidence = {
        "failed_node": assigned_node,
        "reported_gpu_capacity_mib": capacity,
        "reported_free_memory_mib": free,
        "reported_process_memory_mib": process_use,
        "failed_allocation_mib": requested,
        "estimated_process_peak_lower_bound_mib": estimated_peak,
    }
    return {
        "job_id": job["job_id"],
        "detected": True,
        "message": "识别到 GPU 显存不足。申请量和进程占用是日志证据，进程峰值估算只是下界，不能代表完整显存需求。",
        "evidence": evidence,
        "candidate_nodes": candidates,
        "automatic_retry": False,
        "environment_check": "报告未验证候选节点上的代码、数据、检查点和 Python 环境是否齐备。",
    }
