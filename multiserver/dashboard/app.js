(() => {
  const $ = (selector) => document.querySelector(selector);
  const state = { page: 'overview', jobs: [], assets: [], assetStorage: null, assetPage: { items: [], total: 0, limit: 50, offset: 0 }, assetRequest: 0, assetSearchTimer: null, fileIndexRoots: [], fileIndexResults: [], fileIndexQuery: '', nodes: {}, configuredNodes: [], jobState: '', cleanupPlan: null, cleanupHistory: null, busy: false, telemetryHistory: {}, selectedExperimentIds: new Set(), experimentResults: [], oomRetryJobId: null, oomRetryCandidates: [] };
  let clusterRefreshToken = 0;
  const esc = (value) => String(value ?? '').replace(/[&<>"']/g, ch => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch]));
  const bytes = (value) => {
    if (value == null) return '—';
    const units = ['B', 'KB', 'MB', 'GB', 'TB']; let amount = Number(value), unit = 0;
    while (amount >= 1000 && unit < units.length - 1) { amount /= 1000; unit++; }
    return amount.toFixed(unit ? 1 : 0) + ' ' + units[unit];
  };
  const date = (value) => value ? new Date(Number(value) * 1000).toLocaleString('zh-CN', {month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'}) : '—';
  const statusLabel = {ready:'可运行',waiting:'等待资源',unverified:'待评估',impossible:'不可调度',preview:'预览',applied:'已执行',partially_applied:'部分完成',online:'在线',offline:'离线',checking:'检查中',enabled:'已启用',disabled:'已停用',queued:'排队中',running:'运行中',succeeded:'已完成',failed:'失败',cancelled:'已取消',cleaned:'已清理',pending:'待清理',unsupported:'不支持',not_requested:'未申请',orphaned:'需检查'};
  const pill = (status) => `<span class="status-pill ${esc(status)}">${esc(statusLabel[status] || status || '未知')}</span>`;
  async function api(path, options = {}, write = false) {
    const response = await fetch(path, { ...options, headers: { ...(options.body ? {'Content-Type':'application/json'} : {}), ...(options.headers || {}) } });
    const body = await response.json().catch(() => ({}));
    if (!response.ok) { const detail=body.detail; const message=typeof detail==='string'?detail:detail?.message||JSON.stringify(detail||{}); throw new Error(message||`请求失败 (${response.status})`); }
    return body;
  }
  function toast(message, error = false) {
    const node = $('#toast'); node.textContent = message; node.classList.toggle('error-toast', error); node.classList.remove('hidden');
    clearTimeout(toast.timer); toast.timer = setTimeout(() => node.classList.add('hidden'), 3200);
  }
  function memoryPercent(memory) {
    const total = memory?.MemTotal || 0, available = memory?.MemAvailable || 0;
    return total ? Math.max(0, Math.min(100, Math.round((total - available) / total * 100))) : 0;
  }
  const MAX_SHARED_GPU_UTILIZATION_PERCENT = 50;
  function gpuIsBusy(node, gpu) {
    const reserved = (node.reserved_gpu_indices || []).includes(Number(gpu.index));
    const utilization = Number(gpu.utilization_percent);
    if (reserved || gpu.utilization_percent == null || !Number.isFinite(utilization)) return true;
    return utilization >= MAX_SHARED_GPU_UTILIZATION_PERCENT;
  }
  function gpuProcessLabel(node, gpu) {
    const processes = (node.gpu_processes || []).filter(process => process.gpu_uuid === gpu.uuid);
    if (processes.length) {
      return processes.map(process => {
        const name = String(process.process_name || 'process').split('/').pop();
        return `${name} · PID ${process.pid}`;
      }).join(', ');
    }
    if ((node.reserved_gpu_indices || []).includes(Number(gpu.index))) return 'ResearchHub 任务预留';
    if (gpuIsBusy(node, gpu)) return '负载达到共享上限';
    const hasExternalUse = (node.gpu_processes || []).some(process => process.gpu_uuid === gpu.uuid) || Number(gpu.memory_used_mib) > 64;
    if (hasExternalUse) return '外部任务低负载，可共享';
    return '空闲';
  }
  function nodeCard(id, node) {
    const gpus = node.gpus || [], used = gpus.filter(g => gpuIsBusy(node, g)).length;
    const mem = memoryPercent(node.memory);
    const disks = node.disks || [];
    return `<article class="cluster-card"><div class="cluster-card-head"><div><h2>服务器 ${esc(id)}</h2><div class="cluster-host">${esc(node.hostname || '连接失败')}</div></div>${pill(node.status)}</div><div class="cluster-summary"><div class="mini-stat"><span>CPU / 负载</span><strong>${esc(node.cpu_count ?? '—')} / ${esc(node.load_average?.[0]?.toFixed?.(1) ?? '—')}</strong></div><div class="mini-stat"><span>内存已用</span><strong>${mem}%</strong><div class="progress"><i style="width:${mem}%"></i></div></div><div class="mini-stat"><span>GPU</span><strong>${gpus.length} 张 / ${used} 忙</strong></div></div><div class="gpu-list">${gpus.length ? gpus.map(g => `<div class="gpu-row"><span class="gpu-index">${esc(g.index)}</span><div><div class="gpu-name">${esc(g.name)} <span class="muted">${esc(g.utilization_percent ?? 0)}%</span></div><div class="progress"><i style="width:${Math.max(0,Math.min(100,Number(g.utilization_percent)||0))}%"></i></div><div class="gpu-process ${gpuIsBusy(node,g)?'busy':'idle'}">${esc(gpuProcessLabel(node,g))}</div></div><span class="gpu-memory">${esc(g.memory_used_mib ?? '—')}/${esc(g.memory_total_mib ?? '—')} MiB</span></div>`).join('') : '<div class="muted">没有 GPU 数据</div>'}</div><div class="disk-list">${disks.map(d => {const pct=d.capacity_bytes?Math.round((1-d.available_bytes/d.capacity_bytes)*100):0;return `<div class="disk-row"><span>${esc(d.path)}</span><div class="progress"><i style="width:${pct}%;background:${pct>95?'#c95e52':''}"></i></div><span>${bytes(d.available_bytes)} 可用</span></div>`}).join('')}</div></article>`;
  }
  function renderCluster() {
    const entries = Object.entries(state.nodes);
    $('#cluster-count').textContent = `${entries.filter(([,n]) => n.status === 'online').length} / ${entries.length} 在线`;
    $('#cluster-grid').innerHTML = entries.map(([id,node]) => nodeCard(id,node)).join('') || '<div class="panel empty">暂无服务器数据</div>';
    const historyNode = $('#history-node');
    const selectedNode = historyNode.value;
    const nodeOptions = entries.map(([id]) => new Option(`服务器 ${id}`, id));
    historyNode.replaceChildren(new Option('全部节点', ''), ...nodeOptions);
    if ([...historyNode.options].some(option => option.value === selectedNode)) historyNode.value = selectedNode;
    $('#cluster-configured-list').innerHTML = state.configuredNodes.map(node => `<div class="node-row configured-node"><div><div class="node-title">${esc(node.node_id)} · ${esc(node.ssh_host)}</div><div class="node-host">${esc((node.audit_paths || []).join(', '))}</div>${node.environments?.length ? `<div class="secondary-cell">运行环境：${node.environments.map(esc).join('、')}</div>` : ''}</div>${pill(node.enabled ? 'enabled' : 'disabled')}<button class="small-button" data-node-action="${node.enabled ? 'remove' : 'enable'}" data-node-id="${esc(node.node_id)}">${node.enabled ? '停用' : '启用'}</button></div>`).join('') || '<div class="empty">尚未配置服务器</div>';
    $('#overview-nodes').innerHTML = entries.map(([id,n]) => {
      const avg = n.gpus?.length ? Math.round(n.gpus.reduce((sum,g)=>sum+(Number(g.utilization_percent)||0),0)/n.gpus.length) : null;
      const disk = n.disks?.find(d => d.path.startsWith('/home')) || n.disks?.[0];
      return `<div class="node-row"><div><div class="node-title">服务器 ${esc(id)}</div><div class="node-host">${esc(n.hostname || '—')}</div></div><div class="node-gpu">${n.gpus?.length || 0} GPU <small>平均利用率 ${avg == null ? '—' : avg + '%'}</small></div><div class="node-resource">${disk ? `${bytes(disk.available_bytes)} 可用` : '磁盘 —'}<small class="muted">内存 ${memoryPercent(n.memory)}% 已用</small></div>${pill(n.status)}</div>`;
    }).join('') || '<div class="empty">暂无节点数据</div>';
  }
  function newestClusterSample(nodes) {
    return Math.max(0, ...Object.values(nodes || {}).map(node => Number(node.telemetry_sampled_at) || 0));
  }
  function pollClusterRefresh(previousSample, token, attempts = 0) {
    if (token !== clusterRefreshToken || attempts >= 15) return;
    setTimeout(async () => {
      if (token !== clusterRefreshToken) return;
      try {
        const nodes = await api('/api/cluster');
        if (newestClusterSample(nodes) > previousSample) {
          state.nodes = nodes;
          renderCluster(); renderMetrics(); renderStorage();
          $('#last-updated').textContent = '服务器状态更新于 ' + new Date().toLocaleTimeString('zh-CN',{hour:'2-digit',minute:'2-digit',second:'2-digit'});
          return;
        }
      } catch (error) {
        toast('服务器状态：' + error.message, true);
        return;
      }
      pollClusterRefresh(previousSample, token, attempts + 1);
    }, 2000);
  }
  function renderHistoryChart(title, field, samples, color, maximum = 100) {
    const values = samples.map(sample => sample[field]);
    const valid = values.filter(value => value != null && Number.isFinite(Number(value)));
    if (!valid.length) return `<article class="history-chart"><div class="history-chart-heading"><h3>${title}</h3><span>暂无数据</span></div><div class="history-chart-empty">调度器开始采样后会显示曲线</div></article>`;
    const width = 620, height = 132, left = 12, right = 608, top = 12, bottom = 108;
    const scaleMaximum = Math.max(maximum, Math.ceil(Math.max(...valid) / 10) * 10);
    let path = '', drawing = false;
    values.forEach((value, index) => {
      if (value == null || !Number.isFinite(Number(value))) { drawing = false; return; }
      const x = samples.length === 1 ? (left + right) / 2 : left + index * (right - left) / (samples.length - 1);
      const y = bottom - Math.max(0, Math.min(scaleMaximum, Number(value))) / scaleMaximum * (bottom - top);
      path += `${drawing ? ' L' : ' M'}${x.toFixed(1)} ${y.toFixed(1)}`;
      drawing = true;
    });
    const latest = Number(valid[valid.length - 1]).toFixed(1);
    const firstTime = samples[0]?.timestamp ? date(samples[0].timestamp) : '—';
    const lastTime = samples[samples.length - 1]?.timestamp ? date(samples[samples.length - 1].timestamp) : '—';
    const grid = [0, 0.5, 1].map(fraction => {
      const y = bottom - fraction * (bottom - top);
      return `<line x1="${left}" y1="${y}" x2="${right}" y2="${y}" class="history-grid-line"/><text x="${right}" y="${y - 4}" text-anchor="end" class="history-axis-label">${Math.round(scaleMaximum * fraction)}%</text>`;
    }).join('');
    return `<article class="history-chart"><div class="history-chart-heading"><h3>${title}</h3><strong>${latest}%</strong></div><svg viewBox="0 0 ${width} ${height}" role="img" aria-label="${title}，当前 ${latest} 百分比">${grid}<path d="${path}" fill="none" stroke="${color}" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round" vector-effect="non-scaling-stroke"/></svg><div class="history-chart-times"><span>${esc(firstTime)}</span><span>${esc(lastTime)}</span></div></article>`;
  }
  function renderClusterHistory() {
    const samples = state.telemetryHistory.samples || [];
    const offline = samples.filter(sample => sample.status === 'offline').length;
    const interval = state.telemetryHistory.bucket_seconds || 60;
    $('#cluster-history-caption').textContent = samples.length
      ? `${samples.length} 个时间段 · 约每 ${Math.round(interval / 60)} 分钟聚合${offline ? ` · ${offline} 个时间段节点离线` : ''}`
      : '调度器每分钟采样，保留 30 天';
    $('#cluster-history').innerHTML = [
      renderHistoryChart('CPU 负载 / 逻辑核心', 'cpu_load_percent', samples, '#3a8d70'),
      renderHistoryChart('GPU 平均利用率', 'gpu_utilization_percent', samples, '#6888c7'),
      renderHistoryChart('内存已用', 'memory_used_percent', samples, '#bd8a4a'),
      renderHistoryChart('/home 已用空间', 'home_used_percent', samples, '#af6f8b'),
    ].join('');
  }
  let lastHistoryRequest = 0;
  let historyRequest = 0;
  async function loadClusterHistory(force = false) {
    const now = Date.now();
    if (!force && now - lastHistoryRequest < 60_000) return;
    const request = ++historyRequest;
    lastHistoryRequest = now;
    const params = new URLSearchParams({hours: $('#history-hours').value});
    if ($('#history-node').value) params.set('node_id', $('#history-node').value);
    $('#cluster-history').innerHTML = '<div class="empty">正在读取历史遥测…</div>';
    try {
      const result = await api('/api/cluster/history?' + params);
      if (request !== historyRequest) return;
      const selectedNode = $('#history-node').value;
      const nodes = result.nodes || {};
      let samples = nodes[selectedNode] || [];
      if (!selectedNode) {
        const byTimestamp = new Map();
        for (const nodeSamples of Object.values(nodes)) {
          for (const sample of nodeSamples) {
            const aggregate = byTimestamp.get(sample.timestamp) || {timestamp:sample.timestamp, status:'offline', sample_count:0, values:{}};
            aggregate.sample_count += sample.sample_count || 0;
            if (sample.status === 'online') aggregate.status = 'online';
            for (const field of ['cpu_load_percent','memory_used_percent','gpu_utilization_percent','home_used_percent']) {
              if (sample[field] != null && Number.isFinite(Number(sample[field]))) {
                const metric = aggregate.values[field] || {sum:0,count:0};
                metric.sum += Number(sample[field]);
                metric.count += 1;
                aggregate.values[field] = metric;
              }
            }
            byTimestamp.set(sample.timestamp, aggregate);
          }
        }
        samples = [...byTimestamp.values()].sort((a,b)=>a.timestamp-b.timestamp).map(sample=>({
          timestamp:sample.timestamp, status:sample.status, sample_count:sample.sample_count,
          ...Object.fromEntries(Object.entries(sample.values).map(([field,metric])=>[field,metric.sum/metric.count])),
        }));
      }
      state.telemetryHistory = {bucket_seconds: result.bucket_seconds, samples};
      renderClusterHistory();
    } catch (error) {
      if (request === historyRequest) {
        $('#cluster-history').innerHTML = `<div class="empty">无法读取历史遥测：${esc(error.message)}</div>`;
        lastHistoryRequest = 0;
      }
    }
  }
  function renderJobs() {
    const jobs = state.jobState ? state.jobs.filter(job => job.state === state.jobState) : state.jobs;
    $('#job-total').textContent = `${jobs.length} 条任务`;
    $('#jobs-empty').classList.toggle('hidden', jobs.length > 0);
    $('#jobs-table').innerHTML = jobs.map(job => {
      const resources = job.spec?.resources || {};
      const archiveStatus=job.artifact_archive_status&&job.artifact_archive_status!=='not_requested'?`<div class="secondary-cell">产物归档：${esc(job.artifact_archive_status)}${job.artifact_error?` · ${esc(job.artifact_error)}`:''}</div>`:'';const cleanupStatus=job.cleanup_status&&job.cleanup_status!=='not_requested'?`<div class="secondary-cell">临时文件清理：${esc(job.cleanup_status)}${job.cleanup_error?` · ${esc(job.cleanup_error)}`:''}</div>`:'';
      const dependencyStatus=job.spec?.depends_on?.length?{ready:'依赖已完成',waiting:'等待依赖',blocked:'依赖任务失败',missing:'依赖任务不存在'}[job.dependency_status]:'';
      const dependencyHint=dependencyStatus?`<div class="secondary-cell">${dependencyStatus}</div>`:'';
      const nodeRestrictions=Array.isArray(resources.node_restrictions)?resources.node_restrictions:[];
      const nodeRestrictionHint=nodeRestrictions.length?`<div class="secondary-cell">节点限制：${nodeRestrictions.map(esc).join('、')}</div>`:'';
      const environmentHint=job.spec?.required_environment?`<div class="secondary-cell">运行环境：${esc(job.spec.required_environment)}</div>`:'';
      const failureHint=job.error?`<div class="secondary-cell">失败信息：${esc(job.error)}</div>`:'';
      const placementHint=job.state==='queued'&&job.placement?`<div class="secondary-cell placement-hint">${esc(job.placement.summary)}${job.placement.node_reasons&&Object.keys(job.placement.node_reasons).length?`<details><summary>节点评估</summary>${Object.entries(job.placement.node_reasons).map(([node,reason])=>`<div>${esc(node)}：${esc(reason)}</div>`).join('')}</details>`:''}</div>`:'';
      return `<tr><td><div class="primary-cell">${esc(job.name)}</div><div class="secondary-cell">优先级 ${esc(job.spec?.priority ?? 0)} · ${esc(job.job_id)}</div>${dependencyHint}${nodeRestrictionHint}${environmentHint}${failureHint}${placementHint}${archiveStatus}${cleanupStatus}</td><td>${esc(job.spec?.project || '—')}<div class="secondary-cell">${esc(job.spec?.git_revision || '未记录')}</div></td><td>${esc(job.assigned_node || '待分配')}</td><td>${esc(resources.gpu_count ?? 0)} GPU · ${esc(resources.cpu_count ?? '—')} CPU</td><td>${pill(job.state)}</td><td>${date(job.created_at)}</td><td><div class="row-actions"><button class="small-button" data-job="${esc(job.job_id)}" data-job-action="logs">日志</button>${job.state==='queued'||job.state==='running'?`<button class="small-button" data-job="${esc(job.job_id)}" data-job-action="cancel">取消</button>`:''}${job.state==='failed'&&Number(resources.gpu_count)>0?`<button class="small-button" data-job="${esc(job.job_id)}" data-job-action="diagnose-oom">分析 OOM</button>`:''}${job.state==='failed'||job.state==='cancelled'?`<button class="small-button" data-job="${esc(job.job_id)}" data-job-action="retry">重新提交</button>`:''}</div></td></tr>`;
    }).join('');
    $('#overview-jobs').innerHTML = state.jobs.slice(0,5).map(job => `<div class="compact-item"><div><div class="compact-name">${esc(job.name)}</div><div class="compact-meta">${esc(job.assigned_node || '待分配')} · ${date(job.created_at)}</div></div>${pill(job.state)}</div>`).join('') || '<div class="empty">暂无任务</div>';
  }
  function renderGateway() {
    $('#gateway-api-origin').textContent = window.location.origin;
    $('#gateway-history-list').innerHTML = state.jobs.slice(0, 10).map(job =>
      `<button class="gateway-history-row" data-gateway-job="${esc(job.job_id)}"><span><strong>${esc(job.name)}</strong><small>${esc(job.job_id)} · ${date(job.created_at)}</small></span>${pill(job.state)}</button>`
    ).join('') || '<div class="empty">暂无提交记录</div>';
  }
  async function openAssetLineage(assetId) {
    const dialog = $('#asset-lineage-dialog');
    $('#asset-lineage-title').textContent = '资产依赖关系';
    $('#asset-lineage-summary').textContent = '正在读取资产来源…';
    $('#asset-lineage-graph').innerHTML = '';
    dialog.showModal();
    try {
      const graph = await api(`/api/assets/${encodeURIComponent(assetId)}/dependencies`);
      const nodes = new Map(graph.nodes.map(node => [node.asset_id, node]));
      const edges = graph.edges.map(edge => {
        const source = nodes.get(edge.source);
        const target = nodes.get(edge.target);
        const label = node => node?.missing
          ? `${esc(node.asset_id)} · 未登记`
          : `${esc(node?.asset_type || '资产')} · ${esc(node?.canonical_path || node?.asset_id)}`;
        return `<div class="asset-lineage-edge"><span>${label(source)}</span><b aria-hidden="true">→</b><span>${label(target)}</span></div>`;
      });
      const root = nodes.get(graph.root_asset_id);
      $('#asset-lineage-title').textContent = root?.canonical_path || graph.root_asset_id;
      $('#asset-lineage-summary').textContent = `${graph.nodes.length} 个节点 · ${graph.edges.length} 条依赖关系${graph.truncated ? ' · 已达到显示上限' : ''}`;
      $('#asset-lineage-graph').innerHTML = edges.length
        ? edges.join('')
        : '<div class="empty">该资产没有登记依赖项</div>';
    } catch (error) {
      $('#asset-lineage-summary').textContent = error.message;
    }
  }
  function renderAssets() {
    const { items, total, limit, offset } = state.assetPage;
    const end = Math.min(offset + items.length, total);
    $('#asset-total').textContent = `匹配 ${total} 项`;
    $('#asset-page-label').textContent = total
      ? `第 ${offset + 1}–${end} 项，共 ${total} 项`
      : '没有匹配资产';
    $('#asset-page-prev').disabled = offset === 0;
    $('#asset-page-next').disabled = offset + limit >= total;
    $('#assets-empty').classList.toggle('hidden', items.length > 0);
    $('#assets-table').innerHTML = items.map(a => `<tr><td><div class="primary-cell">${esc(a.asset_type)}</div><div class="secondary-cell">${esc(a.canonical_path)}</div><div class="secondary-cell">${esc(a.sha256)}</div></td><td>${esc(a.project_id || '—')}<div class="secondary-cell">${esc(a.experiment_id || '—')}</div></td><td>${bytes(a.size_bytes)}</td><td>${esc(a.verification_status)}</td><td>${esc(a.backup_status)}</td><td>${esc(a.retention_class)} ${a.pinned?'· 已固定':''}</td><td><div class="row-actions"><button class="small-button" data-asset-lineage="${esc(a.asset_id)}">来源</button><button class="small-button" data-asset="${esc(a.asset_id)}" data-pinned="${a.pinned?'true':'false'}">${a.pinned?'取消固定':'固定'}</button></div></td></tr>`).join('');
  }
  function renderOverviewAssets() {
    $('#overview-assets').innerHTML = state.assets.slice(0,5).map(a => `<div class="compact-item"><div><div class="compact-name">${esc(a.asset_type)} · ${esc(a.project_id || '未分类')}</div><div class="compact-meta">${bytes(a.size_bytes)} · ${esc(a.verification_status)}</div></div>${a.pinned?'<span class="subtle-chip">已固定</span>':''}</div>`).join('') || '<div class="empty">暂无登记资产</div>';
  }
  async function loadAssetsPage() {
    const request = ++state.assetRequest;
    const { limit, offset } = state.assetPage;
    const params = new URLSearchParams({ limit: String(limit), offset: String(offset), include_total: 'true' });
    const query = $('#asset-search').value.trim();
    const type = $('#asset-type').value;
    if (query) params.set('query', query);
    if (type) params.set('asset_type', type);
    if ($('#pinned-only').checked) params.set('pinned', 'true');
    try {
      const result = await api(`/api/assets?${params}`);
      if (request !== state.assetRequest) return;
      state.assetPage = { ...result, items: result.items || [], limit, offset };
      renderAssets();
    } catch (error) {
      if (request === state.assetRequest) toast(`资产列表加载失败：${error.message}`, true);
    }
  }
  function queueAssetSearch() {
    clearTimeout(state.assetSearchTimer);
    state.assetSearchTimer = setTimeout(() => {
      state.assetPage.offset = 0;
      void loadAssetsPage();
    }, 250);
  }
  function renderMetrics() {
    const nodes = Object.values(state.nodes), online = nodes.filter(n=>n.status==='online').length;
    const gpus = nodes.flatMap(n=>n.gpus||[]), jobs = state.jobs;
    const availableGPUs = nodes.reduce((sum, node) => sum + (node.gpus || []).filter(gpu => !gpuIsBusy(node, gpu)).length, 0);
    const metrics = [
      ['服务器在线', `${online}/${nodes.length}`, '节点'],
      ['GPU 资源', `${availableGPUs}`, `可用 / 共 ${gpus.length} 张`],
      ['运行任务', `${jobs.filter(j=>j.state==='running').length}`, `队列中 ${jobs.filter(j=>j.state==='queued').length} 项`],
      ['已登记资产', `${state.assetStorage?.asset_count ?? '—'}`, `${state.assetStorage?.pinned_asset_count ?? '—'} 项已固定`]
    ];
    $('#metrics').innerHTML = metrics.map(([label,value,foot])=>`<div class="metric"><div class="metric-label">${label}</div><div class="metric-main"><span class="metric-value">${value}</span><span class="metric-unit">${label==='服务器在线'?'节点':''}</span></div><div class="metric-foot">${foot}</div></div>`).join('');
  }
  function renderRegisteredAssetStorage() {
    const summary=state.assetStorage;
    if(!summary){
      $('#asset-storage-caption').textContent='读取登记资产数据中';
      $('#registered-assets-metrics').innerHTML='';
      $('#asset-storage-table').innerHTML='';
      $('#asset-storage-empty').classList.add('hidden');
      return;
    }
    $('#asset-storage-caption').textContent=`${summary.asset_count} 项登记资产 · ${summary.verified_asset_count} 项已验证 · ${summary.unverified_asset_count} 项未验证`;
    $('#registered-assets-metrics').innerHTML=[
      ['已验证逻辑体积',bytes(summary.verified_logical_bytes)],
      ['唯一内容体积',bytes(summary.unique_verified_content_bytes)],
      ['重复内容体积',bytes(summary.duplicate_verified_content_bytes)],
      ['重复内容组',`${summary.duplicate_verified_content_groups} 组`],
    ].map(([label,value])=>`<div class="registered-asset-metric"><span>${label}</span><strong>${value}</strong></div>`).join('');
    const projects=summary.projects||[];
    $('#asset-storage-empty').classList.toggle('hidden',projects.length>0);
    $('#asset-storage-table').innerHTML=projects.map(project=>`<tr><td><div class="primary-cell">${esc(project.project_id||'未分类')}</div></td><td>${project.asset_count}</td><td>${project.verified_asset_count}</td><td>${bytes(project.verified_logical_bytes)}</td><td>${bytes(project.unique_verified_content_bytes)}</td><td>${bytes(project.duplicate_verified_content_bytes)}</td><td>${project.unverified_asset_count} · ${bytes(project.unverified_bytes)}</td></tr>`).join('');
  }
  function renderFileIndex() {
    const roots = state.fileIndexRoots || [];
    const indexedCount = roots.filter(root => root.scan_status === 'complete').length;
    $('#file-index-caption').textContent = roots.length
      ? `${indexedCount}/${roots.length} 个目录最近一次扫描完整 · 元数据索引不读取文件内容`
      : '当前没有配置可索引目录';
    $('#file-index-roots').innerHTML = roots.map(root => {
      const updated = root.last_updated_at
        ? new Date(root.last_updated_at * 1000).toLocaleString()
        : '尚未扫描';
      return `<div class="file-index-root"><strong>${esc(root.node_id)} · ${esc(root.scan_status)}</strong><span>${esc(root.root_path)}</span><small>${root.indexed_entries || 0} 条 · 更新 ${esc(updated)}${root.scan_error ? ` · ${esc(root.scan_error)}` : ''}</small></div>`;
    }).join('');
    const entries = state.fileIndexResults || [];
    $('#file-index-empty').classList.toggle('hidden', entries.length > 0);
    $('#file-index-results').innerHTML = entries.map(item => {
      const modified = item.mtime_ns ? new Date(item.mtime_ns / 1e6).toLocaleString() : '—';
      return `<tr><td><div class="primary-cell">${esc(item.name)}</div><div class="secondary-cell">${esc(item.path)}</div></td><td>${esc(item.node_id)}</td><td>${esc(item.kind)}</td><td>${item.size_bytes == null ? '—' : bytes(item.size_bytes)}</td><td>${esc(modified)}</td><td>${esc(item.root_scan?.scan_status || '未知')}</td></tr>`;
    }).join('');
  }

  async function loadFileIndexRoots() {
    state.fileIndexRoots = await api('/api/storage/index/roots');
    renderFileIndex();
    if (state.fileIndexRoots.some(root => root.scan_status === 'scanning')) {
      window.setTimeout(() => { if (state.page === 'storage') void loadFileIndexRoots().catch(() => {}); }, 3000);
    }
  }

  async function searchFileIndex() {
    const query = String($('#file-index-query').value || '').trim();
    state.fileIndexQuery = query;
    const params = new URLSearchParams({ limit: '100' });
    if (query) params.set('query', query);
    const result = await api(`/api/storage/index/search?${params}`);
    state.fileIndexResults = result.items || [];
    renderFileIndex();
  }

  async function loadRegisteredAssetStorage() {
    try { state.assetStorage=await api('/api/storage/assets-summary');renderStorage(); }
    catch(error) { $('#asset-storage-caption').textContent='无法读取登记资产汇总：'+error.message; }
  }
  function renderStorage() {
    const disks=Object.entries(state.nodes).flatMap(([nodeId,node])=>(node.disks||[]).filter(disk=>Number.isFinite(Number(disk.capacity_bytes))&&Number.isFinite(Number(disk.available_bytes))).map(disk=>({nodeId,...disk})));
    const capacity=disks.reduce((sum,disk)=>sum+(Number(disk.capacity_bytes)||0),0);
    const available=disks.reduce((sum,disk)=>sum+(Number(disk.available_bytes)||0),0);
    const pressure=disks.filter(disk=>disk.capacity_bytes&&disk.available_bytes/disk.capacity_bytes<.1).length;
    $('#storage-summary').innerHTML=[['监控挂载点',disks.length,'集群遥测'],['总容量',bytes(capacity),'登记挂载点'],['可用空间',bytes(available),'statvfs 实时值'],['低空间告警',pressure,'剩余空间低于 10%']].map(([label,value,foot])=>`<div class="metric"><div class="metric-label">${label}</div><div class="metric-main"><span class="metric-value">${value}</span></div><div class="metric-foot">${foot}</div></div>`).join('');
    $('#storage-disks').innerHTML=disks.map(disk=>{const used=disk.capacity_bytes-disk.available_bytes;const pct=disk.capacity_bytes?Math.round(used/disk.capacity_bytes*100):0;return `<div class="disk-row large"><span class="disk-path">${esc(disk.nodeId)} · ${esc(disk.path)}</span><div class="progress"><i style="width:${pct}%;background:${pct>95?'#c95e52':''}"></i></div><span class="disk-used">${bytes(used)} / ${bytes(disk.capacity_bytes)}</span><span class="disk-percent">${pct}%</span></div>`}).join('')||'<div class="empty">没有磁盘遥测</div>';
    renderRegisteredAssetStorage();
    renderCleanupPlan();
    renderCleanupHistory();
  }
  function renderCleanupHistory() {
    const historyData=state.cleanupHistory;
    const plans=historyData?.plans||[];
    $('#cleanup-history-caption').textContent=historyData?`${historyData.plan_count} 个计划 · 累计释放 ${bytes(historyData.total_reclaimed_bytes)}${historyData.unreadable_count?` · ${historyData.unreadable_count} 条记录无法读取`:''}`:'正在读取清理记录…';
    $('#cleanup-history-empty').classList.toggle('hidden',plans.length>0);
    $('#cleanup-history-table').innerHTML=plans.map(plan=>`<tr><td><div class="primary-cell">${esc(plan.plan_id)}</div><div class="secondary-cell">生成 ${date(plan.created_at)}${plan.applied_at?` · 执行 ${date(plan.applied_at)}`:''}</div></td><td>${pill(plan.status)}</td><td>${plan.candidate_count} 项<div class="secondary-cell">候选 ${bytes(plan.candidate_bytes)}</div></td><td>${bytes(plan.reclaimed_bytes)}</td><td>${plan.failure_count}</td></tr>`).join('');
  }
  async function loadCleanupHistory() {
    try { state.cleanupHistory=await api('/api/storage/cleanup/history');renderStorage(); }
    catch(error) { $('#cleanup-history-caption').textContent='无法读取清理记录：'+error.message; }
  }
  function renderCleanupPlan() {
    const plan=state.cleanupPlan;
    const files=plan?.candidates||[],workerFiles=plan?.worker_cache_candidates||[],snapshots=plan?.source_snapshots||[],archiveStaging=plan?.archive_staging||[];
    const deletable=files.length+workerFiles.length+snapshots.length;
    const total=deletable+archiveStaging.length;
    const deletedPaths=new Set((plan?.deleted||[]).map(item=>item.path));
    const workerDeleted=new Set((plan?.worker_cache_deleted||[]).map(item=>`${item.node_id}:${item.path}`));
    const failures=new Map((plan?.last_failures||[]).map(item=>[`${item.node_id||''}:${item.path}`,item.error]));
    const isDone=(item,kind)=>kind==='worker'?workerDeleted.has(`${item.node_id}:${item.path}`):deletedPaths.has(item.path);
    const pending=files.filter(item=>!isDone(item,'local')).length+workerFiles.filter(item=>!isDone(item,'worker')).length+snapshots.filter(item=>!isDone(item,'snapshot')).length;
    const reclaimed=files.reduce((sum,item)=>sum+item.bytes,0)+workerFiles.reduce((sum,item)=>sum+item.bytes,0)+snapshots.reduce((sum,item)=>sum+(item.bytes||0),0);
    const applicable=plan&&['preview','partially_applied'].includes(plan.status)&&pending>0;
    $('#apply-cleanup').classList.toggle('hidden',!applicable);
    $('#cleanup-caption').textContent=plan?`${total} 项（本机缓存 ${files.length}，Worker 缓存 ${workerFiles.length}，失败任务快照 ${snapshots.length}，归档暂存只读预览 ${archiveStaging.length}） · 可执行清理 ${pending} · ${bytes(reclaimed)} · ${esc(plan.status)} · 计划 ${plan.plan_id}`:'尚未生成计划';
    $('#cleanup-empty').classList.toggle('hidden',Boolean(total));
    const disposition=(item,kind)=>isDone(item,kind)?'已清理':failures.get(`${item.node_id||''}:${item.path}`)||'待清理';
    const fileRows=files.map(item=>`<tr><td class="primary-cell">${esc(item.path)}<div class="secondary-cell">控制节点缓存</div></td><td>${bytes(item.bytes)}</td><td class="secondary-cell">SHA-256 ${esc(item.sha256)}</td><td>${esc(item.canonical_asset_ids.join(', '))}<div class="secondary-cell">${esc(disposition(item,'local'))}</div></td></tr>`);
    const workerRows=workerFiles.map(item=>`<tr><td class="primary-cell">${esc(item.path)}<div class="secondary-cell">Worker 节点 ${esc(item.node_id)}</div></td><td>${bytes(item.bytes)}</td><td class="secondary-cell">SHA-256 ${esc(item.sha256)}</td><td>${esc(item.canonical_asset_ids.join(', '))}<div class="secondary-cell">${esc(disposition(item,'worker'))}</div></td></tr>`);
    const snapshotRows=snapshots.map(item=>`<tr><td class="primary-cell">${esc(item.path)}<div class="secondary-cell">任务 ${esc(item.job_id)} · 节点 ${esc(item.node_id)}</div></td><td>${bytes(item.bytes)}</td><td class="secondary-cell">Git ${esc(item.revision||'未知')}<div>结束于 ${date(item.finished_at)}</div></td><td>源码提交可重新读取<div class="secondary-cell">${esc(disposition(item,'snapshot'))}</div></td></tr>`);
    const stagingRows=archiveStaging.map(item=>`<tr><td class="primary-cell">${esc(item.path)}<div class="secondary-cell">中心归档暂存 · ${esc(item.run_id)} · ${esc(item.stage_key||'空任务目录')}</div></td><td>${bytes(item.bytes)}</td><td class="secondary-cell">只读状态：${esc(item.status)}</td><td>${esc(item.reason||'')}<div class="secondary-cell">${item.preview_candidate?'仅供审阅，不会由清理计划删除':'已保留'}</div></td></tr>`);
    $('#cleanup-table').innerHTML=[...fileRows,...workerRows,...snapshotRows,...stagingRows].join('');
  }
  let projectRequest = 0;
  let projectAssetPage = 0;
  let projectAssetQuery = "";
  const projectPageSize = 20;
  async function loadProject(loadIndex = false) {
    const request = ++projectRequest;
    const select = $('#project-select');
    const status = $('#project-status');
    status.textContent = '正在加载…';
    $('#project-asset-prev').disabled = true;
    $('#project-asset-next').disabled = true;
    $('#project-asset-page').textContent = '';
    $('#project-jobs').replaceChildren();
    $('#project-assets').replaceChildren();
    $('#project-detail').replaceChildren();
    try {
      if (loadIndex) {
        const selected = select.value;
        const projects = await api('/api/projects');
        if (request !== projectRequest) return;
        select.replaceChildren(...projects.map(id => new Option(id, id)));
        if (projects.includes(selected)) select.value = selected;
        select.disabled = projects.length === 0;
      }
      if (!select.value) {
        status.textContent = '暂无项目';
        return;
      }
      const params = new URLSearchParams({project_id: select.value, limit: '20'});
      const assetParams = new URLSearchParams(params);
      assetParams.set('limit', String(projectPageSize + 1));
      assetParams.set('offset', String(projectAssetPage * projectPageSize));
      if (projectAssetQuery) assetParams.set('query', projectAssetQuery);
      const [detail, jobs, assets] = await Promise.all([
        api('/api/projects/' + encodeURIComponent(select.value)),
        api('/api/jobs?' + params),
        api('/api/assets?' + assetParams),
      ]);
      if (request !== projectRequest) return;
      status.textContent = detail.registered ? '' : '此项目尚未登记仓库和文档信息';
      $('#project-detail').innerHTML = `<div><span>项目</span><strong>${esc(detail.name)}</strong></div><div><span>项目 ID</span><strong>${esc(detail.project_id)}</strong></div><div><span>Git 仓库</span><strong>${esc(detail.repository || '未登记')}</strong></div><div><span>项目文档</span><strong>${esc(detail.documentation_path || '未登记')}</strong></div><div><span>实验任务</span><strong>${esc(detail.job_count)}</strong></div><div><span>归档资产</span><strong>${esc(detail.asset_count)}</strong></div>`;
      $('#project-asset-prev').disabled = projectAssetPage === 0;
      $('#project-asset-next').disabled = assets.length <= projectPageSize;
      $('#project-asset-page').textContent = '第 ' + (projectAssetPage + 1) + ' 页';
      $('#project-jobs').innerHTML = jobs.map(job =>
        `<div class="compact-item"><div><div class="compact-name">${esc(job.name)}</div><div class="compact-meta">${date(job.created_at)} · ${esc(job.spec.git_revision || '版本未登记')}</div></div>${pill(job.state)}</div>`
      ).join('') || '<div class="empty">暂无任务</div>';
      $('#project-assets').innerHTML = assets.slice(0, projectPageSize).map(asset =>
        `<div class="compact-item"><div><div class="compact-name">${esc(asset.canonical_path.split('/').pop())}</div><div class="compact-meta">${esc(asset.asset_type)} · ${bytes(asset.size_bytes)}<br>${esc(asset.asset_id)}</div></div><span class="muted">${esc(asset.verification_status)}</span></div>`
      ).join('') || '<div class="empty">暂无归档资产</div>';
    } catch (error) {
      if (request === projectRequest) status.textContent = '无法加载项目：' + error.message;
    }
  }
  function renderMetricCurveComparison(experiments) {
    const names = [...new Set(experiments.flatMap(experiment => Object.keys(experiment.metric_curves || {})))].sort();
    const palette = ['#347c65','#577fba','#c17b47','#986aa6','#438c9d','#bd6670','#768e42','#6e78aa'];
    return names.map(metric => {
      const series = experiments.map((experiment, index) => ({
        name: experiment.name,
        points: experiment.metric_curves?.[metric] || [],
        color: palette[index % palette.length],
      })).filter(item => item.points.length);
      const points = series.flatMap(item => item.points);
      let minStep = Math.min(...points.map(point => point.step));
      let maxStep = Math.max(...points.map(point => point.step));
      let minValue = Math.min(...points.map(point => point.value));
      let maxValue = Math.max(...points.map(point => point.value));
      if (minValue === maxValue) { const pad = Math.abs(minValue) * 0.05 || 1; minValue -= pad; maxValue += pad; }
      if (minStep === maxStep) { minStep -= 0.5; maxStep += 0.5; }
      const width = 620, height = 180, left = 54, right = 600, top = 13, bottom = 143;
      const x = step => left + (step - minStep) / (maxStep - minStep) * (right - left);
      const y = value => bottom - (value - minValue) / (maxValue - minValue) * (bottom - top);
      const grid = [0, 0.5, 1].map(fraction => {
        const position = bottom - fraction * (bottom - top);
        const value = minValue + fraction * (maxValue - minValue);
        return `<line x1="${left}" y1="${position}" x2="${right}" y2="${position}" class="history-grid-line"/><text x="${left-7}" y="${position+3}" text-anchor="end" class="history-axis-label">${value.toPrecision(3)}</text>`;
      }).join('');
      const lines = series.map(item => {
        const path = item.points.map((point, index) => `${index ? 'L' : 'M'}${x(point.step).toFixed(1)} ${y(point.value).toFixed(1)}`).join(' ');
        const mark = item.points.length === 1
          ? `<circle cx="${x(item.points[0].step)}" cy="${y(item.points[0].value)}" r="3.5" fill="${item.color}"/>`
          : `<path d="${path}" fill="none" stroke="${item.color}" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" vector-effect="non-scaling-stroke"><title>${esc(item.name)}</title></path>`;
        return mark;
      }).join('');
      const legend = series.map(item => `<span class="curve-legend-item"><i style="background:${item.color}"></i>${esc(item.name)}</span>`).join('');
      return `<section class="panel metric-curve-panel span-2"><div class="panel-heading"><div><h2>${esc(metric)}</h2><p>训练步数与指标值</p></div></div><svg viewBox="0 0 ${width} ${height}" role="img" aria-label="${esc(metric)} 训练曲线">${grid}<text x="${left}" y="165" class="history-axis-label">${esc(minStep)}</text><text x="${right}" y="165" text-anchor="end" class="history-axis-label">${esc(maxStep)}</text>${lines}</svg><div class="curve-legend">${legend}</div></section>`;
    }).join('');
  }
  function renderExperimentSearchResults(jobs) {
    state.experimentResults = jobs;
    const rows = jobs.map(job => {
      const spec = job.spec || {};
      const checked = state.selectedExperimentIds.has(job.job_id) ? 'checked' : '';
      return `<tr><td><div class="primary-cell">${esc(job.name)}</div><div class="secondary-cell">${esc(job.job_id)}</div></td><td>${esc(spec.project || '—')}<div class="secondary-cell">${esc(spec.dataset_version || '—')}</div></td><td>${pill(job.state)}<div class="secondary-cell">${esc(job.assigned_node || '尚未分配')}</div></td><td>${esc(spec.seed ?? '—')}</td><td class="secondary-cell">${esc(spec.git_revision || '—')}</td><td><label class="check-label"><input type="checkbox" data-experiment-select="${esc(job.job_id)}" ${checked}>选择</label></td></tr>`;
    }).join('');
    $('#experiment-search-results').innerHTML = rows || '<tr><td colspan="6" class="muted">没有匹配的实验</td></tr>';
    const count = state.selectedExperimentIds.size;
    const button = $('#compare-selected-experiments');
    button.disabled = count < 2;
    button.textContent = count > 0 ? `对比所选实验（${count}）` : '对比所选实验';
  }
  async function loadSweepStatus() {
    const sweepId = $('#sweep-status-id').value.trim();
    const message = $('#sweep-status-message');
    const result = $('#sweep-status-result');
    if (!sweepId) return;
    message.textContent = '正在读取扫描任务…';
    result.replaceChildren();
    try {
      const sweep = await api('/api/sweeps/' + encodeURIComponent(sweepId));
      const states = sweep.state_counts || {};
      const summary = Object.entries(states).map(([stateName, count]) =>
        `<span class="subtle-chip">${pill(stateName)} ${count}</span>`
      ).join(' ');
      const rows = sweep.jobs.map(job => {
        const values = job.spec?.sweep_parameters || {};
        return `<tr><td><div class="primary-cell">${esc(job.name)}</div><div class="secondary-cell">${esc(job.job_id)}</div></td><td>${pill(job.state)}</td><td>${esc(job.assigned_node || '尚未分配')}</td><td>${esc(JSON.stringify(values))}</td></tr>`;
      }).join('');
      const jobTable = `<section class="panel"><div class="panel-heading"><div><h2>扫描成员</h2><p>${sweep.job_count} 个任务</p></div></div><div class="table-wrap"><table><thead><tr><th>任务</th><th>状态</th><th>节点</th><th>参数</th></tr></thead><tbody>${rows}</tbody></table></div></section>`;
      let comparisonMarkup = '';
      if (sweep.comparison) {
        const comparison = sweep.comparison;
        const columns = comparison.metric_columns || [];
        const metricRows = (comparison.metric_table || []).map(row =>
          `<tr><td>${esc(row.experiment_id)}</td>${columns.map(column => `<td>${esc(row[column] ?? '—')}</td>`).join('')}</tr>`
        ).join('');
        comparisonMarkup = `<section class="panel"><div class="panel-heading"><div><h2>成功任务指标</h2><p>按已归档结果汇总</p></div></div><div class="table-wrap"><table><thead><tr><th>任务 ID</th>${columns.map(column => `<th>${esc(column)}</th>`).join('')}</tr></thead><tbody>${metricRows}</tbody></table></div>${columns.length ? '' : '<p class="muted">成功任务尚无可读取的数值指标</p>'}</section>${renderMetricCurveComparison(comparison.experiments)}`;
      }
      result.innerHTML = `<div class="filter-row sweep-state-summary">${summary}</div>${jobTable}${comparisonMarkup}`;
      message.textContent = sweep.comparison ? '已载入扫描状态和成功任务对比' : '已载入扫描状态，至少两个任务成功且产物归档后显示指标对比';
    } catch (error) {
      message.textContent = '读取失败：' + error.message;
    }
  }
  async function searchExperiments() {
    const params = new URLSearchParams({limit: '100'});
    const filters = {
      query: $('#experiment-search-query').value.trim(),
      project_id: $('#experiment-search-project').value.trim(),
      state: $('#experiment-search-state').value,
      dataset_version: $('#experiment-search-dataset').value.trim(),
      git_revision: $('#experiment-search-revision').value.trim(),
      seed: $('#experiment-search-seed').value.trim(),
      node_id: $('#experiment-search-node').value.trim(),
    };
    for (const [key, value] of Object.entries(filters)) {
      if (value !== '') params.set(key, value);
    }
    const status = $('#experiment-search-status');
    status.textContent = '正在搜索记录…';
    try {
      const jobs = await api('/api/experiments?' + params.toString());
      renderExperimentSearchResults(jobs);
      status.textContent = `找到 ${jobs.length} 条记录${jobs.length === 100 ? '，最多显示 100 条' : ''}`;
    } catch (error) {
      status.textContent = '搜索失败：' + error.message;
    }
  }
  async function compareExperiments(ids) {
    const status = $('#experiment-compare-status');
    const results = $('#experiment-results');
    status.textContent = '正在读取实验记录…';
    results.replaceChildren();
    const params = new URLSearchParams();
    ids.forEach(id => params.append('experiment_ids', id));
    try {
      const comparison = await api('/api/experiments/compare?' + params.toString());
      const columns = comparison.metric_columns || [];
      const rows = (comparison.metric_table || []).map(row =>
        `<tr><td>${esc(row.experiment_id)}</td>${columns.map(column => `<td>${esc(row[column] ?? '—')}</td>`).join('')}</tr>`
      ).join('');
      const metricPanel = `<section class="panel span-2"><div class="panel-heading"><h2>归档指标</h2></div><div class="table-wrap"><table><thead><tr><th>实验 ID</th>${columns.map(column => `<th>${esc(column)}</th>`).join('')}</tr></thead><tbody>${rows}</tbody></table></div>${columns.length ? '' : '<p class="muted">这些实验没有可读取的数值指标文件</p>'}</section>`;
      const experimentPanels = comparison.experiments.map(experiment => {
        const reproduction = experiment.configuration?.command
          ? [experiment.configuration.command.join(' '), `# working_directory: ${experiment.configuration.working_directory || '未记录'}`].join('\n')
          : '任务命令未记录';
        const errors = (experiment.metric_read_errors || []).map(item => `<li>${esc(item.asset_id)}：${esc(item.error)}</li>`).join('');
        return `<article class="panel"><div class="panel-heading"><div><h2>${esc(experiment.name)}</h2><p class="muted">${esc(experiment.experiment_id)}</p></div>${pill(experiment.state)}</div><div class="detail-meta"><div><span>项目</span><strong>${esc(experiment.project_id || '—')}</strong></div><div><span>Git 版本</span><strong>${esc(experiment.git_revision || '—')}</strong></div><div><span>Seed</span><strong>${esc(experiment.seed ?? '—')}</strong></div><div><span>数据版本</span><strong>${esc(experiment.dataset_version || '—')}</strong></div></div><h3>运行命令</h3><pre>${esc(reproduction)}</pre><details><summary>完整配置</summary><pre>${esc(JSON.stringify(experiment.configuration, null, 2))}</pre></details><p class="muted">关联资产 ${experiment.assets?.length || 0} 项</p>${errors ? `<details><summary>指标读取问题</summary><ul>${errors}</ul></details>` : ''}</article>`;
      }).join('');
      results.innerHTML = metricPanel + renderMetricCurveComparison(comparison.experiments) + experimentPanels;
      status.textContent = `已加载 ${comparison.experiments.length} 个实验`;
    } catch (error) {
      status.textContent = '对比失败：' + error.message;
    }
  }
  function openOomDiagnosis(jobId, diagnosis) {
    state.oomRetryJobId = jobId;
    state.oomRetryCandidates = diagnosis.candidate_nodes || [];
    $('#oom-summary').textContent = diagnosis.message || (diagnosis.detected ? '识别到 GPU 显存不足。' : '日志中未识别到 GPU 显存不足信息。');
    const candidates = state.oomRetryCandidates;
    $('#oom-candidates').innerHTML = candidates.map((candidate, index) => {
      const overrides = candidate.retry_resource_overrides;
      const overrideText = overrides ? JSON.stringify(overrides) : '可用低负载卡数不足，不能直接重试';
      const selected = overrides && !candidates.slice(0, index).some(item => item.retry_resource_overrides) ? 'checked' : '';
      return `<label class="oom-candidate ${overrides ? '' : 'unavailable'}"><input type="radio" name="oom-candidate" value="${index}" ${selected} ${overrides ? '' : 'disabled'}><span><strong>${esc(candidate.node_id)} · ${esc(candidate.gpu_type)}</strong><small>${esc(candidate.memory_total_mib)} MiB · ${esc(candidate.low_utilization_gpu_count)} 张低负载卡 / 需要 ${esc(candidate.required_gpu_count)}</small><small>建议覆盖：${esc(overrideText)}</small>${candidate.changes_needed?.length ? `<small>需调整：${esc(candidate.changes_needed.join('、'))}</small>` : ''}</span></label>`;
    }).join('') || '<p class="muted">没有找到显存更大的在线候选节点。</p>';
    $('#oom-environment-confirmed').checked = false;
    $('#oom-retry-error').textContent = '';
    updateOomRetryButton();
    $('#oom-dialog').showModal();
  }
  function updateOomRetryButton() {
    const selected = $('input[name="oom-candidate"]:checked');
    $('#submit-oom-retry').disabled = !selected || !$('#oom-environment-confirmed').checked;
  }
  async function submitOomRetry(event) {
    event.preventDefault();
    const selected = $('input[name="oom-candidate"]:checked');
    if (!selected || !$('#oom-environment-confirmed').checked) return;
    const candidate = state.oomRetryCandidates[Number(selected.value)];
    const button = $('#submit-oom-retry');
    button.disabled = true;
    $('#oom-retry-error').textContent = '正在创建重试任务…';
    try {
      const retry = await api(`/api/jobs/${encodeURIComponent(state.oomRetryJobId)}/retry`, {
        method: 'POST', body: JSON.stringify({resources: candidate.retry_resource_overrides}),
      }, true);
      $('#oom-dialog').close();
      state.jobState = '';
      $('#job-filters').querySelectorAll('button').forEach(item => item.classList.toggle('selected', item.dataset.state === ''));
      toast(`已创建重试任务 ${retry.job_id}，父任务保持失败记录`);
      await refreshAll();
    } catch (error) {
      $('#oom-retry-error').textContent = '重试提交失败：' + error.message;
      updateOomRetryButton();
    }
  }
  async function refreshAll(forceClusterRefresh = false) {
    if (state.page === 'projects') void loadProject(true);
    if (state.busy) return; state.busy = true;
    const previousClusterSample = newestClusterSample(state.nodes);
    if (forceClusterRefresh) clusterRefreshToken += 1;
    const currentClusterRefreshToken = clusterRefreshToken;
    try {
      const clusterPath = forceClusterRefresh ? '/api/cluster?refresh=true' : '/api/cluster';
      const results=await Promise.allSettled([api(clusterPath),api('/api/jobs?limit=1000'),api('/api/assets?limit=100'),api('/api/cluster/nodes'),api('/api/storage/assets-summary')]);
      const errors=[];
      if(results[0].status==='fulfilled')state.nodes=results[0].value;else errors.push('服务器状态：'+results[0].reason.message);
      if(results[1].status==='fulfilled')state.jobs=results[1].value;else errors.push('任务列表：'+results[1].reason.message);
      if(results[2].status==='fulfilled')state.assets=results[2].value;else errors.push('资产列表：'+results[2].reason.message);
      if(results[3].status==='fulfilled')state.configuredNodes=results[3].value;else errors.push('节点配置：'+results[3].reason.message);
      if(results[4].status==='fulfilled')state.assetStorage=results[4].value;else errors.push('资产汇总：'+results[4].reason.message);
      renderCluster();renderJobs();renderOverviewAssets();renderMetrics();renderStorage();renderGateway();
      if(state.page==='assets')void loadAssetsPage();
      $('#last-updated').textContent='更新于 '+new Date().toLocaleTimeString('zh-CN',{hour:'2-digit',minute:'2-digit',second:'2-digit'});
      if(state.page==='cluster')void loadClusterHistory();
      if(forceClusterRefresh)pollClusterRefresh(previousClusterSample,currentClusterRefreshToken);
      if(errors.length)toast(errors.join(' · '),true);
    } catch (error) { toast(error.message,true); }
    finally { state.busy=false; }
  }
  function showPage(page) { state.page=page;document.querySelectorAll('.page').forEach(el=>el.classList.toggle('hidden',el.id!==`page-${page}`));document.querySelectorAll('.nav-item').forEach(el=>el.classList.toggle('active',el.dataset.page===page));$('#page-crumb').textContent={overview:'总览',cluster:'计算节点',projects:'科研项目',jobs:'实验任务',experiments:'实验对比',gateway:'Codex Gateway',assets:'研究资产',storage:'存储与清理'}[page];history.replaceState(null,'','#'+page);if(page==='projects')void loadProject(true);if(page==='assets')void loadAssetsPage();if(page==='cluster')void loadClusterHistory(true);if(page==='storage'){void loadCleanupHistory();void loadRegisteredAssetStorage();void loadFileIndexRoots();} }
  function openDetails(title,body,eyebrow='DETAILS') { stopLogPolling();$('#detail-title').textContent=title;$('#detail-eyebrow').textContent=eyebrow;$('#detail-body').textContent=typeof body==='string'?body:JSON.stringify(body,null,2);$('#detail-dialog').showModal(); }
  let logSession = null;
  function stopLogPolling() {
    if (logSession?.timer) clearTimeout(logSession.timer);
    logSession = null;
  }
  async function openJobLogs(jobId) {
    openDetails('任务日志', '正在读取…', 'JOB LOG');
    const session = {jobId, offset:null, timer:null};
    logSession = session;
    const poll = async () => {
      const params = new URLSearchParams({max_bytes:'65536'});
      if (session.offset === null) params.set('tail', 'true');
      else params.set('offset', String(session.offset));
      try {
        const result = await api(`/api/jobs/${encodeURIComponent(jobId)}/logs?${params}`);
        if (logSession !== session) return;
        const body = $('#detail-body');
        const stickToBottom = session.offset === null || body.scrollHeight - body.scrollTop - body.clientHeight < 32;
        body.textContent = session.offset === null ? `${result.truncated ? '…较早日志已截断，以下从最近 64 KiB 开始…\n' : ''}${result.content}` : body.textContent + result.content;
        session.offset = result.next_offset;
        if (stickToBottom) body.scrollTop = body.scrollHeight;
        const job = state.jobs.find(item => item.job_id === jobId);
        if (job?.state === 'running' && $('#detail-dialog').open) {
          session.timer = setTimeout(poll, 2000);
        }
      } catch (error) {
        if (logSession === session) $('#detail-body').textContent = `日志读取失败：${error.message}`;
      }
    };
    await poll();
  }
  refreshAll();
  document.querySelectorAll('.nav-item').forEach(button=>button.addEventListener('click',()=>showPage(button.dataset.page)));
  document.querySelectorAll('[data-goto]').forEach(button=>button.addEventListener('click',()=>showPage(button.dataset.goto)));
  document.querySelectorAll('[data-action="new-job"]').forEach(button=>button.addEventListener('click',()=>$('#job-dialog').showModal()));
  $('#sweep-status-form').addEventListener('submit', event => {
    event.preventDefault();
    void loadSweepStatus();
  });
  $('#experiment-search-form').addEventListener('submit', event => {
    event.preventDefault();
    void searchExperiments();
  });
  $('#experiment-search-results').addEventListener('change', event => {
    const jobId = event.target.dataset.experimentSelect;
    if (!jobId) return;
    if (event.target.checked) state.selectedExperimentIds.add(jobId);
    else state.selectedExperimentIds.delete(jobId);
    const count = state.selectedExperimentIds.size;
    const button = $('#compare-selected-experiments');
    button.disabled = count < 2;
    button.textContent = count > 0 ? `对比所选实验（${count}）` : '对比所选实验';
  });
  $('#clear-experiment-selection').addEventListener('click', () => {
    state.selectedExperimentIds.clear();
    renderExperimentSearchResults(state.experimentResults);
  });
  $('#compare-selected-experiments').addEventListener('click', () => {
    const ids = [...state.selectedExperimentIds];
    if (ids.length < 2) return;
    $('#experiment-ids').value = ids.join(', ');
    void compareExperiments(ids);
  });
  $('#experiment-compare-form').addEventListener('submit', event => {
    event.preventDefault();
    const ids = [...new Set($('#experiment-ids').value.split(',').map(value => value.trim()).filter(Boolean))];
    if (ids.length < 2) { $('#experiment-compare-status').textContent = '请至少输入两个不同的 ID'; return; }
    void compareExperiments(ids);
  });
  $('#project-select').addEventListener('change', () => {
    projectAssetPage = 0;
    void loadProject();
  });
  $('#project-asset-form').addEventListener('submit', event => {
    event.preventDefault();
    projectAssetQuery = $('#project-asset-query').value.trim();
    projectAssetPage = 0;
    void loadProject();
  });
  $('#project-asset-prev').addEventListener('click', () => {
    projectAssetPage -= 1;
    void loadProject();
  });
  $('#project-asset-next').addEventListener('click', () => {
    projectAssetPage += 1;
    void loadProject();
  });
  $('#history-node').addEventListener('change',()=>{lastHistoryRequest=0;void loadClusterHistory(true);});
  $('#history-hours').addEventListener('change',()=>{lastHistoryRequest=0;void loadClusterHistory(true);});
  $('#disconnect').addEventListener('click',()=>refreshAll(true));$('#refresh').addEventListener('click',()=>refreshAll(true));
  $('#add-node-open').addEventListener('click',()=>{$('#node-form').reset();$('#node-form-error').textContent='';$('#node-dialog').showModal();});
  $('#close-node-dialog').addEventListener('click',()=>$('#node-dialog').close());$('#cancel-node-dialog').addEventListener('click',()=>$('#node-dialog').close());
  $('#cluster-configured-list').addEventListener('click',async event=>{const button=event.target.closest('[data-node-action]');if(!button)return;const id=button.dataset.nodeId;try{if(button.dataset.nodeAction==='remove')await api(`/api/cluster/nodes/${encodeURIComponent(id)}`,{method:'DELETE'},true);else await api(`/api/cluster/nodes/${encodeURIComponent(id)}/enable`,{method:'POST'},true);toast(button.dataset.nodeAction==='remove'?'服务器已停用':'服务器已启用');await refreshAll();}catch(error){toast(error.message,true);}});
  $('#node-form').addEventListener('submit',async event=>{event.preventDefault();const form=new FormData(event.currentTarget);const lines=name=>String(form.get(name)||'').split(/\r?\n/).map(value=>value.trim()).filter(Boolean);const body={node_id:form.get('node_id').trim(),ssh_host:form.get('ssh_host').trim(),audit_paths:lines('audit_paths'),usage_paths:lines('usage_paths'),managed_temporary_roots:lines('managed_temporary_roots')};const environmentText=String(form.get('environments')||'').trim();if(environmentText){try{body.environments=JSON.parse(environmentText);if(!body.environments||Array.isArray(body.environments)||typeof body.environments!=='object')throw new Error('运行环境必须是 ID 到命令数组的 JSON 对象');}catch(error){$('#node-form-error').textContent=error.message;return;}}for(const key of ['worker_state_dir','worker_asset_cache','worker_fetch_launcher','weft_host']){const value=String(form.get(key)||'').trim();if(value)body[key]=value;}try{await api('/api/cluster/nodes',{method:'POST',body:JSON.stringify(body)},true);$('#node-dialog').close();toast('服务器配置已保存');await refreshAll();}catch(error){$('#node-form-error').textContent=error.message;}});
  $('#job-filters').addEventListener('click',event=>{const button=event.target.closest('[data-state]');if(!button)return;state.jobState=button.dataset.state;$('#job-filters').querySelectorAll('button').forEach(item=>item.classList.toggle('selected',item===button));renderJobs();});
  $('#gateway-history-list').addEventListener('click', event => {
    const button = event.target.closest('[data-gateway-job]');
    const job = state.jobs.find(item => item.job_id === button?.dataset.gatewayJob);
    if (job) openDetails('任务提交记录', job, 'TASK SUBMISSION');
  });
  $('#oom-candidates').addEventListener('change', updateOomRetryButton);
  $('#oom-environment-confirmed').addEventListener('change', updateOomRetryButton);
  $('#oom-retry-form').addEventListener('submit', submitOomRetry);
  $('#close-oom-dialog').addEventListener('click', () => $('#oom-dialog').close());
  $('#cancel-oom-retry').addEventListener('click', () => $('#oom-dialog').close());
  $('#jobs-table').addEventListener('click',async event=>{const button=event.target.closest('[data-job-action]');if(!button)return;try{if(button.dataset.jobAction==='logs'){await openJobLogs(button.dataset.job);}else if(button.dataset.jobAction==='diagnose-oom'){const diagnosis=await api(`/api/jobs/${encodeURIComponent(button.dataset.job)}/diagnostics/oom`);openOomDiagnosis(button.dataset.job,diagnosis);}else if(button.dataset.jobAction==='retry'){const retry=await api(`/api/jobs/${encodeURIComponent(button.dataset.job)}/retry`,{method:'POST'},true);state.jobState='';$('#job-filters').querySelectorAll('button').forEach(item=>item.classList.toggle('selected',item.dataset.state===''));toast(`已重新提交为 ${retry.job_id}`);await refreshAll();}else{await api(`/api/jobs/${encodeURIComponent(button.dataset.job)}/cancel`,{method:'POST'},true);toast('已发送取消请求');await refreshAll();}}catch(error){toast(error.message,true);}});
  $('#assets-table').addEventListener('click',async event=>{const lineage=event.target.closest('[data-asset-lineage]');if(lineage){await openAssetLineage(lineage.dataset.assetLineage);return;}const button=event.target.closest('[data-asset]');if(!button)return;try{const pinned=button.dataset.pinned!=='true';await api(`/api/assets/${encodeURIComponent(button.dataset.asset)}/pin?pinned=${pinned}`,{method:'POST'},true);await refreshAll();toast(pinned?'资产已固定':'已取消固定');}catch(error){toast(error.message,true);}});
  $('#close-asset-lineage').addEventListener('click',()=>$('#asset-lineage-dialog').close());
  $('#asset-search').addEventListener('input',queueAssetSearch);
  $('#asset-type').addEventListener('change',queueAssetSearch);
  $('#pinned-only').addEventListener('change',queueAssetSearch);
  $('#asset-page-prev').addEventListener('click',()=>{state.assetPage.offset=Math.max(0,state.assetPage.offset-state.assetPage.limit);void loadAssetsPage();});
  $('#asset-page-next').addEventListener('click',()=>{state.assetPage.offset+=state.assetPage.limit;void loadAssetsPage();});
  $('#run-next').addEventListener('click',async()=>{try{const result=await api('/api/jobs/run-next',{method:'POST'},true);toast(result.status==='no_feasible_job'?'没有可运行的任务':`任务已在节点 ${result.assigned_node} 启动`);await refreshAll();}catch(error){toast(error.message,true);}});
  $('#refresh-file-index').addEventListener('click',async()=>{try{await api('/api/storage/index/scan',{method:'POST'},true);toast('已启动目录索引更新');await loadFileIndexRoots();}catch(error){toast(error.message,true);}});
  $('#search-file-index').addEventListener('click',async()=>{try{await searchFileIndex();}catch(error){toast(error.message,true);}});
  $('#file-index-query').addEventListener('keydown',event=>{if(event.key==='Enter'){event.preventDefault();void searchFileIndex().catch(error=>toast(error.message,true));}});
  $('#preview-cleanup').addEventListener('click',async()=>{try{state.cleanupPlan=await api('/api/storage/cleanup/preview',{method:'POST'},true);renderCleanupPlan();void loadCleanupHistory();const plan=state.cleanupPlan;toast(`已生成预览，可执行清理 ${plan.candidates.length+(plan.worker_cache_candidates||[]).length+(plan.source_snapshots||[]).length} 项，归档暂存只读记录 ${(plan.archive_staging||[]).length} 项`);}catch(error){toast(error.message,true);}});
  $('#apply-cleanup').addEventListener('click',async()=>{const plan=state.cleanupPlan;if(!plan)return;const confirmation=prompt(`此操作仅影响当前精确计划。输入 DELETE ${plan.plan_id} 确认`);if(confirmation===null)return;try{state.cleanupPlan=await api('/api/storage/cleanup/apply',{method:'POST',body:JSON.stringify({plan_id:plan.plan_id,confirmation})},true);renderCleanupPlan();void loadCleanupHistory();toast(`清理状态：${state.cleanupPlan.status}`);await refreshAll();}catch(error){toast(error.message,true);}});
  $('#job-form').addEventListener('submit', async event => {
    event.preventDefault();
    const form = new FormData(event.currentTarget);
    let command;
    try {
      command = JSON.parse(form.get('command'));
      if (!Array.isArray(command) || !command.every(value => typeof value === 'string')) {
        throw new Error('命令必须是字符串数组');
      }
    } catch (error) {
      $('#form-error').textContent = error.message;
      return;
    }

    const relativePaths = value => String(value || '')
      .split(/\r?\n/)
      .map(path => path.trim())
      .filter(Boolean);
    const resources = {
      gpu_count: Number(form.get('gpu_count')),
      cpu_count: Number(form.get('cpu_count')),
      ram_mib: Number(form.get('ram_mib')),
    };
    if (form.get('gpu_type')) resources.gpu_type = form.get('gpu_type');
    const dependencies = String(form.get('depends_on') || '')
      .split(',')
      .map(value => value.trim())
      .filter(Boolean);
    const sourceWorkspace = String(form.get('source_workspace') || '').trim();
    const sourceNodeId = String(form.get('source_node_id') || '').trim();
    const workingDirectory = String(form.get('working_directory') || '').trim();
    const gitRevision = String(form.get('git_revision') || '').trim();
    if (Boolean(sourceWorkspace) === Boolean(workingDirectory)) {
      $('#form-error').textContent = '请填写代码仓库路径或已有运行目录中的一项';
      return;
    }
    if (sourceWorkspace && !/^(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})$/.test(gitRevision)) {
      $('#form-error').textContent = '代码仓库模式需要填写完整的 Git commit ID';
      return;
    }
    const body = {
      name: form.get('name'),
      priority: Number(form.get('priority') || 0),
      command,
      resources,
      project: form.get('project') || null,
      depends_on: dependencies,
      outputs: relativePaths(form.get('outputs')),
      cleanup_paths: relativePaths(form.get('cleanup_paths')),
    };
    if (sourceWorkspace) {
      body.source_workspace = sourceNodeId
        ? { path: sourceWorkspace, node_id: sourceNodeId }
        : sourceWorkspace;
      body.git_revision = gitRevision;
    } else {
      body.working_directory = workingDirectory;
      if (gitRevision) body.git_revision = gitRevision;
    }
    const rawSourceInputs = String(form.get('source_inputs') || '').trim();
    if (rawSourceInputs) {
      try {
        body.source_inputs = JSON.parse(rawSourceInputs);
        if (!Array.isArray(body.source_inputs)) throw new Error('输入位置必须是 JSON 数组');
      } catch (error) {
        $('#form-error').textContent = error.message;
        return;
      }
    }
    const rawFileRequirements = String(form.get('file_requirements') || '').trim();
    if (rawFileRequirements) {
      try {
        body.file_requirements = JSON.parse(rawFileRequirements);
        if (!Array.isArray(body.file_requirements)) throw new Error('文件索引条件必须是 JSON 数组');
      } catch (error) {
        $('#form-error').textContent = error.message;
        return;
      }
    }
    const requiredEnvironment = String(form.get('required_environment') || '').trim();
    if (requiredEnvironment) body.required_environment = requiredEnvironment;
    const rawParameters = String(form.get('parameters') || '').trim();
    let endpoint = '/api/jobs';
    if (rawParameters) {
      try {
        body.parameters = JSON.parse(rawParameters);
        if (!body.parameters || Array.isArray(body.parameters) || typeof body.parameters !== 'object') {
          throw new Error('参数扫描必须是 JSON 对象');
        }
        endpoint = '/api/jobs/sweep';
      } catch (error) {
        $('#form-error').textContent = error.message;
        return;
      }
    }
    try {
      const result = await api(endpoint, {
        method: 'POST',
        body: JSON.stringify(body),
      }, true);
      $('#job-dialog').close();
      event.currentTarget.reset();
      toast(result.job_count ? `已提交 ${result.job_count} 组参数任务` : '任务已加入队列');
      showPage('jobs');
      await refreshAll();
    } catch (error) {
      $('#form-error').textContent = error.message;
    }
  });
  $('#close-detail').addEventListener('click',()=>$('#detail-dialog').close());$('#detail-dialog').addEventListener('close',stopLogPolling);
  window.addEventListener('hashchange',()=>{const page=location.hash.slice(1);if(['overview','cluster','projects','jobs','experiments','gateway','assets','storage'].includes(page))showPage(page);});
  if(location.hash) {const page=location.hash.slice(1);if(['overview','cluster','projects','jobs','experiments','gateway','assets','storage'].includes(page))showPage(page);}
  setInterval(()=>{if(!$('#app').classList.contains('hidden'))refreshAll();},15000);
})();
