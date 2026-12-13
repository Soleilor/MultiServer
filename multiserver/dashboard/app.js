(() => {
  const $ = (selector) => document.querySelector(selector);
  const state = { page: 'overview', jobs: [], assets: [], nodes: {}, configuredNodes: [], jobState: '', cleanupPlan: null, busy: false };
  const esc = (value) => String(value ?? '').replace(/[&<>"']/g, ch => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch]));
  const bytes = (value) => {
    if (value == null) return '—';
    const units = ['B', 'KB', 'MB', 'GB', 'TB']; let amount = Number(value), unit = 0;
    while (amount >= 1000 && unit < units.length - 1) { amount /= 1000; unit++; }
    return amount.toFixed(unit ? 1 : 0) + ' ' + units[unit];
  };
  const date = (value) => value ? new Date(Number(value) * 1000).toLocaleString('zh-CN', {month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'}) : '—';
  const statusLabel = {online:'在线',offline:'离线',enabled:'已启用',disabled:'已停用',queued:'排队中',running:'运行中',succeeded:'已完成',failed:'失败',cancelled:'已取消',orphaned:'需检查'};
  const pill = (status) => `<span class="status-pill ${esc(status)}">${esc(statusLabel[status] || status || '未知')}</span>`;
  async function api(path, options = {}, write = false) {
    const response = await fetch(path, { ...options, headers: { ...(options.body ? {'Content-Type':'application/json'} : {}), ...(options.headers || {}) } });
    const body = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(body.detail || `请求失败 (${response.status})`);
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
  const GPU_IDLE_MEMORY_MIB = 16;
  function gpuIsBusy(node, gpu) {
    const reserved = (node.reserved_gpu_indices || []).includes(Number(gpu.index));
    const hasProcess = (node.gpu_processes || []).some(process => process.gpu_uuid === gpu.uuid);
    const memoryUsed = Number(gpu.memory_used_mib);
    const utilization = Number(gpu.utilization_percent);
    if (gpu.memory_used_mib == null || gpu.utilization_percent == null ||
        !Number.isFinite(memoryUsed) || !Number.isFinite(utilization)) return true;
    return reserved || hasProcess || memoryUsed > GPU_IDLE_MEMORY_MIB || utilization >= 5;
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
    if (gpuIsBusy(node, gpu)) return '检测到外部占用';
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
    $('#cluster-configured-list').innerHTML = state.configuredNodes.map(node => `<div class="node-row configured-node"><div><div class="node-title">${esc(node.node_id)} · ${esc(node.ssh_host)}</div><div class="node-host">${esc((node.audit_paths || []).join(', '))}</div></div>${pill(node.enabled ? 'enabled' : 'disabled')}<button class="small-button" data-node-action="${node.enabled ? 'remove' : 'enable'}" data-node-id="${esc(node.node_id)}">${node.enabled ? '停用' : '启用'}</button></div>`).join('') || '<div class="empty">尚未配置服务器</div>';
    $('#overview-nodes').innerHTML = entries.map(([id,n]) => {
      const avg = n.gpus?.length ? Math.round(n.gpus.reduce((sum,g)=>sum+(Number(g.utilization_percent)||0),0)/n.gpus.length) : null;
      const disk = n.disks?.find(d => d.path.startsWith('/home'));
      return `<div class="node-row"><div><div class="node-title">服务器 ${esc(id)}</div><div class="node-host">${esc(n.hostname || '—')}</div></div><div class="node-gpu">${n.gpus?.length || 0} GPU <small>平均利用率 ${avg == null ? '—' : avg + '%'}</small></div><div class="node-resource">${disk ? `${bytes(disk.available_bytes)} 可用` : '磁盘 —'}<small class="muted">内存 ${memoryPercent(n.memory)}% 已用</small></div>${pill(n.status)}</div>`;
    }).join('') || '<div class="empty">暂无节点数据</div>';
  }
  function renderJobs() {
    const jobs = state.jobState ? state.jobs.filter(job => job.state === state.jobState) : state.jobs;
    $('#job-total').textContent = `${jobs.length} 条任务`;
    $('#jobs-empty').classList.toggle('hidden', jobs.length > 0);
    $('#jobs-table').innerHTML = jobs.map(job => {
      const resources = job.spec?.resources || {};
      const archiveStatus=job.artifact_archive_status&&job.artifact_archive_status!=='not_requested'?`<div class="secondary-cell">产物归档：${esc(job.artifact_archive_status)}${job.artifact_error?` · ${esc(job.artifact_error)}`:''}</div>`:'';
      const dependencyStatus=job.spec?.depends_on?.length?{ready:'依赖已完成',waiting:'等待依赖',blocked:'依赖任务失败',missing:'依赖任务不存在'}[job.dependency_status]:'';
      const dependencyHint=dependencyStatus?`<div class="secondary-cell">${dependencyStatus}</div>`:'';
      return `<tr><td><div class="primary-cell">${esc(job.name)}</div><div class="secondary-cell">${esc(job.job_id)}</div>${dependencyHint}${archiveStatus}</td><td>${esc(job.spec?.project || '—')}<div class="secondary-cell">${esc(job.spec?.git_revision || '未记录')}</div></td><td>${esc(job.assigned_node || '待分配')}</td><td>${esc(resources.gpu_count ?? 0)} GPU · ${esc(resources.cpu_count ?? '—')} CPU</td><td>${pill(job.state)}</td><td>${date(job.created_at)}</td><td><div class="row-actions"><button class="small-button" data-job="${esc(job.job_id)}" data-job-action="logs">日志</button>${job.state==='queued'||job.state==='running'?`<button class="small-button" data-job="${esc(job.job_id)}" data-job-action="cancel">取消</button>`:''}</div></td></tr>`;
    }).join('');
    $('#overview-jobs').innerHTML = state.jobs.slice(0,5).map(job => `<div class="compact-item"><div><div class="compact-name">${esc(job.name)}</div><div class="compact-meta">${esc(job.assigned_node || '待分配')} · ${date(job.created_at)}</div></div>${pill(job.state)}</div>`).join('') || '<div class="empty">暂无任务</div>';
  }
  function renderGateway() {
    $('#gateway-api-origin').textContent = window.location.origin;
    $('#gateway-history-list').innerHTML = state.jobs.slice(0, 10).map(job =>
      `<button class="gateway-history-row" data-gateway-job="${esc(job.job_id)}"><span><strong>${esc(job.name)}</strong><small>${esc(job.job_id)} · ${date(job.created_at)}</small></span>${pill(job.state)}</button>`
    ).join('') || '<div class="empty">暂无提交记录</div>';
  }
  function renderAssets() {
    const query = $('#asset-search').value.trim().toLowerCase();
    const type = $('#asset-type').value;
    const pinnedOnly = $('#pinned-only').checked;
    const assets = state.assets.filter(a => (!type || a.asset_type===type) && (!pinnedOnly || a.pinned) && (!query || `${a.asset_id} ${a.canonical_path} ${a.experiment_id} ${a.sha256}`.toLowerCase().includes(query)));
    $('#asset-total').textContent = `${assets.length} 项`;
    $('#assets-empty').classList.toggle('hidden', assets.length > 0);
    $('#assets-table').innerHTML = assets.map(a => `<tr><td><div class="primary-cell">${esc(a.asset_type)}</div><div class="secondary-cell">${esc(a.canonical_path)}</div><div class="secondary-cell">${esc(a.sha256)}</div></td><td>${esc(a.project_id || '—')}<div class="secondary-cell">${esc(a.experiment_id || '—')}</div></td><td>${bytes(a.size_bytes)}</td><td>${esc(a.verification_status)}</td><td>${esc(a.backup_status)}</td><td>${esc(a.retention_class)} ${a.pinned?'· 已固定':''}</td><td><button class="small-button" data-asset="${esc(a.asset_id)}" data-pinned="${a.pinned?'true':'false'}">${a.pinned?'取消固定':'固定'}</button></td></tr>`).join('');
    $('#overview-assets').innerHTML = state.assets.slice(0,5).map(a => `<div class="compact-item"><div><div class="compact-name">${esc(a.asset_type)} · ${esc(a.project_id || '未分类')}</div><div class="compact-meta">${bytes(a.size_bytes)} · ${esc(a.verification_status)}</div></div>${a.pinned?'<span class="subtle-chip">已固定</span>':''}</div>`).join('') || '<div class="empty">暂无登记资产</div>';
  }
  function renderMetrics() {
    const nodes = Object.values(state.nodes), online = nodes.filter(n=>n.status==='online').length;
    const gpus = nodes.flatMap(n=>n.gpus||[]), jobs = state.jobs;
    const availableGPUs = nodes.reduce((sum, node) => sum + (node.gpus || []).filter(gpu => !gpuIsBusy(node, gpu)).length, 0);
    const metrics = [
      ['服务器在线', `${online}/${nodes.length}`, '节点'],
      ['GPU 资源', `${availableGPUs}`, `可用 / 共 ${gpus.length} 张`],
      ['运行任务', `${jobs.filter(j=>j.state==='running').length}`, `队列中 ${jobs.filter(j=>j.state==='queued').length} 项`],
      ['已登记资产', `${state.assets.length}`, `${state.assets.filter(a=>a.pinned).length} 项已固定`]
    ];
    $('#metrics').innerHTML = metrics.map(([label,value,foot])=>`<div class="metric"><div class="metric-label">${label}</div><div class="metric-main"><span class="metric-value">${value}</span><span class="metric-unit">${label==='服务器在线'?'节点':''}</span></div><div class="metric-foot">${foot}</div></div>`).join('');
  }
  function renderStorage() {
    const disks=Object.entries(state.nodes).flatMap(([nodeId,node])=>(node.disks||[]).filter(disk=>Number.isFinite(Number(disk.capacity_bytes))&&Number.isFinite(Number(disk.available_bytes))).map(disk=>({nodeId,...disk})));
    const capacity=disks.reduce((sum,disk)=>sum+(Number(disk.capacity_bytes)||0),0);
    const available=disks.reduce((sum,disk)=>sum+(Number(disk.available_bytes)||0),0);
    const pressure=disks.filter(disk=>disk.capacity_bytes&&disk.available_bytes/disk.capacity_bytes<.1).length;
    $('#storage-summary').innerHTML=[['监控挂载点',disks.length,'集群遥测'],['总容量',bytes(capacity),'登记挂载点'],['可用空间',bytes(available),'statvfs 实时值'],['低空间告警',pressure,'剩余空间低于 10%']].map(([label,value,foot])=>`<div class="metric"><div class="metric-label">${label}</div><div class="metric-main"><span class="metric-value">${value}</span></div><div class="metric-foot">${foot}</div></div>`).join('');
    $('#storage-disks').innerHTML=disks.map(disk=>{const used=disk.capacity_bytes-disk.available_bytes;const pct=disk.capacity_bytes?Math.round(used/disk.capacity_bytes*100):0;return `<div class="disk-row large"><span class="disk-path">${esc(disk.nodeId)} · ${esc(disk.path)}</span><div class="progress"><i style="width:${pct}%;background:${pct>95?'#c95e52':''}"></i></div><span class="disk-used">${bytes(used)} / ${bytes(disk.capacity_bytes)}</span><span class="disk-percent">${pct}%</span></div>`}).join('')||'<div class="empty">没有磁盘遥测</div>';
    renderCleanupPlan();
  }
  function renderCleanupPlan() {
    const plan=state.cleanupPlan;
    const files=plan?.candidates||[],snapshots=plan?.source_snapshots||[];
    const total=files.length+snapshots.length;
    const deletedPaths=new Set((plan?.deleted||[]).map(item=>item.path));
    const failures=new Map((plan?.last_failures||[]).map(item=>[item.path,item.error]));
    const pending=total-[...deletedPaths].filter(path=>files.some(item=>item.path===path)||snapshots.some(item=>item.path===path)).length;
    const reclaimed=files.reduce((sum,item)=>sum+item.bytes,0)+snapshots.reduce((sum,item)=>sum+(item.bytes||0),0);
    const applicable=plan&&['preview','partially_applied'].includes(plan.status)&&pending>0;
    $('#apply-cleanup').classList.toggle('hidden',!applicable);
    $('#cleanup-caption').textContent=plan?`${total} 个候选（缓存 ${files.length}，失败任务快照 ${snapshots.length}） · 待处理 ${pending} · ${bytes(reclaimed)} · ${esc(plan.status)} · 计划 ${plan.plan_id}`:'尚未生成计划';
    $('#cleanup-empty').classList.toggle('hidden',Boolean(total));
    const disposition=item=>deletedPaths.has(item.path)?'已清理':failures.get(item.path)||'待清理';
    const fileRows=files.map(item=>`<tr><td class="primary-cell">${esc(item.path)}</td><td>${bytes(item.bytes)}</td><td class="secondary-cell">SHA-256 ${esc(item.sha256)}</td><td>${esc(item.canonical_asset_ids.join(', '))}<div class="secondary-cell">${esc(disposition(item))}</div></td></tr>`);
    const snapshotRows=snapshots.map(item=>`<tr><td class="primary-cell">${esc(item.path)}<div class="secondary-cell">任务 ${esc(item.job_id)} · 节点 ${esc(item.node_id)}</div></td><td>${bytes(item.bytes)}</td><td class="secondary-cell">Git ${esc(item.revision||'未知')}<div>结束于 ${date(item.finished_at)}</div></td><td>源码提交可重新读取<div class="secondary-cell">${esc(disposition(item))}</div></td></tr>`);
    $('#cleanup-table').innerHTML=[...fileRows,...snapshotRows].join('');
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
      const [jobs, assets] = await Promise.all([api('/api/jobs?' + params), api('/api/assets?' + assetParams)]);
      if (request !== projectRequest) return;
      status.textContent = '';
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
      results.innerHTML = metricPanel + experimentPanels;
      status.textContent = `已加载 ${comparison.experiments.length} 个实验`;
    } catch (error) {
      status.textContent = '对比失败：' + error.message;
    }
  }
  async function refreshAll() {
    if (state.page === 'projects') void loadProject(true);
    if (state.busy) return; state.busy = true;
    try {
      const results=await Promise.allSettled([api('/api/cluster'),api('/api/jobs?limit=100'),api('/api/assets?limit=100'),api('/api/cluster/nodes')]);
      const errors=[];
      if(results[0].status==='fulfilled')state.nodes=results[0].value;else errors.push('服务器状态：'+results[0].reason.message);
      if(results[1].status==='fulfilled')state.jobs=results[1].value;else errors.push('任务列表：'+results[1].reason.message);
      if(results[2].status==='fulfilled')state.assets=results[2].value;else errors.push('资产列表：'+results[2].reason.message);
      if(results[3].status==='fulfilled')state.configuredNodes=results[3].value;else errors.push('节点配置：'+results[3].reason.message);
      renderCluster();renderJobs();renderAssets();renderMetrics();renderStorage();renderGateway();
      $('#last-updated').textContent='更新于 '+new Date().toLocaleTimeString('zh-CN',{hour:'2-digit',minute:'2-digit',second:'2-digit'});
      if(errors.length)toast(errors.join(' · '),true);
    } catch (error) { toast(error.message,true); }
    finally { state.busy=false; }
  }
  function showPage(page) { state.page=page;document.querySelectorAll('.page').forEach(el=>el.classList.toggle('hidden',el.id!==`page-${page}`));document.querySelectorAll('.nav-item').forEach(el=>el.classList.toggle('active',el.dataset.page===page));$('#page-crumb').textContent={overview:'总览',cluster:'计算节点',projects:'科研项目',jobs:'实验任务',experiments:'实验对比',gateway:'Codex Gateway',assets:'研究资产',storage:'存储与清理'}[page];history.replaceState(null,'','#'+page);if(page==='projects')void loadProject(true); }
  function openDetails(title,body,eyebrow='DETAILS') { $('#detail-title').textContent=title;$('#detail-eyebrow').textContent=eyebrow;$('#detail-body').textContent=typeof body==='string'?body:JSON.stringify(body,null,2);$('#detail-dialog').showModal(); }
  refreshAll();
  document.querySelectorAll('.nav-item').forEach(button=>button.addEventListener('click',()=>showPage(button.dataset.page)));
  document.querySelectorAll('[data-goto]').forEach(button=>button.addEventListener('click',()=>showPage(button.dataset.goto)));
  document.querySelectorAll('[data-action="new-job"]').forEach(button=>button.addEventListener('click',()=>$('#job-dialog').showModal()));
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
  $('#disconnect').addEventListener('click',refreshAll);$('#refresh').addEventListener('click',refreshAll);
  $('#add-node-open').addEventListener('click',()=>{$('#node-form').reset();$('#node-form-error').textContent='';$('#node-dialog').showModal();});
  $('#close-node-dialog').addEventListener('click',()=>$('#node-dialog').close());$('#cancel-node-dialog').addEventListener('click',()=>$('#node-dialog').close());
  $('#cluster-configured-list').addEventListener('click',async event=>{const button=event.target.closest('[data-node-action]');if(!button)return;const id=button.dataset.nodeId;try{if(button.dataset.nodeAction==='remove')await api(`/api/cluster/nodes/${encodeURIComponent(id)}`,{method:'DELETE'},true);else await api(`/api/cluster/nodes/${encodeURIComponent(id)}/enable`,{method:'POST'},true);toast(button.dataset.nodeAction==='remove'?'服务器已停用':'服务器已启用');await refreshAll();}catch(error){toast(error.message,true);}});
  $('#node-form').addEventListener('submit',async event=>{event.preventDefault();const form=new FormData(event.currentTarget);const lines=name=>String(form.get(name)||'').split(/\r?\n/).map(value=>value.trim()).filter(Boolean);const body={node_id:form.get('node_id').trim(),ssh_host:form.get('ssh_host').trim(),audit_paths:lines('audit_paths'),usage_paths:lines('usage_paths')};for(const key of ['worker_state_dir','worker_asset_cache','worker_fetch_launcher','weft_host']){const value=String(form.get(key)||'').trim();if(value)body[key]=value;}try{await api('/api/cluster/nodes',{method:'POST',body:JSON.stringify(body)},true);$('#node-dialog').close();toast('服务器配置已保存');await refreshAll();}catch(error){$('#node-form-error').textContent=error.message;}});
  $('#job-filters').addEventListener('click',event=>{const button=event.target.closest('[data-state]');if(!button)return;state.jobState=button.dataset.state;$('#job-filters').querySelectorAll('button').forEach(item=>item.classList.toggle('selected',item===button));renderJobs();});
  $('#gateway-history-list').addEventListener('click', event => {
    const button = event.target.closest('[data-gateway-job]');
    const job = state.jobs.find(item => item.job_id === button?.dataset.gatewayJob);
    if (job) openDetails('任务提交记录', job, 'TASK SUBMISSION');
  });
  $('#jobs-table').addEventListener('click',async event=>{const button=event.target.closest('[data-job-action]');if(!button)return;try{if(button.dataset.jobAction==='logs'){const result=await api(`/api/jobs/${encodeURIComponent(button.dataset.job)}/logs`);openDetails('任务日志',result.content,'JOB LOG');}else{await api(`/api/jobs/${encodeURIComponent(button.dataset.job)}/cancel`,{method:'POST'},true);toast('已发送取消请求');await refreshAll();}}catch(error){toast(error.message,true);}});
  $('#assets-table').addEventListener('click',async event=>{const button=event.target.closest('[data-asset]');if(!button)return;try{const pinned=button.dataset.pinned!=='true';await api(`/api/assets/${encodeURIComponent(button.dataset.asset)}/pin?pinned=${pinned}`,{method:'POST'},true);await refreshAll();toast(pinned?'资产已固定':'已取消固定');}catch(error){toast(error.message,true);}});
  $('#asset-search').addEventListener('input',renderAssets);$('#asset-type').addEventListener('change',renderAssets);$('#pinned-only').addEventListener('change',renderAssets);
  $('#run-next').addEventListener('click',async()=>{try{const result=await api('/api/jobs/run-next',{method:'POST'},true);toast(result.status==='no_feasible_job'?'没有可运行的任务':`任务已在节点 ${result.assigned_node} 启动`);await refreshAll();}catch(error){toast(error.message,true);}});
  $('#preview-cleanup').addEventListener('click',async()=>{try{state.cleanupPlan=await api('/api/storage/cleanup/preview',{method:'POST'},true);renderCleanupPlan();toast(`已生成计划，共 ${state.cleanupPlan.candidates.length+(state.cleanupPlan.source_snapshots||[]).length} 个候选`);}catch(error){toast(error.message,true);}});
  $('#apply-cleanup').addEventListener('click',async()=>{const plan=state.cleanupPlan;if(!plan)return;const confirmation=prompt(`此操作仅影响当前精确计划。输入 DELETE ${plan.plan_id} 确认`);if(confirmation===null)return;try{state.cleanupPlan=await api('/api/storage/cleanup/apply',{method:'POST',body:JSON.stringify({plan_id:plan.plan_id,confirmation})},true);renderCleanupPlan();toast(`清理状态：${state.cleanupPlan.status}`);await refreshAll();}catch(error){toast(error.message,true);}});
  $('#job-form').addEventListener('submit',async event=>{event.preventDefault();const form=new FormData(event.currentTarget);let command;try{command=JSON.parse(form.get('command'));if(!Array.isArray(command)||!command.every(x=>typeof x==='string'))throw new Error('命令必须是字符串数组');}catch(error){$('#form-error').textContent=error.message;return;}const resources={gpu_count:Number(form.get('gpu_count')),cpu_count:Number(form.get('cpu_count')),ram_mib:Number(form.get('ram_mib'))};if(form.get('gpu_type'))resources.gpu_type=form.get('gpu_type');const dependencies=String(form.get('depends_on')||'').split(',').map(value=>value.trim()).filter(Boolean);const body={name:form.get('name'),working_directory:form.get('working_directory'),command,resources,project:form.get('project')||null,depends_on:dependencies};const rawParameters=String(form.get('parameters')||'').trim();let endpoint='/api/jobs';if(rawParameters){try{body.parameters=JSON.parse(rawParameters);if(!body.parameters||Array.isArray(body.parameters)||typeof body.parameters!=='object')throw new Error('参数扫描必须是 JSON 对象');endpoint='/api/jobs/sweep';}catch(error){$('#form-error').textContent=error.message;return;}}try{const result=await api(endpoint,{method:'POST',body:JSON.stringify(body)},true);$('#job-dialog').close();event.currentTarget.reset();toast(result.job_count?`已提交 ${result.job_count} 组参数任务`:'任务已加入队列');showPage('jobs');await refreshAll();}catch(error){$('#form-error').textContent=error.message;}});
  $('#close-detail').addEventListener('click',()=>$('#detail-dialog').close());
  window.addEventListener('hashchange',()=>{const page=location.hash.slice(1);if(['overview','cluster','projects','jobs','experiments','gateway','assets','storage'].includes(page))showPage(page);});
  if(location.hash) {const page=location.hash.slice(1);if(['overview','cluster','projects','jobs','experiments','gateway','assets','storage'].includes(page))showPage(page);}
  setInterval(()=>{if(!$('#app').classList.contains('hidden'))refreshAll();},15000);
})();
