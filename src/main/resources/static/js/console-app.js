(() => {
  'use strict';

  const TOKEN_KEY = 'msgcenter_ops_token';
  const state = {
    env: { faultInjectionEnabled: false, larkProviderMode: '-', opsTokenAuthEnabled: true },
    trendPoints: [],
    latestSnapshot: null,
    selectedIncidentId: null,
    pendingAction: null,
    sse: null,
    pollTimer: null
  };

  const $ = (id) => document.getElementById(id);

  function escapeHtml(v) {
    return String(v ?? '')
      .replace(/&/g, '&amp;').replace(/</g, '&lt;')
      .replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  }

  function showToast(msg, type = 'ok') {
    const el = $('toast');
    el.textContent = msg;
    el.className = 'toast show ' + (type === 'error' ? 'error' : 'ok');
    clearTimeout(el._t);
    el._t = setTimeout(() => { el.className = 'toast'; }, 4200);
  }

  function getOpsToken() {
    return (sessionStorage.getItem(TOKEN_KEY) || $('opsTokenInput').value || '').trim();
  }

  async function apiFetch(url, options = {}) {
    const opts = { method: 'GET', ...options, headers: { ...(options.headers || {}) } };
    if (opts.method !== 'GET') {
      const token = getOpsToken();
      if (token) opts.headers['X-Ops-Token'] = token;
    }
    const resp = await fetch(url, opts);
    let data = null;
    try { data = await resp.json(); } catch (_) {}
    if (resp.status === 401) {
      throw new Error('401 鉴权失败：请在右上角填写有效的 X-Ops-Token 后重试');
    }
    if (resp.status === 403) {
      throw new Error('403 已禁止：' + (data?.message || '当前环境已关闭该功能'));
    }
    if (!resp.ok || (data && typeof data.code === 'number' && data.code !== 0)) {
      throw new Error(data?.message || `HTTP ${resp.status}`);
    }
    return data && Object.prototype.hasOwnProperty.call(data, 'data') ? data.data : data;
  }

  // ==================== 二次确认与影响面弹窗 ====================
  function confirmWrite({ title, desc, impact, onConfirm }) {
    $('modalTitle').textContent = title || '⚠ 二次确认受控写操作';
    $('modalDesc').innerHTML = desc;
    $('modalImpact').innerHTML = '<strong>影响面提示：</strong>' + impact;
    state.pendingAction = onConfirm;
    $('confirmModal').classList.add('open');
  }

  function closeModal() {
    $('confirmModal').classList.remove('open');
    state.pendingAction = null;
  }

  // ==================== 实时总览渲染 ====================
  function renderSnapshot(payload) {
    if (!payload) return;
    state.latestSnapshot = payload;
    const wm = payload.windowMetrics || {};
    const channels = wm.channels || {};
    const lark = channels.LARK || {};
    const routes = payload.preferredRoutes || {};
    const faultRules = payload.faultRules || {};
    const lag = payload.kafkaLag || {};
    const timer = payload.timerDelay || {};

    const ts = payload.timestamp || wm.timestamp || new Date().toISOString();
    $('lastRefreshTime').textContent = ts.replace('T', ' ').substring(0, 19);
    $('kpiReceived').textContent = wm.windowReceivedTotal ?? 0;
    $('kpiRejected').textContent = wm.windowCheckRejectedTotal ?? 0;

    const larkRoute = routes.LARK || 'PRIMARY';
    $('kpiLarkRoute').textContent = larkRoute;
    $('kpiLarkRoute').className = 'badge ' + (larkRoute === 'BACKUP' ? 'b-yellow' : 'b-green');

    const succPct = ((lark.windowSuccessRate ?? 1) * 100).toFixed(1) + '%';
    const rcptPct = ((lark.windowReceiptRate ?? 1) * 100).toFixed(1) + '%';
    $('kpiLarkRates').textContent = `${succPct} / ${rcptPct}`;
    $('kpiLarkLatency').textContent = `${lark.windowAvgLatencyMs ?? 0} ms`;
    $('kpiResilience').textContent = `${lark.windowSentinelBlocked ?? 0} / ${lark.windowDlq ?? 0}`;
    $('kpiLagTimer').textContent = `${lag.highTopicLag ?? 0} / ${timer.maxDelaySeconds ?? 0}s`;
    $('kpiHighE2e').textContent = `${lag.highE2eAvgLatencyMs ?? wm.highE2eAvgLatencyMs ?? 0} ms`;

    const leaderOk = timer.timerLeader === true;
    $('timerLeaderBadge').textContent = `Timer Leader: ${leaderOk ? '正常' : '异常/暂停'} (待发=${timer.duePendingCount ?? 0})`;
    $('timerLeaderBadge').className = 'badge ' + (leaderOk ? 'b-green' : 'b-red');

    // 多渠道表
    const chOrder = ['LARK', 'SMS', 'EMAIL'];
    $('channelTableBody').innerHTML = chOrder.map((ch) => {
      const m = channels[ch] || {};
      const route = routes[ch] || 'PRIMARY';
      const hasFault = Object.entries(faultRules).some(([k, v]) =>
        k.toUpperCase().includes(ch === 'LARK' ? 'FEISHU' : ch) &&
        (v.forceFail || v.latencyMs > 0 || v.dropReceipt || v.forceUndelivered));
      const statusBadge = hasFault
        ? '<span class="badge b-red">故障/异常</span>'
        : ((m.windowSentinelBlocked ?? 0) > 0 ? '<span class="badge b-yellow">熔断中</span>' : '<span class="badge b-green">健康</span>');
      return `<tr>
        <td><strong>${ch}</strong>${ch === 'LARK' ? ' <span class="badge b-blue">主测</span>' : ''}</td>
        <td><span class="badge ${route === 'BACKUP' ? 'b-yellow' : 'b-blue'}">${route}</span></td>
        <td class="mono">${m.windowSuccess ?? 0} / ${m.windowFailed ?? 0}</td>
        <td class="mono">${((m.windowReceiptRate ?? 1) * 100).toFixed(1)}%</td>
        <td class="mono">${m.windowAvgLatencyMs ?? 0} ms</td>
        <td class="mono">${m.windowSentinelBlocked ?? 0} / ${m.windowDlq ?? 0}</td>
        <td>${statusBadge}</td>
      </tr>`;
    }).join('');

    // 线程池表
    const pools = wm.threadPools || {};
    const callerRuns = wm.windowCallerRunsCount || {};
    const poolNames = ['high', 'middle', 'low', 'retry'];
    $('poolTableBody').innerHTML = poolNames.map((p) => {
      const s = pools[p] || {};
      const cr = callerRuns[p] ?? 0;
      return `<tr>
        <td class="mono"><strong>${p.toUpperCase()}</strong></td>
        <td class="mono">${s.activeCount ?? 0} / ${s.maxPoolSize ?? '-'}</td>
        <td class="mono">${s.queueSize ?? 0} / ${s.queueRemaining ?? '-'}</td>
        <td><span class="badge ${cr > 0 ? 'b-red' : 'b-gray'}">${cr}</span></td>
        <td class="mono">${s.completedTaskCount ?? 0}</td>
      </tr>`;
    }).join('');

    if ($('faultRulesPre')) {
      $('faultRulesPre').textContent = JSON.stringify(faultRules, null, 2);
    }
  }

  // ==================== 纯 SVG 30 分钟趋势图 ====================
  function renderTrendChart() {
    const wrap = $('trendChartWrap');
    const metric = $('trendMetricSelect').value;
    const pts = state.trendPoints || [];
    $('trendMeta').textContent = `采样点: ${pts.length}（最多 180 点 = 30 分钟）`;
    if (!pts.length) {
      wrap.innerHTML = '<div class="empty">暂无趋势采样点</div>';
      return;
    }
    const vals = pts.map((p) => {
      let v = Number(p[metric] ?? 0);
      if (metric === 'larkReceiptRate') v = Number((v * 100).toFixed(1));
      return isNaN(v) ? 0 : v;
    });
    const maxVal = Math.max(metric === 'larkReceiptRate' ? 100 : 10, ...vals);
    const W = 780, H = 180, padL = 48, padR = 16, padT = 14, padB = 26;
    const plotW = W - padL - padR, plotH = H - padT - padB;
    const stepX = pts.length > 1 ? plotW / (pts.length - 1) : 0;

    const coords = vals.map((v, i) => {
      const x = padL + (pts.length > 1 ? i * stepX : plotW / 2);
      const y = padT + plotH - (v / maxVal) * plotH;
      return [x, y, v, pts[i].time || ''];
    });
    const poly = coords.map((c) => `${c[0].toFixed(1)},${c[1].toFixed(1)}`).join(' ');
    const area = `${padL},${padT + plotH} ${poly} ${coords[coords.length - 1][0].toFixed(1)},${padT + plotH}`;

    const yTicks = [0, 0.5, 1].map((r) => {
      const y = padT + plotH - r * plotH;
      const label = (maxVal * r).toFixed(metric === 'larkReceiptRate' ? 0 : 0);
      return `<line x1="${padL}" y1="${y}" x2="${W - padR}" y2="${y}" stroke="#263349" stroke-dasharray="3,3" />
              <text x="${padL - 6}" y="${y + 4}" fill="#94a3b8" font-size="10" text-anchor="end">${label}</text>`;
    }).join('');

    const firstTime = pts[0].time || '';
    const midTime = pts[Math.floor(pts.length / 2)].time || '';
    const lastTime = pts[pts.length - 1].time || '';
    const dots = coords.length <= 40
      ? coords.map((c) => `<circle cx="${c[0].toFixed(1)}" cy="${c[1].toFixed(1)}" r="3" fill="#60a5fa"><title>${c[3]}: ${c[2]}</title></circle>`).join('')
      : '';

    wrap.innerHTML = `<svg viewBox="0 0 ${W} ${H}" width="100%" height="100%" preserveAspectRatio="none">
      ${yTicks}
      <polygon points="${area}" fill="rgba(59,130,246,0.16)" />
      <polyline points="${poly}" fill="none" stroke="#3b82f6" stroke-width="2" />
      ${dots}
      <text x="${padL}" y="${H - 6}" fill="#94a3b8" font-size="10">${escapeHtml(firstTime)}</text>
      <text x="${padL + plotW / 2}" y="${H - 6}" fill="#94a3b8" font-size="10" text-anchor="middle">${escapeHtml(midTime)}</text>
      <text x="${W - padR}" y="${H - 6}" fill="#94a3b8" font-size="10" text-anchor="end">${escapeHtml(lastTime)} (最新: ${vals[vals.length - 1]})</text>
    </svg>`;
  }

  async function refreshTrend() {
    try {
      const data = await apiFetch('/msg/ops/metrics/trend?minutes=30');
      state.trendPoints = data?.points || [];
      renderTrendChart();
    } catch (_) {}
  }

  async function refreshAllOnce() {
    try {
      const [wm, route, lag, timer] = await Promise.all([
        apiFetch('/msg/ops/metrics/window?windowSec=60'),
        apiFetch('/msg/ops/route/status'),
        apiFetch('/msg/ops/kafka-lag'),
        apiFetch('/msg/ops/timer/delay')
      ]);
      renderSnapshot({
        timestamp: wm?.timestamp || new Date().toISOString(),
        windowSec: 60,
        windowMetrics: wm,
        preferredRoutes: route?.preferredRoutes || {},
        faultRules: route?.faultRules || {},
        kafkaLag: lag,
        timerDelay: timer
      });
    } catch (_) {}
    refreshTrend();
  }

  function startRealtimeStream() {
    if (state.sse) { try { state.sse.close(); } catch (_) {} }
    try {
      const es = new EventSource('/msg/ops/metrics/stream');
      state.sse = es;
      es.addEventListener('metrics', (evt) => {
        try {
          renderSnapshot(JSON.parse(evt.data));
          $('streamStatusBadge').textContent = 'SSE 实时推送 (3s)';
          $('streamStatusBadge').className = 'badge b-green';
        } catch (_) {}
      });
      es.onerror = () => {
        $('streamStatusBadge').textContent = '3s 轮询模式';
        $('streamStatusBadge').className = 'badge b-yellow';
        es.close();
        if (!state.pollTimer) {
          state.pollTimer = setInterval(refreshAllOnce, 3000);
        }
      };
    } catch (_) {
      $('streamStatusBadge').textContent = '3s 轮询模式';
      $('streamStatusBadge').className = 'badge b-yellow';
      state.pollTimer = setInterval(refreshAllOnce, 3000);
    }
    setInterval(refreshTrend, 10000);
  }

  // ==================== 环境开关 ====================
  async function loadEnvInfo() {
    try {
      const env = await apiFetch('/msg/ops/env-info');
      state.env = env || {};
      $('sideLarkMode').textContent = env.larkProviderMode || '-';
      $('sideVersion').textContent = env.deployVersion?.appVersion || '0.0.1-SNAPSHOT';
      if (env.faultInjectionEnabled) {
        $('envModeBadge').textContent = 'DEV · 故障注入已开启';
        $('envModeBadge').className = 'badge b-yellow';
        $('navFaultTab').classList.remove('hidden');
      } else {
        $('envModeBadge').textContent = 'PROD · 故障注入已禁用';
        $('envModeBadge').className = 'badge b-green';
        $('navFaultTab').classList.add('hidden');
      }
    } catch (_) {}
  }

  // ==================== Tab 2: 维度下钻 & 轨迹 & DLQ ====================
  async function loadDimensions() {
    const groupBy = $('dimGroupBy').value;
    const windowSec = $('dimWindowSec').value;
    try {
      const data = await apiFetch(`/msg/ops/dimensions/window?groupBy=${encodeURIComponent(groupBy)}&windowSec=${windowSec}&limit=20`);
      const groups = data?.groups || [];
      if (!groups.length) {
        $('dimTableBody').innerHTML = '<tr><td colspan="7" class="empty">当前时间窗口无流量数据</td></tr>';
        return;
      }
      $('dimTableBody').innerHTML = groups.map((g) => `<tr>
        <td class="mono"><strong>${escapeHtml(g.key)}</strong></td>
        <td class="mono">${g.total ?? 0}</td>
        <td class="mono">${g.success ?? 0}</td>
        <td class="mono">${g.failed ?? 0}</td>
        <td class="mono">${g.rejected ?? 0}</td>
        <td class="mono">${g.avgLatencyMs ?? 0}</td>
        <td class="mono">${escapeHtml(JSON.stringify(g.topErrorCodes || {}))}</td>
      </tr>`).join('');
    } catch (e) { showToast(e.message, 'error'); }
  }

  async function loadTimeline(msgId) {
    const id = (msgId || $('timelineMsgId').value || '').trim();
    if (!id) { showToast('请输入 msgId', 'error'); return; }
    $('timelineMsgId').value = id;
    try {
      const data = await apiFetch(`/msg/ops/messages/${encodeURIComponent(id)}/timeline`);
      const events = data?.events || [];
      if (!events.length) {
        $('timelineContainer').innerHTML = '<div class="empty">未找到该消息的生命周期事件</div>';
        return;
      }
      $('timelineContainer').innerHTML = '<div class="timeline-list">' + events.map((ev) => `
        <div class="timeline-step">
          <div>
            <span class="badge b-blue">${escapeHtml(ev.stage)}</span>
            <strong style="margin-left:6px;">${escapeHtml(ev.status)}</strong>
            <div style="color:var(--muted);margin-top:3px;">${escapeHtml(ev.detail || '')}</div>
          </div>
          <div class="mono" style="color:var(--muted);white-space:nowrap;">${escapeHtml((ev.timestamp || '').replace('T', ' ').substring(0, 19))}</div>
        </div>`).join('') + '</div>';
    } catch (e) { showToast(e.message, 'error'); }
  }

  async function loadRecentMsgsAndDlq() {
    try {
      const [recs, dlqs] = await Promise.all([
        apiFetch('/msg/records/search?limit=10'),
        apiFetch('/msg/dlq/list?limit=20')
      ]);
      const pills = (recs || []).map((r) =>
        `<button class="btn btn-sm btn-ghost mono" data-msgid="${escapeHtml(r.msgId)}">${escapeHtml(r.msgId)}</button>`
      ).join('');
      $('recentMsgPills').innerHTML = pills || '<span style="color:var(--muted)">暂无记录</span>';
      $('recentMsgPills').querySelectorAll('button').forEach((b) =>
        b.addEventListener('click', () => loadTimeline(b.dataset.msgid)));

      if (!dlqs || !dlqs.length) {
        $('dlqTableBody').innerHTML = '<tr><td colspan="4" class="empty">暂无待处理死信</td></tr>';
      } else {
        $('dlqTableBody').innerHTML = dlqs.map((d) => `<tr>
          <td class="mono">${escapeHtml(d.msgId)}</td>
          <td>${escapeHtml(d.channel)}</td>
          <td>${escapeHtml(d.failReason || d.errorMsg || '-')}</td>
          <td class="mono">${escapeHtml(d.createTime || '-')}</td>
        </tr>`).join('');
      }
    } catch (_) {}
  }

  // ==================== Tab 3: 参数调节 & 审计回滚 ====================
  async function loadTemplatesAndThresholdsAndAudit() {
    try {
      const [tpls, th, audits] = await Promise.all([
        apiFetch('/msg/template/list?limit=50'),
        apiFetch('/msg/ops/alert-thresholds'),
        apiFetch('/msg/ops/audit/list?limit=40')
      ]);
      $('tuneTemplateSelect').innerHTML = (tpls || []).map((t) =>
        `<option value="${escapeHtml(t.templateId)}">${escapeHtml(t.templateId)} (${escapeHtml(t.sourceId)} · status=${t.status})</option>`
      ).join('') || '<option value="">无模板</option>';

      if (th) {
        $('thReceiptMin').value = th.alertReceiptRateMin ?? 0.80;
        $('thHighLagMax').value = th.alertHighLagMax ?? 50;
        $('thHighE2eMax').value = th.alertHighE2eMsMax ?? 3000;
        $('thRejectMin').value = th.alertRejectRatioMin ?? 0.50;
        $('thTimerSecMax').value = th.alertTimerDelaySecMax ?? 25;
        $('thCooldownMs').value = th.alertWatchdogCooldownMs ?? 45000;
      }

      const rollbackable = new Set(['ROUTE_SWITCH', 'SOURCE_QUOTA_UPDATE', 'GLOBAL_QUOTA_UPDATE', 'TEMPLATE_STATUS', 'BLACKLIST_ADD', 'BLACKLIST_REMOVE', 'ALERT_THRESHOLD_UPDATE']);
      $('auditTableBody').innerHTML = (audits && audits.length) ? audits.map((a) => {
        const canRb = rollbackable.has(a.action) && a.beforeValue;
        return `<tr>
          <td class="mono">#${a.id}${a.rollbackOfId ? `<div class="badge b-purple">↩ #${a.rollbackOfId}</div>` : ''}</td>
          <td class="mono">${escapeHtml((a.createdAt || '').replace('T', ' ').substring(0, 19))}</td>
          <td>${escapeHtml(a.operator)}</td>
          <td><span class="badge b-blue">${escapeHtml(a.action)}</span></td>
          <td class="mono">${escapeHtml(a.targetKey)}</td>
          <td class="mono" style="max-width:220px;word-break:break-all;">${escapeHtml(a.beforeValue || '-')} → <strong>${escapeHtml(a.afterValue || '-')}</strong></td>
          <td><span class="badge ${a.result === 'SUCCESS' ? 'b-green' : 'b-red'}">${escapeHtml(a.result)}</span></td>
          <td>${canRb ? `<button class="btn btn-sm btn-warn" data-rb-id="${a.id}" data-rb-act="${escapeHtml(a.action)}" data-rb-target="${escapeHtml(a.targetKey)}" data-rb-before="${escapeHtml(a.beforeValue)}">回滚原值</button>` : '-'}</td>
        </tr>`;
      }).join('') : '<tr><td colspan="8" class="empty">暂无操作审计记录</td></tr>';

      $('auditTableBody').querySelectorAll('button[data-rb-id]').forEach((btn) => {
        btn.addEventListener('click', () => {
          const id = btn.dataset.rbId;
          confirmWrite({
            title: `⚠ 确认回滚审计记录 #${id}`,
            desc: `动作: <strong>${escapeHtml(btn.dataset.rbAct)}</strong><br/>目标: <span class="mono">${escapeHtml(btn.dataset.rbTarget)}</span><br/>将恢复为原值: <span class="mono">${escapeHtml(btn.dataset.rbBefore)}</span>`,
            impact: '回滚操作将立即修改线上配置并新写一条 ROLLBACK 审计记录，请确认当前业务流量已评估。',
            onConfirm: async () => {
              await apiFetch(`/msg/ops/audit/${id}/rollback?operator=ops-console`, { method: 'POST' });
              showToast(`已成功回滚审计 #${id} 至原值`, 'ok');
              await Promise.all([loadTemplatesAndThresholdsAndAudit(), refreshAllOnce()]);
            }
          });
        });
      });
    } catch (_) {}
  }

  // ==================== Tab 4: 告警与 Agent 工单 ====================
  function statusBadgeHtml(st) {
    const map = {
      RESOLVED: 'b-green', WAITING_APPROVAL: 'b-yellow', DIAGNOSING: 'b-blue',
      VERIFYING: 'b-purple', ESCALATED: 'b-red', FAILED: 'b-red', AGGREGATING: 'b-gray'
    };
    return `<span class="badge ${map[st] || 'b-gray'}">${escapeHtml(st || '-')}</span>`;
  }

  async function loadAgentTab() {
    try {
      const [incidents, approvals, alerts] = await Promise.all([
        apiFetch('/msg/ops/agent/incidents?limit=25'),
        apiFetch('/msg/ops/agent/approvals?limit=25'),
        apiFetch('/msg/ops/alerts')
      ]);

      if (Array.isArray(incidents)) {
        $('navIncCount').textContent = incidents.length;
        $('incidentTableBody').innerHTML = incidents.length ? incidents.map((inc) => `<tr style="cursor:pointer" data-inc-id="${escapeHtml(inc.id)}">
          <td class="mono">${escapeHtml(inc.id)}</td>
          <td>${statusBadgeHtml(inc.status)}</td>
          <td class="mono">${escapeHtml(inc.layer)}/${escapeHtml(inc.channel)}/${escapeHtml(inc.priority)}</td>
          <td class="mono">${(inc.alerts || []).length}${inc.attachedAlerts?.length ? '+' + inc.attachedAlerts.length : ''}</td>
          <td class="mono">${inc.stepCount ?? 0} / ${inc.toolCallCount ?? 0}</td>
          <td class="mono">${inc.diagnosisCostMs ?? 0} ms</td>
        </tr>`).join('') : '<tr><td colspan="6" class="empty">暂无故障工单</td></tr>';

        $('incidentTableBody').querySelectorAll('tr[data-inc-id]').forEach((tr) => {
          tr.addEventListener('click', () => loadIncidentDetail(tr.dataset.incId));
        });
      } else {
        $('incidentTableBody').innerHTML = `<tr><td colspan="6" class="empty">${escapeHtml(incidents?.message || 'agent-msg 未启动或暂不可达')}</td></tr>`;
      }

      if (Array.isArray(approvals)) {
        $('approvalTableBody').innerHTML = approvals.length ? approvals.map((a) => `<tr>
          <td class="mono">${escapeHtml(a.approvalId)}</td>
          <td class="mono">${escapeHtml(a.incidentId)}</td>
          <td class="mono">${escapeHtml(a.toolName)}</td>
          <td><span class="badge ${a.status === 'APPROVED' ? 'b-green' : (a.status === 'PENDING' ? 'b-yellow' : 'b-red')}">${escapeHtml(a.status)}</span></td>
          <td>${escapeHtml(a.operator || '-')}</td>
        </tr>`).join('') : '<tr><td colspan="5" class="empty">暂无审批记录</td></tr>';
      } else {
        $('approvalTableBody').innerHTML = `<tr><td colspan="5" class="empty">${escapeHtml(approvals?.message || '暂无数据')}</td></tr>`;
      }

      $('alertTableBody').innerHTML = (alerts && alerts.length) ? alerts.slice(0, 20).map((al) => `<tr>
        <td class="mono">${escapeHtml(al.time || '-')}</td>
        <td><span class="badge ${al.level === 'HIGH' ? 'b-red' : 'b-blue'}">${escapeHtml(al.level || '-')}</span></td>
        <td>${escapeHtml(al.title || '-')}</td>
        <td style="max-width:460px;word-break:break-all;">${escapeHtml((al.detail || '').substring(0, 220))}</td>
      </tr>`).join('') : '<tr><td colspan="4" class="empty">暂无告警记录</td></tr>';
    } catch (_) {}
  }

  async function loadIncidentDetail(incId) {
    state.selectedIncidentId = incId;
    $('selectedIncTitle').textContent = incId;
    try {
      const [inc, trace] = await Promise.all([
        apiFetch(`/msg/ops/agent/incidents/${encodeURIComponent(incId)}`),
        apiFetch(`/msg/ops/agent/incidents/${encodeURIComponent(incId)}/trace`)
      ]);
      $('selectedIncStatus').innerHTML = statusBadgeHtml(inc?.status);
      const rep = inc?.report || {};
      const vr = rep.verificationResult;
      const steps = trace?.steps || [];
      $('incidentReportBox').innerHTML = `
        <div class="detail-box">
          <div class="detail-kv">
            <div class="k">根因组件</div><div class="mono"><strong>${escapeHtml(rep.rootComponent || '-')}</strong></div>
            <div class="k">根因分析</div><div>${escapeHtml(rep.rootCause || '-')}</div>
            <div class="k">置信度 / 校验</div><div>${rep.confidence ?? '-'} | 证据校验: <span class="badge ${rep.evidenceValidated ? 'b-green' : 'b-yellow'}">${rep.evidenceValidated ? '通过' : escapeHtml(rep.validationDetail || '未通过')}</span></div>
            <div class="k">证据引用</div><div class="mono">${escapeHtml((rep.evidenceRefs || []).join(', ') || '[]')}</div>
            <div class="k">影响范围</div><div class="mono">${escapeHtml(JSON.stringify(rep.impact || {}))}</div>
            <div class="k">已执行动作</div><div>${escapeHtml((rep.actionsTaken || []).join('；') || '无')}</div>
            <div class="k">人工建议</div><div>${escapeHtml((rep.manualSuggestions || []).join('；') || '无')}</div>
            <div class="k">未查清项</div><div>${escapeHtml((rep.unknowns || []).join('；') || '无')}</div>
            <div class="k">处置验证</div><div>${vr ? `<span class="badge ${vr.recovered ? 'b-green' : 'b-red'}">${vr.recovered ? '已恢复' : '未恢复'}</span> ${escapeHtml(vr.summary || '')}` : '未触发写动作验证'}</div>
          </div>
        </div>
        <div style="margin-top:12px;">
          <h4 style="font-size:12px;color:var(--muted);margin-bottom:6px;">执行 Trace（总 Token: ${trace?.totalTokens ?? 0}，步骤数: ${steps.length}）</h4>
          <table>
            <thead><tr><th>#</th><th>阶段</th><th>动作/工具</th><th>参数摘要</th><th>证据ID</th><th>耗时(ms)</th><th>结果</th></tr></thead>
            <tbody>${steps.length ? steps.map((s) => `<tr>
              <td class="mono">${s.stepNo ?? s.stepSeq ?? '-'}</td>
              <td><span class="badge b-blue">${escapeHtml(s.phase || s.stepType || '-')}</span></td>
              <td class="mono">${escapeHtml(s.toolName || s.actionName || '-')}</td>
              <td class="mono" style="max-width:280px;word-break:break-all;">${escapeHtml(s.argsSummary || '')}</td>
              <td class="mono">${escapeHtml(s.evidenceId || '-')}</td>
              <td class="mono">${s.durationMs ?? 0}</td>
              <td><span class="badge ${s.success ? 'b-green' : 'b-red'}">${s.success ? 'OK' : 'FAIL'}</span></td>
            </tr>`).join('') : '<tr><td colspan="7" class="empty">暂无 Trace 记录</td></tr>'}</tbody>
          </table>
        </div>`;
    } catch (e) {
      $('incidentReportBox').innerHTML = `<div class="empty">加载失败: ${escapeHtml(e.message)}</div>`;
    }
  }

  // ==================== 事件绑定 ====================
  function bindEvents() {
    document.querySelectorAll('.nav-item').forEach((item) => {
      item.addEventListener('click', () => {
        document.querySelectorAll('.nav-item').forEach((n) => n.classList.remove('active'));
        document.querySelectorAll('.tab-pane').forEach((p) => p.classList.remove('active'));
        item.classList.add('active');
        const tab = item.dataset.tab;
        $('tab-' + tab).classList.add('active');
        if (tab === 'drilldown') { loadDimensions(); loadRecentMsgsAndDlq(); }
        if (tab === 'tuning') { loadTemplatesAndThresholdsAndAudit(); }
        if (tab === 'agent') { loadAgentTab(); }
      });
    });

    const saved = sessionStorage.getItem(TOKEN_KEY) || '';
    $('opsTokenInput').value = saved;
    $('btnSaveToken').addEventListener('click', () => {
      sessionStorage.setItem(TOKEN_KEY, $('opsTokenInput').value.trim());
      showToast('已保存 X-Ops-Token 到当前会话', 'ok');
    });
    $('btnClearToken').addEventListener('click', () => {
      sessionStorage.removeItem(TOKEN_KEY);
      $('opsTokenInput').value = '';
      showToast('已清除 X-Ops-Token（后续写操作将被 401 拒绝）', 'ok');
    });

    $('btnManualRefresh').addEventListener('click', refreshAllOnce);
    $('trendMetricSelect').addEventListener('change', renderTrendChart);
    $('btnQueryDim').addEventListener('click', loadDimensions);
    $('btnQueryTimeline').addEventListener('click', () => loadTimeline());

    $('btnDlqDryRun').addEventListener('click', async () => {
      try {
        const res = await apiFetch('/msg/ops/dlq/replay/dry-run', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ channel: 3, limit: 50 })
        });
        $('dlqDryRunBox').style.display = 'block';
        $('dlqDryRunBox').innerHTML = `<strong>只读 dry-run 预检结果</strong>（仅预检不执行发送）：<br/>
          dryRunToken=<span class="mono">${escapeHtml(res.dryRunToken)}</span> | 匹配=${res.totalMatched} | 将重放=<strong>${res.willReplayCount}</strong> | 跳过已成功=${res.skippedAlreadySucceeded} | 跳过黑名单=${res.skippedBlacklisted} | 跳过下线模板=${res.skippedTemplateOffline}`;
        showToast('DLQ dry-run 预检完成', 'ok');
      } catch (e) { showToast(e.message, 'error'); }
    });

    // 参数调节（全部强制二次确认）
    $('btnSubmitRoute').addEventListener('click', () => {
      const ch = $('tuneRouteChannel').value;
      const role = $('tuneRouteRole').value;
      confirmWrite({
        title: '⚠ 二次确认：切换渠道路由',
        desc: `将渠道 <strong>${ch}</strong> 的首选供应商角色切换为 <strong>${role}</strong>`,
        impact: `影响 ${ch} 渠道后续全部新建与重试推送流量，切换即时生效并写入配置变更审计表。`,
        onConfirm: async () => {
          await apiFetch(`/msg/ops/route/switch?channel=${ch}&preferredRole=${role}&operator=ops-console`, { method: 'POST' });
          showToast(`已切换 ${ch} 首选路由至 ${role}`, 'ok');
          await Promise.all([refreshAllOnce(), loadTemplatesAndThresholdsAndAudit()]);
        }
      });
    });

    $('btnSubmitQuota').addEventListener('click', () => {
      const sourceId = $('tuneQuotaSource').value.trim();
      const channel = Number($('tuneQuotaChannel').value);
      const num = Number($('tuneQuotaNum').value);
      const unit = Number($('tuneQuotaUnit').value);
      if (!sourceId || num < 1 || num > 1000000 || unit < 100 || unit > 60000) {
        showToast('配额参数越界：num 必须在 [1, 1000000]，unit 必须在 [100, 60000]', 'error');
        return;
      }
      confirmWrite({
        title: '⚠ 二次确认：修改来源方限流配额',
        desc: `来源方 <span class="mono">${escapeHtml(sourceId)}</span> (channel=${channel}) 配额设为 <strong>${num} / ${unit}ms</strong>`,
        impact: `影响 ${escapeHtml(sourceId)} 在该渠道的前置限流阈值，过低将触发 QuotaRateLimitCheckHandler 拦截。`,
        onConfirm: async () => {
          await apiFetch('/msg/quota/source', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ sourceId, channel, num, unit })
          });
          showToast(`已更新 ${sourceId}:${channel} 配额为 ${num}/${unit}ms`, 'ok');
          await loadTemplatesAndThresholdsAndAudit();
        }
      });
    });

    $('btnTemplateApprove').addEventListener('click', () => {
      const tplId = $('tuneTemplateSelect').value;
      if (!tplId) return;
      confirmWrite({
        title: '⚠ 二次确认：模板审核上线',
        desc: `将模板 <span class="mono">${escapeHtml(tplId)}</span> 状态更新为 <strong>NORMAL(2)</strong>`,
        impact: `恢复该模板的正常消息受理并刷新 L1/L2 缓存。`,
        onConfirm: async () => {
          await apiFetch(`/msg/template/approve?templateId=${encodeURIComponent(tplId)}&remark=ops-console`, { method: 'POST' });
          showToast(`模板 ${tplId} 已上线`, 'ok');
          await loadTemplatesAndThresholdsAndAudit();
        }
      });
    });

    $('btnTemplateOffline').addEventListener('click', () => {
      const tplId = $('tuneTemplateSelect').value;
      if (!tplId) return;
      confirmWrite({
        title: '⚠ 二次确认：下线消息模板',
        desc: `将模板 <span class="mono">${escapeHtml(tplId)}</span> 状态更新为 <strong>OFFLINE(4)</strong>`,
        impact: `下线后所有使用该模板的发送请求将在 TemplateCheckHandler 被拒绝！`,
        onConfirm: async () => {
          await apiFetch(`/msg/template/offline?templateId=${encodeURIComponent(tplId)}&remark=ops-console`, { method: 'POST' });
          showToast(`模板 ${tplId} 已下线`, 'ok');
          await loadTemplatesAndThresholdsAndAudit();
        }
      });
    });

    $('btnEvictTemplateCache').addEventListener('click', () => {
      const tplId = $('tuneTemplateSelect').value;
      if (!tplId) return;
      confirmWrite({
        title: '⚠ 二次确认：清理模板缓存',
        desc: `清理模板 <span class="mono">${escapeHtml(tplId)}</span> 的本地 Caffeine 与 Redis 缓存`,
        impact: '下一次请求将回源 MySQL 重建缓存，适用于修复脏缓存不一致。',
        onConfirm: async () => {
          await apiFetch(`/msg/ops/cache/evict?type=TEMPLATE&key=${encodeURIComponent(tplId)}`, { method: 'POST' });
          showToast(`已驱逐模板 ${tplId} 缓存`, 'ok');
          await loadTemplatesAndThresholdsAndAudit();
        }
      });
    });

    const handleBl = (isAdd) => {
      const type = $('tuneBlType').value;
      const channel = Number($('tuneBlChannel').value);
      const value = $('tuneBlValue').value.trim();
      if (!value) { showToast('请输入黑名单目标值', 'error'); return; }
      confirmWrite({
        title: `⚠ 二次确认：${isAdd ? '加入' : '移出'}黑名单`,
        desc: `${isAdd ? '加入' : '移出'} ${type}:${channel}:${escapeHtml(value)}`,
        impact: isAdd ? '加入后该目标/来源方的所有消息将在 BlacklistCheckHandler 直接拦截。' : '移出后恢复该目标/来源方正常发送。',
        onConfirm: async () => {
          await apiFetch(isAdd ? '/msg/blacklist/add' : '/msg/blacklist/remove', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ type, channel, value })
          });
          showToast(`黑名单操作成功`, 'ok');
          await loadTemplatesAndThresholdsAndAudit();
        }
      });
    };
    $('btnBlAdd').addEventListener('click', () => handleBl(true));
    $('btnBlRemove').addEventListener('click', () => handleBl(false));

    $('btnReloadThresholds').addEventListener('click', loadTemplatesAndThresholdsAndAudit);
    $('btnReloadAudit').addEventListener('click', loadTemplatesAndThresholdsAndAudit);
    $('btnSubmitThresholds').addEventListener('click', () => {
      const body = {
        alertReceiptRateMin: Number($('thReceiptMin').value),
        alertHighLagMax: Number($('thHighLagMax').value),
        alertHighE2eMsMax: Number($('thHighE2eMax').value),
        alertRejectRatioMin: Number($('thRejectMin').value),
        alertTimerDelaySecMax: Number($('thTimerSecMax').value),
        alertWatchdogCooldownMs: Number($('thCooldownMs').value),
        operator: 'ops-console'
      };
      confirmWrite({
        title: '⚠ 二次确认：修改告警看门狗阈值',
        desc: `<pre class="mono">${escapeHtml(JSON.stringify(body, null, 2))}</pre>`,
        impact: '影响 AlertWatchdogTask 实时巡检灵敏度与防抖冷却周期，修改后可在审计表一键回滚。',
        onConfirm: async () => {
          await apiFetch('/msg/ops/alert-thresholds', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(body)
          });
          showToast('告警阈值已生效并记入审计日志', 'ok');
          await loadTemplatesAndThresholdsAndAudit();
        }
      });
    });

    $('btnReloadAgent').addEventListener('click', loadAgentTab);

    // 故障注入面板（DEV ONLY）
    const faultRun = (label, fn) => confirmWrite({
      title: `⚠ 开发演练确认：${label}`,
      desc: `即将执行演练操作：<strong>${escapeHtml(label)}</strong>`,
      impact: '仅影响当前开发/演练实例，结束后请点击「一键重置全部演练状态」。',
      onConfirm: async () => { await fn(); showToast(`演练动作完成: ${label}`, 'ok'); await refreshAllOnce(); }
    });

    $('btnPresetLarkSlow').addEventListener('click', () => faultRun('飞书主通道慢调用 2200ms', () =>
      apiFetch('/msg/ops/fault?provider=FEISHU_BOT_WEBHOOK&forceFail=false&latencyMs=2200', { method: 'POST' })));
    $('btnPresetLarkDualFail').addEventListener('click', () => faultRun('飞书主备双通道强制失败', async () => {
      await apiFetch('/msg/ops/fault?provider=FEISHU_BOT_WEBHOOK&forceFail=true&latencyMs=0', { method: 'POST' });
      await apiFetch('/msg/ops/fault?provider=FEISHU_BOT_BACKUP&forceFail=true&latencyMs=0', { method: 'POST' });
    }));
    $('btnPresetLarkSilent').addEventListener('click', () => faultRun('飞书主通道静默丢回执(假成功)', () =>
      apiFetch('/msg/ops/fault?provider=FEISHU_BOT_WEBHOOK&forceFail=false&latencyMs=0&dropReceipt=true', { method: 'POST' })));
    $('btnPresetDirtyCache').addEventListener('click', () => faultRun('注入 tpl_lark_bench 脏缓存(OFFLINE)', () => {
      const dirty = encodeURIComponent(JSON.stringify({ templateId: 'tpl_lark_bench', sourceId: 'bench-lark', channel: 3, status: 4, content: 'offline' }));
      return apiFetch(`/msg/ops/fault/dirty-cache?type=TEMPLATE&key=tpl_lark_bench&dirtyJson=${dirty}`, { method: 'POST' });
    }));
    $('btnPresetTimerPause').addEventListener('click', () => faultRun('暂停定时调度扫描', () =>
      apiFetch('/msg/ops/fault/timer-pause?paused=true', { method: 'POST' })));
    $('btnEvalReset').addEventListener('click', () => faultRun('一键重置全部演练状态', () =>
      apiFetch('/msg/ops/eval/reset', { method: 'POST' })));

    $('btnSendSampleLark').addEventListener('click', async () => {
      const tpl = $('faultSampleTpl').value.trim() || 'tpl_lark_bench';
      const cnt = Math.max(1, Math.min(100, Number($('faultSampleCount').value) || 10));
      let ok = 0;
      for (let i = 0; i < cnt; i++) {
        try {
          await apiFetch('/msg/send_msg', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ to: `demo_lark_${i}`, templateId: tpl, priority: 3, templateData: { user_name: `演示用户${i}`, order_id: `DEMO_${i}` } })
          });
          ok++;
        } catch (_) {}
      }
      showToast(`已发送 ${ok}/${cnt} 条测试飞书消息`, 'ok');
      setTimeout(refreshAllOnce, 1200);
    });

    $('btnModalCancel').addEventListener('click', closeModal);
    $('btnModalConfirm').addEventListener('click', async () => {
      const fn = state.pendingAction;
      closeModal();
      if (fn) {
        try { await fn(); } catch (e) { showToast(e.message, 'error'); }
      }
    });
  }

  // ==================== 启动 ====================
  bindEvents();
  loadEnvInfo();
  refreshAllOnce();
  startRealtimeStream();
  loadAgentTab();
})();
