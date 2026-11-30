"use strict";

const POLL_MS = 250;
let config = { min_limit: 64, max_limit: 1200, default_batch: 24, max_batch: 120 };
let lastState = null;
let toastTimer = null;
let draggingSlider = null; // tunnel key while the user drags that slider

const $ = (sel) => document.querySelector(sel);

function toast(text, isError) {
  let el = document.querySelector(".toast");
  if (!el) {
    el = document.createElement("div");
    el.className = "toast";
    document.body.appendChild(el);
  }
  el.textContent = text;
  el.classList.toggle("error", !!isError);
  el.classList.add("show");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => el.classList.remove("show"), 2600);
}

async function api(path, body) {
  const opts = { method: body === undefined ? "GET" : "POST", headers: {} };
  if (body !== undefined) {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const res = await fetch(path, opts);
  let data = null;
  try { data = await res.json(); } catch (_) { /* ignore */ }
  if (!res.ok || (data && data.ok === false)) {
    throw new Error((data && data.error) || `请求失败 (${res.status})`);
  }
  return data;
}

function fmtTime(ts) {
  const d = new Date(ts * 1000);
  return d.toLocaleTimeString("zh-CN", { hour12: false });
}

const LEVEL_LABEL = {
  info: "信息", ok: "通过", warn: "告警", error: "错误",
  drop: "丢弃", hold: "暂扣", release: "放行", stale: "过期", rx: "接收",
};

function badge(text, cls) {
  return `<span class="badge ${cls || ""}">${text}</span>`;
}

function tunnelCard(t, state) {
  const stats = t.stats || {};
  const cfgBadges = [];
  if (t.active) cfgBadges.push(badge("当前线路", "active"));
  if (t.hold_probe) cfgBadges.push(badge("待扣探包", "armed"));
  if (t.hold_data_ack) cfgBadges.push(badge("待扣回执", "armed"));
  if (t.held > 0) cfgBadges.push(badge(`暂扣 ${t.held}`, "held"));

  return `
  <div class="tunnel-card ${t.active ? "active" : ""}" data-tunnel="${t.key}">
    <div class="tunnel-head">
      <h2>${t.name}</h2>
      <div>${cfgBadges.join(" ") || badge("空闲")}</div>
    </div>
    <div class="slider-row">
      <input type="range" min="${config.min_limit}" max="${config.max_limit}" step="1"
             value="${t.limit}" data-role="limit-slider" data-tunnel="${t.key}">
      <span class="limit-value" data-role="limit-value">${t.limit} B</span>
    </div>
    <div class="hint">载荷上限（立即生效）：超过该字节数的 UDP 包静默丢弃。</div>
    <div class="actions">
      <button class="small" data-act="limit" data-tunnel="${t.key}">应用上限</button>
      <button class="small ${t.active ? "ghost" : "primary"}" data-act="switch" data-tunnel="${t.key}"
              ${t.active ? "disabled" : ""}>切线到此</button>
      <button class="small warn" data-act="hold-probe" data-tunnel="${t.key}">暂扣探包</button>
      <button class="small warn" data-act="hold-ack" data-tunnel="${t.key}">暂扣数据回执</button>
    </div>
    <div class="stats">
      <div class="stat"><div class="k">探包发出</div><div class="v">${(stats.probe_sent || 0) + (stats.probe_dropped || 0)}</div></div>
      <div class="stat"><div class="k">探包回执</div><div class="v">${stats.probe_ack_sent || 0}</div></div>
      <div class="stat"><div class="k">超限丢弃</div><div class="v">${(stats.probe_dropped || 0) + (stats.data_dropped || 0)}</div></div>
      <div class="stat"><div class="k">数据包收到</div><div class="v">${stats.data_received || 0}</div></div>
      <div class="stat"><div class="k">新登记记录</div><div class="v">${stats.records_registered || 0}</div></div>
      <div class="stat"><div class="k">数据回执发出</div><div class="v">${stats.data_ack_sent || 0}</div></div>
      <div class="stat"><div class="k">暂扣中</div><div class="v">${t.held}</div></div>
    </div>
  </div>`;
}

function renderTunnels(state) {
  const host = $("#tunnels");
  const signature = JSON.stringify(
    state.tunnels.map((t) => [t.key, t.name, t.limit, t.active, t.hold_probe, t.hold_data_ack, t.held, t.stats])
  );

  // Never yank the slider the operator is currently dragging; its value is
  // pushed to the server explicitly with "应用上限".  The signature is left
  // untouched so the next poll paints the pending changes once dragging ends.
  if (draggingSlider) {
    for (const t of state.tunnels) {
      const card = host.querySelector(`[data-tunnel="${t.key}"]`);
      if (!card || t.key === draggingSlider) continue;
      const val = card.querySelector('[data-role="limit-value"]');
      if (val) val.textContent = `${t.limit} B`;
      const slider = card.querySelector('[data-role="limit-slider"]');
      if (slider) slider.value = t.limit;
    }
    return;
  }

  if (host.dataset.signature === signature) return;
  host.dataset.signature = signature;
  host.innerHTML = state.tunnels.map((t) => tunnelCard(t, state)).join("");
}

function senderMetrics(s) {
  const limit = s.confirmed_limit == null ? "—" : `${s.confirmed_limit} B`;
  const tunnelName = s.confirmed_tunnel
    ? (lastState?.tunnels.find((t) => t.key === s.confirmed_tunnel)?.name || s.confirmed_tunnel)
    : "—";
  return `
    <div class="metric accent">
      <div class="k">当前确认包长</div>
      <div class="v">${limit} <small>${tunnelName}</small></div>
    </div>
    <div class="metric">
      <div class="k">已确认 / 批次</div>
      <div class="v">${s.confirmed}<small> / ${s.batch_size}</small></div>
    </div>
    <div class="metric">
      <div class="k">补发轮次</div>
      <div class="v">${s.wave} <small>轮 · ${s.wave_packets} 包</small></div>
    </div>
    <div class="metric">
      <div class="k">探包 发送 / 通过 / 超时</div>
      <div class="v">${s.probes_sent}<small> / ${s.probes_acked} / ${s.probes_timed_out}</small></div>
    </div>
    <div class="metric">
      <div class="k">迟到探包回执（忽略）</div>
      <div class="v">${s.stale_probe_acks}</div>
    </div>
    <div class="metric">
      <div class="k">实收数据回执（本批）</div>
      <div class="v">${s.data_acks}</div>
    </div>`;
}

function renderSender(state) {
  const s = state.sender;
  $("#sender-metrics").innerHTML = senderMetrics(s);
  $("#probe-round").textContent = s.probe_round;
  const trace = s.probe_trace || [];
  $("#probe-trace").innerHTML = trace.length
    ? trace.map((p) => `<span class="pill ${p.ok ? "ok" : "bad"}">${p.size}B ${p.ok ? "✓" : "✕"}</span>`).join("")
    : `<span class="empty">尚无探包</span>`;

  const chip = $("#status-chip");
  $("#status-label").textContent = s.status_label;
  const dot = $("#status-dot");
  dot.className = "dot " + s.status;

  $("#batch-hint").textContent = s.batch_id
    ? `批次 #${s.batch_id} · ${s.status_label} · ${s.confirmed}/${s.batch_size} 已确认`
    : "尚未启动批次";
}

function renderCenter(state) {
  const c = state.center;
  $("#center-summary").textContent =
    `本批实收数据包 ${c.packets} · 唯一记录 ${c.unique_records} 条 · 重复 ${c.duplicates}` +
    ` · 待合并回执 ${c.pending_ack_ids || 0} 条`;
  const host = $("#center-records");
  if (!c.records.length) {
    host.innerHTML = `<div class="empty">中心尚未收到记录</div>`;
    return;
  }
  host.innerHTML = c.records
    .map(
      (r) => `<div class="record-row">
        <span class="id">#${r.record_id}</span>
        <span class="preview">${r.preview}</span>
        <span class="dup">${r.duplicates ? `重 ${r.duplicates}` : ""}</span>
      </div>`
    )
    .join("");
}

function renderHeld(state) {
  const host = $("#held-list");
  if (!state.held.length) {
    host.innerHTML = `<div class="empty">没有暂扣的包</div>`;
    return;
  }
  host.innerHTML = state.held
    .map(
      (h) => `<div class="held-row">
        <div class="meta">
          <span class="kind">${h.kind_label}</span>
          <span>${h.tunnel}</span>
          <span>${h.size} B</span>
          <span>${fmtTime(h.created)}</span>
        </div>
        <button class="small primary" data-act="release" data-id="${h.id}">放行</button>
      </div>`
    )
    .join("");
}

function renderEvents(state) {
  const host = $("#events");
  const list = [...state.events].reverse();
  host.innerHTML = list
    .map(
      (e) => `<li>
        <span class="ts">${fmtTime(e.ts)}</span>
        <span class="lv ${e.level}">${LEVEL_LABEL[e.level] || e.level}</span>
        <span>${e.text}</span>
      </li>`
    )
    .join("");
}

function render(state) {
  lastState = state;
  renderTunnels(state);
  renderSender(state);
  renderCenter(state);
  renderHeld(state);
  renderEvents(state);
}

async function refresh() {
  try {
    const data = await api("/api/state");
    render(data.state);
  } catch (err) {
    // transient failures while the server restarts are not worth a toast loop
  }
}

function bindStatic() {
  $("#btn-start").addEventListener("click", async () => {
    const size = parseInt($("#batch-size").value, 10) || config.default_batch;
    try {
      await api("/api/batch", { size });
      toast(`已启动批次，共 ${size} 条记录`);
    } catch (err) { toast(err.message, true); }
    refresh();
  });

  $("#btn-reset").addEventListener("click", async () => {
    try { await api("/api/reset", {}); toast("已重置"); }
    catch (err) { toast(err.message, true); }
    refresh();
  });

  document.addEventListener("input", (ev) => {
    const el = ev.target;
    if (el.dataset && el.dataset.role === "limit-slider") {
      const label = el.closest(".tunnel-card").querySelector('[data-role="limit-value"]');
      label.textContent = `${el.value} B`;
    }
  });

  document.addEventListener("pointerdown", (ev) => {
    const el = ev.target;
    if (el.dataset && el.dataset.role === "limit-slider") {
      draggingSlider = el.dataset.tunnel;
    }
  });

  document.addEventListener("pointerup", () => {
    draggingSlider = null;
  });

  document.addEventListener("click", async (ev) => {
    const btn = ev.target.closest("button[data-act]");
    if (!btn) return;
    const act = btn.dataset.act;
    const tunnel = btn.dataset.tunnel;
    try {
      if (act === "limit") {
        const card = btn.closest(".tunnel-card");
        const slider = card.querySelector('[data-role="limit-slider"]');
        await api("/api/tunnel/limit", { tunnel, limit: parseInt(slider.value, 10) });
        toast(`${card.querySelector("h2").textContent} 上限已设为 ${slider.value} B`);
      } else if (act === "switch") {
        await api("/api/tunnel/active", { tunnel });
        toast("已切线，将重新探测包长");
      } else if (act === "hold-probe") {
        await api("/api/hold", { tunnel, kind: "probe" });
        toast("已待命：下一条探包将被暂扣");
      } else if (act === "hold-ack") {
        await api("/api/hold", { tunnel, kind: "data_ack" });
        toast("已待命：下一条数据回执将被暂扣");
      } else if (act === "release") {
        await api("/api/release", { id: parseInt(btn.dataset.id, 10) });
        toast("已放行");
      }
      refresh();
    } catch (err) {
      toast(err.message, true);
    }
  });
}

async function boot() {
  bindStatic();
  try {
    const data = await api("/api/config");
    config = data.config;
    $("#batch-size").max = config.max_batch;
  } catch (_) { /* defaults are fine */ }
  refresh();
  setInterval(refresh, POLL_MS);
}

boot();
