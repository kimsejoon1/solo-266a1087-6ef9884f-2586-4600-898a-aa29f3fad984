const $ = (id) => document.getElementById(id);

async function api(path, options = {}) {
  const resp = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  const text = await resp.text();
  const data = text ? JSON.parse(text) : {};
  if (!resp.ok) {
    throw new Error(data.detail || `HTTP ${resp.status}`);
  }
  return data;
}

function pct(x) {
  return x === null || x === undefined ? "—" : (x * 100).toFixed(2) + "%";
}

function fmtTime(iso) {
  return iso ? iso.replace("T", " ").replace(/\..*$/, "") : "—";
}

// ---------------- 取样 ----------------
async function refreshSampler() {
  const s = await api("/api/sampler");
  const el = $("sampler-state");
  if (s.running) {
    el.textContent = `取样中（每 ${s.interval_seconds}s）`;
    el.className = "pill ok";
  } else {
    el.textContent = "未启动";
    el.className = "pill";
  }
}

$("btn-start").onclick = async () => {
  await api("/api/sampler/start", {
    method: "POST",
    body: JSON.stringify({ interval_seconds: Number($("interval").value) }),
  });
  await refreshSampler();
  await refreshRounds();
};

$("btn-stop").onclick = async () => {
  await api("/api/sampler/stop", { method: "POST" });
  await refreshSampler();
};

$("btn-scrape").onclick = async () => {
  await api("/api/scrape", { method: "POST" });
  await refreshRounds();
  await refreshInstances();
};

// ---------------- 样例流量 ----------------
$("btn-traffic").onclick = async () => {
  const body = {
    instance_id: $("traffic-target").value || null,
    count: Number($("traffic-count").value),
    latency_ms: $("traffic-delay").value === "" ? null : Number($("traffic-delay").value),
  };
  $("traffic-result").textContent = "发送中…";
  try {
    const r = await api("/api/sample-request", {
      method: "POST",
      body: JSON.stringify(body),
    });
    $("traffic-result").textContent = r.results
      .map((x) => `${x.instance_id}: 成功 ${x.ok} / 失败 ${x.failed}`)
      .join("　");
  } catch (e) {
    $("traffic-result").textContent = "失败: " + e.message;
  }
};

// ---------------- 实例与故障 ----------------
async function refreshInstances() {
  const data = await api("/api/instances");
  $("instances").innerHTML = data.instances
    .map((i) => {
      const reach = i.reachable
        ? '<span class="pill ok">可达</span>'
        : '<span class="pill bad">不可达</span>';
      const fault =
        i.reachable && (i.pending_timeouts || i.pending_errors)
          ? `<span class="pill warn">待发故障: 超时×${i.pending_timeouts} 500×${i.pending_errors}</span>`
          : "";
      const drill =
        i.reachable && i.drill && i.drill.active
          ? `<span class="pill bad">演练卡顿 /metrics · 剩余 ${i.drill.remaining_seconds ?? "—"}s · 等待抓取 ${i.drill.in_flight_metrics ?? 0}</span>`
          : "";
      const layout = i.layout ? `布局 ${i.layout}` : "—";
      return `<div class="instance-line"><strong>${i.instance_id}</strong> ${reach}
        <span class="muted">${i.base_url} · ${layout} · 重启 ${i.restarts ?? "—"} 次</span> ${fault} ${drill}</div>`;
    })
    .join("");
}

async function control(path, body) {
  try {
    await api(path, { method: "POST", body: JSON.stringify(body) });
  } catch (e) {
    alert("操作失败: " + e.message);
  }
  await refreshInstances();
}

$("btn-restart-v1").onclick = () =>
  control("/api/control/restart", {
    instance_id: $("fault-instance").value,
    bucket_layout: "v1",
  });
$("btn-restart-v2").onclick = () =>
  control("/api/control/restart", {
    instance_id: $("fault-instance").value,
    bucket_layout: "v2",
  });
$("btn-fault-timeout").onclick = () =>
  control("/api/control/timeout", {
    instance_id: $("fault-instance").value,
    mode: "timeout",
    count: 1,
  });
$("btn-fault-500").onclick = () =>
  control("/api/control/timeout", {
    instance_id: $("fault-instance").value,
    mode: "error500",
    count: 1,
  });
$("btn-refresh-instances").onclick = refreshInstances;

// ---------------- 轮次 ----------------
async function refreshRounds() {
  const data = await api("/api/rounds");
  const tbody = document.querySelector("#rounds-table tbody");
  tbody.innerHTML =
    data.rounds
      .map((r) => {
        const badge = r.valid
          ? '<span class="pill ok">采齐</span>'
          : '<span class="pill bad">证据不足</span>';
        const detail = r.instances
          .map((i) => {
            if (!i.ok) return `${i.instance_id}:抓取失败`;
            if (i.restarted) return `${i.instance_id}:重启/换桶`;
            return `${i.instance_id}:OK(count=${i.snapshot.sample_count})`;
          })
          .join("　");
        return `<tr><td>${r.round_id}</td><td>${fmtTime(r.finished_at)}</td>
          <td>${badge}</td><td>${r.invalid_reason || detail}</td></tr>`;
      })
      .join("") || '<tr><td colspan="4" class="muted">尚无抓取轮次</td></tr>';

  const select = $("eval-round");
  const previous = select.value;
  select.innerHTML = data.rounds
    .map((r) => {
      const tag = r.valid ? "" : "（证据不足）";
      return `<option value="${r.round_id}" ${
        String(r.round_id) === String(data.last_valid_round_id) ? "selected" : ""
      }>第 ${r.round_id} 轮${tag}</option>`;
    })
    .join("");
  if (previous && [...select.options].some((o) => o.value === previous)) {
    select.value = previous;
  }
}

// ---------------- 判定 ----------------
async function evaluate() {
  const body = {
    round_id: Number($("eval-round").value) || null,
    threshold_ms: Number($("eval-threshold").value),
    target_percent: Number($("eval-target").value),
  };
  const box = $("verdict");
  const detail = $("verdict-detail");
  box.classList.remove("hidden", "ok", "bad", "warn");
  try {
    const v = await api("/api/evaluate", {
      method: "POST",
      body: JSON.stringify(body),
    });
    box.classList.add(
      v.status === "go" ? "ok" : v.status === "pause" ? "bad" : "warn"
    );
    box.innerHTML = `<strong>${v.status_text}</strong> <span class="muted">（第 ${v.round_id} 轮）</span><div>${v.reason}</div>`;

    if (v.status === "inconclusive") {
      detail.innerHTML = `<p class="muted">该轮次无法给出比例区间：${v.reason}</p>`;
      return;
    }
    const rows = v.per_instance
      .map(
        (p) => `<tr><td>${p.instance_id}</td><td>${p.delta_total}</td>
        <td>${p.definite_pass}</td><td>${p.possible_pass}</td></tr>`
      )
      .join("");
    detail.innerHTML = `
      <table class="detail-table">
        <thead><tr><th>实例</th><th>窗口新增请求</th><th>必然达标(下界)</th><th>可能达标(上界)</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>
      <p>全站新增 <strong>${v.total_new}</strong> 个请求；
      达标数区间 [${v.definite_pass}, ${v.possible_pass}]；
      达标比例区间 <strong>[${pct(v.lower_ratio)}, ${pct(v.upper_ratio)}]</strong>；
      目标 ${pct(v.target_ratio)}。</p>`;
  } catch (e) {
    // 404/409 等属于"没有可判证据"，统一呈现为证据不足而非弹窗
    box.classList.add("warn");
    box.classList.remove("hidden");
    box.innerHTML = `<strong>证据不足</strong><div>${e.message}</div>`;
    detail.innerHTML = "";
  }
}

$("btn-evaluate").onclick = evaluate;

// 门槛/目标变化即自动试算（纯本地计算，不触发抓取）
$("eval-threshold").onchange = evaluate;
$("eval-target").onchange = evaluate;
$("eval-round").onchange = evaluate;

// ---------------- 限时抓取超时演练 ----------------
const DRILL_PHASE_TEXT = {
  idle: ["空闲", ""],
  running: ["演练进行中", "ok"],
  handing_over: ["交接等待中", "warn"],
  completed: ["已到期自行恢复（本场结束）", "ok"],
  stopped: ["已解除（本场结束）", ""],
  discarded: ["开启指令已过期丢弃", "bad"],
  failed: ["演练异常", "bad"],
};

const HANDOVER_STAGE_TEXT = {
  release: "发送解除指令",
  waiting_receipt: "等待解除回执",
  receipt_lost: "解除回执丢失",
  confirm: "确认原实例恢复",
  confirming: "轮询确认恢复",
  recovered: "原实例已恢复",
  deadline: "等待原故障到期",
  arm_next: "另一台接手武装",
  done: "交接完成",
  stopped: "交接已中止",
  error: "交接异常",
  arm_failed: "接手武装失败",
};

const HANDOVER_ACTIVE_STAGES = new Set([
  "release",
  "waiting_receipt",
  "receipt_lost",
  "confirm",
  "confirming",
  "arm_next",
]);
const HANDOVER_BAD_STAGES = new Set(["stopped", "error", "arm_failed"]);

function showDrillError(message) {
  const box = $("drill-error");
  if (!message) {
    box.classList.add("hidden");
    box.textContent = "";
    return;
  }
  box.textContent = message;
  box.classList.remove("hidden");
}

function renderDrill(s) {
  showDrillError("");
  const [phaseText, phaseClass] = DRILL_PHASE_TEXT[s.phase] || [s.phase, ""];
  const phaseEl = $("drill-phase");
  phaseEl.textContent = phaseText;
  phaseEl.className = "pill " + phaseClass;

  const cur = s.current;
  const duration = s.duration_seconds || (cur && cur.duration_seconds) || 0;
  if (cur) {
    const segNo = String(cur.segment_id || "").split("-seg").pop();
    $("drill-target").innerHTML =
      `当前目标：<strong>${cur.instance_id}</strong>` +
      (segNo ? `（第 ${segNo} 段 · 每段 ${s.duration_seconds}s）` : "");
  } else {
    $("drill-target").textContent = "当前目标：—";
  }

  const countdownEl = $("drill-countdown");
  const fill = $("drill-countdown-fill");
  let remaining = cur ? Number(cur.remaining_seconds) || 0 : 0;
  if (s.phase === "running" || s.phase === "handing_over") {
    countdownEl.textContent = `剩余 ${remaining.toFixed(1)}s`;
    fill.className = "countdown-fill " + (s.phase === "handing_over" ? "wait" : "");
    fill.style.width = duration ? `${Math.max(0, Math.min(100, (remaining / duration) * 100))}%` : "0%";
  } else if (s.phase === "completed") {
    countdownEl.textContent = "到期恢复";
    fill.className = "countdown-fill done";
    fill.style.width = "100%";
  } else if (s.phase === "stopped") {
    countdownEl.textContent = "已解除放行";
    fill.className = "countdown-fill stop";
    fill.style.width = "0%";
  } else if (s.phase === "discarded") {
    countdownEl.textContent = "指令过期丢弃";
    fill.className = "countdown-fill bad";
    fill.style.width = "0%";
  } else {
    countdownEl.textContent = "";
    fill.className = "countdown-fill";
    fill.style.width = "0%";
  }

  // 交接等待框
  const hb = $("drill-handover");
  const h = s.handover;
  if (h) {
    hb.classList.remove("hidden");
    $("drill-handover-title").textContent =
      `${h.from_instance_id} → ${h.to_instance_id}` +
      (h.lose_receipt ? "（模拟回执丢失）" : "");
    const stageEl = $("drill-handover-stage");
    stageEl.textContent = HANDOVER_STAGE_TEXT[h.stage] || h.stage;
    stageEl.className =
      "pill " +
      (HANDOVER_BAD_STAGES.has(h.stage)
        ? "bad"
        : HANDOVER_ACTIVE_STAGES.has(h.stage)
          ? "warn"
          : "ok");
    $("drill-handover-msg").textContent = h.message || "";
    hb.classList.toggle("active", HANDOVER_ACTIVE_STAGES.has(h.stage));
  } else {
    hb.classList.add("hidden");
  }

  // 两台实例的演练实时状态（运行中以 current 段为权威，live 补充等待抓取数）
  $("drill-instances").innerHTML = (s.instances || [])
    .map((i) => {
      const l = i.live || {};
      const isCurrent =
        s.phase === "running" && cur && i.instance_id === cur.instance_id;
      if (isCurrent || l.active === true) {
        const remaining = isCurrent
          ? cur.remaining_seconds
          : l.remaining_seconds;
        const inflight = l.in_flight_metrics ?? 0;
        return `<span class="drill-chip active">${i.instance_id} · /metrics 卡顿中 · 剩余 ${
          remaining ?? "—"
        }s · 等待中抓取 ${inflight}</span>`;
      }
      if (l.reachable === false || l.active === null) {
        return `<span class="drill-chip">${i.instance_id}：状态不可达</span>`;
      }
      const action = l.last_action ? ` · ${l.last_action}` : "";
      return `<span class="drill-chip ok">${i.instance_id} · /metrics 正常${action}</span>`;
    })
    .join("");

  // 事件流水（最新在上）
  const events = (s.events || []).slice(-14).reverse();
  $("drill-events").innerHTML = events.length
    ? events
        .map(
          (e) =>
            `<li><time>${fmtTime(e.ts)}</time><span class="ev-kind ${e.kind}">${e.kind}</span><span>${e.message}</span></li>`
        )
        .join("")
    : '<li class="muted">尚无演练事件</li>';

  // 按钮可用性
  $("btn-drill-start").disabled = !s.actions.start;
  $("drill-instance").disabled = !s.actions.start;
  $("drill-duration").disabled = !s.actions.start;
  const transferBtn = $("btn-drill-transfer");
  transferBtn.disabled = !s.actions.transfer;
  const other = cur ? (cur.instance_id === "instance-a" ? "instance-b" : "instance-a") : "另一台";
  transferBtn.textContent = `转移到 ${other}`;
  $("btn-drill-stop").disabled = !s.actions.stop;
}

async function refreshDrill() {
  try {
    renderDrill(await api("/api/drill/status"));
  } catch (e) {
    console.error("drill status refresh failed", e);
  }
}

$("btn-drill-start").onclick = async () => {
  const duration = Number($("drill-duration").value);
  if (!Number.isFinite(duration) || duration < 1 || duration > 3600) {
    showDrillError("持续秒数需为 1~3600 之间的整数/秒数");
    return;
  }
  $("btn-drill-start").disabled = true;
  try {
    const s = await api("/api/drill/start", {
      method: "POST",
      body: JSON.stringify({
        instance_id: $("drill-instance").value,
        duration_seconds: duration,
      }),
    });
    renderDrill(s);
    await refreshInstances();
  } catch (e) {
    showDrillError("启动演练失败: " + e.message);
    await refreshDrill();
  }
};

$("btn-drill-transfer").onclick = async () => {
  try {
    const s = await api("/api/drill/transfer", {
      method: "POST",
      body: JSON.stringify({
        lose_receipt: $("drill-lose-receipt").checked,
      }),
    });
    renderDrill(s);
  } catch (e) {
    showDrillError("转移失败: " + e.message);
    await refreshDrill();
  }
};

$("btn-drill-stop").onclick = async () => {
  try {
    const s = await api("/api/drill/stop", { method: "POST" });
    renderDrill(s);
    await refreshInstances();
  } catch (e) {
    showDrillError("解除失败: " + e.message);
    await refreshDrill();
  }
};

refreshDrill();
setInterval(refreshDrill, 1000);

// ---------------- 轮询刷新 ----------------
async function tick() {
  try {
    await Promise.all([refreshSampler(), refreshRounds(), refreshInstances()]);
  } catch (e) {
    console.error(e);
  }
}
tick();
setInterval(tick, 3000);
