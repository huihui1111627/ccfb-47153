// Real-time dashboard for the egress queueing simulation.
// Frames arrive over WebSocket as sim.Snapshot JSON.
const HIST = 120; // frames retained for time-series charts
const history = [];
let latest = null;

const $ = (id) => document.getElementById(id);
const fmtRate = (bps) => {
  if (bps == null) return "—";
  if (bps >= 1e6) return (bps / 1e6).toFixed(1) + " Mbps";
  if (bps >= 1e3) return (bps / 1e3).toFixed(0) + " Kbps";
  return bps.toFixed(0) + " bps";
};
const fmtMS = (ns) => (ns == null ? "—" : (ns / 1e6).toFixed(1));
const fmtMB = (b) => (b / 1048576).toFixed(1);

// ---------- WebSocket ----------
function connect() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  const ws = new WebSocket(`${proto}://${location.host}/ws`);
  ws.onopen = () => { $("conn").textContent = "● 实时连接"; $("conn").className = "ok"; };
  ws.onclose = () => {
    $("conn").textContent = "连接断开，3 秒后重连…"; $("conn").className = "err";
    setTimeout(connect, 3000);
  };
  ws.onerror = () => ws.close();
  ws.onmessage = (ev) => {
    latest = JSON.parse(ev.data);
    history.push(latest);
    if (history.length > HIST) history.shift();
    render();
  };
}

// ---------- controls ----------
$("btnSmart").onclick = () => postMode("SMART");
$("btnFifo").onclick = () => postMode("FIFO");
let paused = false;
$("btnPause").onclick = () => {
  paused = !paused;
  fetch("/api/pause", { method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ paused }) });
  $("btnPause").textContent = paused ? "▶ 继续" : "⏸ 暂停";
};
$("speed").onchange = (e) =>
  fetch("/api/speed", { method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ step_ms: Number(e.target.value) }) });

function postMode(mode) {
  fetch("/api/mode", { method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ mode }) });
}

// ---------- canvas helpers ----------
function setup(cv) {
  const dpr = window.devicePixelRatio || 1;
  const rect = cv.getBoundingClientRect();
  cv.width = rect.width * dpr; cv.height = cv.height * dpr; // keep attribute height
  const ctx = cv.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  return { ctx, w: rect.width, h: cv.getAttribute("height") | 0 };
}
function lineChart(cv, series, opts = {}) {
  const { ctx, w, h } = setup(cv);
  ctx.clearRect(0, 0, w, h);
  const pad = { l: 46, r: 10, t: 10, b: 20 };
  const all = series.flatMap((s) => s.data).filter((v) => v != null);
  if (all.length === 0) return;
  let max = Math.max(...all, opts.min ?? 0) * 1.15 || 1;
  if (opts.max) max = opts.max;
  const x = (i) => pad.l + (i / Math.max(HIST - 1, 1)) * (w - pad.l - pad.r);
  const y = (v) => h - pad.b - (v / max) * (h - pad.t - pad.b);
  ctx.strokeStyle = "#243142"; ctx.lineWidth = 1; ctx.font = "10px sans-serif";
  ctx.fillStyle = "#8497ab";
  for (let g = 0; g <= 4; g++) {
    const yy = pad.t + (g / 4) * (h - pad.t - pad.b);
    ctx.beginPath(); ctx.moveTo(pad.l, yy); ctx.lineTo(w - pad.r, yy); ctx.stroke();
    const val = max * (1 - g / 4);
    ctx.fillText(opts.unit ? opts.unit(val) : val.toFixed(0), 2, yy + 3);
  }
  for (const s of series) {
    ctx.strokeStyle = s.color; ctx.lineWidth = 1.8; ctx.beginPath();
    s.data.forEach((v, i) => {
      if (v == null) return;
      const px = x(i), py = y(v);
      i === 0 || s.data[i - 1] == null ? ctx.moveTo(px, py) : ctx.lineTo(px, py);
    });
    ctx.stroke();
  }
}

function barChart(cv, labels, values, colors) {
  const { ctx, w, h } = setup(cv);
  ctx.clearRect(0, 0, w, h);
  const max = Math.max(...values, 1);
  const bw = (w - 10) / values.length;
  values.forEach((v, i) => {
    const bh = (v / max) * (h - 24);
    ctx.fillStyle = colors[i % colors.length];
    ctx.fillRect(5 + i * bw, h - 18 - bh, Math.max(bw - 2, 1), bh);
  });
  ctx.fillStyle = "#8497ab"; ctx.font = "9px sans-serif";
  labels.forEach((lab, i) => {
    if (i % Math.ceil(labels.length / 8) === 0)
      ctx.fillText(lab, 5 + i * bw, h - 6);
  });
}

// ---------- render ----------
function render() {
  const s = latest;
  if (!s) return;
  $("modeBadge").textContent = s.mode;
  $("modeBadge").className = "mode-badge mode-" + s.mode;
  $("btnSmart").classList.toggle("active", s.mode === "SMART");
  $("btnFifo").classList.toggle("active", s.mode === "FIFO");

  $("kTime").textContent = (s.time_ns / 1e9).toFixed(1) + " s";
  $("kUpRate").textContent = `${fmtRate(s.up_interval_bps)} / ${fmtRate(s.up_bps)}`;
  $("kDnRate").textContent = `${fmtRate(s.down_interval_bps)} / ${fmtRate(s.down_bps)}`;
  $("kQ").textContent = `${s.q_pkts} / ${(s.q_bytes / 1024).toFixed(1)}`;
  $("kDrop").textContent = s.drops;
  $("kMark").textContent = s.marks;
  $("kAck").textContent = `${s.ack_filtered} / ${(s.ack_filtered_wire / 1024).toFixed(0)}`;
  $("kGap").textContent = s.est_gap_pct.toFixed(1) + "%";
  $("kWire").textContent = fmtMB(s.wire_bytes) + " MB";
  $("kNaive").textContent = fmtMB(s.naive_bytes) + " MB";
  $("kJain").textContent = s.jain.toFixed(3);
  $("kRatio").textContent = s.max_min_ratio > 0 ? s.max_min_ratio.toFixed(1) : "—";
  $("kOverflow").textContent = `${s.overflow_now} / ${s.overflow_max}`;
  $("kMaxQ").textContent = fmtMS(s.max_q_after_cut_ns);
  $("kDLCut").textContent = s.dl_cut_events;
  $("kDLCost").textContent = fmtMB(s.dl_cost_bytes);

  // throughput time series (Mbps) plus provisioned uplink
  lineChart($("cThroughput"), [
    { color: "#3fb6ff", data: history.map((f) => f.up_interval_bps / 1e6) },
    { color: "#3fd07e", data: history.map((f) => f.down_interval_bps / 1e6) },
    { color: "#ffb648", data: history.map((f) => f.up_bps / 1e6) },
  ], { unit: (v) => v.toFixed(0) + "M" });

  // latency histograms (log buckets)
  const edges = s.q_hist.edges_ns.map((ns) => (ns / 1e6).toFixed(0));
  barChart($("cHist"), edges, s.q_hist.counts, ["#3fb6ff", "#b18cff"]);

  // estimation gap chart: cumulative wire vs naive MB over time
  lineChart($("cEst"), [
    { color: "#3fb6ff", data: history.map((f) => f.wire_bytes / 1048576) },
    { color: "#8497ab", data: history.map((f) => f.naive_bytes / 1048576) },
  ], { unit: (v) => v.toFixed(0) });

  renderHouses(s);
  renderFlows(s);
}

function renderHouses(s) {
  const rows = s.houses
    .map((h) => ({ ...h, sum: h.up_bps + h.dn_bps }))
    .filter((h) => h.sum > 0)
    .sort((a, b) => b.sum - a.sum)
    .slice(0, 24);
  const maxSum = Math.max(...rows.map((h) => h.sum), 1);
  $("tHouses").querySelector("tbody").innerHTML = rows.map((h) => `
    <tr><td>#${h.id}</td><td>${fmtRate(h.up_bps)}</td><td>${fmtRate(h.dn_bps)}</td>
    <td><div class="bar"><i style="width:${(h.sum / maxSum * 100).toFixed(0)}%"></i></div></td></tr>`).join("");
}

function renderFlows(s) {
  if (!s.flows || s.flows.length === 0) return;
  const rows = s.flows.slice().sort((a, b) => b.rx_bytes - a.rx_bytes).slice(0, 40);
  $("tFlows").querySelector("tbody").innerHTML = rows.map((f) => `
    <tr>
      <td>${f.id}${f.overflow ? " ⚠" : ""}</td>
      <td><span class="tag ${f.kind}">${f.kind}</span></td>
      <td>${f.dir}</td>
      <td>${fmtMS(f.p50_ns)}</td><td>${fmtMS(f.p90_ns)}</td><td>${fmtMS(f.p99_ns)}</td>
      <td>${f.drops}</td><td>${f.marks}</td><td>${f.ack_filt}</td>
    </tr>`).join("");
}

connect();
