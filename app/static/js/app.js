"use strict";
const MAX_EVENTS = 20000;   // 브라우저 메모리에 보관할 이벤트 수
const MAX_ROWS = 2000;      // 실시간 화면에 그릴 최대 줄 수
const ACT_SECONDS = 120;    // 활동 그래프 범위(초)

const $ = (id) => document.getElementById(id);
const S = {
  runId: null, lastSeq: 0, events: [], uniq: new Map(), stats: null,
  baseline: null, baseCounts: new Map(), paused: false, pending: [],
  labels: loadLabels(), dirtyTables: true,
  buckets: new Map(), marks: [],   // 활동 그래프: 초 단위 집계와 마커 시각
};

function loadLabels() {
  const def = { "34": "엘리베이터(문서 기준, 미확정)" };
  try { return Object.assign(def, JSON.parse(localStorage.getItem("ew11.labels") || "{}")); }
  catch (e) { return def; }
}
function saveLabels() { try { localStorage.setItem("ew11.labels", JSON.stringify(S.labels)); } catch (e) {} }

function pad(n, w = 2) { return String(n).padStart(w, "0"); }
function fmtTime(ts) {
  const d = new Date(ts);
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)}`;
}
function esc(s) { return String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c])); }
function num(n) { return Number(n).toLocaleString("ko-KR"); }

function frameHtml(hex) {
  const b = hex.split(" ");
  const n = b.length;
  const isElev = b[3] === "34";
  return b.map((x, i) => {
    let c = "";
    if (i === 0 || i === n - 1) c = "b-frame";
    else if (i === 1 || i === 2) c = "b-meta";
    else if (i === 3) c = isElev ? "b-dev e" : "b-dev";
    else if (i === n - 2) c = "b-cs";
    return c ? `<span class="${c}">${x}</span>` : x;
  }).join(" ");
}
function elevText(e) { return e ? `${e.move} ${e.floor} (0x${e.floor_raw}) ${e.car}호기` : ""; }
function csText(cs) { return { xor: "xor", sum: "sum", both: "xor, sum", none: "불일치" }[cs] || cs; }

// ---- 활동 그래프 집계 ----
function bump(ts, key, n = 1) {
  const sec = Math.floor(ts / 1000);
  let b = S.buckets.get(sec);
  if (!b) { b = { f: 0, e: 0, j: 0 }; S.buckets.set(sec, b); }
  b[key] += n;
}

// ---- 이벤트 수신 ----
function ingest(ev) {
  if (ev.t === "hello") {
    if (S.runId && S.runId !== ev.run_id) resetAll();  // 서버가 재시작됨
    S.runId = ev.run_id;
    return;
  }
  if (ev.t === "stats") { S.stats = ev; renderStats(); return; }
  if (ev.seq !== undefined) {
    if (ev.seq <= S.lastSeq) return;  // 재접속 시 중복 이력
    S.lastSeq = ev.seq;
  }
  if (ev.t === "frame") {
    let u = S.uniq.get(ev.hex);
    ev.isNew = !u;
    if (!u) {
      u = { hex: ev.hex, dev: ev.dev, count: 0, first: ev.ts, last: ev.ts, cs: ev.cs, elev: ev.elev };
      S.uniq.set(ev.hex, u);
      addDevOption(ev.dev);
    }
    u.count++; u.last = ev.ts; u.elev = ev.elev;
    bump(ev.ts, "f");
    if (ev.dev === "34") bump(ev.ts, "e");
    S.dirtyTables = true;
  } else if (ev.t === "junk") {
    bump(ev.ts, "j", ev.hex.split(" ").length);
  } else if (ev.t === "raw") {
    flashRx();
  } else if (ev.t === "mark") {
    S.marks.push({ ts: ev.ts, text: ev.text });
    setBaseline(ev.ts);
  }
  S.events.push(ev);
  if (S.events.length > MAX_EVENTS) S.events.splice(0, S.events.length - MAX_EVENTS);
  if (!S.paused) { S.pending.push(ev); scheduleFlush(); }
}

function resetAll() {
  S.lastSeq = 0; S.events = []; S.uniq.clear(); S.baseline = null; S.baseCounts.clear();
  S.pending = []; S.buckets.clear(); S.marks = []; $("live").innerHTML = ""; S.dirtyTables = true;
  $("baseAt").textContent = "없음";
}

let rxTimer = null;
function flashRx() {
  const el = $("rx");
  el.classList.add("on");
  clearTimeout(rxTimer);
  rxTimer = setTimeout(() => el.classList.remove("on"), 140);
}

// ---- 실시간 목록 ----
function passes(ev) {
  if (ev.t === "mark" || ev.t === "conn") return true;
  if (ev.t === "raw") return $("fRaw").checked;
  const dev = $("fDev").value;
  const q = $("fText").value.trim().toLowerCase().replace(/\s+/g, " ");
  if (ev.t === "junk") return !dev && !$("fNewOnly").checked && (!q || ev.hex.includes(q));
  if (ev.t === "tx") return (!dev || ev.dev === dev) && (!q || ev.hex.includes(q));
  if (dev && ev.dev !== dev) return false;
  if ($("fNewOnly").checked && !ev.isNew) return false;
  if (q && !ev.hex.includes(q)) return false;
  return true;
}

function makeRow(ev) {
  const el = document.createElement("div");
  el.className = "row " + ev.t;
  let kind = "", body = "";
  if (ev.t === "frame") {
    kind = ev.dev;
    if (ev.dev === "34") el.classList.add("elev");
    const notes = [];
    if (ev.elev) notes.push(`<span class="note accent">${esc(elevText(ev.elev))}</span>`);
    if (ev.cs === "none") notes.push(`<span class="note neg">체크섬 불일치</span>`);
    if (ev.isNew) notes.push(`<span class="note">처음</span>`);
    body = frameHtml(ev.hex) + notes.join("");
  } else if (ev.t === "junk") { kind = "junk"; body = esc(ev.hex); }
  else if (ev.t === "raw") { kind = "raw"; body = esc(ev.hex); }
  else if (ev.t === "mark") { kind = "마커"; body = esc(ev.text); }
  else if (ev.t === "conn") { kind = "연결"; body = esc(ev.msg); }
  else if (ev.t === "tx") { kind = "TX " + ev.dev; body = frameHtml(ev.hex) + `<span class="note">브리지 송신</span>`; }
  el.innerHTML = `<span class="ts">${fmtTime(ev.ts)}</span><span class="kind">${esc(kind)}</span><span class="body">${body}</span>`;
  return el;
}

let flushQueued = false;
function scheduleFlush() {
  if (flushQueued) return;
  flushQueued = true;
  requestAnimationFrame(flush);
}
function flush() {
  flushQueued = false;
  const box = $("live");
  const frag = document.createDocumentFragment();
  for (const ev of S.pending) if (passes(ev)) frag.appendChild(makeRow(ev));
  S.pending = [];
  box.appendChild(frag);
  while (box.childElementCount > MAX_ROWS) box.firstElementChild.remove();
  if ($("fAuto").checked) box.scrollTop = box.scrollHeight;
}
function rerenderLive() {
  $("live").innerHTML = "";
  S.pending = S.events.slice(-MAX_ROWS * 3);
  flush();
}

// ---- 기준점 ----
function setBaseline(ts) {
  S.baseline = ts;
  S.baseCounts.clear();
  for (const [hex, u] of S.uniq) S.baseCounts.set(hex, u.count);
  $("baseAt").textContent = fmtTime(ts);
  S.dirtyTables = true;
}

// ---- 표 ----
function devOptionText(dev) { return "0x" + dev + (S.labels[dev] ? "  " + S.labels[dev] : ""); }
function addDevOption(dev) {
  for (const id of ["fDev", "uDev"]) {
    const sel = $(id);
    if ([...sel.options].some((o) => o.value === dev)) continue;
    const o = document.createElement("option");
    o.value = dev; o.textContent = devOptionText(dev);
    const after = [...sel.options].slice(1).find((x) => x.value > dev);
    sel.insertBefore(o, after || null);
  }
}

function renderUniq() {
  const dev = $("uDev").value, newOnly = $("uNewOnly").checked, sort = $("uSort").value;
  let rows = [...S.uniq.values()];
  if (dev) rows = rows.filter((u) => u.dev === dev);
  const since = (u) => u.count - (S.baseCounts.get(u.hex) || 0);
  const isNew = (u) => S.baseline !== null && u.first >= S.baseline;
  if (newOnly) rows = rows.filter(isNew);
  const key = { last: (u) => -u.last, first: (u) => u.first, count: (u) => -u.count, since: (u) => -since(u) }[sort];
  rows.sort((a, b) => key(a) - key(b));
  $("uBody").innerHTML = rows.slice(0, 1000).map((u) => {
    return `<tr class="${u.dev === "34" ? "elev" : ""}">
      <td class="hex">${frameHtml(u.hex)}${isNew(u) ? `<span class="tag-new">신규</span>` : ""}</td>
      <td class="hex">${u.dev}</td>
      <td class="num">${num(u.count)}</td><td class="num">${S.baseline === null ? "-" : num(since(u))}</td>
      <td class="t">${fmtTime(u.first)}</td><td class="t">${fmtTime(u.last)}</td>
      <td class="${u.cs === "none" ? "" : "sec"}" style="${u.cs === "none" ? "color:var(--neg)" : ""}">${csText(u.cs)}</td>
      <td style="color:var(--accent)">${esc(elevText(u.elev))}</td></tr>`;
  }).join("") || `<tr><td colspan="8" class="empty">아직 프레임이 없습니다</td></tr>`;
}

function renderDevs() {
  const per = new Map();
  for (const u of S.uniq.values()) {
    const p = per.get(u.dev) || { uniq: 0, last: 0, sample: u.hex };
    p.uniq++;
    if (u.last > p.last) { p.last = u.last; p.sample = u.hex; }
    per.set(u.dev, p);
  }
  const srv = (S.stats && S.stats.dev) || {};
  const devs = [...new Set([...Object.keys(srv), ...per.keys()])].sort();
  const body = $("dBody");
  // 이름 칸을 입력 중이면 다시 그리지 않는다(입력이 날아가지 않게)
  if (body.contains(document.activeElement)) return;
  body.innerHTML = devs.map((d) => {
    const p = per.get(d) || { uniq: 0, last: 0, sample: "" };
    return `<tr class="${d === "34" ? "elev" : ""}"><td class="hex">0x${d}</td>
      <td><input type="text" data-dev="${d}" value="${esc(S.labels[d] || "")}" placeholder="예: 난방"></td>
      <td class="num">${num(srv[d] || 0)}</td><td class="num">${num(p.uniq)}</td>
      <td class="t">${p.last ? fmtTime(p.last) : "-"}</td><td class="hex">${p.sample ? frameHtml(p.sample) : ""}</td></tr>`;
  }).join("") || `<tr><td colspan="6" class="empty">아직 프레임이 없습니다</td></tr>`;
}

function renderCounts() {
  $("nUniq").textContent = num(S.uniq.size);
  const devs = new Set([...S.uniq.values()].map((u) => u.dev));
  $("nDevs").textContent = num(devs.size);
}

// ---- 상태/판정 ----
function renderStats() {
  const s = S.stats;
  const conn = {
    connected: ["pos", "연결됨"], connecting: ["warn", "접속 중"],
    disconnected: ["neg", "끊김"], stopped: ["", "중지됨"],
  }[s.conn] || ["", s.conn];
  renderRunBtn(s.running);
  $("connDot").className = "dot " + conn[0];
  $("connText").textContent = conn[1];
  $("connText").title = s.conn_msg || "";
  $("target").textContent = s.target;
  $("rate").textContent = `${num(Math.round(s.rate))} B/s`;
  $("lastRx").innerHTML = s.last_rx_ago === null ? "없음" : `<span class="mono">${s.last_rx_ago.toFixed(1)}</span>초 전`;
  $("logPath").textContent = s.log;
  $("logPath").title = s.log;
  $("cBytes").textContent = num(s.bytes);
  $("cFrames").textContent = num(s.frames);
  $("cJunk").textContent = num(s.junk);
  $("cJunkPct").textContent = s.bytes ? `${(100 * s.junk / s.bytes).toFixed(1)}%` : "";
  const cs = s.cs || {};
  $("cCsXor").textContent = num((cs.xor || 0) + (cs.both || 0));
  $("cCsSum").textContent = num((cs.sum || 0) + (cs.both || 0));
  $("cCsBad").textContent = num(cs.none || 0);
  const elev = (s.dev && s.dev["34"]) || 0;
  $("cElev").textContent = num(elev);
  $("vFigure").classList.toggle("hit", elev > 0);
  renderVerdict(s, elev);
}

function renderVerdict(s, elev) {
  let dot, title, detail;
  if (!s.running) {
    dot = ""; title = "수집 중지됨";
    detail = `수집 시작을 누르면 화면과 로그에 기록합니다. EW11(${s.target}) 연결은 브리지가 쓰므로 수집과 관계없이 유지됩니다`;
  } else if (s.conn !== "connected") {
    dot = "neg"; title = "EW11 에 접속하지 못함";
    detail = `${s.conn_msg || ""}. EW11 전원, WiFi, IP(${s.target}) 를 확인하세요. 앱이 계속 재접속합니다`;
  } else if (s.bytes === 0) {
    dot = "warn"; title = "연결됐지만 수신 없음";
    detail = "배선이 맞는 단자에 물렸는지, A/B 극성이 바뀌지 않았는지 확인하세요";
  } else if (s.frames === 0 && s.junk > 0) {
    dot = "warn"; title = "바이트는 오지만 프레임이 없음";
    detail = "EW11 의 baud/parity 설정이나 프로토콜이 다를 수 있습니다. 원시 수신 묶음을 켜고 패턴을 보세요";
  } else if (elev > 0) {
    dot = "accent"; title = "0x34 프레임 감지";
    detail = "이 버스에 엘베 정보가 흐를 수 있습니다(구조 A 후보). 고유 프레임 탭에서 0x34 를 골라 층수 변화와 맞는지 확인하세요";
  } else {
    dot = "pos"; title = "0x34 프레임 없음";
    detail = "프레임 수신은 정상입니다. 이 단자에 없다고 구조 B 로 확정하지는 마세요. 월패드 뒤 다른 RS-485 포트도 봐야 합니다";
  }
  $("vDot").className = "dot " + dot;
  $("vTitle").innerHTML = hexify(title);
  $("vDetail").innerHTML = hexify(detail);
}
// 문장 속 0x34 같은 hex 표기를 고정폭 글꼴로 감싼다
function hexify(s) { return esc(s).replace(/0x[0-9a-f]+/gi, (m) => `<span class="mono">${m}</span>`); }

function renderActivity() {
  const nowSec = Math.floor(((S.stats && S.stats.ts) || Date.now()) / 1000);
  const start = nowSec - ACT_SECONDS + 1;
  for (const k of S.buckets.keys()) if (k < start - 5) S.buckets.delete(k);
  let max = 5;
  for (let s = start; s <= nowSec; s++) {
    const b = S.buckets.get(s);
    if (b && b.f > max) max = b.f;
  }
  const W = 1200 / ACT_SECONDS, H = 56, parts = [];
  parts.push(`<line x1="0" y1="${H + 0.5}" x2="1200" y2="${H + 0.5}" stroke="var(--line-strong)" vector-effect="non-scaling-stroke"/>`);
  for (let s = start; s <= nowSec; s++) {
    const b = S.buckets.get(s);
    if (!b) continue;
    const x = (s - start) * W + 1, w = W - 2;
    if (b.f) {
      const h = Math.max(2, (b.f / max) * H);
      parts.push(`<rect x="${x}" y="${H - h}" width="${w}" height="${h}" fill="var(--bar)"/>`);
      if (b.e) {
        const he = Math.max(2, (b.e / max) * H);
        parts.push(`<rect x="${x}" y="${H - he}" width="${w}" height="${he}" fill="var(--accent)"/>`);
      }
    }
    if (b.j) parts.push(`<rect x="${x}" y="${H + 3}" width="${w}" height="4" fill="var(--neg)"/>`);
  }
  for (const m of S.marks) {
    const sec = m.ts / 1000;
    if (sec < start) continue;
    const x = (sec - start) * W;
    parts.push(`<line x1="${x}" y1="0" x2="${x}" y2="${H}" stroke="var(--text-2)" stroke-width="1" vector-effect="non-scaling-stroke"><title>${esc(fmtTime(m.ts) + " " + m.text)}</title></line>`);
  }
  $("act").innerHTML = parts.join("");
}

// ---- 활동 그래프는 통계 수신과 별개로 1초마다 다시 그린다 ----
setInterval(renderActivity, 1000);

// ---- 표 갱신 주기 ----
setInterval(() => {
  if (!S.dirtyTables) return;
  renderCounts();
  const tab = document.querySelector(".tabs button.active").dataset.tab;
  if (tab === "uniq") renderUniq();
  else if (tab === "devs") renderDevs();
  S.dirtyTables = false;
}, 500);

// ---- WebSocket ----
function connect() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  const ws = new WebSocket(`${proto}://${location.host}/ws`);
  $("wsState").textContent = "연결 중";
  ws.onopen = () => { $("wsState").textContent = "연결됨"; };
  ws.onmessage = (m) => { try { ingest(JSON.parse(m.data)); } catch (e) { console.error(e); } };
  ws.onclose = () => { $("wsState").textContent = "끊김, 재접속 중"; setTimeout(connect, 2000); };
}

// ---- 조작 ----
async function postMark(text) {
  try {
    const r = await fetch("/api/mark", {
      method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ text }),
    });
    if (!r.ok) throw new Error(r.status);
  } catch (e) { alert("마커를 보내지 못했습니다: " + e); }
}
// ---- 수집 시작/중지 ----
let runBusy = false;
function renderRunBtn(running) {
  const b = $("runBtn");
  if (runBusy) return;
  b.disabled = false;
  b.textContent = running ? "수집 중지" : "수집 시작";
  b.classList.toggle("primary", !running);
}
$("runBtn").onclick = async () => {
  const running = !!(S.stats && S.stats.running);
  runBusy = true;
  $("runBtn").disabled = true;
  try {
    const r = await fetch(running ? "/api/stop" : "/api/start", { method: "POST" });
    if (!r.ok) throw new Error(r.status);
    S.stats = await r.json();
    runBusy = false;
    renderStats();
  } catch (e) {
    alert((running ? "중지" : "시작") + " 요청 실패: " + e);
  } finally {
    runBusy = false;
    if (S.stats) renderRunBtn(S.stats.running);
  }
};

$("markBtn").onclick =() => { postMark($("markText").value); $("markText").value = ""; };
$("markText").addEventListener("keydown", (e) => { if (e.key === "Enter") $("markBtn").click(); });
document.querySelectorAll("button[data-q]").forEach((b) => { b.onclick = () => postMark(b.dataset.q); });

$("pauseBtn").onclick = () => {
  S.paused = !S.paused;
  $("pauseBtn").textContent = S.paused ? "재개" : "일시정지";
  $("pauseBtn").classList.toggle("on", S.paused);
  if (!S.paused) rerenderLive();
};
$("clearBtn").onclick = () => { $("live").innerHTML = ""; };
for (const id of ["fDev", "fText", "fNewOnly", "fRaw"]) $(id).addEventListener("input", rerenderLive);
for (const id of ["uSort", "uDev", "uNewOnly"]) $(id).addEventListener("input", () => { S.dirtyTables = true; });
$("baseBtn").onclick = () => setBaseline(Date.now());

document.querySelectorAll(".tabs button").forEach((b) => {
  b.onclick = () => {
    document.querySelectorAll(".tabs button").forEach((x) => x.classList.toggle("active", x === b));
    document.querySelectorAll(".view").forEach((v) => v.classList.toggle("active", v.id === "v-" + b.dataset.tab));
    S.dirtyTables = true;
    history.replaceState(null, "", b.dataset.tab === "live" ? location.pathname : "#" + b.dataset.tab);
  };
});
// 주소 끝의 #uniq, #devs 로 탭을 바로 연다
const initTab = document.querySelector(`.tabs button[data-tab="${location.hash.slice(1)}"]`);
if (initTab) initTab.click();

$("dBody").addEventListener("change", (e) => {
  const inp = e.target.closest("input[data-dev]");
  if (!inp) return;
  const d = inp.dataset.dev, val = inp.value.trim();
  if (val) S.labels[d] = val; else delete S.labels[d];
  saveLabels();
  for (const id of ["fDev", "uDev"]) {
    const o = [...$(id).options].find((x) => x.value === d);
    if (o) o.textContent = devOptionText(d);
  }
});

connect();
