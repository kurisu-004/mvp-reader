/* 企业资源 EPC 绑定 · 验证页
 *
 * 与桌面端（mvp-reader）的 WebSocket 协议见 README.md「网页推送协议」。
 * 桌面端是服务端，这里是客户端：ws://<桌面机地址>:8765
 */

const qs = new URLSearchParams(location.search);
const WS_URL = qs.get("ws") || `${location.protocol === "https:" ? "wss" : "ws"}://${location.hostname}:8765`;

// 2026-12-08 修改（review 第 2 轮修复）：标签一律按 EPC 去重/建行，TID 只作为
// 可更新字段；同一张卡 TID 时有时无不拆成两行。内存有界，最多保留 500 张。
const MAX_TAGS = 500;

const tags = new Map();   // key(EPC) -> { epc, tid, round, count, rssi, antenna, lastSeen, isNew }
const saved = [];         // 已保存的企业资源

let socket = null;
let retry = 0;
let reading = false;     // 桌面端是否正在盘点
let readerConnected = false;  // 桌面端是否已连接读写器

const el = (id) => document.getElementById(id);
const connDot = el("connDot");
const connText = el("connText");
const wsUrlLabel = el("wsUrl");
const epcBody = el("epcBody");
const tagCount = el("tagCount");
const eventLog = el("eventLog");
const fEpc = el("fEpc");
const epcHint = el("epcHint");
const autoFill = el("autoFill");
const resForm = el("resForm");
const formHint = el("formHint");
const readState = el("readState");
const btnStart = el("btnStart");
const btnStop = el("btnStop");

wsUrlLabel.textContent = WS_URL;

/* ------------------------------------------------------------------ */
/* WebSocket                                                          */
/* ------------------------------------------------------------------ */
function connect() {
  setConn("wait", "连接中…");
  try {
    socket = new WebSocket(WS_URL);
  } catch (err) {
    setConn("off", "地址无效");
    log(`无法连接 ${WS_URL}：${err}`, "err");
    return;
  }

  socket.onopen = () => {
    retry = 0;
    setConn("on", "已连接");
    log(`已连接 ${WS_URL}`, "info");
  };

  socket.onclose = () => {
    setConn("off", "已断开");
    retry += 1;
    const wait = Math.min(1000 * retry, 8000);
    log(`连接断开，${wait / 1000}s 后重试`, "warn");
    setTimeout(connect, wait);
  };

  socket.onerror = () => {
    log("连接错误", "err");
  };

  socket.onmessage = (ev) => {
    let msg;
    try {
      msg = JSON.parse(ev.data);
    } catch {
      return;
    }
    handle(msg);
  };
}

function setConn(state, text) {
  connDot.className = `dot ${state}`;
  connText.textContent = text;
}

function handle(msg) {
  switch (msg.type) {
    case "hello":
      log(`桌面端就绪（协议 v${msg.version}），已连接 ${msg.clients} 个客户端`, "info");
      break;
    case "snapshot":
      (msg.tags || []).forEach((t) => upsert(t, false));
      render();
      log(`收到存量标签 ${(msg.tags || []).length} 张（第 ${msg.round ?? 0} 轮）`, "info");
      break;
    case "epc":
      upsert(msg, msg.isNew !== false);
      render();
      if (msg.isNew) {
        log(`新 EPC ${msg.epc}`, "new");
        if (autoFill.checked) fillEpc(msg.epc);
      }
      break;
    case "status":
      setReading(!!msg.reading);
      setReaderConnected(!!msg.connected);
      const total = msg.totalReads ?? 0;
      const unique = msg.unique ?? 0;
      // 2026-12-08 修改：状态日志带轮次；旧消息缺 round 时按 0 兜底。
      const round = msg.round ?? 0;
      log(`状态：${msg.reading ? "读取中" : "已停止"}，累计 ${total} 次 / ${unique} 张，第 ${round} 轮`, "info");
      break;
    case "notice":
      log(msg.message || "", msg.level === "error" ? "err" : msg.level === "warn" ? "warn" : "info");
      break;
    case "clear":
      // 2026-12-08 修改：换轮（reason=round）与手动清空都清空标签，但日志区分。
      tags.clear();
      render();
      log(
        msg.reason === "round"
          ? `桌面端开始第 ${msg.round ?? 0} 轮，标签列表已重置`
          : "桌面端清空了标签列表",
        "warn"
      );
      break;
    case "pong":
      break;
    default:
      break;
  }
}

/* ------------------------------------------------------------------ */
/* 远程启停                                                          */
/* ------------------------------------------------------------------ */
function sendCommand(action) {
  if (!socket || socket.readyState !== WebSocket.OPEN) {
    log("与桌面端的连接已断开，无法下发指令", "err");
    return;
  }
  socket.send(JSON.stringify({ type: "command", action }));
  log(`已下发指令：${action}`, "info");
}

btnStart.addEventListener("click", () => sendCommand("start_read"));
btnStop.addEventListener("click", () => sendCommand("stop_read"));
el("btnClearList").addEventListener("click", () => sendCommand("clear"));

/**
 * 桌面端读写器连接状态：没连上就没法开始读取，按钮要置灰并说明原因。
 */
function setReaderConnected(value) {
  if (readerConnected === value) return;
  readerConnected = value;
  renderControls();
}

/**
 * 读取中锁定表单：盘点时标签会持续变动，此时填写绑定内容容易绑错卡。
 * 停止读取后才允许编辑。
 *
 * EPC 输入框例外：读取中只读（扫码自动填入），停止后可手动修改。
 */
function setReading(value) {
  if (reading === value) return;
  reading = value;
  renderControls();
}

/**
 * 按当前状态统一刷新按钮、状态灯和表单的可编辑性。
 * 读取状态与连接状态会互相影响（没连上就不能开始），所以只在这里算一次。
 */
function renderControls() {
  const locked = reading;

  btnStart.disabled = locked || !readerConnected;
  btnStart.title = !readerConnected ? "桌面端尚未连接读写器" : "";
  btnStop.disabled = !locked;
  el("btnClearList").disabled = !readerConnected;

  if (locked) {
    readState.textContent = "● 读取中";
    readState.className = "read-state on";
  } else if (!readerConnected) {
    readState.textContent = "● 读写器未连接";
    readState.className = "read-state warn";
  } else {
    readState.textContent = "● 未读取";
    readState.className = "read-state";
  }

  resForm.classList.toggle("locked", locked);
  formHint.textContent = locked
    ? "读取中，表单已锁定（停止读取后可填写绑定内容）"
    : "停止读取后可填写绑定内容";

  resForm.querySelectorAll("input:not(#fEpc), select, textarea").forEach((input) => {
    input.disabled = locked;
  });
  fEpc.readOnly = locked;
  el("btnClearEpc").disabled = locked;
  el("btnSubmit").disabled = locked;
  el("btnReset").disabled = locked;
}

/* 2026-12-08 修改（review 第 2 轮修复）：键一律只用 EPC，TID 是行内可更新字段。 */
function tagKey(t) {
  return t.epc ?? "";
}

function upsert(t, isNew) {
  // R8 兼容：旧消息可能没有 tid / round，用空串/0 兜底，不能抛异常。
  const tid = t.tid ?? "";
  const key = tagKey({ epc: t.epc, tid });
  const prev = tags.get(key);
  tags.set(key, {
    epc: t.epc ?? "",
    // 空 TID 不覆盖已有 TID：同一张卡后到的 TID 会补上/刷新该字段。
    tid: tid || (prev ? prev.tid : ""),
    round: t.round ?? 0,
    count: t.count ?? (prev ? prev.count : 1),
    rssi: t.rssi ?? (prev ? prev.rssi : 0),
    antenna: t.antenna ?? (prev ? prev.antenna : 0),
    lastSeen: t.lastSeen ?? Date.now() / 1000,
    // 「新」标记保持到本次会话结束：这张卡是本次盘点新见到的
    isNew: isNew || (prev ? prev.isNew : false),
  });
  evictOldestTags();
}

/* 2026-12-08 新增：标签表有界，超过 MAX_TAGS 时按 lastSeen 淘汰最旧。 */
function evictOldestTags() {
  while (tags.size > MAX_TAGS) {
    let oldestKey = null;
    let oldestSeen = Infinity;
    for (const [key, tag] of tags) {
      const seen = tag.lastSeen ?? 0;
      if (seen < oldestSeen) {
        oldestSeen = seen;
        oldestKey = key;
      }
    }
    if (oldestKey === null) break;
    tags.delete(oldestKey);
  }
}

function fillEpc(epc) {
  fEpc.value = epc;
  fEpc.classList.remove("flash");
  void fEpc.offsetWidth;   // 触发重绘，让动画能重复播放
  fEpc.classList.add("flash");
  epcHint.textContent = `已绑定 EPC：${epc}`;
  epcHint.classList.add("ok");
}

el("btnClearEpc").addEventListener("click", () => {
  fEpc.value = "";
  epcHint.textContent = "还没有绑定 EPC";
  epcHint.classList.remove("ok");
});

el("btnReconnect").addEventListener("click", () => {
  if (socket) {
    socket.onclose = null;
    socket.close();
  }
  retry = 0;
  connect();
});

/* ------------------------------------------------------------------ */
/* 渲染                                                               */
/* ------------------------------------------------------------------ */
function timeText(ts) {
  if (!ts) return "-";
  const d = new Date(ts * 1000);
  return d.toLocaleTimeString("zh-CN", { hour12: false });
}

function render() {
  const list = [...tags.values()].sort((a, b) => b.lastSeen - a.lastSeen);
  tagCount.textContent = `${list.length} 张`;

  // 表格有更新时不能整表重建：重建会让「填入」按钮在点击前失效，
  // 所以按 EPC 维护行节点，只改动变化的单元格。
  // 2026-12-08 修改（review 第 2 轮修复）：同一 EPC 始终只有一行，TID 变化只更新单元格。
  const seen = new Set();
  const tbody = epcBody;
  tbody.querySelectorAll("tr.empty-row").forEach((row) => row.remove());
  const existing = new Map();
  tbody.querySelectorAll("tr[data-key]").forEach((row) => existing.set(row.dataset.key, row));
  list.forEach((t, index) => {
    const key = tagKey(t);
    seen.add(key);
    let row = existing.get(key);
    if (!row) {
      row = document.createElement("tr");
      row.dataset.key = key;
      row.dataset.epc = t.epc;
      row.innerHTML = `
        <td class="epc-cell"><span class="epc-text"></span><span class="new-flag" hidden>新</span></td>
        <td class="num"></td>
        <td class="num"></td>
        <td class="num"></td>
        <td class="tid-cell"></td>
        <td class="num"></td>
        <td><button class="btn link" type="button">填入</button></td>`;
      existing.set(key, row);
      tbody.appendChild(row);
    }
    row.querySelector(".epc-text").textContent = t.epc;
    row.querySelector(".new-flag").hidden = !t.isNew;
    // TID 为空（旧消息/读取失败）时显示 `-`，不报错。
    row.querySelector(".tid-cell").textContent = t.tid || "-";
    const cells = row.querySelectorAll("td.num");
    cells[0].textContent = t.count;
    cells[1].textContent = t.rssi;
    cells[2].textContent = t.antenna;
    cells[3].textContent = timeText(t.lastSeen);
    // 保持排序：最近读到的排在最前
    if (tbody.children[index] !== row) {
      tbody.insertBefore(row, tbody.children[index] || null);
    }
  });

  // 移除已经不存在的标签（桌面端清空列表时走的是 clear 事件，这里兜底）
  [...tbody.querySelectorAll("tr[data-key]")].forEach((row) => {
    if (!seen.has(row.dataset.key)) row.remove();
  });

  if (!list.length && !tbody.querySelector("tr[data-key]")) {
    tbody.innerHTML = '<tr class="empty-row"><td colspan="7">等待读写器上报…</td></tr>';
  }
}

epcBody.addEventListener("click", (ev) => {
  const btn = ev.target.closest("button");
  if (!btn) return;
  const row = btn.closest("tr[data-epc]");
  if (!row) return;
  fillEpc(row.dataset.epc);
});

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  })[c]);
}

function log(text, kind = "info") {
  const div = document.createElement("div");
  div.className = `line-${kind}`;
  div.textContent = `${new Date().toLocaleTimeString("zh-CN", { hour12: false })}  ${text}`;
  eventLog.appendChild(div);
  while (eventLog.childElementCount > 300) eventLog.removeChild(eventLog.firstChild);
  eventLog.scrollTop = eventLog.scrollHeight;
}

/* ------------------------------------------------------------------ */
/* 表单                                                               */
/* ------------------------------------------------------------------ */
el("resForm").addEventListener("submit", (ev) => {
  ev.preventDefault();
  const name = el("fName").value.trim();
  const epc = fEpc.value.trim();
  if (!name) {
    log("资源名称不能为空", "err");
    el("fName").focus();
    return;
  }
  if (!epc) {
    log("请先扫码或手动填写 EPC", "err");
    fEpc.focus();
    return;
  }
  const item = {
    name,
    code: el("fCode").value.trim(),
    location: el("fLocation").value.trim(),
    qty: Number(el("fQty").value) || 1,
    epc,
  };
  saved.unshift(item);
  renderSaved();
  log(`已保存资源「${item.name}」绑定 EPC ${item.epc}`, "new");

  el("fName").value = "";
  el("fCode").value = "";
  el("fLocation").value = "";
  el("fQty").value = "1";
  fEpc.value = "";
  epcHint.textContent = "还没有绑定 EPC";
  epcHint.classList.remove("ok");
});

function renderSaved() {
  el("savedCount").textContent = `${saved.length} 条`;
  const body = el("resBody");
  if (!saved.length) {
    body.innerHTML = '<tr class="empty-row"><td colspan="5">还没有保存的资源</td></tr>';
    return;
  }
  body.innerHTML = saved
    .map(
      (r, i) => `<tr>
        <td>${escapeHtml(r.name)}</td>
        <td>${escapeHtml(r.code) || "-"}</td>
        <td>${escapeHtml(r.location) || "-"}</td>
        <td class="epc-cell">${escapeHtml(r.epc)}</td>
        <td><button class="btn link" data-del="${i}">删除</button></td>
      </tr>`
    )
    .join("");
}

el("resBody").addEventListener("click", (ev) => {
  const btn = ev.target.closest("button[data-del]");
  if (!btn) return;
  const idx = Number(btn.dataset.del);
  const removed = saved.splice(idx, 1)[0];
  renderSaved();
  log(`已删除资源「${removed.name}」`, "warn");
});

renderControls();
connect();
