"""把按轮去重后的 EPC 通过 WebSocket 推给网页前端。

桌面端是 **服务端**，网页前端是 **客户端**：前端连 `ws://<桌面机IP>:8765`，
收到去重后的 EPC 事件后自动填进「新增企业资源」表单。

线程模型：
    Qt 主线程 / SDK 接收线程
            │  publish_tag() / publish_event()（线程安全）
            ▼
    asyncio 事件循环（独立线程）
            │  每 250ms 合并一次同 EPC 的重复上报
            ▼
    每个客户端一个发送队列 → WebSocket 帧

为什么合并：连续盘点时读写器会把同一张卡每秒上报很多次，
这里按 EPC+TID 合并成一条（带最新计数 / RSSI），避免把前端刷爆。

内存有界（2026-12-08，review 第 1 轮修复）：
    · 全局 pending 队列与每客户端队列都有上限；溢出时优先淘汰最旧的
      `epc` 帧，绝不丢弃 `clear` / `notice` / `pong` 等控制帧；
    · 每客户端「已见集合」用有上限的 LRU（默认 4096），避免长轮次内无界增长。

消息格式（JSON 文本帧）：

    {"type": "epc", "epc": "E200...", "pc": "3000", "antenna": 1, "rssi": 72,
     "tid": "E280...", "round": 2, "count": 3, "isNew": true,
     "firstSeen": 1730000000.1, "lastSeen": 1730000001.4}

    {"type": "snapshot", "round": 2, "tags": [ ...同上的 epc 结构... ]}
    {"type": "status", "reading": true, "connected": true,
     "totalReads": 12, "unique": 3, "round": 2}                  # 桌面端当前状态
    {"type": "notice", "level": "error", "message": "...",
     "code": "invalid_write", "requestId": "..."}               # 写命令结果可追溯
    {"type": "clear", "reason": "round", "round": 2}            # 换轮自动清空
    {"type": "clear"}                                           # 手动清空（无 reason）
    {"type": "hello", "version": 1, "clients": 2}               # 服务端问候
    {"type": "pong"}                                            # 对客户端 ping 的回应

客户端 → 服务端：

    {"type": "ping"}                                          # 回 pong
    {"type": "hello"}                                         # 重发 snapshot
    {"type": "command", "action": "start_read"}               # 开始盘点
    {"type": "command", "action": "stop_read"}                # 停止盘点
    {"type": "command", "action": "clear"}                    # 清空标签列表
    {"type": "command", "action": "write", "requestId": "..."} # 预留写命令（桥只转发）

指令由 `command_handler` 回调转交给桌面端执行；回调运行在事件循环线程，
调用方（如 GUI）需要自己切回主线程。
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, field

LOGGER = logging.getLogger("epc_ws_server")

PROTOCOL_VERSION = 1
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8765

# 允许前端下发的指令
COMMAND_START_READ = "start_read"
COMMAND_STOP_READ = "stop_read"
COMMAND_CLEAR = "clear"
# 2026-12-08 新增：预留写命令入口。桥只把整条 data（含 requestId）转给
# command_handler，由上层决定如何执行/回 not_implemented，桥本身不发 SDK 写消息。
COMMAND_WRITE = "write"
KNOWN_COMMANDS = (COMMAND_START_READ, COMMAND_STOP_READ, COMMAND_CLEAR, COMMAND_WRITE)

# 队列上限的默认值：内存有界，慢客户端不拖垮广播。
DEFAULT_PENDING_MAXSIZE = 1024
DEFAULT_CLIENT_MAXSIZE = 256
# 2026-12-08 新增：每客户端「已见集合」上限，长轮次内按 LRU 淘汰最旧 key。
DEFAULT_CLIENT_SEEN_MAXSIZE = 4096
TAG_KEY_SEP = "\x1f"


def _now() -> float:
    return time.time()


@dataclass
class _ClientState:
    """单个前端连接的发送队列、轮次与「已见过哪些标签」。

    isNew 必须按客户端算：全局的「已播报集合」会让后连上的前端
    永远收不到新 EPC，前端的扫码自动填表就失效了。

    2026-12-08 新增 `epoch`：该客户端当前所处的轮次。flusher 按队列顺序
    处理事件，低于 epoch 的旧轮标签直接丢弃，高于 epoch 则视为换轮并清空
    `seen`，从根上修掉「先全局清 seen 再回放」导致的误标 isNew。
    """

    queue: "asyncio.Queue"
    # 2026-12-08 修改（review 第 1 轮修复）：改为有上限 LRU（OrderedDict），
    # 长轮次内唯一 key 不会无界增长；淘汰最旧 key 后极晚重复上报可能再次标 isNew，
    # 这是有界内存换来的可接受代价。
    seen: "OrderedDict[str, None]" = field(default_factory=OrderedDict)
    seen_maxsize: int = DEFAULT_CLIENT_SEEN_MAXSIZE
    epoch: int = 0


class EpcWebSocketBridge:
    """线程安全的 WebSocket 广播桥。

    用法::

        bridge = EpcWebSocketBridge(port=8765, snapshot_provider=list_tags)
        bridge.start()                    # 阻塞到监听就绪
        bridge.publish_tag(record)        # 任意线程可调用
        ...
        bridge.stop()
    """

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        snapshot_provider: Callable[[], list[dict]] | None = None,
        status_provider: Callable[[], dict] | None = None,
        command_handler: Callable[[str, dict], None] | None = None,
        flush_interval: float = 0.25,
        pending_maxsize: int = DEFAULT_PENDING_MAXSIZE,
        client_maxsize: int = DEFAULT_CLIENT_MAXSIZE,
        client_seen_maxsize: int = DEFAULT_CLIENT_SEEN_MAXSIZE,
    ) -> None:
        self.host = host
        self.port = port
        self._snapshot_provider = snapshot_provider
        self._status_provider = status_provider
        self._command_handler = command_handler
        self._flush_interval = flush_interval
        # 2026-12-08 新增：有界队列，构造参数可覆盖便于测试。
        self.pending_maxsize = max(1, int(pending_maxsize))
        self.client_maxsize = max(1, int(client_maxsize))
        # 2026-12-08 新增（review 第 1 轮修复）：每客户端已见集合上限。
        self.client_seen_maxsize = max(1, int(client_seen_maxsize))

        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._ready = threading.Event()
        self._stopped = threading.Event()
        self._error: BaseException | None = None

        self._pending: asyncio.Queue | None = None  # 在事件循环线程内创建
        self._clients: dict[object, _ClientState] = {}
        self._client_count = 0
        self._lock = threading.Lock()
        self._stop_event: asyncio.Event | None = None
        # 桥当前轮次：publish_tag 缺 round 时用它补齐；begin_round 更新它。
        self._round = 0

    # ------------------------------------------------------------------ #
    # 生命周期
    # ------------------------------------------------------------------ #
    def start(self, timeout: float = 5.0) -> None:
        """启动服务并阻塞到监听就绪；失败时抛 RuntimeError。"""
        if self._thread is not None:
            return
        # 2026-12-08 修改（review 第 1 轮修复）：重置生命周期事件与错误，
        # 允许 stop() 之后用同一实例重新 start()。
        self._ready = threading.Event()
        self._stopped = threading.Event()
        self._error = None
        self._thread = threading.Thread(target=self._run, name="epc-ws", daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout):
            raise RuntimeError(f"WebSocket 服务启动超时（{self.host}:{self.port}）")
        if self._error is not None:
            raise RuntimeError(f"WebSocket 服务启动失败：{self._error}") from self._error

    def stop(self, timeout: float = 3.0) -> None:
        """停止服务并回收线程。"""
        loop = self._loop
        stop_event = self._stop_event
        if loop is not None and stop_event is not None and not loop.is_closed():
            try:
                loop.call_soon_threadsafe(stop_event.set)
            except RuntimeError:
                pass
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout)
        self._thread = None
        self._loop = None

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive() and not self._stopped.is_set()

    @property
    def client_count(self) -> int:
        with self._lock:
            return self._client_count

    @property
    def round_id(self) -> int:
        """桥当前轮次（begin_round 设置，publish_tag 缺 round 时使用）。"""
        return int(self._round)

    @property
    def pending_qsize(self) -> int:
        """待发送队列当前长度，便于测试断言队列有界。"""
        queue = self._pending
        return queue.qsize() if queue is not None else 0

    @property
    def url(self) -> str:
        """给前端用的连接地址（0.0.0.0 换成 127.0.0.1）。"""
        host = "127.0.0.1" if self.host in ("0.0.0.0", "::") else self.host
        return f"ws://{host}:{self.port}"

    # ------------------------------------------------------------------ #
    # 发布（任意线程可调用）
    # ------------------------------------------------------------------ #
    def publish_tag(self, tag: dict) -> None:
        """推送一条标签记录。字段见模块文档。

        2026-12-08 修改：新增 `round` 字段；调用方没给时用桥当前轮，
        保证每条 epc 事件都带轮次，前端可按轮清空。
        """
        round_id = tag.get("round")
        try:
            round_id = int(round_id) if round_id is not None else int(self._round)
        except (TypeError, ValueError):
            round_id = int(self._round)
        payload = {
            "type": "epc",
            "epc": str(tag.get("epc", "")),
            "pc": str(tag.get("pc", "") or ""),
            "antenna": int(tag.get("antenna", 0) or 0),
            "rssi": int(tag.get("rssi", 0) or 0),
            "tid": str(tag.get("tid", "") or ""),
            "round": round_id,
            "count": int(tag.get("count", 1) or 1),
            "firstSeen": float(tag.get("first_seen", 0) or 0),
            "lastSeen": float(tag.get("last_seen", 0) or 0),
        }
        if not payload["epc"]:
            return
        self._enqueue(payload)

    def begin_round(self, round_id: int) -> None:
        """切换轮次并向所有客户端投递一条换轮 clear 事件。

        2026-12-08 新增。桥只负责协议层：更新当前轮次，发
        `{"type": "clear", "reason": "round", "round": round_id}`；
        之后的 publish_tag 缺 round 时会自动补成新轮次。
        """
        try:
            self._round = int(round_id)
        except (TypeError, ValueError):
            return
        self._enqueue({"type": "clear", "reason": "round", "round": self._round})

    def publish_event(self, event_type: str, **fields) -> None:
        """推送一条自定义事件（status / clear / notice 等）。"""
        payload = {"type": event_type, **fields}
        self._enqueue(payload)

    def notify(self, level: str, message: str) -> None:
        """给前端推一条提示（info / warn / error）。"""
        self.publish_event("notice", level=level, message=message)

    def _enqueue(self, payload: dict) -> None:
        loop = self._loop
        if loop is None or loop.is_closed():
            return
        try:
            loop.call_soon_threadsafe(self._put_nowait, payload)
        except RuntimeError:
            pass  # 事件循环已关闭

    def _put_nowait(self, payload: dict) -> None:
        """在事件循环线程内投递消息；队列满时只淘汰最旧的 epc 帧。

        2026-12-08 修改（review 第 1 轮修复）：控制帧（clear/notice/pong/
        status/hello/snapshot）不参与淘汰，保证换轮 clear 与写命令拒绝不会被
        高码率标签帧挤掉；队列里没有 epc 时才退化为淘汰最旧帧并打警告。
        """
        queue = self._pending
        if queue is None:
            return
        self._put_priority(queue, payload)

    @staticmethod
    def _put_priority(queue: "asyncio.Queue", payload: dict) -> None:
        """向有界队列非阻塞投递；溢出时优先保留控制帧。"""
        try:
            queue.put_nowait(payload)
            return
        except asyncio.QueueFull:
            pass
        items: list[dict] = []
        while True:
            try:
                items.append(queue.get_nowait())
            except asyncio.QueueEmpty:
                break
        victim = next(
            (index for index, item in enumerate(items) if item.get("type") == "epc"),
            None,
        )
        if victim is None:
            LOGGER.warning("发送队列已满且没有 epc 帧可淘汰，退化为丢弃最旧控制帧")
            victim = 0
        items.pop(victim)
        for item in items:
            queue.put_nowait(item)
        queue.put_nowait(payload)

    # ------------------------------------------------------------------ #
    # 事件循环
    # ------------------------------------------------------------------ #
    def _run(self) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._loop = loop
        self._stop_event = asyncio.Event()
        try:
            loop.run_until_complete(self._serve())
        except Exception as ex:  # noqa: BLE001 - 记下来给 start() 抛
            self._error = ex
            self._ready.set()
        finally:
            try:
                loop.run_until_complete(loop.shutdown_asyncgens())
            except Exception:
                pass
            loop.close()
            self._stopped.set()

    async def _serve(self) -> None:
        from websockets.asyncio.server import serve

        self._pending = asyncio.Queue(maxsize=self.pending_maxsize)
        async with serve(self._handler, self.host, self.port, ping_interval=20, ping_timeout=20):
            self._ready.set()
            flusher = asyncio.create_task(self._flusher())
            try:
                await self._stop_event.wait()
            finally:
                flusher.cancel()
                try:
                    await flusher
                except asyncio.CancelledError:
                    pass

    async def _handler(self, connection) -> None:
        """处理一个前端连接。

        2026-12-08 修改：hello / snapshot / status 也入该客户端的 writer 队列，
        并且先注册再入队（同一事件循环线程内无 await，顺序不会被广播插入），
        hello 的 clients 数在注册后取 `len(self._clients)`，并发连接时不会重复
        或不准（review 第 1 轮修复）。
        """
        state = _ClientState(
            queue=asyncio.Queue(maxsize=self.client_maxsize),
            seen_maxsize=self.client_seen_maxsize,
        )
        sender = asyncio.create_task(self._writer(connection, state.queue))
        try:
            with self._lock:
                self._clients[connection] = state
                self._client_count = len(self._clients)
                clients_now = self._client_count
            self._queue_client(
                state,
                {
                    "type": "hello",
                    "version": PROTOCOL_VERSION,
                    "clients": clients_now,
                    "server": "mvp-reader",
                },
            )
            # snapshot 同步构建，使用桥当前轮；构建时把存量标签记进 seen。
            self._queue_snapshot(state)
            self._queue_status(state)
            async for message in connection:
                await self._handle_incoming(state, message)
        except Exception:
            pass  # 客户端异常断开，忽略
        finally:
            with self._lock:
                self._clients.pop(connection, None)
                self._client_count = len(self._clients)
            sender.cancel()
            try:
                await sender
            except (asyncio.CancelledError, Exception):
                pass

    async def _writer(self, connection, queue: asyncio.Queue) -> None:
        """把队列里的消息逐条发给某个客户端。"""
        while True:
            payload = await queue.get()
            try:
                await self._send_to(connection, payload)
            except Exception:
                return

    async def _send_to(self, connection, payload: dict) -> None:
        await connection.send(json.dumps(payload, ensure_ascii=False))

    def _queue_client(self, state: _ClientState, payload: dict) -> None:
        """往客户端队列投递一帧；满时只淘汰最旧 epc 帧，绝不阻塞广播。

        2026-12-08 新增：慢客户端不能拖垮广播，所以只做非阻塞 put。
        2026-12-08 修改（review 第 1 轮修复）：控制帧优先保留，clear/notice
        不会被标签洪峰挤掉。
        """
        self._put_priority(state.queue, payload)

    def _queue_snapshot(self, state: _ClientState) -> None:
        """构建并投递当前标签全量（同步 provider 调用）。

        2026-12-08 修改：每个标签带 tid 与 round，顶层带 round；
        存量标签不算「新」，但要记进该客户端的已见集合与 epoch。
        """
        tags: list[dict] = []
        if self._snapshot_provider is not None:
            try:
                tags = self._snapshot_provider() or []
            except Exception:
                tags = []
        round_id = int(self._round)
        items = []
        for tag in tags:
            epc = str(tag.get("epc", ""))
            if not epc:
                continue
            tid = str(tag.get("tid", "") or "")
            try:
                tag_round = int(tag.get("round", round_id) or 0)
            except (TypeError, ValueError):
                tag_round = round_id
            # 存量标签不算「新」，但要记进该客户端的已见集合
            self._seen_add(state, self._tag_key(epc, tid))
            items.append(
                {
                    "type": "epc",
                    "epc": epc,
                    "pc": str(tag.get("pc", "") or ""),
                    "antenna": int(tag.get("antenna", 0) or 0),
                    "rssi": int(tag.get("rssi", 0) or 0),
                    "tid": tid,
                    "round": tag_round,
                    "count": int(tag.get("count", 1) or 1),
                    "isNew": False,
                    "firstSeen": float(tag.get("first_seen", 0) or 0),
                    "lastSeen": float(tag.get("last_seen", 0) or 0),
                }
            )
        # snapshot 是当前轮的全量，客户端 epoch 不能落后于当前轮。
        state.epoch = max(state.epoch, round_id)
        self._queue_client(state, {"type": "snapshot", "round": round_id, "tags": items})

    def _queue_status(self, state: _ClientState) -> None:
        """把桌面端当前状态投递给某个客户端。"""
        status: dict = {}
        if self._status_provider is not None:
            try:
                status = self._status_provider() or {}
            except Exception:
                status = {}
        self._queue_client(state, {"type": "status", **status})

    async def _handle_incoming(self, state: _ClientState, message) -> None:
        """处理前端发来的消息：ping / hello / command。"""
        try:
            data = json.loads(message)
        except (TypeError, ValueError):
            return
        if not isinstance(data, dict):
            return
        kind = data.get("type")
        if kind == "ping":
            self._queue_client(state, {"type": "pong", "ts": _now()})
        elif kind == "hello":
            self._queue_snapshot(state)
        elif kind == "command":
            await self._handle_command(state, data)

    async def _handle_command(self, state: _ClientState, data: dict) -> None:
        """执行前端下发的指令。

        指令真正做什么由 command_handler 决定（桌面端 GUI 会去操作读写器）。
        这里只负责校验并把执行结果回给发起方。

        2026-12-08 修改：新增 write 命令；整条 data（含 requestId）原样转交
        command_handler，桥本身不构造任何 SDK 写消息。
        """
        action = str(data.get("action", "")).strip()
        if action not in KNOWN_COMMANDS:
            self._queue_client(
                state,
                {"type": "notice", "level": "error", "message": f"未知指令：{action or '(空)'}"},
            )
            return

        if self._command_handler is None:
            self._queue_client(
                state,
                {"type": "notice", "level": "error", "message": "桌面端不支持远程控制"},
            )
            return

        try:
            # 回调运行在事件循环线程；桌面端需要自己切回 UI 线程执行
            self._command_handler(action, data)
        except Exception as ex:  # noqa: BLE001 - 指令失败要回给前端
            self._queue_client(
                state,
                {"type": "notice", "level": "error", "message": f"执行失败：{ex}"},
            )

    @staticmethod
    def _tag_key(epc: str, tid: str) -> str:
        """去重键：TID 非空时用 epc + TID，否则只用 epc（2026-12-08 新增）。"""
        return epc + TAG_KEY_SEP + tid if tid else epc

    @staticmethod
    def _seen_add(state: _ClientState, key: str) -> None:
        """把 key 记进客户端已见集合，并按上限 LRU 淘汰最旧（2026-12-08 新增）。"""
        state.seen[key] = None
        state.seen.move_to_end(key)
        while len(state.seen) > state.seen_maxsize:
            state.seen.popitem(last=False)

    async def _flusher(self) -> None:
        """按队列顺序整理事件，再按客户端各自的轮次/isNew 下发。

        2026-12-08 重写：旧实现「先全局清 seen、再回放 merged」会把同批里
        的旧轮 EPC 误标 isNew。现在先按原始顺序构建批次（clear 会切断 EPC
        合并段），每个客户端再顺序消费：clear 清 seen/推进 epoch，低于
        epoch 的旧轮 EPC 丢弃，高于 epoch 则清空 seen 并推进 epoch。
        """
        pending = self._pending
        if pending is None:
            return
        while True:
            await asyncio.sleep(self._flush_interval)
            raw: list[dict] = []
            while not pending.empty():
                try:
                    raw.append(pending.get_nowait())
                except asyncio.QueueEmpty:
                    break
            if not raw:
                continue
            batch = self._build_batch(raw)
            if not batch:
                continue
            with self._lock:
                targets = list(self._clients.items())
            for _connection, state in targets:
                self._dispatch(state, batch)

    def _build_batch(self, raw: list[dict]) -> list[dict]:
        """把原始队列按顺序整理成批次，合并相邻的同 key EPC。

        clear / 其它事件会切断合并段，所以 EPC 合并既不会跨 clear，
        也不会改变事件与 clear 的先后位置。
        """
        batch: list[dict] = []
        segment: list[dict] = []
        index: dict[tuple[int, str, str], int] = {}

        def flush_segment() -> None:
            batch.extend(segment)
            segment.clear()
            index.clear()

        for payload in raw:
            kind = payload.get("type")
            if kind != "epc":
                flush_segment()
                batch.append(payload)
                continue
            epc = str(payload.get("epc", ""))
            if not epc:
                continue
            tid = str(payload.get("tid", "") or "")
            try:
                round_id = int(payload.get("round", self._round) or 0)
            except (TypeError, ValueError):
                round_id = int(self._round)
            normalized = {**payload, "round": round_id, "tid": tid}
            key = (round_id, epc, tid)
            position = index.get(key)
            if position is None:
                index[key] = len(segment)
                segment.append(normalized)
            else:
                # 同一 key 的重复上报：保留最新状态（计数取最新值）
                previous = segment[position]
                for field_name in ("count", "rssi", "antenna", "lastSeen"):
                    if field_name in normalized:
                        previous[field_name] = normalized[field_name]
        flush_segment()
        return batch

    def _dispatch(self, state: _ClientState, batch: list[dict]) -> None:
        """把整理好的批次按顺序应用到某个客户端。

        2026-12-08 修改（review 第 1 轮修复）：
        · epoch 单调推进：`max(state.epoch, round)`，绝不回退；
        · 带 round 的 clear 在 `round <= state.epoch` 时跳过（snapshot 已覆盖该轮，
          避免 snapshot 之后又把新表格清掉）；
        · 收到高于 epoch 的 epc 时，先给该客户端补一条 clear(reason="round")，
          即使控制帧曾因队列溢出丢失，前端也不会残留旧轮表格。
        """
        for payload in batch:
            kind = payload.get("type")
            if kind == "clear":
                round_field = payload.get("round")
                if round_field is not None:
                    try:
                        clear_round = int(round_field)
                    except (TypeError, ValueError):
                        clear_round = None
                    if clear_round is not None:
                        if clear_round <= state.epoch:
                            # snapshot 已覆盖该轮：跳过重复 clear，避免清掉新表。
                            continue
                        state.seen.clear()
                        state.epoch = max(state.epoch, clear_round)
                        self._queue_client(state, payload)
                        continue
                # 手动 clear（无 round）：清已见集合并照常投递。
                state.seen.clear()
                self._queue_client(state, payload)
            elif kind == "epc":
                epc = str(payload.get("epc", ""))
                tid = str(payload.get("tid", "") or "")
                try:
                    round_id = int(payload.get("round", self._round) or 0)
                except (TypeError, ValueError):
                    round_id = int(self._round)
                if round_id < state.epoch:
                    # 旧轮残留事件：该客户端已经换轮，直接丢弃
                    continue
                if round_id > state.epoch:
                    # 客户端先看到新一轮数据：视为隐式换轮，先补 clear 再发该 epc。
                    state.seen.clear()
                    state.epoch = max(state.epoch, round_id)
                    self._queue_client(
                        state,
                        {"type": "clear", "reason": "round", "round": round_id},
                    )
                key = self._tag_key(epc, tid)
                # isNew 按客户端算：这个客户端本轮第一次见到该 key
                is_new = key not in state.seen
                self._seen_add(state, key)
                self._queue_client(state, {**payload, "isNew": is_new})
            else:
                self._queue_client(state, payload)
