"""把去重后的 EPC 通过 WebSocket 推给网页前端。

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
这里按 EPC 合并成一条（带最新计数 / RSSI），避免把前端刷爆。

消息格式（JSON 文本帧）：

    {"type": "epc", "epc": "E200...", "pc": "3000", "antenna": 1, "rssi": 72,
     "tid": "E280...", "count": 3, "isNew": true,
     "firstSeen": 1730000000.1, "lastSeen": 1730000001.4}

    {"type": "snapshot", "tags": [ ...同上的 epc 结构... ]}   # 新客户端连上时的全量
    {"type": "status", "reading": true, "connected": true,
     "totalReads": 12, "unique": 3}                          # 桌面端当前状态
    {"type": "notice", "level": "error", "message": "..."}    # 指令执行结果
    {"type": "clear"}                                          # 桌面端清空了列表
    {"type": "hello", "version": 1, "clients": 2}              # 服务端问候
    {"type": "pong"}                                           # 对客户端 ping 的回应

客户端 → 服务端：

    {"type": "ping"}                                          # 回 pong
    {"type": "hello"}                                         # 重发 snapshot
    {"type": "command", "action": "start_read"}               # 开始盘点
    {"type": "command", "action": "stop_read"}                # 停止盘点
    {"type": "command", "action": "clear"}                    # 清空标签列表

指令由 `command_handler` 回调转交给桌面端执行；回调运行在事件循环线程，
调用方（如 GUI）需要自己切回主线程。
"""

from __future__ import annotations

import asyncio
import json
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field

PROTOCOL_VERSION = 1
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8765

# 允许前端下发的指令
COMMAND_START_READ = "start_read"
COMMAND_STOP_READ = "stop_read"
COMMAND_CLEAR = "clear"
KNOWN_COMMANDS = (COMMAND_START_READ, COMMAND_STOP_READ, COMMAND_CLEAR)


def _now() -> float:
    return time.time()


@dataclass
class _ClientState:
    """单个前端连接的发送队列与「已见过哪些 EPC」。

    isNew 必须按客户端算：全局的「已播报集合」会让后连上的前端
    永远收不到新 EPC，前端的扫码自动填表就失效了。
    """

    queue: "asyncio.Queue"
    seen: set[str] = field(default_factory=set)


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
    ) -> None:
        self.host = host
        self.port = port
        self._snapshot_provider = snapshot_provider
        self._status_provider = status_provider
        self._command_handler = command_handler
        self._flush_interval = flush_interval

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

    # ------------------------------------------------------------------ #
    # 生命周期
    # ------------------------------------------------------------------ #
    def start(self, timeout: float = 5.0) -> None:
        """启动服务并阻塞到监听就绪；失败时抛 RuntimeError。"""
        if self._thread is not None:
            return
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
    def url(self) -> str:
        """给前端用的连接地址（0.0.0.0 换成 127.0.0.1）。"""
        host = "127.0.0.1" if self.host in ("0.0.0.0", "::") else self.host
        return f"ws://{host}:{self.port}"

    # ------------------------------------------------------------------ #
    # 发布（任意线程可调用）
    # ------------------------------------------------------------------ #
    def publish_tag(self, tag: dict) -> None:
        """推送一条标签记录。字段见模块文档。"""
        payload = {
            "type": "epc",
            "epc": str(tag.get("epc", "")),
            "pc": str(tag.get("pc", "") or ""),
            "antenna": int(tag.get("antenna", 0) or 0),
            "rssi": int(tag.get("rssi", 0) or 0),
            "tid": str(tag.get("tid", "") or ""),
            "count": int(tag.get("count", 1) or 1),
            "firstSeen": float(tag.get("first_seen", 0) or 0),
            "lastSeen": float(tag.get("last_seen", 0) or 0),
        }
        if not payload["epc"]:
            return
        self._enqueue(payload)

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
        """在事件循环线程内投递消息。"""
        queue = self._pending
        if queue is not None:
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

        self._pending = asyncio.Queue()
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
        """处理一个前端连接。"""
        state = _ClientState(queue=asyncio.Queue())
        with self._lock:
            self._clients[connection] = state
            self._client_count = len(self._clients)
        sender = asyncio.create_task(self._writer(connection, state.queue))
        try:
            await self._send_to(
                connection,
                {
                    "type": "hello",
                    "version": PROTOCOL_VERSION,
                    "clients": self.client_count,
                    "server": "mvp-reader",
                },
            )
            await self._send_snapshot(connection, state)
            await self._send_status(connection)
            async for message in connection:
                await self._handle_incoming(connection, state, message)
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

    async def _send_snapshot(self, connection, state: _ClientState) -> None:
        """新客户端连上时补一份当前标签全量。"""
        tags: list[dict] = []
        if self._snapshot_provider is not None:
            try:
                tags = self._snapshot_provider() or []
            except Exception:
                tags = []
        items = []
        for tag in tags:
            epc = str(tag.get("epc", ""))
            if not epc:
                continue
            # 存量标签不算「新」，但要记进该客户端的已见集合
            state.seen.add(epc)
            items.append(
                {
                    "type": "epc",
                    "epc": epc,
                    "pc": str(tag.get("pc", "") or ""),
                    "antenna": int(tag.get("antenna", 0) or 0),
                    "rssi": int(tag.get("rssi", 0) or 0),
                    "tid": str(tag.get("tid", "") or ""),
                    "count": int(tag.get("count", 1) or 1),
                    "isNew": False,
                    "firstSeen": float(tag.get("first_seen", 0) or 0),
                    "lastSeen": float(tag.get("last_seen", 0) or 0),
                }
            )
        await self._send_to(connection, {"type": "snapshot", "tags": items})

    async def _send_status(self, connection) -> None:
        """把桌面端当前状态发给某个客户端。"""
        status: dict = {}
        if self._status_provider is not None:
            try:
                status = self._status_provider() or {}
            except Exception:
                status = {}
        await self._send_to(connection, {"type": "status", **status})

    async def _handle_incoming(self, connection, state: _ClientState, message) -> None:
        """处理前端发来的消息：ping / hello / command。"""
        try:
            data = json.loads(message)
        except (TypeError, ValueError):
            return
        if not isinstance(data, dict):
            return
        kind = data.get("type")
        if kind == "ping":
            await self._send_to(connection, {"type": "pong", "ts": _now()})
        elif kind == "hello":
            await self._send_snapshot(connection, state)
        elif kind == "command":
            await self._handle_command(connection, state, data)

    async def _handle_command(self, connection, state: _ClientState, data: dict) -> None:
        """执行前端下发的指令。

        指令真正做什么由 command_handler 决定（桌面端 GUI 会去操作读写器）。
        这里只负责校验并把执行结果回给发起方。
        """
        action = str(data.get("action", "")).strip()
        if action not in KNOWN_COMMANDS:
            await self._send_to(
                connection,
                {"type": "notice", "level": "error", "message": f"未知指令：{action or '(空)'}"},
            )
            return

        if self._command_handler is None:
            await self._send_to(
                connection,
                {"type": "notice", "level": "error", "message": "桌面端不支持远程控制"},
            )
            return

        try:
            # 回调运行在事件循环线程；桌面端需要自己切回 UI 线程执行
            self._command_handler(action, data)
        except Exception as ex:  # noqa: BLE001 - 指令失败要回给前端
            await self._send_to(
                connection,
                {"type": "notice", "level": "error", "message": f"执行失败：{ex}"},
            )

    async def _flusher(self) -> None:
        """把待发消息按 EPC 合并后批量下发。"""
        pending = self._pending
        if pending is None:
            return
        while True:
            await asyncio.sleep(self._flush_interval)
            merged: dict[str, dict] = {}
            others: list[dict] = []
            cleared = False
            while not pending.empty():
                payload = pending.get_nowait()
                if payload.get("type") == "clear":
                    cleared = True
                    others.append(payload)
                    continue
                if payload.get("type") != "epc":
                    others.append(payload)
                    continue
                epc = payload.get("epc", "")
                if not epc:
                    continue
                previous = merged.get(epc)
                if previous is None:
                    merged[epc] = payload
                else:
                    # 同一 EPC 的重复上报：保留最新状态，累加计数
                    previous["count"] = payload.get("count", previous.get("count", 1))
                    previous["rssi"] = payload.get("rssi", previous.get("rssi", 0))
                    previous["antenna"] = payload.get("antenna", previous.get("antenna", 0))
                    previous["lastSeen"] = payload.get("lastSeen", previous.get("lastSeen", 0))
            if not merged and not others:
                continue
            with self._lock:
                targets = list(self._clients.items())
            for _connection, state in targets:
                if cleared:
                    # 桌面端清空列表后，重新读到的卡又算「新卡」
                    state.seen.clear()
                for payload in others:
                    state.queue.put_nowait(payload)
                for epc, payload in merged.items():
                    # isNew 按客户端算：这个客户端第一次见到这张卡
                    is_new = epc not in state.seen
                    state.seen.add(epc)
                    state.queue.put_nowait({**payload, "isNew": is_new})
