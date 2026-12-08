#!/usr/bin/env python3
"""验证桌面端 GUI 与 WebSocket 推送的联动（离屏，不需要显示器）。

    uv run python tests/test_gui_ws.py

覆盖：GUI 起推送桥 → 假读写器上报 → WebSocket 客户端收到去重后的 EPC
→ 清空列表 → 前端收到 clear 事件。

Qt 事件循环必须在主线程跑，WebSocket 客户端放到独立线程，
两者用共享列表 + 轮询同步。
"""

from __future__ import annotations

import os
import queue
import sys
import threading
import time

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.join(ROOT, "tests"))

import fake_reader  # noqa: E402

FAILED: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -> {detail}" if detail else ""))
    if not ok:
        FAILED.append(name)


def wait_until(app, predicate, timeout: float = 6.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        app.processEvents()
        if predicate():
            return True
        time.sleep(0.02)
    app.processEvents()
    return predicate()


class WsClient:
    """后台线程里的 WebSocket 客户端，收到什么往 messages 里塞什么。"""

    def __init__(self, url: str) -> None:
        self.url = url
        self.messages: list[dict] = []
        self._lock = threading.Lock()
        self._ready = threading.Event()
        self._stop = threading.Event()
        self._outbox: "queue.Queue[dict]" = queue.Queue()
        self._thread = threading.Thread(target=self._run, name="ws-client", daemon=True)

    def start(self) -> None:
        self._thread.start()
        self._ready.wait(5)

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=3)

    def send(self, payload: dict) -> None:
        """发给桌面端一条消息（用于下发指令）。"""
        self._outbox.put(payload)

    def _run(self) -> None:
        import asyncio

        import json

        from websockets.asyncio.client import connect

        async def main() -> None:
            async with connect(self.url) as ws:
                self._ready.set()
                while not self._stop.is_set():
                    # 先把要发的指令发出去
                    try:
                        payload = self._outbox.get_nowait()
                    except queue.Empty:
                        payload = None
                    if payload is not None:
                        await ws.send(json.dumps(payload))
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=0.1)
                    except asyncio.TimeoutError:
                        continue
                    except Exception:
                        break
                    try:
                        msg = json.loads(raw)
                    except ValueError:
                        continue
                    with self._lock:
                        self.messages.append(msg)

        try:
            asyncio.run(main())
        except Exception:
            self._ready.set()

    def snapshot(self) -> list[dict]:
        with self._lock:
            return list(self.messages)

    def wait_for(self, predicate, timeout: float = 6.0, pump=None) -> list[dict]:
        """等到条件满足为止。

        pump 是可选的回调（通常是 app.processEvents）：
        桌面端把指令从 WS 线程排到 Qt 主线程执行，等待期间必须泵事件循环，
        否则指令永远不会被处理。
        """
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            msgs = self.snapshot()
            if predicate(msgs):
                return msgs
            if pump is not None:
                pump()
            time.sleep(0.05)
        return self.snapshot()


def main() -> int:
    from PyQt6.QtWidgets import QApplication

    import reader_gui

    restore = fake_reader.install()
    fake_reader.STATE["epc_repeat"] = 3
    app = QApplication.instance() or QApplication([])
    window = reader_gui.MainWindow(ws_port=8797)
    window.show()

    bridge = window._ws_bridge
    check("GUI 已启动推送桥", bridge is not None and bridge.running, str(bridge))

    client = WsClient(bridge.url if bridge else "ws://127.0.0.1:8797")
    client.start()

    try:
        msgs = client.wait_for(
            lambda m: any(x.get("type") == "hello" for x in m), timeout=5, pump=app.processEvents
        )
        check(
            "前端收到 hello",
            any(m.get("type") == "hello" for m in msgs),
            str([m.get("type") for m in msgs]),
        )

        # ---- 连接假读写器并开始读取（同一张卡上报 3 次）---- #
        check(
            "枚举到假读写器接口",
            wait_until(app, lambda: window.device_combo.count() == 2),
            str(window.device_combo.count()),
        )
        window.connect_btn.click()
        check(
            "连接成功",
            wait_until(app, lambda: window.backend.connected and window.start_btn.isEnabled()),
            window.backend.target,
        )

        window.start_btn.click()
        check(
            "读取已启动",
            wait_until(app, lambda: window._reading and window.backend.store.total_reads >= 3),
            str(window.backend.store.total_reads),
        )
        check(
            "桌面端去重后只有 1 张",
            window.backend.store.unique_count == 1,
            str(window.backend.store.unique_count),
        )

        msgs = client.wait_for(
            lambda m: any(x.get("type") == "epc" for x in m), timeout=6, pump=app.processEvents
        )
        epcs = [m for m in msgs if m.get("type") == "epc"]
        check("前端收到 EPC 事件", len(epcs) >= 1, str(len(epcs)))
        if epcs:
            ev = epcs[0]
            check(
                "EPC 与假读写器一致",
                ev.get("epc") == fake_reader.FAKE_TAG["epc"].upper(),
                str(ev.get("epc")),
            )
            check(
                "同一张卡只推 1 条（主机侧已去重）",
                len({e.get("epc") for e in epcs}) == 1,
                str(len(epcs)),
            )
            check("带 isNew 标记", "isNew" in ev, str(sorted(ev.keys())))
            check("带读取次数", ev.get("count", 0) >= 1, str(ev.get("count")))

        window.stop_btn.click()
        wait_until(app, lambda: not window._reading and window._busy == 0)

        # ---- 清空列表 → 前端收到 clear ---- #
        before = len(client.snapshot())
        window.clear_btn.click()
        msgs = client.wait_for(
            lambda m: any(x.get("type") == "clear" for x in m), timeout=5, pump=app.processEvents
        )
        check(
            "清空后前端收到 clear",
            any(m.get("type") == "clear" for m in msgs),
            str([m.get("type") for m in msgs[before:]]),
        )

        # ---- 前端下发 start_read：桌面端应真的开始盘点 ---- #
        window.stop_btn.click()
        wait_until(app, lambda: not window._reading and window._busy == 0)
        client.send({"type": "command", "action": "start_read"})
        check(
            "前端指令让桌面端开始读取",
            wait_until(app, lambda: window._reading and window.backend.store.total_reads > 0),
            f"reading={window._reading} reads={window.backend.store.total_reads}",
        )
        msgs = client.wait_for(
            lambda m: any(x.get("type") == "status" and x.get("reading") for x in m),
            timeout=5,
            pump=app.processEvents,
        )
        check(
            "前端收到 reading=true 的状态",
            any(m.get("type") == "status" and m.get("reading") for m in msgs),
            str([m for m in msgs if m.get("type") == "status"][-2:]),
        )

        # ---- 前端下发 stop_read：桌面端应真的停止 ---- #
        client.send({"type": "command", "action": "stop_read"})
        check(
            "前端指令让桌面端停止读取",
            wait_until(app, lambda: not window._reading and window.backend.is_reading is False),
            f"reading={window._reading}",
        )
        msgs = client.wait_for(
            lambda m: any(x.get("type") == "status" and not x.get("reading") for x in m),
            timeout=5,
            pump=app.processEvents,
        )
        check(
            "前端收到 reading=false 的状态",
            any(m.get("type") == "status" and m.get("reading") is False for m in msgs),
            str([m for m in msgs if m.get("type") == "status"][-2:]),
        )

        # ---- 前端下发 clear：桌面端应清空列表 ---- #
        client.send({"type": "command", "action": "clear"})
        check(
            "前端指令让桌面端清空列表",
            wait_until(app, lambda: window.backend.store.unique_count == 0),
            str(window.backend.store.unique_count),
        )

        # ---- 未连接读写器时，远程开始要给出错误提示而不是静默 ---- #
        window.disconnect_btn.click()
        wait_until(app, lambda: not window.backend.connected and window._busy == 0)
        client.send({"type": "command", "action": "start_read"})
        msgs = client.wait_for(
            lambda m: any(x.get("type") == "notice" for x in m), timeout=5, pump=app.processEvents
        )
        check(
            "未连接时远程开始给出错误提示",
            any(m.get("type") == "notice" and m.get("level") == "error" for m in msgs),
            str([m for m in msgs if m.get("type") == "notice"][-2:]),
        )
    finally:
        client.stop()
        window.close()
        app.processEvents()
        restore()
        fake_reader.STATE["epc_repeat"] = 1

    print("=" * 60)
    if FAILED:
        print(f"FAILED ({len(FAILED)}): " + ", ".join(FAILED))
        return 1
    print("ALL PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
