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
    window = reader_gui.MainWindow(ws_port=8795)
    window.show()

    bridge = window._ws_bridge
    check("GUI 已启动推送桥", bridge is not None and bridge.running, str(bridge))

    client = WsClient(bridge.url if bridge else "ws://127.0.0.1:8795")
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

        # ---- 换轮：前端应先收到 clear(reason=round)，再收到本轮 epc ---- #
        msgs = client.wait_for(
            lambda m: any(x.get("type") == "clear" and x.get("reason") == "round" for x in m)
            and any(x.get("type") == "epc" for x in m),
            timeout=6,
            pump=app.processEvents,
        )
        round_clear_indexes = [
            i for i, x in enumerate(msgs) if x.get("type") == "clear" and x.get("reason") == "round"
        ]
        check(
            "换轮时前端收到 clear(reason=round)",
            bool(round_clear_indexes),
            str([x for x in msgs if x.get("type") == "clear"]),
        )
        if round_clear_indexes:
            clear_index = round_clear_indexes[0]
            round_id = msgs[clear_index].get("round")
            check("换轮 clear 带 round", isinstance(round_id, int) and round_id >= 1, str(round_id))
            check(
                "本轮 epc 都排在换轮 clear 之后",
                any(
                    i > clear_index
                    and x.get("type") == "epc"
                    and x.get("round") == round_id
                    for i, x in enumerate(msgs)
                ),
                str([x.get("round") for x in msgs if x.get("type") == "epc"]),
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
            check(
                "EPC 事件带 TID",
                ev.get("tid") == fake_reader.FAKE_TAG["tid"].upper(),
                str(ev.get("tid")),
            )
            check(
                "EPC 事件带轮次 round",
                isinstance(ev.get("round"), int) and ev.get("round") >= 1,
                str(ev.get("round")),
            )

        # ---- status 事件带 round 字段，供前端按轮展示 ---- #
        msgs = client.wait_for(
            lambda m: any(
                x.get("type") == "status" and x.get("reading") and "round" in x for x in m
            ),
            timeout=5,
            pump=app.processEvents,
        )
        check(
            "status 带 round 字段",
            any(
                x.get("type") == "status"
                and x.get("reading")
                and "round" in x
                and x.get("round") >= 1
                for x in msgs
            ),
            str([x for x in msgs if x.get("type") == "status"][-2:]),
        )

        # ---- 混合 TID 端到端：同一 EPC 先无 TID、后有 TID 只占一行 ----
        # 2026-12-08 新增（review 第 2 轮修复）：展示层（GUI 表格 / 网页 tags /
        # WS 事件）一律按 EPC 建键，TID 只是可更新字段，不拆行、不重复 isNew。
        window.clear_btn.click()
        wait_until(
            app,
            lambda: window.table.rowCount() == 0 and window.backend.store.unique_count == 0,
        )
        mixed_epc = "E200MIXTID00000000000001"
        mixed_tid = "E2806894000000000000000B"
        window.backend._handle_epc(fake_reader.make_epc_info(epc=mixed_epc, tid=""))
        check(
            "混合 TID：先无 TID 时 GUI 表格只 1 行",
            wait_until(app, lambda: window.table.rowCount() == 1),
            f"rows={window.table.rowCount()}",
        )
        check(
            "混合 TID：store 只有 1 张",
            window.backend.store.unique_count == 1,
            str(window.backend.store.unique_count),
        )
        msgs = client.wait_for(
            lambda m: any(x.get("type") == "epc" and x.get("epc") == mixed_epc for x in m),
            timeout=5,
            pump=app.processEvents,
        )
        first_events = [
            x for x in msgs if x.get("type") == "epc" and x.get("epc") == mixed_epc
        ]
        check(
            "混合 TID：首条 epc 标记 isNew",
            bool(first_events) and first_events[-1].get("isNew") is True,
            str(first_events[-1:]),
        )

        before_second = len(client.snapshot())
        window.backend._handle_epc(fake_reader.make_epc_info(epc=mixed_epc, tid=mixed_tid))
        check(
            "混合 TID：TID 到达后仍只 1 行且 TID 单元格已更新",
            wait_until(
                app,
                lambda: window.table.rowCount() == 1
                and window.table.item(0, 5).text() == mixed_tid,
            ),
            f"rows={window.table.rowCount()}",
        )
        check(
            "混合 TID：store 仍只有 1 张",
            window.backend.store.unique_count == 1,
            str(window.backend.store.unique_count),
        )
        msgs = client.wait_for(
            lambda m: any(
                x.get("type") == "epc"
                and x.get("epc") == mixed_epc
                and x.get("tid") == mixed_tid
                for x in m[before_second:]
            ),
            timeout=5,
            pump=app.processEvents,
        )
        second_events = [
            x
            for x in msgs[before_second:]
            if x.get("type") == "epc" and x.get("epc") == mixed_epc
        ]
        check(
            "混合 TID：TID 补上后同 EPC 不再标 isNew",
            bool(second_events) and second_events[-1].get("isNew") is False,
            str(second_events[-1:]),
        )

        window.stop_btn.click()
        wait_until(app, lambda: not window._reading and window._busy == 0)
        before = len(client.snapshot())
        clears_before = sum(
            1 for x in client.snapshot() if x.get("type") == "clear"
        )
        window.clear_btn.click()
        msgs = client.wait_for(
            lambda m: sum(1 for x in m if x.get("type") == "clear") > clears_before,
            timeout=5,
            pump=app.processEvents,
        )
        new_clears = [x for x in msgs[before:] if x.get("type") == "clear"]
        check(
            "清空后前端收到手动 clear",
            len(new_clears) >= 1,
            str([x.get("type") for x in msgs[before:]]),
        )
        check(
            "手动 clear 不带轮次 reason",
            all(x.get("reason") != "round" for x in new_clears),
            str(new_clears),
        )

        # ---- 预留写命令：参数合法也一律拒绝，并回显 requestId（2026-12-08） ---- #
        write_payload = {
            "type": "command",
            "action": "write",
            "requestId": "r-test",
            "area": 1,
            "start": 1,
            "data": "3000" + fake_reader.FAKE_TAG["epc"],
        }
        client.send(write_payload)
        msgs = client.wait_for(
            lambda m: any(
                x.get("type") == "notice" and x.get("requestId") == "r-test" for x in m
            ),
            timeout=5,
            pump=app.processEvents,
        )
        write_notices = [
            x
            for x in msgs
            if x.get("type") == "notice" and x.get("requestId") == "r-test"
        ]
        check(
            "write 命令被拒绝且 code=not_implemented",
            bool(write_notices) and write_notices[-1].get("code") == "not_implemented",
            str(write_notices[-1:]),
        )
        check(
            "拒绝提示回显 requestId",
            bool(write_notices) and write_notices[-1].get("requestId") == "r-test",
            str(write_notices[-1:]),
        )
        check(
            "拒绝提示级别为 warn",
            bool(write_notices) and write_notices[-1].get("level") == "warn",
            str(write_notices[-1:]),
        )

        # 2026-12-08 新增（review 第 1 轮修复）：校验失败也走结构化 notice，
        # 带 code=invalid_write 与 requestId。
        client.send(
            {
                "type": "command",
                "action": "write",
                "requestId": "r-bad",
                "area": 9,
                "start": 1,
                "data": "3000",
            }
        )
        msgs = client.wait_for(
            lambda m: any(
                x.get("type") == "notice" and x.get("requestId") == "r-bad" for x in m
            ),
            timeout=5,
            pump=app.processEvents,
        )
        bad_notices = [
            x
            for x in msgs
            if x.get("type") == "notice" and x.get("requestId") == "r-bad"
        ]
        check(
            "非法 write 回 code=invalid_write",
            bool(bad_notices) and bad_notices[-1].get("code") == "invalid_write",
            str(bad_notices[-1:]),
        )
        check(
            "非法 write 回显 requestId",
            bool(bad_notices) and bad_notices[-1].get("requestId") == "r-bad",
            str(bad_notices[-1:]),
        )
        check(
            "非法 write 提示级别为 error",
            bool(bad_notices) and bad_notices[-1].get("level") == "error",
            str(bad_notices[-1:]),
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

        # ---- 启动窗口内的网页 start_read 不重复下发 ----
        # 2026-12-08 新增（review 第 2 轮修复）：_busy>0 时只提示「正在启动」，
        # 不重开轮、不重复清表（对应 start_inventory 最长 3 秒的窗口）。
        round_before_busy = window.backend.store.round_id
        notices_before_busy = sum(
            1 for x in client.snapshot() if x.get("type") == "notice"
        )
        window._busy += 1
        window._ws_start_reading()
        window._busy -= 1
        msgs = client.wait_for(
            lambda m: sum(1 for x in m if x.get("type") == "notice") > notices_before_busy,
            timeout=5,
            pump=app.processEvents,
        )
        new_notices = [x for x in msgs if x.get("type") == "notice"][notices_before_busy:]
        check(
            "启动窗口内重复 start 只提示正在启动",
            any("正在启动" in x.get("message", "") for x in new_notices),
            str(new_notices),
        )
        check(
            "启动窗口内重复 start 未重开轮",
            window.backend.store.round_id == round_before_busy
            and not window.backend.is_reading,
            f"round={window.backend.store.round_id} reading={window.backend.is_reading}",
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
        notices_before = sum(
            1 for x in client.snapshot() if x.get("type") == "notice"
        )
        client.send({"type": "command", "action": "start_read"})
        msgs = client.wait_for(
            lambda m: sum(1 for x in m if x.get("type") == "notice") > notices_before,
            timeout=5,
            pump=app.processEvents,
        )
        new_notices = [x for x in msgs if x.get("type") == "notice"][notices_before:]
        check(
            "未连接时远程开始给出错误提示",
            any(x.get("level") == "error" for x in new_notices),
            str(new_notices),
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
