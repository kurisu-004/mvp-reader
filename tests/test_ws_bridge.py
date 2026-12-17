#!/usr/bin/env python3
"""验证 WebSocket 推送桥：去重合并、snapshot、status、clear、多客户端广播。

    uv run python tests/test_ws_bridge.py

不需要读写器硬件，也不依赖 GUI。

等待方式（2026-12-09 修正）：不再用「发完消息固定睡一小段时间就认为窗口
过去了」。等待一律有界轮询（collect_until / wait_for_condition）：等到
期望条件成立或超时；需要「同一批」的重复上报用 run_in_bridge_loop 放进
桥自己的事件循环里连续发布，flush 只可能落在整批之后，合并语义才可测。
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "src"))

from epc_ws_server import EpcWebSocketBridge  # noqa: E402

FAILED: list[str] = []

# 单个条件的等待上限：机器高负载时 flush 定时器可能迟到几百毫秒，留足余量。
WAIT_TIMEOUT = 10.0
# 条件满足后再收一小段「静默期」，确认之后没有多余消息（合并类断言要用）。
QUIET_PERIOD = 0.8


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -> {detail}" if detail else ""))
    if not ok:
        FAILED.append(name)


def epc_events(messages: list[dict]) -> list[dict]:
    return [m for m in messages if m.get("type") == "epc"]


async def collect(ws, seconds: float = 1.5) -> list[dict]:
    """在给定时长内收下所有消息。"""
    out: list[dict] = []
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=max(0.05, deadline - time.monotonic()))
        except asyncio.TimeoutError:
            break
        except Exception:
            break
        try:
            out.append(json.loads(raw))
        except ValueError:
            continue
    return out


async def collect_until(
    ws,
    predicate,
    timeout: float = WAIT_TIMEOUT,
    settle: float = QUIET_PERIOD,
) -> tuple[list[dict], bool]:
    """有界轮询：一直收消息，直到 predicate(累计消息) 成立。

    返回 (累计消息, 条件是否成立)。条件成立后还会再收 settle 秒的静默期，
    用来确认之后没有多余消息（合并类断言需要）；超时返回 (已收消息, False)。
    """
    deadline = time.monotonic() + timeout
    messages: list[dict] = []
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return messages, False
        messages.extend(await collect(ws, min(0.2, remaining)))
        if predicate(messages):
            if settle > 0:
                settle_deadline = time.monotonic() + settle
                while time.monotonic() < settle_deadline:
                    messages.extend(await collect(ws, settle_deadline - time.monotonic()))
            return messages, True


async def wait_for_condition(predicate, timeout: float = WAIT_TIMEOUT) -> bool:
    """有界轮询一个本地条件（例如命令是否已到达 handler）。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.02)
    return bool(predicate())


async def run_in_bridge_loop(bridge, actions) -> None:
    """把若干动作放进桥自己的事件循环里连续执行（中途不让出控制权）。

    桥跑在独立线程的独立事件循环里，flush 定时器可能正好落在两次 publish
    之间，于是「同一轮同一 key 的重复上报」被拆成两批，合并结果不确定。
    放进桥的事件循环里连续执行，flush 只可能发生在整批之后。
    """
    loop = getattr(bridge, "_loop", None)
    if loop is None:
        raise RuntimeError("桥尚未启动，无法在桥的事件循环里执行动作")
    main_loop = asyncio.get_running_loop()
    done = asyncio.Event()

    def _run() -> None:
        try:
            for action in actions:
                action()
        finally:
            main_loop.call_soon_threadsafe(done.set)

    loop.call_soon_threadsafe(_run)
    try:
        await asyncio.wait_for(done.wait(), timeout=WAIT_TIMEOUT)
    except asyncio.TimeoutError:
        raise RuntimeError(f"桥的事件循环在 {WAIT_TIMEOUT}s 内没有执行完动作") from None


def tag(epc: str, count: int = 1, rssi: int = 70) -> dict:
    return {
        "epc": epc,
        "pc": "3000",
        "antenna": 1,
        "rssi": rssi,
        "tid": "E2806894000000000000000A",
        "count": count,
        "first_seen": time.time(),
        "last_seen": time.time(),
    }


async def scenario() -> None:
    from websockets.asyncio.client import connect

    bridge = EpcWebSocketBridge(host="127.0.0.1", port=8799, flush_interval=0.1)
    bridge.start()
    check("桥启动成功", bridge.running, bridge.url)

    try:
        # ---- 1. 客户端连上，收到 hello + snapshot + status ---- #
        async with connect(bridge.url) as ws:
            first, _ = await collect_until(
                ws,
                lambda ms: {"hello", "snapshot", "status"} <= {m.get("type") for m in ms},
                settle=0.0,
            )
            kinds = [m.get("type") for m in first]
            check("收到 hello", "hello" in kinds, str(kinds))
            check("收到 snapshot", "snapshot" in kinds, str(kinds))
            check("收到 status", "status" in kinds, str(kinds))
            snap = next((m for m in first if m.get("type") == "snapshot"), {})
            check("snapshot 带 tags 字段", "tags" in snap, str(snap.keys()))
            check("snapshot 顶层带 round", isinstance(snap.get("round"), int), str(snap.get("round")))

            # ---- 2. 推送一个 EPC ---- #
            bridge.publish_tag(tag("E20034120123456789000001"))
            msgs, ok = await collect_until(ws, lambda ms: bool(epc_events(ms)))
            epcs = epc_events(msgs)
            check(
                "收到 EPC 事件",
                ok and len(epcs) == 1,
                f"等待{'成功' if ok else '超时'}，收到 {len(epcs)} 条",
            )
            if epcs:
                ev = epcs[0]
                check("EPC 值正确", ev["epc"] == "E20034120123456789000001", ev["epc"])
                check("新 EPC 标记 isNew", ev.get("isNew") is True, str(ev.get("isNew")))
                check("带读取次数", ev.get("count") == 1, str(ev.get("count")))
                check("带 RSSI", ev.get("rssi") == 70, str(ev.get("rssi")))
                check("带 TID", ev.get("tid") == "E2806894000000000000000A", str(ev.get("tid")))
                check("带 round", ev.get("round") == 0, str(ev.get("round")))

            # 单 writer 有序：hello → snapshot → status 必须都在首个 epc 之前
            combined = first + msgs
            combined_kinds = [m.get("type") for m in combined]
            positions = {}
            for index, kind in enumerate(combined_kinds):
                positions.setdefault(kind, index)
            hello_at = positions.get("hello")
            snapshot_at = positions.get("snapshot")
            status_at = positions.get("status")
            epc_at = positions.get("epc")
            check(
                "hello/snapshot/status 均先于首个 epc",
                None not in (hello_at, snapshot_at, status_at, epc_at)
                and hello_at < snapshot_at < status_at < epc_at,
                f"hello={hello_at} snapshot={snapshot_at} status={status_at} epc={epc_at}",
            )

            # ---- 3. 同一 EPC 重复上报：合并成一条、计数取最新 ---- #
            # 4 次重复上报必须落在同一个 flush 窗口里，否则「合并成一条」无从谈起
            await run_in_bridge_loop(
                bridge,
                [
                    lambda i=i: bridge.publish_tag(
                        tag("E20034120123456789000001", count=i, rssi=60 + i)
                    )
                    for i in range(2, 6)
                ],
            )
            msgs, ok = await collect_until(
                ws,
                lambda ms: any(e.get("count") == 5 for e in epc_events(ms)),
            )
            epcs = epc_events(msgs)
            check(
                "重复上报被合并成 1 条",
                ok and len(epcs) == 1,
                f"等待{'成功' if ok else '超时'}，收到 {len(epcs)} 条",
            )
            if epcs:
                check("计数取最新值 5", epcs[0].get("count") == 5, str(epcs[0].get("count")))
                check("重复上报不再是 isNew", epcs[0].get("isNew") is False, str(epcs[0].get("isNew")))

            # ---- 4. 另一个 EPC 应该是 isNew ---- #
            bridge.publish_tag(tag("E20034120123456789000002", count=1))
            msgs, ok = await collect_until(
                ws,
                lambda ms: any(e.get("epc") == "E20034120123456789000002" for e in epc_events(ms)),
            )
            epcs = epc_events(msgs)
            check(
                "新 EPC 收到",
                ok and len(epcs) == 1,
                f"等待{'成功' if ok else '超时'}，收到 {len(epcs)} 条",
            )
            if epcs:
                check("第二个 EPC 是新的", epcs[0].get("isNew") is True, str(epcs[0].get("isNew")))

            # ---- 5. status / clear 事件 ---- #
            bridge.publish_event("status", reading=True, totalReads=7, unique=2)
            bridge.publish_event("clear")
            msgs, ok = await collect_until(
                ws,
                lambda ms: any(m.get("type") == "status" for m in ms)
                and any(m.get("type") == "clear" for m in ms),
            )
            kinds = [m.get("type") for m in msgs]
            check("收到 status", "status" in kinds, str(kinds))
            check("收到 clear", "clear" in kinds, str(kinds))
            st = next((m for m in msgs if m.get("type") == "status"), {})
            check("status 带 reading 字段", st.get("reading") is True, str(st))

            # ---- 6. ping/pong ---- #
            await ws.send(json.dumps({"type": "ping"}))
            msgs, ok = await collect_until(ws, lambda ms: any(m.get("type") == "pong" for m in ms))
            check(
                "收到 pong",
                ok and any(m.get("type") == "pong" for m in msgs),
                str([m.get("type") for m in msgs]),
            )

            # ---- 7. 第二个客户端也能收到（广播） ---- #
            async with connect(bridge.url) as ws2:
                # 先等第二个客户端的 hello/snapshot
                await collect_until(
                    ws2,
                    lambda ms: {"hello", "snapshot"} <= {m.get("type") for m in ms},
                    settle=0.0,
                )
                bridge.publish_tag(tag("E20034120123456789000003"))
                m1, ok1 = await collect_until(
                    ws,
                    lambda ms: any(e.get("epc") == "E20034120123456789000003" for e in epc_events(ms)),
                )
                m2, ok2 = await collect_until(
                    ws2,
                    lambda ms: any(e.get("epc") == "E20034120123456789000003" for e in epc_events(ms)),
                )
                e1 = epc_events(m1)
                e2 = epc_events(m2)
                check(
                    "客户端1 收到广播",
                    ok1 and len(e1) == 1,
                    f"等待{'成功' if ok1 else '超时'}，收到 {len(e1)} 条",
                )
                check(
                    "客户端2 收到广播",
                    ok2 and len(e2) == 1,
                    f"等待{'成功' if ok2 else '超时'}，收到 {len(e2)} 条",
                )

            # 客户端断开后，服务端移除连接是异步的，等它稳定再断言
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline and bridge.client_count != 1:
                await asyncio.sleep(0.05)
            check("客户端计数回到 1", bridge.client_count == 1, str(bridge.client_count))

        # ---- 8. 后连上的客户端也能收到 isNew ---- #
        # isNew 必须按客户端算：全局去重集合会让后连上的前端永远收不到「新卡」，
        # 前端的扫码自动填表就失效了。
        async with connect(bridge.url) as late:
            # 等 hello/snapshot
            await collect_until(
                late,
                lambda ms: {"hello", "snapshot"} <= {m.get("type") for m in ms},
                settle=0.0,
            )
            bridge.publish_tag(tag("E20034120123456789000005"))
            msgs, ok = await collect_until(
                late,
                lambda ms: any(e.get("epc") == "E20034120123456789000005" for e in epc_events(ms)),
            )
            epcs = epc_events(msgs)
            check(
                "后连上的客户端收到 EPC",
                ok and len(epcs) == 1,
                f"等待{'成功' if ok else '超时'}，收到 {len(epcs)} 条",
            )
            if epcs:
                check(
                    "后连上的客户端也收到 isNew=true",
                    epcs[0].get("isNew") is True,
                    str(epcs[0].get("isNew")),
                )

        # ---- 9. clear 之后同一张卡重新出现又算新卡 ---- #
        async with connect(bridge.url) as ws3:
            await collect_until(
                ws3,
                lambda ms: {"hello", "snapshot"} <= {m.get("type") for m in ms},
                settle=0.0,
            )
            bridge.publish_tag(tag("E20034120123456789000006"))
            msgs, ok = await collect_until(
                ws3,
                lambda ms: any(e.get("epc") == "E20034120123456789000006" for e in epc_events(ms)),
            )
            epcs = epc_events(msgs)
            check(
                "clear 前新卡 isNew=true",
                ok and bool(epcs) and epcs[0].get("isNew") is True,
                f"等待{'成功' if ok else '超时'}，{str(epcs)}",
            )

            bridge.publish_event("clear")
            # 等 clear 真的送到客户端，再让同一张卡重新出现
            await collect_until(ws3, lambda ms: any(m.get("type") == "clear" for m in ms))
            bridge.publish_tag(tag("E20034120123456789000006"))
            msgs, ok = await collect_until(
                ws3,
                lambda ms: any(e.get("epc") == "E20034120123456789000006" for e in epc_events(ms)),
            )
            epcs = epc_events(msgs)
            check(
                "clear 后重新出现也算新卡",
                ok and bool(epcs) and epcs[0].get("isNew") is True,
                f"等待{'成功' if ok else '超时'}，{str(epcs)}",
            )

        # ---- 10. snapshot 回调带存量标签 ---- #
        bridge2 = EpcWebSocketBridge(
            host="127.0.0.1",
            port=8798,
            flush_interval=0.1,
            snapshot_provider=lambda: [tag("E20034120123456789000009", count=7)],
        )
        bridge2.start()
        try:
            async with connect(bridge2.url) as ws:
                msgs, ok = await collect_until(
                    ws,
                    lambda ms: any(m.get("type") == "snapshot" for m in ms),
                    settle=0.0,
                )
                snap = next((m for m in msgs if m.get("type") == "snapshot"), None)
                check(
                    "snapshot 拿到存量标签",
                    ok and snap is not None and len(snap.get("tags", [])) == 1,
                    str(snap),
                )
                if snap and snap.get("tags"):
                    check("存量标签 EPC 正确", snap["tags"][0]["epc"] == "E20034120123456789000009", "")
                    check("存量标签 isNew=False", snap["tags"][0]["isNew"] is False, str(snap["tags"][0]["isNew"]))
                    check("存量标签带 TID", "tid" in snap["tags"][0], str(snap["tags"][0].keys()))
                    check(
                        "存量标签带 round",
                        isinstance(snap["tags"][0].get("round"), int),
                        str(snap["tags"][0].get("round")),
                    )
                    check("snapshot 顶层带 round", isinstance(snap.get("round"), int), str(snap.get("round")))
        finally:
            bridge2.stop()

        # ---- 11. 前端下发指令 ---- #
        received: list[str] = []

        def on_command(action: str, _data: dict) -> None:
            received.append(action)

        bridge3 = EpcWebSocketBridge(
            host="127.0.0.1",
            port=8797,
            flush_interval=0.1,
            status_provider=lambda: {"reading": False, "connected": True, "totalReads": 0, "unique": 0},
            command_handler=on_command,
        )
        bridge3.start()
        try:
            async with connect(bridge3.url) as ws:
                msgs, ok = await collect_until(
                    ws,
                    lambda ms: any(m.get("type") == "status" for m in ms),
                )
                check(
                    "连上就收到 status",
                    ok and any(m.get("type") == "status" for m in msgs),
                    f"等待{'成功' if ok else '超时'}，收到 {str([m.get('type') for m in msgs])}",
                )
                st = next((m for m in msgs if m.get("type") == "status"), {})
                check("status 带 reading 字段", "reading" in st, str(st))

                await ws.send(json.dumps({"type": "command", "action": "start_read"}))
                await wait_for_condition(lambda: bool(received))
                check("start_read 指令被转交", received == ["start_read"], str(received))

                received.clear()
                await ws.send(json.dumps({"type": "command", "action": "stop_read"}))
                await wait_for_condition(lambda: bool(received))
                check("stop_read 指令被转交", received == ["stop_read"], str(received))

                received.clear()
                await ws.send(json.dumps({"type": "command", "action": "clear"}))
                await wait_for_condition(lambda: bool(received))
                check("clear 指令被转交", received == ["clear"], str(received))

                received.clear()
                await ws.send(json.dumps({"type": "command", "action": "不存在的指令"}))
                msgs, ok = await collect_until(
                    ws,
                    lambda ms: any(m.get("type") == "notice" for m in ms),
                )
                check(
                    "未知指令被拒绝",
                    ok and not received and any(m.get("type") == "notice" for m in msgs),
                    f"received={received} msgs={[m.get('type') for m in msgs]}",
                )
        finally:
            bridge3.stop()

        # ---- 12. 没有 command_handler 时给出提示 ---- #
        bridge4 = EpcWebSocketBridge(host="127.0.0.1", port=8796, flush_interval=0.1)
        bridge4.start()
        try:
            async with connect(bridge4.url) as ws:
                await collect_until(
                    ws,
                    lambda ms: {"hello", "snapshot"} <= {m.get("type") for m in ms},
                    settle=0.0,
                )
                await ws.send(json.dumps({"type": "command", "action": "start_read"}))
                msgs, ok = await collect_until(
                    ws,
                    lambda ms: any(m.get("type") == "notice" for m in ms),
                )
                notices = [m for m in msgs if m.get("type") == "notice"]
                check(
                    "不支持远程控制时有提示",
                    ok and bool(notices),
                    f"等待{'成功' if ok else '超时'}，{str([m.get('type') for m in msgs])}",
                )
                if notices:
                    check("提示是错误级别", notices[0].get("level") == "error", str(notices[0]))
        finally:
            bridge4.stop()

        # ---- 13. 待发队列有界：连发 5000 条不抛、qsize 不超过上限 ---- #
        # flush_interval 拉长，避免 flusher 在断言前把队列排空。
        bridge5 = EpcWebSocketBridge(
            host="127.0.0.1",
            port=8796,
            flush_interval=5.0,
            pending_maxsize=64,
        )
        bridge5.start()
        try:
            published_without_error = True
            try:
                for index in range(5000):
                    bridge5.publish_tag(tag(f"E20034120123{index:06d}"))
            except Exception as ex:  # noqa: BLE001 - 溢出策略必须保证不抛
                published_without_error = False
                print(f"publish_tag 抛异常：{ex}")
            # 等 call_soon_threadsafe 的回调全部执行：取待发队列的峰值，
            # 而不是某一瞬间的瞬时值（瞬时值可能刚好被 flush 排空）。
            peak = 0
            deadline = time.monotonic() + WAIT_TIMEOUT
            while time.monotonic() < deadline:
                peak = max(peak, bridge5.pending_qsize)
                if peak >= bridge5.pending_maxsize:
                    break
                await asyncio.sleep(0.02)
            check("连发 5000 条 publish_tag 不抛异常", published_without_error)
            check(
                "pending 队列有界且溢出后仍有数据",
                0 < peak <= bridge5.pending_maxsize,
                f"峰值 qsize={peak} max={bridge5.pending_maxsize}",
            )
        finally:
            bridge5.stop()
    finally:
        bridge.stop()

    check("桥已停止", not bridge.running)


def main() -> int:
    asyncio.run(scenario())
    print("=" * 60)
    if FAILED:
        print(f"FAILED ({len(FAILED)}): " + ", ".join(FAILED))
        return 1
    print("ALL PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
