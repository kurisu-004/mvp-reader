#!/usr/bin/env python3
"""验证 WebSocket 推送桥：去重合并、snapshot、status、clear、多客户端广播。

    uv run python tests/test_ws_bridge.py

不需要读写器硬件，也不依赖 GUI。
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


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -> {detail}" if detail else ""))
    if not ok:
        FAILED.append(name)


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
            first = await collect(ws, 1.0)
            kinds = [m.get("type") for m in first]
            check("收到 hello", "hello" in kinds, str(kinds))
            check("收到 snapshot", "snapshot" in kinds, str(kinds))
            check("收到 status", "status" in kinds, str(kinds))
            snap = next((m for m in first if m.get("type") == "snapshot"), {})
            check("snapshot 带 tags 字段", "tags" in snap, str(snap.keys()))
            check("snapshot 顶层带 round", isinstance(snap.get("round"), int), str(snap.get("round")))

            # ---- 2. 推送一个 EPC ---- #
            bridge.publish_tag(tag("E20034120123456789000001"))
            msgs = await collect(ws, 1.2)
            epcs = [m for m in msgs if m.get("type") == "epc"]
            check("收到 EPC 事件", len(epcs) == 1, str(len(epcs)))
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
            for i in range(2, 6):
                bridge.publish_tag(tag("E20034120123456789000001", count=i, rssi=60 + i))
            msgs = await collect(ws, 1.2)
            epcs = [m for m in msgs if m.get("type") == "epc"]
            check("重复上报被合并成 1 条", len(epcs) == 1, str(len(epcs)))
            if epcs:
                check("计数取最新值 5", epcs[0].get("count") == 5, str(epcs[0].get("count")))
                check("重复上报不再是 isNew", epcs[0].get("isNew") is False, str(epcs[0].get("isNew")))

            # ---- 4. 另一个 EPC 应该是 isNew ---- #
            bridge.publish_tag(tag("E20034120123456789000002", count=1))
            msgs = await collect(ws, 1.2)
            epcs = [m for m in msgs if m.get("type") == "epc"]
            check("新 EPC 收到", len(epcs) == 1, str(len(epcs)))
            if epcs:
                check("第二个 EPC 是新的", epcs[0].get("isNew") is True, str(epcs[0].get("isNew")))

            # ---- 5. status / clear 事件 ---- #
            bridge.publish_event("status", reading=True, totalReads=7, unique=2)
            bridge.publish_event("clear")
            msgs = await collect(ws, 1.2)
            kinds = [m.get("type") for m in msgs]
            check("收到 status", "status" in kinds, str(kinds))
            check("收到 clear", "clear" in kinds, str(kinds))
            st = next((m for m in msgs if m.get("type") == "status"), {})
            check("status 带 reading 字段", st.get("reading") is True, str(st))

            # ---- 6. ping/pong ---- #
            await ws.send(json.dumps({"type": "ping"}))
            msgs = await collect(ws, 1.0)
            check("收到 pong", any(m.get("type") == "pong" for m in msgs), str([m.get("type") for m in msgs]))

            # ---- 7. 第二个客户端也能收到（广播） ---- #
            async with connect(bridge.url) as ws2:
                await collect(ws2, 0.6)  # 先吃掉 hello/snapshot
                bridge.publish_tag(tag("E20034120123456789000003"))
                m1 = await collect(ws, 1.2)
                m2 = await collect(ws2, 1.2)
                e1 = [m for m in m1 if m.get("type") == "epc"]
                e2 = [m for m in m2 if m.get("type") == "epc"]
                check("客户端1 收到广播", len(e1) == 1, str(len(e1)))
                check("客户端2 收到广播", len(e2) == 1, str(len(e2)))

            # 客户端断开后，服务端移除连接是异步的，等它稳定再断言
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline and bridge.client_count != 1:
                await asyncio.sleep(0.05)
            check("客户端计数回到 1", bridge.client_count == 1, str(bridge.client_count))

        # ---- 8. 后连上的客户端也能收到 isNew ---- #
        # isNew 必须按客户端算：全局去重集合会让后连上的前端永远收不到「新卡」，
        # 前端的扫码自动填表就失效了。
        async with connect(bridge.url) as late:
            await collect(late, 0.6)  # 吃掉 hello/snapshot
            bridge.publish_tag(tag("E20034120123456789000005"))
            msgs = await collect(late, 1.2)
            epcs = [m for m in msgs if m.get("type") == "epc"]
            check("后连上的客户端收到 EPC", len(epcs) == 1, str(len(epcs)))
            if epcs:
                check(
                    "后连上的客户端也收到 isNew=true",
                    epcs[0].get("isNew") is True,
                    str(epcs[0].get("isNew")),
                )

        # ---- 9. clear 之后同一张卡重新出现又算新卡 ---- #
        async with connect(bridge.url) as ws3:
            await collect(ws3, 0.6)
            bridge.publish_tag(tag("E20034120123456789000006"))
            msgs = await collect(ws3, 1.2)
            epcs = [m for m in msgs if m.get("type") == "epc"]
            check("clear 前新卡 isNew=true", bool(epcs) and epcs[0].get("isNew") is True, str(epcs))

            bridge.publish_event("clear")
            await collect(ws3, 1.0)
            bridge.publish_tag(tag("E20034120123456789000006"))
            msgs = await collect(ws3, 1.2)
            epcs = [m for m in msgs if m.get("type") == "epc"]
            check("clear 后重新出现也算新卡", bool(epcs) and epcs[0].get("isNew") is True, str(epcs))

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
                msgs = await collect(ws, 1.0)
                snap = next((m for m in msgs if m.get("type") == "snapshot"), None)
                check("snapshot 拿到存量标签", snap is not None and len(snap.get("tags", [])) == 1, str(snap))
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
                msgs = await collect(ws, 1.0)
                check(
                    "连上就收到 status",
                    any(m.get("type") == "status" for m in msgs),
                    str([m.get("type") for m in msgs]),
                )
                st = next((m for m in msgs if m.get("type") == "status"), {})
                check("status 带 reading 字段", "reading" in st, str(st))

                await ws.send(json.dumps({"type": "command", "action": "start_read"}))
                await asyncio.sleep(0.4)
                check("start_read 指令被转交", received == ["start_read"], str(received))

                received.clear()
                await ws.send(json.dumps({"type": "command", "action": "stop_read"}))
                await asyncio.sleep(0.4)
                check("stop_read 指令被转交", received == ["stop_read"], str(received))

                received.clear()
                await ws.send(json.dumps({"type": "command", "action": "clear"}))
                await asyncio.sleep(0.4)
                check("clear 指令被转交", received == ["clear"], str(received))

                received.clear()
                await ws.send(json.dumps({"type": "command", "action": "不存在的指令"}))
                msgs = await collect(ws, 1.0)
                check(
                    "未知指令被拒绝",
                    not received and any(m.get("type") == "notice" for m in msgs),
                    f"received={received} msgs={[m.get('type') for m in msgs]}",
                )
        finally:
            bridge3.stop()

        # ---- 12. 没有 command_handler 时给出提示 ---- #
        bridge4 = EpcWebSocketBridge(host="127.0.0.1", port=8796, flush_interval=0.1)
        bridge4.start()
        try:
            async with connect(bridge4.url) as ws:
                await collect(ws, 0.6)
                await ws.send(json.dumps({"type": "command", "action": "start_read"}))
                msgs = await collect(ws, 1.0)
                notices = [m for m in msgs if m.get("type") == "notice"]
                check("不支持远程控制时有提示", bool(notices), str([m.get("type") for m in msgs]))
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
            await asyncio.sleep(0.3)  # 等 call_soon_threadsafe 的回调全部执行
            check("连发 5000 条 publish_tag 不抛异常", published_without_error)
            check(
                "pending 队列有界且溢出后仍有数据",
                0 < bridge5.pending_qsize <= bridge5.pending_maxsize,
                f"qsize={bridge5.pending_qsize} max={bridge5.pending_maxsize}",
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
