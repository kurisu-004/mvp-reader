#!/usr/bin/env python3
"""验证 WebSocket 推送桥的轮次语义、快照字段、有界队列与写命令入口。

    uv run python tests/test_ws_round.py

覆盖（2026-12-08 新增）：
    a. begin_round 后旧轮 tag 被丢弃、新轮 tag 标记 isNew
    b. 同一批「clear(round) + 旧轮 + 新轮」按顺序处理，不误标
    c. 同轮同 key 合并为一条、count 取最新
    d. snapshot 带 tid / round，快照后的新 tag 是 isNew
    e. 慢客户端队列溢出丢最旧，仍能收到后续消息
    f. write 命令到达 command_handler 且 requestId 回显

端口 8788-8790，测试之间串行；每个 bridge 都 stop 清理。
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

from epc_ws_server import (  # noqa: E402
    COMMAND_WRITE,
    KNOWN_COMMANDS,
    EpcWebSocketBridge,
)

FAILED: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -> {detail}" if detail else ""))
    if not ok:
        FAILED.append(name)


async def collect(ws, seconds: float = 1.2) -> list[dict]:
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


def tag(
    epc: str,
    tid: str = "E2806894000000000000000A",
    round_id: int | None = None,
    count: int = 1,
    rssi: int = 70,
) -> dict:
    payload = {
        "epc": epc,
        "pc": "3000",
        "antenna": 1,
        "rssi": rssi,
        "tid": tid,
        "count": count,
        "first_seen": time.time(),
        "last_seen": time.time(),
    }
    if round_id is not None:
        payload["round"] = round_id
    return payload


def epc_events(messages: list[dict]) -> list[dict]:
    return [m for m in messages if m.get("type") == "epc"]


async def scenario_a() -> None:
    """begin_round(2) 后：round=1 丢弃，round=2 收到且 isNew。"""
    from websockets.asyncio.client import connect

    bridge = EpcWebSocketBridge(host="127.0.0.1", port=8788, flush_interval=0.1)
    bridge.start()
    try:
        async with connect(bridge.url) as ws:
            await collect(ws, 0.6)  # 吃掉 hello/snapshot/status

            bridge.begin_round(2)
            msgs = await collect(ws, 0.5)
            clears = [m for m in msgs if m.get("type") == "clear"]
            check(
                "begin_round 投递 clear(round)",
                bool(clears) and clears[0].get("reason") == "round" and clears[0].get("round") == 2,
                str(clears),
            )

            bridge.publish_tag(tag("E20034120123A0001", round_id=1))
            msgs = await collect(ws, 0.6)
            check("旧轮 tag 被丢弃", not epc_events(msgs), str([m.get("type") for m in msgs]))

            bridge.publish_tag(tag("E20034120123A0002", round_id=2))
            msgs = await collect(ws, 0.6)
            epcs = epc_events(msgs)
            check("新轮 tag 收到", len(epcs) == 1, str(len(epcs)))
            if epcs:
                check("新轮 tag isNew=true", epcs[0].get("isNew") is True, str(epcs[0].get("isNew")))
                check("新轮 tag round=2", epcs[0].get("round") == 2, str(epcs[0].get("round")))
    finally:
        bridge.stop()


async def scenario_b() -> None:
    """同一批 clear(round=2) + 旧轮 tag + 新轮 tag：旧的不出现、新的是 isNew。"""
    from websockets.asyncio.client import connect

    bridge = EpcWebSocketBridge(host="127.0.0.1", port=8789, flush_interval=0.3)
    bridge.start()
    try:
        async with connect(bridge.url) as ws:
            await collect(ws, 0.6)

            # 三个事件在同一 flush 窗口内投递
            bridge.begin_round(2)
            bridge.publish_tag(tag("E20034120123B0001", round_id=1))
            bridge.publish_tag(tag("E20034120123B0002", round_id=2))

            msgs = await collect(ws, 1.2)
            epcs = epc_events(msgs)
            epc_values = [m.get("epc") for m in epcs]
            check("同批只有新轮 tag 出现", len(epcs) == 1, str(epcs))
            check("同批旧轮 tag 未出现", "E20034120123B0001" not in epc_values, str(epc_values))
            if epcs:
                check(
                    "同批新轮 tag isNew=true",
                    epcs[0].get("epc") == "E20034120123B0002" and epcs[0].get("isNew") is True,
                    str(epcs[0]),
                )
            check(
                "同批 clear 仍在",
                any(m.get("type") == "clear" and m.get("round") == 2 for m in msgs),
                str([m.get("type") for m in msgs]),
            )
    finally:
        bridge.stop()


async def scenario_c() -> None:
    """同一轮内重复 key 合并为 1 条、count 取最新。"""
    from websockets.asyncio.client import connect

    bridge = EpcWebSocketBridge(host="127.0.0.1", port=8790, flush_interval=0.3)
    bridge.start()
    try:
        async with connect(bridge.url) as ws:
            await collect(ws, 0.6)

            epc = "E20034120123C0001"
            for count in (1, 2, 3):
                bridge.publish_tag(tag(epc, tid="E280689400000000000000C1", count=count))
            msgs = await collect(ws, 1.2)
            epcs = epc_events(msgs)
            check("同轮重复 key 合并为 1 条", len(epcs) == 1, str(len(epcs)))
            if epcs:
                check("合并后 count 取最新值 3", epcs[0].get("count") == 3, str(epcs[0].get("count")))
                check("首次出现 isNew=true", epcs[0].get("isNew") is True, str(epcs[0].get("isNew")))

            bridge.publish_tag(tag(epc, tid="E280689400000000000000C1", count=5))
            msgs = await collect(ws, 1.0)
            epcs = epc_events(msgs)
            check("后续同 key 仍合并为 1 条", len(epcs) == 1, str(len(epcs)))
            if epcs:
                check("后续 count 取最新值 5", epcs[0].get("count") == 5, str(epcs[0].get("count")))
                check("后续同 key isNew=false", epcs[0].get("isNew") is False, str(epcs[0].get("isNew")))
    finally:
        bridge.stop()


async def scenario_d() -> None:
    """snapshot 带 tid / round，且快照之后的新 tag 是 isNew。"""
    from websockets.asyncio.client import connect

    snapshot = [tag("E20034120123D0001", tid="E280689400000000000000D1", round_id=0, count=4)]
    bridge = EpcWebSocketBridge(
        host="127.0.0.1",
        port=8788,
        flush_interval=0.1,
        snapshot_provider=lambda: snapshot,
    )
    bridge.start()
    try:
        async with connect(bridge.url) as ws:
            msgs = await collect(ws, 0.8)
            snap = next((m for m in msgs if m.get("type") == "snapshot"), None)
            check("收到 snapshot", snap is not None, str([m.get("type") for m in msgs]))
            if snap:
                check("snapshot 顶层带 round", isinstance(snap.get("round"), int), str(snap.get("round")))
                tags = snap.get("tags") or []
                check("snapshot 有 1 个存量标签", len(tags) == 1, str(len(tags)))
                if tags:
                    stock = tags[0]
                    check("snapshot tag 带 tid", stock.get("tid") == "E280689400000000000000D1", str(stock.get("tid")))
                    check("snapshot tag 带 round", isinstance(stock.get("round"), int), str(stock.get("round")))
                    check("snapshot tag isNew=false", stock.get("isNew") is False, str(stock.get("isNew")))

            bridge.publish_tag(tag("E20034120123D0002"))
            msgs = await collect(ws, 0.8)
            epcs = epc_events(msgs)
            check("快照后收到新 tag", len(epcs) == 1, str(len(epcs)))
            if epcs:
                check("快照后新 tag isNew=true", epcs[0].get("isNew") is True, str(epcs[0].get("isNew")))
                check("快照后新 tag 带 round", isinstance(epcs[0].get("round"), int), str(epcs[0].get("round")))
    finally:
        bridge.stop()


async def scenario_e() -> None:
    """慢客户端队列溢出丢最旧，仍能继续收到后续消息。"""
    from websockets.asyncio.client import connect

    client_maxsize = 32
    bridge = EpcWebSocketBridge(
        host="127.0.0.1",
        port=8789,
        flush_interval=0.4,
        client_maxsize=client_maxsize,
    )
    bridge.start()
    try:
        async with connect(bridge.url) as ws:
            # 先不读，模拟慢客户端；瞬间投递远超队列上限的不同 key
            burst = [f"E2000000E{index:04d}" for index in range(200)]
            for epc in burst:
                bridge.publish_tag(tag(epc, tid=""))
            # 等一次 flush 把 200 条同步压进有界客户端队列（丢最旧）
            await asyncio.sleep(0.6)
            marker = "E2FFFF000000000000009999"
            bridge.publish_tag(tag(marker))

            msgs = await collect(ws, 1.5)
            epcs = epc_events(msgs)
            epc_values = [m.get("epc") for m in epcs]
            check("慢客户端仍收到后续消息", marker in epc_values, str(epc_values[-5:]))
            # 2026-12-08 修改（review 第 2 轮修复）：队列满时 O(1) 丢弃新标签，
            # 已入队的最旧标签优先送达。
            check(
                "队列满时保留已入队的旧标签",
                burst[0] in epc_values,
                f"burst[0]={burst[0]}",
            )
            check(
                "溢出的新标签被丢弃（不 drain+refill）",
                burst[-1] not in epc_values,
                f"burst[-1]={burst[-1]}",
            )
            burst_received = {e for e in epc_values if e.startswith("E2000000E")}
            check(
                "客户端队列有界（未超过上限）",
                0 < len(burst_received) <= client_maxsize,
                str(len(burst_received)),
            )
    finally:
        bridge.stop()


async def scenario_f() -> None:
    """write 命令到达 handler，且 requestId 原样传过去。"""
    from websockets.asyncio.client import connect

    received: list[tuple[str, dict]] = []

    def on_command(action: str, data: dict) -> None:
        received.append((action, dict(data)))

    bridge = EpcWebSocketBridge(
        host="127.0.0.1",
        port=8790,
        flush_interval=0.1,
        command_handler=on_command,
    )
    bridge.start()
    try:
        check("KNOWN_COMMANDS 含 write", COMMAND_WRITE in KNOWN_COMMANDS, str(KNOWN_COMMANDS))
        async with connect(bridge.url) as ws:
            await collect(ws, 0.6)
            await ws.send(
                json.dumps(
                    {
                        "type": "command",
                        "action": "write",
                        "requestId": "req-abc-123",
                        "epc": "E20034120123F0001",
                        "data": "ABCD",
                    }
                )
            )
            await asyncio.sleep(0.4)
            check("write 命令到达 handler", len(received) == 1 and received[0][0] == "write", str(received))
            if received:
                data = received[0][1]
                check("requestId 原样回显", data.get("requestId") == "req-abc-123", str(data.get("requestId")))
                check("data 含完整命令字段", data.get("epc") == "E20034120123F0001", str(data))
    finally:
        bridge.stop()


async def scenario_g() -> None:
    """每客户端已见集合有上限 LRU（review 第 1 轮修复）。"""
    from websockets.asyncio.client import connect

    bridge = EpcWebSocketBridge(
        host="127.0.0.1",
        port=8788,
        flush_interval=0.1,
        client_seen_maxsize=2,
    )
    bridge.start()
    try:
        async with connect(bridge.url) as ws:
            await collect(ws, 0.6)
            for epc in ("E200G0001", "E200G0002", "E200G0003"):
                bridge.publish_tag(tag(epc, tid=""))
            msgs = await collect(ws, 0.8)
            received = {m.get("epc") for m in epc_events(msgs)}
            check("3 个新 key 都收到", received == {"E200G0001", "E200G0002", "E200G0003"}, str(received))

            # seen 上限 2：最旧的 G1 已被 LRU 淘汰，再次出现应重新标 isNew。
            bridge.publish_tag(tag("E200G0001", tid=""))
            msgs = await collect(ws, 0.8)
            epcs = epc_events(msgs)
            check(
                "已见集合有界：淘汰后的 key 再次标 isNew",
                bool(epcs) and epcs[0].get("isNew") is True,
                str(epcs),
            )
    finally:
        bridge.stop()


async def scenario_h() -> None:
    """队列溢出时保留控制帧、只丢弃新标签（review 第 1/2 轮修复）。"""
    from websockets.asyncio.client import connect

    bridge = EpcWebSocketBridge(
        host="127.0.0.1",
        port=8789,
        flush_interval=0.5,
        pending_maxsize=4,
    )
    bridge.start()
    try:
        async with connect(bridge.url) as ws:
            await collect(ws, 0.6)
            # 先投 clear + notice，再用 5000 条 epc 洪峰打满全局 pending；
            # 控制帧走独立队列，标签帧满时 O(1) 丢弃新帧。
            bridge.publish_event("clear")
            bridge.publish_event("notice", level="warn", message="洪峰提示")
            for index in range(5000):
                bridge.publish_tag(tag(f"E2CTRL{index:04d}", tid=""))
            msgs = await collect(ws, 2.5)
            clears = [m for m in msgs if m.get("type") == "clear"]
            notices = [m for m in msgs if m.get("type") == "notice"]
            check("pending 溢出时 clear 控制帧未丢失", bool(clears), str([m.get("type") for m in msgs]))
            check("pending 溢出时 notice 控制帧未丢失", bool(notices), str(notices[-1:]))
            check(
                "5000 条洪峰只丢弃标签帧",
                bridge.dropped_epc_count > 0,
                str(bridge.dropped_epc_count),
            )
            check(
                "标签队列仍遵守上限",
                0 <= bridge.pending_qsize <= bridge.pending_maxsize,
                f"qsize={bridge.pending_qsize} max={bridge.pending_maxsize}",
            )
            check(
                "溢出时仍有部分标签送达",
                any(m.get("type") == "epc" for m in msgs),
                str([m.get("type") for m in msgs]),
            )
    finally:
        bridge.stop()


async def scenario_i() -> None:
    """同一 EPC 先无 TID、后有 TID：WS 端不拆 key、不重复 isNew（review 第 2 轮）。"""
    from websockets.asyncio.client import connect

    bridge = EpcWebSocketBridge(host="127.0.0.1", port=8788, flush_interval=0.1)
    bridge.start()
    try:
        async with connect(bridge.url) as ws:
            await collect(ws, 0.6)
            epc = "E20034120123MIX001"
            tid = "E28068940000000000000MIX"
            bridge.publish_tag(tag(epc, tid=""))
            msgs = await collect(ws, 0.8)
            epcs = epc_events(msgs)
            check("混合 TID：首条无 TID 事件收到", len(epcs) == 1, str(len(epcs)))
            if epcs:
                check("混合 TID：首条标 isNew", epcs[0].get("isNew") is True, str(epcs[0].get("isNew")))
                check("混合 TID：首条 TID 为空", epcs[0].get("tid") == "", str(epcs[0].get("tid")))

            bridge.publish_tag(tag(epc, tid=tid))
            msgs = await collect(ws, 0.8)
            epcs = epc_events(msgs)
            check("混合 TID：TID 补上后收到 1 条", len(epcs) == 1, str(len(epcs)))
            if epcs:
                check(
                    "混合 TID：同 EPC 不再标 isNew",
                    epcs[0].get("isNew") is False,
                    str(epcs[0].get("isNew")),
                )
                check("混合 TID：事件带更新后的 TID", epcs[0].get("tid") == tid, str(epcs[0].get("tid")))

            # 同一 flush 窗口内先无 TID 后有 TID，应按轮次 + EPC 合并成一条。
            epc2 = "E20034120123MIX002"
            bridge.publish_tag(tag(epc2, tid=""))
            bridge.publish_tag(tag(epc2, tid=tid))
            msgs = await collect(ws, 0.8)
            epcs = epc_events(msgs)
            check("混合 TID：同批合并为一条", len(epcs) == 1, str(len(epcs)))
            if epcs:
                check("混合 TID：合并保留最新 TID", epcs[0].get("tid") == tid, str(epcs[0].get("tid")))
    finally:
        bridge.stop()


async def scenario_j() -> None:
    """每客户端队列满时，换轮 clear 仍然送达（review 第 2 轮修复）。"""
    from epc_ws_server import _ClientState

    bridge = EpcWebSocketBridge(host="127.0.0.1", port=8790, flush_interval=0.1)
    state = _ClientState(queue=asyncio.Queue(maxsize=4), seen_maxsize=16)
    for index in range(4):
        bridge._queue_client(state, {"type": "epc", "epc": f"QUEUE{index}"})
    bridge._queue_client(state, {"type": "epc", "epc": "QUEUE_NEW"})
    bridge._queue_client(state, {"type": "clear", "reason": "round", "round": 2})
    items: list[dict] = []
    while not state.queue.empty():
        items.append(state.queue.get_nowait())
    epcs = [item.get("epc") for item in items if item.get("type") == "epc"]
    check("客户端队列满时丢弃新标签", "QUEUE_NEW" not in epcs, str(epcs))
    check(
        "客户端队列满时换轮 clear 仍送达",
        any(item.get("type") == "clear" and item.get("round") == 2 for item in items),
        str(items),
    )


async def scenario_k() -> None:
    """同一桥实例 stop 后可以重新 start，hello clients 计数正确（review 第 2 轮修复）。"""
    from websockets.asyncio.client import connect

    bridge = EpcWebSocketBridge(host="127.0.0.1", port=8790, flush_interval=0.1)
    for attempt in (1, 2):
        bridge.start()
        try:
            async with connect(bridge.url) as ws:
                msgs = await collect(ws, 0.8)
                hello = next((m for m in msgs if m.get("type") == "hello"), None)
                check(f"第 {attempt} 次 start 收到 hello", hello is not None, str([m.get("type") for m in msgs]))
                check(
                    f"第 {attempt} 次 start hello clients 计数为 1",
                    bool(hello) and hello.get("clients") == 1,
                    str(hello),
                )
        finally:
            bridge.stop()
    check("桥同实例重启后已停止", not bridge.running)


async def main_async() -> None:
    await scenario_a()
    await scenario_b()
    await scenario_c()
    await scenario_d()
    await scenario_e()
    await scenario_f()
    await scenario_g()
    await scenario_h()
    await scenario_i()
    await scenario_j()
    await scenario_k()


def main() -> int:
    asyncio.run(main_async())
    print("=" * 60)
    if FAILED:
        print(f"FAILED ({len(FAILED)}): " + ", ".join(FAILED))
        return 1
    print("ALL PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
