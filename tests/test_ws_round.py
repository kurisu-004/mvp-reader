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

等待方式（2026-12-09 修正）：机器高负载时，「发完消息固定睡一小段时间就
认为窗口过去了」这种时序假设会偶发失败——桥的 flush 定时器可能正好落在
两次 publish 之间，把同轮重复 key 拆成两批，合并结果就不确定。改成：
    · 等待一律用有界轮询（collect_until / collect_until_idle /
      wait_for_condition）：等到期望条件成立或超时，超时给出可读信息；
    · 需要「同一批」的发布用 run_in_bridge_loop：动作放进桥自己的事件
      循环里连续执行，flush 只可能落在整批之后，合并语义才可测。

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

# 单个条件的等待上限：机器高负载时 flush 定时器可能迟到几百毫秒，留足余量。
WAIT_TIMEOUT = 10.0
# 条件满足后再收一小段「静默期」，确认之后没有多余消息（合并类断言要用）。
QUIET_PERIOD = 0.8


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


def epc_events(messages: list[dict]) -> list[dict]:
    return [m for m in messages if m.get("type") == "epc"]


def summarize(events: list[dict]) -> str:
    """把一批 epc 事件压成一行，便于失败时读懂。"""
    return str(
        [
            (e.get("epc"), e.get("count"), e.get("isNew"), e.get("round"), e.get("tid"))
            for e in events
        ]
    )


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


async def collect_until_idle(
    ws,
    min_epcs: int = 0,
    quiet: float = QUIET_PERIOD,
    timeout: float = WAIT_TIMEOUT,
) -> tuple[list[dict], bool]:
    """有界轮询：收到 min_epcs 条 epc 事件，或连续 quiet 秒没有新消息为止。

    返回 (累计消息, 是否已收到 min_epcs 条 epc 事件)。
    """
    deadline = time.monotonic() + timeout
    messages: list[dict] = []
    last_activity = time.monotonic()
    while time.monotonic() < deadline:
        chunk = await collect(ws, 0.1)
        if chunk:
            messages.extend(chunk)
            last_activity = time.monotonic()
            if min_epcs and len(epc_events(messages)) >= min_epcs:
                return messages, True
            continue
        if time.monotonic() - last_activity >= quiet:
            break
    return messages, bool(min_epcs) and len(epc_events(messages)) >= min_epcs


async def wait_for_condition(predicate, timeout: float = WAIT_TIMEOUT) -> bool:
    """有界轮询一个本地条件（例如命令是否已到达 handler）。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.02)
    return bool(predicate())


async def wait_until_flushed(bridge, timeout: float = WAIT_TIMEOUT) -> bool:
    """等桥把待发队列排空（即这一轮 flush 已经发生）。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if bridge.pending_qsize == 0 and bridge.control_pending_qsize == 0:
            # 连续两次为空才认：避免「刚 publish、桥还没来得及入队」的空窗。
            await asyncio.sleep(0.05)
            if bridge.pending_qsize == 0 and bridge.control_pending_qsize == 0:
                return True
        await asyncio.sleep(0.02)
    return False


async def run_in_bridge_loop(bridge, actions) -> None:
    """把若干动作放进桥自己的事件循环里连续执行（中途不让出控制权）。

    桥跑在独立线程的独立事件循环里，flush 定时器可能正好落在两次 publish
    之间，于是「同一轮同一 key 的重复上报」被拆成两批，合并结果不确定。
    放进桥的事件循环里连续执行，flush 只可能发生在整批之后，
    「同批合并」才是确定的、可测的行为。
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


async def wait_handshake(ws) -> list[dict]:
    """等 hello / snapshot / status 到齐（替代「睡固定时长去吃掉它们」）。"""
    msgs, _ = await collect_until(
        ws,
        lambda ms: {"hello", "snapshot", "status"} <= {m.get("type") for m in ms},
        settle=0.0,
    )
    return msgs


async def scenario_a() -> None:
    """begin_round(2) 后：round=1 丢弃，round=2 收到且 isNew。"""
    from websockets.asyncio.client import connect

    bridge = EpcWebSocketBridge(host="127.0.0.1", port=8788, flush_interval=0.1)
    bridge.start()
    try:
        async with connect(bridge.url) as ws:
            await wait_handshake(ws)  # 吃掉 hello/snapshot/status

            bridge.begin_round(2)
            msgs, ok = await collect_until(
                ws,
                lambda ms: any(m.get("type") == "clear" and m.get("round") == 2 for m in ms),
                settle=0.0,
            )
            clears = [m for m in msgs if m.get("type") == "clear"]
            check(
                "begin_round 投递 clear(round)",
                ok
                and bool(clears)
                and clears[0].get("reason") == "round"
                and clears[0].get("round") == 2,
                f"等待{'成功' if ok else '超时'}，clear={clears}",
            )

            bridge.publish_tag(tag("E20034120123A0002", round_id=1))
            # 旧轮 tag 在客户端侧按 epoch 丢弃；等这一轮 flush 过去再断言没收到。
            await wait_until_flushed(bridge)
            msgs = await collect(ws, QUIET_PERIOD)
            check("旧轮 tag 被丢弃", not epc_events(msgs), str([m.get("type") for m in msgs]))

            bridge.publish_tag(tag("E20034120123A0003", round_id=2))
            msgs, ok = await collect_until(
                ws,
                lambda ms: any(e.get("epc") == "E20034120123A0003" for e in epc_events(ms)),
            )
            epcs = epc_events(msgs)
            check(
                "新轮 tag 收到",
                ok and len(epcs) == 1,
                f"等待{'成功' if ok else '超时'}，收到 {len(epcs)} 条：{summarize(epcs)}",
            )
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
            await wait_handshake(ws)

            # 三个事件必须在同一个 flush 窗口内投递（否则「同一批」无从谈起）
            await run_in_bridge_loop(
                bridge,
                [
                    lambda: bridge.begin_round(2),
                    lambda: bridge.publish_tag(tag("E20034120123B0001", round_id=1)),
                    lambda: bridge.publish_tag(tag("E20034120123B0002", round_id=2)),
                ],
            )

            msgs, ok = await collect_until(
                ws,
                lambda ms: any(m.get("type") == "clear" and m.get("round") == 2 for m in ms)
                and bool(epc_events(ms)),
            )
            epcs = epc_events(msgs)
            epc_values = [m.get("epc") for m in epcs]
            check(
                "同批只有新轮 tag 出现",
                ok and len(epcs) == 1,
                f"等待{'成功' if ok else '超时'}，收到 {len(epcs)} 条：{summarize(epcs)}",
            )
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
            await wait_handshake(ws)

            epc = "E20034120123C0001"
            # 三次重复上报必须落在同一个 flush 窗口里，否则「同轮合并」无从谈起
            await run_in_bridge_loop(
                bridge,
                [
                    lambda count=count: bridge.publish_tag(
                        tag(epc, tid="E280689400000000000000C1", count=count)
                    )
                    for count in (1, 2, 3)
                ],
            )
            msgs, ok = await collect_until(
                ws,
                lambda ms: any(e.get("epc") == epc and e.get("count") == 3 for e in epc_events(ms)),
            )
            epcs = epc_events(msgs)
            check(
                "同轮重复 key 合并为 1 条",
                ok and len(epcs) == 1,
                f"等待{'成功' if ok else '超时'}，收到 {len(epcs)} 条：{summarize(epcs)}",
            )
            if epcs:
                check("合并后 count 取最新值 3", epcs[0].get("count") == 3, str(epcs[0].get("count")))
                check("首次出现 isNew=true", epcs[0].get("isNew") is True, str(epcs[0].get("isNew")))

            bridge.publish_tag(tag(epc, tid="E280689400000000000000C1", count=5))
            msgs, ok = await collect_until(
                ws,
                lambda ms: any(e.get("epc") == epc and e.get("count") == 5 for e in epc_events(ms)),
            )
            epcs = epc_events(msgs)
            check(
                "后续同 key 仍合并为 1 条",
                ok and len(epcs) == 1,
                f"等待{'成功' if ok else '超时'}，收到 {len(epcs)} 条：{summarize(epcs)}",
            )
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
            msgs, ok = await collect_until(
                ws,
                lambda ms: any(m.get("type") == "snapshot" for m in ms),
                settle=0.0,
            )
            snap = next((m for m in msgs if m.get("type") == "snapshot"), None)
            check(
                "收到 snapshot",
                ok and snap is not None,
                f"等待{'成功' if ok else '超时'}，收到 {str([m.get('type') for m in msgs])}",
            )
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
            msgs, ok = await collect_until(ws, lambda ms: bool(epc_events(ms)))
            epcs = epc_events(msgs)
            check(
                "快照后收到新 tag",
                ok and len(epcs) == 1,
                f"等待{'成功' if ok else '超时'}，收到 {len(epcs)} 条：{summarize(epcs)}",
            )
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
            await run_in_bridge_loop(
                bridge,
                [lambda epc=epc: bridge.publish_tag(tag(epc, tid="")) for epc in burst],
            )
            # 等一次 flush 把 200 条同步压进有界客户端队列（丢最旧）
            await wait_until_flushed(bridge)
            # 客户端一直没读，队列已经满了；现在开始读，等队列排空
            msgs, drained = await collect_until_idle(ws, min_epcs=client_maxsize)
            # 队列排空后再发后续消息：这次一定排得进去，也一定送得出去
            # （队列还满着就发的话，flush 会按「丢新标签」的策略把它丢掉）
            marker = "E2FFFF000000000000009999"
            bridge.publish_tag(tag(marker))
            more, got_marker = await collect_until(
                ws,
                lambda ms: any(e.get("epc") == marker for e in epc_events(ms)),
            )
            msgs.extend(more)
            epcs = epc_events(msgs)
            epc_values = [m.get("epc") for m in epcs]
            check(
                "慢客户端仍收到后续消息",
                got_marker and marker in epc_values,
                f"等待{'成功' if got_marker else '超时'}，收到 {str(epc_values[-5:])}",
            )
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
            check(
                "客户端队列已排空（后续消息才排得进去）",
                drained,
                f"收到 {len(burst_received)} 条 burst 事件",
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
            await wait_handshake(ws)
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
            await wait_for_condition(lambda: bool(received))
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
            await wait_handshake(ws)
            for epc in ("E200G0001", "E200G0002", "E200G0003"):
                bridge.publish_tag(tag(epc, tid=""))
            msgs, ok = await collect_until(
                ws,
                lambda ms: {"E200G0001", "E200G0002", "E200G0003"}
                <= {e.get("epc") for e in epc_events(ms)},
            )
            received = {m.get("epc") for m in epc_events(msgs)}
            check(
                "3 个新 key 都收到",
                ok and received == {"E200G0001", "E200G0002", "E200G0003"},
                f"等待{'成功' if ok else '超时'}，收到 {str(received)}",
            )

            # seen 上限 2：最旧的 G1 已被 LRU 淘汰，再次出现应重新标 isNew。
            bridge.publish_tag(tag("E200G0001", tid=""))
            msgs, ok = await collect_until(
                ws,
                lambda ms: any(e.get("epc") == "E200G0001" for e in epc_events(ms)),
            )
            epcs = epc_events(msgs)
            check(
                "已见集合有界：淘汰后的 key 再次标 isNew",
                ok and bool(epcs) and epcs[0].get("isNew") is True,
                f"等待{'成功' if ok else '超时'}，{summarize(epcs)}",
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
            await wait_handshake(ws)
            # 先投 clear + notice，再用 5000 条 epc 洪峰打满全局 pending；
            # 控制帧走独立队列，标签帧满时 O(1) 丢弃新帧。
            bridge.publish_event("clear")
            bridge.publish_event("notice", level="warn", message="洪峰提示")
            for index in range(5000):
                bridge.publish_tag(tag(f"E2CTRL{index:04d}", tid=""))
            msgs, ok = await collect_until(
                ws,
                lambda ms: any(m.get("type") == "clear" for m in ms)
                and any(m.get("type") == "notice" for m in ms)
                and bool(epc_events(ms)),
                settle=0.0,
            )
            clears = [m for m in msgs if m.get("type") == "clear"]
            notices = [m for m in msgs if m.get("type") == "notice"]
            check(
                "pending 溢出时 clear 控制帧未丢失",
                ok and bool(clears),
                f"等待{'成功' if ok else '超时'}，{str([m.get('type') for m in msgs])}",
            )
            check(
                "pending 溢出时 notice 控制帧未丢失",
                ok and bool(notices),
                str(notices[-1:]),
            )
            flooded = await wait_for_condition(lambda: bridge.dropped_epc_count > 0)
            check(
                "5000 条洪峰只丢弃标签帧",
                flooded and bridge.dropped_epc_count > 0,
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
            await wait_handshake(ws)
            epc = "E20034120123MIX001"
            tid = "E28068940000000000000MIX"
            bridge.publish_tag(tag(epc, tid=""))
            msgs, ok = await collect_until(
                ws,
                lambda ms: any(e.get("epc") == epc for e in epc_events(ms)),
            )
            epcs = epc_events(msgs)
            check(
                "混合 TID：首条无 TID 事件收到",
                ok and len(epcs) == 1,
                f"等待{'成功' if ok else '超时'}，收到 {len(epcs)} 条：{summarize(epcs)}",
            )
            if epcs:
                check("混合 TID：首条标 isNew", epcs[0].get("isNew") is True, str(epcs[0].get("isNew")))
                check("混合 TID：首条 TID 为空", epcs[0].get("tid") == "", str(epcs[0].get("tid")))

            bridge.publish_tag(tag(epc, tid=tid))
            msgs, ok = await collect_until(
                ws,
                lambda ms: any(e.get("epc") == epc and e.get("tid") == tid for e in epc_events(ms)),
            )
            epcs = epc_events(msgs)
            check(
                "混合 TID：TID 补上后收到 1 条",
                ok and len(epcs) == 1,
                f"等待{'成功' if ok else '超时'}，收到 {len(epcs)} 条：{summarize(epcs)}",
            )
            if epcs:
                check(
                    "混合 TID：同 EPC 不再标 isNew",
                    epcs[0].get("isNew") is False,
                    str(epcs[0].get("isNew")),
                )
                check("混合 TID：事件带更新后的 TID", epcs[0].get("tid") == tid, str(epcs[0].get("tid")))

            # 同一 flush 窗口内先无 TID 后有 TID，应按轮次 + EPC 合并成一条。
            epc2 = "E20034120123MIX002"
            await run_in_bridge_loop(
                bridge,
                [
                    lambda: bridge.publish_tag(tag(epc2, tid="")),
                    lambda: bridge.publish_tag(tag(epc2, tid=tid)),
                ],
            )
            msgs, ok = await collect_until(
                ws,
                lambda ms: any(e.get("epc") == epc2 for e in epc_events(ms)),
            )
            epcs = epc_events(msgs)
            check(
                "混合 TID：同批合并为一条",
                ok and len(epcs) == 1,
                f"等待{'成功' if ok else '超时'}，收到 {len(epcs)} 条：{summarize(epcs)}",
            )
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
                msgs, ok = await collect_until(
                    ws,
                    lambda ms: any(m.get("type") == "hello" for m in ms),
                    settle=0.0,
                )
                hello = next((m for m in msgs if m.get("type") == "hello"), None)
                check(
                    f"第 {attempt} 次 start 收到 hello",
                    ok and hello is not None,
                    f"等待{'成功' if ok else '超时'}，收到 {str([m.get('type') for m in msgs])}",
                )
                check(
                    f"第 {attempt} 次 start hello clients 计数为 1",
                    ok and bool(hello) and hello.get("clients") == 1,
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
