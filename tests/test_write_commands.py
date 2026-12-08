#!/usr/bin/env python3
"""验证写命令校验层与 not_implemented 拒绝行为（R7）。

    uv run python tests/test_write_commands.py

不接真实读写器、不打开设备：只测试纯校验函数、拒绝响应，
以及模拟器 write 分支的回调行为。
"""

from __future__ import annotations

import ast
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "src"))

import epc_simulator  # noqa: E402
from write_commands import (  # noqa: E402
    ERROR_INVALID_WRITE,
    NOT_IMPLEMENTED_MESSAGE,
    not_implemented_response,
    parse_write_command,
)

FAILED: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -> {detail}" if detail else ""))
    if not ok:
        FAILED.append(name)


def expect_invalid(name: str, payload: dict, fragment: str = "") -> None:
    """断言解析失败：请求为 None、原因非空且包含指定片段。"""
    request, reason = parse_write_command(payload)
    ok = request is None and isinstance(reason, str) and bool(reason)
    if fragment:
        ok = ok and fragment in reason
    check(name, ok, str(reason))


class FakeBridge:
    """记录 notify / publish_event 的最小桥替身，不连真实 WebSocket。"""

    def __init__(self) -> None:
        self.notices: list[tuple[str, str]] = []
        self.events: list[dict] = []

    def notify(self, level: str, message: str) -> None:
        self.notices.append((level, message))

    def publish_event(self, event_type: str, **fields) -> None:
        self.events.append({"type": event_type, **fields})


def make_status_provider(state: dict):
    def provider() -> dict:
        return {
            "reading": state["reading"],
            "connected": True,
            "totalReads": state.get("totalReads", 0),
            "unique": state.get("unique", 0),
        }

    return provider


def test_parse_valid() -> None:
    payload = {
        "type": "command",
        "action": "write",
        "requestId": "req-1",
        "area": 1,
        "start": 1,
        "data": "3000E20034120123456789000001",
        "password": "A1B2C3D4",
        "antennaMask": 0x03,
        "filter": {"epc": "E200"},
    }
    request, reason = parse_write_command(payload)
    check("合法 EPC 写请求通过校验", request is not None and reason is None, str(reason))
    if request is None:
        return
    check("requestId 保留", request.request_id == "req-1", request.request_id)
    check("area/start 保留", request.area == 1 and request.start == 1, f"{request.area}/{request.start}")
    check("data 统一为小写", request.data == payload["data"].lower(), request.data)
    check("password 统一为小写", request.password == "a1b2c3d4", request.password)
    check("antenna_mask 保留", request.antenna_mask == 0x03, str(request.antenna_mask))
    check("filter 保留为字典", request.filter == {"epc": "E200"}, str(request.filter))

    # 非 EPC 区不要求 start=1；Reserved 区也允许（框架层统一校验后拒绝）
    request, reason = parse_write_command({"area": 2, "start": 0, "data": "00"})
    check("TID 区 start=0 可通过参数校验", request is not None, str(reason))

    # requestId 可空：自动生成 write-<8 位 hex>
    request, reason = parse_write_command({"area": 1, "start": 1, "data": "3000E200"})
    check(
        "缺省 requestId 自动生成",
        request is not None
        and re.fullmatch(r"write-[0-9a-f]{8}", request.request_id) is not None,
        request.request_id if request else str(reason),
    )

    # 默认字段
    if request is not None:
        check("password 默认空串", request.password == "", repr(request.password))
        check("antenna_mask 默认 0x01", request.antenna_mask == 0x01, str(request.antenna_mask))
        check("filter 默认 None", request.filter is None, repr(request.filter))


def test_parse_invalid() -> None:
    check("错误码统一为 invalid_write", ERROR_INVALID_WRITE == "invalid_write", ERROR_INVALID_WRITE)

    expect_invalid("area=4 被拒绝", {"area": 4, "start": 1, "data": "3000"}, "area")
    expect_invalid("area 非整数被拒绝", {"area": "1", "start": 1, "data": "3000"}, "area")
    expect_invalid("start=-1 被拒绝", {"area": 1, "start": -1, "data": "3000E200"}, "start")
    expect_invalid("start 非整数被拒绝", {"area": 1, "start": "1", "data": "3000E200"}, "start")
    expect_invalid("奇数长度 data 被拒绝", {"area": 0, "start": 0, "data": "ABC"}, "偶数")
    expect_invalid("非 hex data 被拒绝", {"area": 1, "start": 1, "data": "30GG"}, "十六进制")
    expect_invalid("空 data 被拒绝", {"area": 1, "start": 1, "data": "  "}, "不能为空")
    expect_invalid("data 非字符串被拒绝", {"area": 1, "start": 1, "data": 1234}, "data")
    expect_invalid("EPC 区 start!=1 被拒绝", {"area": 1, "start": 0, "data": "3000E200"}, "start=1")
    expect_invalid("EPC 区数据不足 4 字节被拒绝", {"area": 1, "start": 1, "data": "3000"}, "4 字节")
    expect_invalid(
        "password 长度非 8 被拒绝",
        {"area": 1, "start": 1, "data": "3000E200", "password": "1234567"},
        "8 位",
    )
    expect_invalid(
        "password 非 hex 被拒绝",
        {"area": 1, "start": 1, "data": "3000E200", "password": "zzzzzzzz"},
        "8 位",
    )
    expect_invalid("非对象参数被拒绝", "not-a-dict", "对象")


def test_not_implemented() -> None:
    request, reason = parse_write_command(
        {"requestId": "req-2", "area": 1, "start": 1, "data": "3000E200"}
    )
    check("构造拒绝响应前先有合法请求", request is not None, str(reason))
    if request is None:
        return
    response = not_implemented_response(request)
    check("拒绝响应的 ok=False", response.get("ok") is False, str(response.get("ok")))
    check("拒绝响应 code=not_implemented", response.get("code") == "not_implemented", str(response.get("code")))
    check("拒绝响应带 requestId", response.get("requestId") == "req-2", str(response.get("requestId")))
    check(
        "拒绝响应消息与约定一致",
        response.get("message") == NOT_IMPLEMENTED_MESSAGE,
        str(response.get("message")),
    )


def test_source_has_no_write_sdk() -> None:
    path = os.path.join(ROOT, "src", "write_commands.py")
    with open(path, encoding="utf-8") as handle:
        source = handle.read()

    for token in ("MsgBaseWriteEpc", "sendSynMsg", "from uhf", "import uhf", "openUsbHid"):
        check(f"源码不含 {token}", token not in source)

    # 只允许 stdlib 导入
    tree = ast.parse(source)
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported.add((node.module or "").split(".")[0])
    check("只导入 stdlib", imported <= {"__future__", "ast", "dataclasses", "re", "secrets"}, str(imported))


def test_simulator_write_branch() -> None:
    state = {"reading": False, "totalReads": 0, "unique": 0}
    provider = make_status_provider(state)

    # 校验通过：只回结构化 notice（warn + not_implemented + requestId），
    # 不改状态、不发 status 事件（review 第 1 轮修复）。
    bridge = FakeBridge()
    epc_simulator.handle_command(
        "write",
        {
            "type": "command",
            "action": "write",
            "requestId": "sim-1",
            "area": 1,
            "start": 1,
            "data": "3000E200",
        },
        bridge,
        state,
        provider,
    )
    check("合法写命令只回一条事件", len(bridge.events) == 1, str(bridge.events))
    if bridge.events:
        event = bridge.events[0]
        check("合法写命令事件为 notice", event.get("type") == "notice", str(event))
        check("合法写命令提示级别为 warn", event.get("level") == "warn", str(event))
        check("合法写命令 code=not_implemented", event.get("code") == "not_implemented", str(event))
        check("合法写命令回显 requestId", event.get("requestId") == "sim-1", str(event))
        check("合法写命令提示非空", bool(event.get("message")), str(event))
    check("合法写命令不改变读取状态", state["reading"] is False)
    check(
        "合法写命令不发布 status 事件",
        not any(e.get("type") == "status" for e in bridge.events),
        str(bridge.events),
    )

    # 校验失败：回结构化 notice（error + invalid_write + requestId）
    bridge = FakeBridge()
    epc_simulator.handle_command(
        "write",
        {
            "type": "command",
            "action": "write",
            "requestId": "sim-2",
            "area": 1,
            "start": 1,
            "data": "3000E2A",
        },
        bridge,
        state,
        provider,
    )
    check("非法写命令只回一条事件", len(bridge.events) == 1, str(bridge.events))
    if bridge.events:
        event = bridge.events[0]
        check("非法写命令事件为 notice", event.get("type") == "notice", str(event))
        check("非法写命令提示级别为 error", event.get("level") == "error", str(event))
        check("非法写命令 code=invalid_write", event.get("code") == "invalid_write", str(event))
        check("非法写命令回显 requestId", event.get("requestId") == "sim-2", str(event))
        check(
            "非法写命令提示含原因",
            bool(event.get("message")) and "校验失败" in event.get("message", ""),
            str(event.get("message")),
        )
    check("非法写命令不改变读取状态", state["reading"] is False)
    check(
        "非法写命令不发布 status 事件",
        not any(e.get("type") == "status" for e in bridge.events),
        str(bridge.events),
    )


def test_simulator_existing_commands() -> None:
    state = {"reading": False, "totalReads": 0, "unique": 0}
    provider = make_status_provider(state)
    bridge = FakeBridge()

    epc_simulator.handle_command("start_read", {}, bridge, state, provider)
    check("开始读取仍切换状态", state["reading"] is True)
    check(
        "开始读取仍发 status 事件",
        bridge.events and bridge.events[-1].get("type") == "status"
        and bridge.events[-1].get("reading") is True,
        str(bridge.events),
    )
    check("开始读取仍回 info 提示", bridge.notices[-1] == ("info", "已开始读取（模拟）"))

    epc_simulator.handle_command("stop_read", {}, bridge, state, provider)
    check("停止读取仍切换状态", state["reading"] is False)
    check(
        "停止读取仍发 status 事件",
        bridge.events[-1].get("type") == "status" and bridge.events[-1].get("reading") is False,
        str(bridge.events),
    )
    check("停止读取仍回 info 提示", bridge.notices[-1] == ("info", "已停止读取（模拟）"))

    epc_simulator.handle_command("clear", {}, bridge, state, provider)
    check("清空命令仍发 clear 事件", bridge.events[-1].get("type") == "clear", str(bridge.events))


def main() -> int:
    test_parse_valid()
    test_parse_invalid()
    test_not_implemented()
    test_source_has_no_write_sdk()
    test_simulator_write_branch()
    test_simulator_existing_commands()

    print("=" * 60)
    if FAILED:
        print(f"FAILED ({len(FAILED)}): " + ", ".join(FAILED))
        return 1
    print("ALL PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
