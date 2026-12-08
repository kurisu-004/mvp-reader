#!/usr/bin/env python3
"""无硬件演示：用模拟标签流驱动 WebSocket 推送，验证网页端表单绑定。

    uv run python src/epc_simulator.py                 # 默认 127.0.0.1:8765
    uv run python src/epc_simulator.py --port 9000      # 换端口
    uv run python src/epc_simulator.py --http-port 8080 # 网页静态服务端口
    uv run python src/epc_simulator.py --host 0.0.0.0   # 允许局域网访问

做三件事：
    1. 起 WebSocket 广播桥（与桌面端 GUI 里跑的是同一份代码）
    2. 起一个静态文件服务，把 web/ 目录发出去
    3. 定时模拟读写器上报：同一张卡反复上报（验证主机侧去重），
       偶尔换一张新卡（验证前端「新 EPC」提示与自动填表）
"""

from __future__ import annotations

import argparse
import functools
import http.server
import os
import random
import socket
import sys
import threading
import time
from collections.abc import Callable

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from epc_ws_server import EpcWebSocketBridge  # noqa: E402
from write_commands import (  # noqa: E402
    ERROR_INVALID_WRITE,
    not_implemented_response,
    parse_write_command,
)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WEB_DIR = os.path.join(ROOT, "web")

# 模拟的标签库：EPC -> (pc, tid, rssi)
SIM_TAGS = {
    "E20034120123456789000001": ("3000", "E2806894000000000000000A", 72),
    "E20034120123456789000002": ("3000", "E2806894000000000000000B", 66),
    "E20034120123456789000003": ("3200", "E2806894000000000000000C", 58),
    "E20034120123456789000004": ("3000", "E2806894000000000000000D", 81),
}

# 每读满这么多轮，换一张「刚进场地」的新卡（触发前端的 isNew / 自动填表）
NEW_TAG_EVERY = 4


class _StaticHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, fmt: str, *args) -> None:  # 静音访问日志
        pass

    def end_headers(self) -> None:
        # 改完前端刷新即可生效，不吃浏览器缓存
        self.send_header("Cache-Control", "no-store")
        super().end_headers()


def _free_port(preferred: int) -> int:
    """端口被占就自动往后找一个空闲端口。"""
    for port in range(preferred, preferred + 20):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind(("127.0.0.1", port))
            except OSError:
                continue
            return port
    raise RuntimeError(f"{preferred}~{preferred + 20} 端口都被占用了")


def simulate(bridge: EpcWebSocketBridge, interval: float = 1.2, state: dict | None = None) -> None:
    """按固定节奏模拟盘点上报。

    state 里放 {"reading": bool}：前端点「开始读取 / 停止读取」时会改它，
    模拟器据此决定是否继续上报，行为与真实读写器一致。
    """
    state = state if state is not None else {"reading": True}
    counts: dict[str, int] = {}
    order = list(SIM_TAGS)
    index = 0
    rounds = 0
    serial = 100
    while True:
        if not state.get("reading"):
            time.sleep(interval)
            continue

        # 70% 概率重复上报当前这张卡（验证去重），30% 概率换新卡
        if random.random() < 0.3:
            index = (index + 1) % len(order)
        epc = order[index]

        # 每几轮插一张全新的卡：前端应当把它当成 isNew 并自动填表
        rounds += 1
        if rounds % NEW_TAG_EVERY == 0:
            serial += 1
            epc = f"E2003412012345678901{serial:04X}"
            order.append(epc)
            SIM_TAGS[epc] = ("3000", "E28068940000000000000FFFF", random.randint(50, 85))

        pc, tid, rssi = SIM_TAGS[epc]
        counts[epc] = counts.get(epc, 0) + 1
        state["totalReads"] = state.get("totalReads", 0) + 1
        state["unique"] = len(counts)
        jitter = random.randint(-6, 6)
        bridge.publish_tag(
            {
                "epc": epc,
                "pc": pc,
                "antenna": random.randint(1, 2),
                "rssi": max(20, min(95, rssi + jitter)),
                "tid": tid,
                "count": counts[epc],
                "first_seen": time.time(),
                "last_seen": time.time(),
            }
        )
        time.sleep(interval)


def _handle_write(payload: dict, bridge: EpcWebSocketBridge) -> None:
    """写命令只做校验并明确拒绝，绝不向任何设备下发写操作。

    2026-12-08 新增（R7）：校验失败 notify error（invalid_write），
    校验通过 notify warn（not_implemented）。
    2026-12-08 修改（review 第 1 轮修复）：两条通知都改为结构化 notice，
    带 code 与 requestId，前端可把结果与请求关联起来。
    """
    raw = payload if isinstance(payload, dict) else {}
    request, reason = parse_write_command(raw)
    raw_request_id = raw.get("requestId", raw.get("request_id", ""))
    request_id = str(raw_request_id).strip() if raw_request_id is not None else ""
    if request is None:
        bridge.publish_event(
            "notice",
            level="error",
            message=f"写命令校验失败：{reason}",
            code=ERROR_INVALID_WRITE,
            requestId=request_id,
        )
        return
    response = not_implemented_response(request)
    bridge.publish_event(
        "notice",
        level="warn",
        message=response["message"],
        code=response.get("code", ""),
        requestId=response.get("requestId", ""),
    )


def handle_command(
    action: str,
    data: dict,
    bridge: EpcWebSocketBridge,
    state: dict,
    status_provider: Callable[[], dict],
) -> None:
    """执行前端下发的指令（模拟器没有真实硬件，只切状态）。

    2026-12-08 修改：从 main() 内联回调抽到模块级，便于测试直接调用；
    新增 write 分支，只做参数校验并回 not_implemented。
    start_read / stop_read / clear 的行为保持不变。
    """
    if action == "start_read":
        state["reading"] = True
        bridge.publish_event("status", **status_provider())
        bridge.notify("info", "已开始读取（模拟）")
    elif action == "stop_read":
        state["reading"] = False
        bridge.publish_event("status", **status_provider())
        bridge.notify("info", "已停止读取（模拟）")
    elif action == "clear":
        bridge.publish_event("clear")
    elif action == "write":
        _handle_write(data, bridge)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="EPC 网页推送演示（无需读写器硬件）")
    parser.add_argument("--host", default="127.0.0.1", help="WebSocket 监听地址（默认 127.0.0.1）")
    parser.add_argument("--port", type=int, default=8765, help="WebSocket 端口（默认 8765）")
    parser.add_argument("--http-port", type=int, default=8000, help="网页静态服务端口（默认 8000）")
    parser.add_argument("--interval", type=float, default=1.2, help="模拟上报间隔秒数（默认 1.2）")
    args = parser.parse_args(argv)

    http_port = _free_port(args.http_port)
    ws_port = _free_port(args.port)

    # 模拟读写器的状态：前端可以远程启停
    state = {"reading": True, "totalReads": 0, "unique": 0}

    def status_payload() -> dict:
        return {
            "reading": state["reading"],
            "connected": True,
            "totalReads": state["totalReads"],
            "unique": state["unique"],
        }

    def on_command(action: str, _data: dict) -> None:
        """交给模块级 handle_command；write 分支只校验并拒绝。"""
        handle_command(action, _data, bridge, state, status_payload)

    bridge = EpcWebSocketBridge(
        host=args.host,
        port=ws_port,
        status_provider=status_payload,
        command_handler=on_command,
    )
    try:
        bridge.start()
    except Exception as ex:  # noqa: BLE001
        print(f"WebSocket 启动失败：{ex}", file=sys.stderr)
        return 1

    handler = functools.partial(_StaticHandler, directory=WEB_DIR)
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", http_port), handler)
    threading.Thread(target=httpd.serve_forever, name="http", daemon=True).start()

    print("=" * 62)
    print("  EPC 网页推送演示已启动（模拟数据，无需读写器）")
    print("=" * 62)
    print(f"  网页地址   http://127.0.0.1:{http_port}/")
    print(f"  WS 地址    {bridge.url}")
    print(f"  模拟标签   {len(SIM_TAGS)} 张，每 {args.interval}s 上报一次")
    print("  网页端可远程开始 / 停止读取")
    print("  Ctrl+C 退出")
    print("=" * 62)

    threading.Thread(
        target=simulate, args=(bridge, args.interval, state), name="sim", daemon=True
    ).start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n正在退出…")
    finally:
        httpd.shutdown()
        bridge.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
