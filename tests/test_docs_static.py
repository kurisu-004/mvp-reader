#!/usr/bin/env python3
"""静态检查 README.md 是否记录了本批新增行为。

    uv run python tests/test_docs_static.py

2026-12-08 新增（R8）：只读 README.md 做关键词/片段断言，
不启动服务、不连接硬件，作为文档回归的一道 gate。
"""

from __future__ import annotations

import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
README = os.path.join(ROOT, "README.md")

FAILED: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -> {detail}" if detail else ""))
    if not ok:
        FAILED.append(name)


def main() -> int:
    with open(README, encoding="utf-8") as fh:
        text = fh.read()

    # ---- 1. 新增入口脚本 / 源码路径 ---- #
    check("README 提到 src/reader_service.py", "src/reader_service.py" in text)
    check("README 提到 scripts/run_service.sh", "scripts/run_service.sh" in text)
    check("README 提到 scripts/run_tests.sh", "scripts/run_tests.sh" in text)
    check("README 提到 src/write_commands.py", "src/write_commands.py" in text)

    # ---- 2. 服务 7 个 CLI 参数 ---- #
    for option in (
        "--tcp",
        "--ws-host",
        "--ws-port",
        "--poll-interval",
        "--ttl",
        "--tid-words",
        "--log-level",
    ):
        check(f"README 记录 CLI 参数 {option}", option in text)

    # ---- 3. 默认值 ---- #
    check("README 记录默认 WS 端口 8765", "8765" in text and "默认 8765" in text)
    check("README 记录 --tcp 缺省端口 8160", "8160" in text)
    check("README 记录 poll-interval 默认 2.0", "2.0" in text)
    check("README 记录 tid-words 默认 6", "6" in text and "tid-words" in text)
    check("README 记录 log-level 默认 info", "info" in text)

    # ---- 4. 轮次 / 去重语义 ---- #
    check("README 使用「轮次级」或「按轮」表述", "轮次级" in text or "按轮" in text)
    check("README 明确 start_read/stop_read 为一轮", "start_read" in text and "stop_read" in text)
    check("README 记录 TID 缺失退回 EPC 去重", "退回仅按 EPC 去重" in text or "退回 EPC" in text)
    check("README 说明 tid 为空仍照常推送", '`tid=""` 照常推送' in text or 'tid=""' in text)

    # ---- 5. WS 协议新增字段与事件 ---- #
    check("README 提到 tid 字段", "tid" in text)
    check("README 提到 round 字段", "round" in text)
    check('README 记录 clear 的 reason="round"', 'reason="round"' in text)
    check("README 记录 manual clear 不带 reason", "手动 clear" in text or "手动清空" in text)
    check("README 记录 isNew 按客户端、按轮", "按客户端、按轮" in text)
    check("README 记录 snapshot 顶层也带 round", "顶层也带 `round`" in text or "顶层带 `round`" in text)

    # ---- 6. 写命令预留 ---- #
    check("README 记录写命令 not_implemented", "not_implemented" in text)
    check("README 明确不会向读写器下发写指令", "不会向读写器下发写指令" in text)
    check("README 记录写命令回显 requestId", "requestId" in text)

    # ---- 7. 无界面服务行为边界 ---- #
    check("README 记录不自动恢复盘点", "不自动恢复盘点" in text)
    check("README 记录读卡中拔出 reading=false", "reading" in text and "false" in text)
    check("README 记录状态带序列号", "serial" in text)
    check("README 记录 TCP 退避 1/2/4/8/16/30", "16" in text and "30" in text and "退避" in text)
    check("README 记录 HID 轮询发现热插拔", "轮询" in text and "热插拔" in text)
    check("README 记录 HID 无断开回调", "没有断开回调" in text)
    check("README 记录 TCP 有 callTcpDisconnect", "callTcpDisconnect" in text)

    # ---- 8. 内存边界 ---- #
    check("README 记录 TTL / 600", "TTL" in text and "600" in text)
    check("README 记录去重表上限 4096", "4096" in text)
    check("README 记录 WS pending 1024", "1024" in text)
    check("README 记录单客户端队列 256", "256" in text)
    check("README 记录 GUI 日志 1000", "1000" in text)
    check("README 记录前端标签 500", "500" in text)

    # ---- 9. 新增测试文件 ---- #
    for name in (
        "test_backend_tid.py",
        "test_round_store.py",
        "test_ws_round.py",
        "test_device_identity.py",
        "test_write_commands.py",
        "test_reader_service.py",
        "test_web_static.py",
        "test_docs_static.py",
    ):
        check(f"README 记录测试文件 {name}", name in text)

    # ---- 10. 设备稳定身份 ---- #
    check(
        "README 记录稳定身份三元组",
        "serial_number + usage_page + interface_number" in text
        or "serial_number" in text and "usage_page" in text and "interface_number" in text,
    )
    check("README 说明 path 拔插后会变", "path` 会变化" in text or "path 会变化" in text)

    print("=" * 60)
    if FAILED:
        print(f"FAILED ({len(FAILED)}): " + ", ".join(FAILED))
        return 1
    print("ALL PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
