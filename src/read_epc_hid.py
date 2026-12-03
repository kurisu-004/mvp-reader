#!/usr/bin/env python3
"""USB-HID 模式：启动一次单次盘点，读到 EPC 后打印到控制台。

用法:
    uv run python src/read_epc_hid.py              # 单次读卡
    uv run python src/read_epc_hid.py --list       # 只列 HID 接口，不连接
    uv run python src/read_epc_hid.py --antenna 2  # 指定天线（可多选）
    uv run python src/read_epc_hid.py --timeout 15 --trace

参考厂商资料:
    python-api/RFID读写器开发指南-Python.pdf  §3.5 USB-HID 连接 / §4.1 标签上报事件
    python-api/example/ReadEpc.py
"""

from __future__ import annotations

import argparse
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from reader_link import (  # noqa: E402
    antenna_mask,
    describe_interfaces,
    list_interfaces,
    open_hid_client,
    pick_data_interface,
)
from uhf.reader import (  # noqa: E402
    EnumG,
    LogBaseEpcInfo,
    MsgBaseInventoryEpc,
    MsgBaseStop,
)


def format_epc(info: LogBaseEpcInfo) -> str:
    """把一条标签上报信息格式化成多行文本。"""
    lines = [
        f"  EPC      : {info.epc}",
        f"  PC       : {info.pc}",
        f"  天线     : {info.antId}",
        f"  RSSI     : {info.rssi}",
        f"  结果码   : {info.result} ({'成功' if info.result == 0 else '失败'})",
    ]
    if info.tid:
        lines.append(f"  TID      : {info.tid}")
    if info.userData:
        lines.append(f"  UserData : {info.userData}")
    if info.reserved:
        lines.append(f"  Reserved : {info.reserved}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="USB-HID 单次读取 EPC", formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--list", action="store_true", help="只列出 HID 接口后退出")
    parser.add_argument("--antenna", type=int, nargs="+", default=[1], help="天线号，默认 1")
    parser.add_argument("--timeout", type=float, default=8.0, help="等待标签上报的秒数，默认 8")
    parser.add_argument("--trace", action="store_true", help="打印收发报文 hex")
    args = parser.parse_args(argv)

    devices = list_interfaces()
    if not devices:
        print("没找到读写器 HID 设备，请检查 USB 连接。")
        return 2

    describe_interfaces(devices)

    if args.list:
        return 0

    dev = pick_data_interface(devices)
    if dev is None:
        print("\n没找到厂商数据接口（usage page 0xFF00）。")
        return 2

    print(f"\n打开厂商数据接口 {dev['path']!r} …")
    client, opened = open_hid_client(dev)
    if not opened:
        return 3
    print("已连接。")
    client.printLog = args.trace

    tags: list[LogBaseEpcInfo] = []
    done = threading.Event()

    def on_epc(info: LogBaseEpcInfo) -> None:
        tags.append(info)
        done.set()

    def on_epc_over(_over) -> None:
        done.set()

    client.callEpcInfo = on_epc
    client.callEpcOver = on_epc_over

    try:
        mask = antenna_mask(args.antenna)
        print(f"\n启动单次盘点（天线 {args.antenna}，掩码 0x{mask:X}）…")
        msg = MsgBaseInventoryEpc(mask, EnumG.InventoryMode_Single.value)
        rc = client.sendSynMsg(msg, timeout=3.0)
        if rc != 0:
            print(f"盘点命令失败：rtCode={rc} rtMsg={msg.rtMsg}")
            return 4
        print(f"盘点命令已受理：{msg.rtMsg}")

        deadline = time.monotonic() + args.timeout
        while not done.is_set() and time.monotonic() < deadline:
            done.wait(0.2)

        client.sendSynMsg(MsgBaseStop(), timeout=3.0)
    except KeyboardInterrupt:
        print("\n已中断。")
    finally:
        client.close()

    print()
    if not tags:
        print(f"{args.timeout:g}s 内没有读到标签。请确认：")
        print("  1. 读写器已上电、天线功率正常（可用 MsgAppGetReaderInfo / MsgBaseGetPower 排查）；")
        print("  2. 标签在天线感应范围内；")
        print("  3. 标签是 ISO18000-6C（EPC）标签，而不是 6B / 国标标签。")
        return 5

    print(f"共读到 {len(tags)} 条标签：")
    for i, info in enumerate(tags, 1):
        print(f"[{i}]")
        print(format_epc(info))
    return 0


if __name__ == "__main__":
    sys.exit(main())
