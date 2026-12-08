#!/usr/bin/env python3
"""不接硬件验证后端逻辑：去重容器、连接、盘点启停。

    uv run python tests/test_gui_backend.py
"""

from __future__ import annotations

import os
import sys
import threading
import time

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


def wait_until(predicate, timeout: float = 4.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


def test_tag_store() -> None:
    from reader_backend import TagInfo, TagStore, format_tag

    store = TagStore()
    first = store.add(TagInfo(epc="e20034120001", pc="3000", antenna=1, rssi=60, tid="E280"))
    check("新 EPC 写入", first is not None and first[1] is True)
    if first:
        check("首次计数为 1", first[0].count == 1, str(first[0].count))
        check("EPC 统一大写", first[0].epc == "E20034120001", first[0].epc)

    again = store.add(TagInfo(epc="E200 3412 0001", pc="3000", antenna=2, rssi=88, tid="E280"))
    check("同一 EPC 不去重成新行", again is not None and again[1] is False)
    if again:
        check("重复读取累加计数", again[0].count == 2, str(again[0].count))
        check("重复读取刷新 RSSI", again[0].rssi == 88, str(again[0].rssi))
        check("保留最佳 RSSI", again[0].best_rssi == 88, str(again[0].best_rssi))
        check("重复读取更新天线", again[0].antenna == 2, str(again[0].antenna))

    other = store.add(TagInfo(epc="DEADBEEF", antenna=1, rssi=40))
    check("不同 EPC 新增一行", other is not None and other[1] is True)
    check("去重后共 2 张", store.unique_count == 2, str(store.unique_count))
    check("总读取次数 3", store.total_reads == 3, str(store.total_reads))

    empty = store.add(TagInfo(epc="   "))
    check("空 EPC 不记录", empty is None and store.total_reads == 3)

    records = store.records()
    check("记录按首次读取排序", records[0].epc == "E20034120001", records[0].epc)

    text = format_tag(records[0])
    check("format_tag 含 EPC", records[0].epc in text)
    check("format_tag 含读取次数", "读取次数" in text)

    cleared = store.clear()
    check("清空返回条数", cleared == 2, str(cleared))
    check("清空后计数归零", store.unique_count == 0 and store.total_reads == 0)


def test_backend() -> None:
    from reader_backend import ReaderBackend, describe_interface

    backend = ReaderBackend()
    seen: list[tuple[str, bool]] = []
    lock = threading.Lock()

    def on_tag(record, is_new):
        with lock:
            seen.append((record.epc, is_new))

    backend.on_tag = on_tag

    # ---- 1. 枚举与接口选择 ---- #
    devices = backend.scan_hid()
    check("枚举到 2 个 HID 接口", len(devices) == 2, str(len(devices)))
    default = backend.default_hid()
    check(
        "默认挑中厂商数据接口(0xFF00)",
        default is not None and default["usage_page"] == 0xFF00,
        str(default["path"]) if default else "None",
    )
    label = describe_interface(default)
    check("接口描述带厂商数据接口字样", "厂商数据接口" in label, label)

    # ---- 2. 连接与设备信息 ---- #
    target = backend.connect_hid(default)
    check("连接成功", backend.connected, backend.target)
    check("连接目标含 USB-HID", "USB-HID" in target, target)
    info = backend.reader_info()
    check("读到序列号", info.get("serial") == "R8008000019010000001", str(info))

    # ---- 3. 连续盘点 + 去重 ---- #
    fake_reader.STATE["epc_repeat"] = 3
    rc = backend.start_inventory([1], continuous=True)
    check("连续盘点命令被受理", rc == 0, str(rc))
    check("后端进入读取状态", backend.is_reading)
    check(
        "收到 3 次上报",
        wait_until(lambda: backend.store.total_reads >= 3),
        str(backend.store.total_reads),
    )
    check("去重后只有 1 张", backend.store.unique_count == 1, str(backend.store.unique_count))
    record = backend.store.records()[0]
    check("EPC 正确", record.epc == fake_reader.FAKE_TAG["epc"].upper(), record.epc)
    check("重复计数为 3", record.count == 3, str(record.count))
    check("RSSI 正确", record.rssi == fake_reader.FAKE_TAG["rssi"], str(record.rssi))
    with lock:
        check("on_tag 被回调 3 次", len(seen) == 3, str(len(seen)))
        check("只有第一条是新 EPC", [is_new for _epc, is_new in seen] == [True, False, False])

    stop_rc = backend.stop_inventory()
    check("停止命令被受理", stop_rc == 0, str(stop_rc))
    check("停止后退出读取状态", not backend.is_reading)

    try:
        backend.reissue_inventory([1])
        check("停止后单次重发被拒绝", False, "没有抛异常")
    except RuntimeError as ex:
        check("停止后单次重发被拒绝", "已请求停止" in str(ex), str(ex))

    # ---- 4. 单次盘点模式重发（2026-12-08：start 开启新一轮，计数从 1 重新累计） ---- #
    backend.start_inventory([1], continuous=False)
    check("单次盘点进入读取状态", backend.is_reading)
    check(
        "新一轮重新收到上报",
        wait_until(lambda: backend.store.total_reads >= fake_reader.STATE["epc_repeat"]),
        str(backend.store.total_reads),
    )
    check("新一轮去重后只有 1 张", backend.store.unique_count == 1, str(backend.store.unique_count))
    record = backend.store.records()[0]
    check(
        "新一轮计数从 1 重新累计到本轮次数",
        record.count == fake_reader.STATE["epc_repeat"],
        str(record.count),
    )
    check(
        "新一轮 total_reads 等于本轮次数",
        backend.store.total_reads == fake_reader.STATE["epc_repeat"],
        str(backend.store.total_reads),
    )
    check("新一轮记录 round_id 为 2", record.round_id == 2, str(record.round_id))
    backend.stop_inventory()
    check("单次盘点后仍是同一张卡", backend.store.unique_count == 1)

    # ---- 5. 断开 ---- #
    backend.disconnect()
    check("断开后 connected=False", not backend.connected)
    try:
        backend.start_inventory([1])
        check("断开后启动盘点报错", False, "没有抛异常")
    except RuntimeError as ex:
        check("断开后启动盘点报错", "尚未连接" in str(ex), str(ex))

    fake_reader.STATE["epc_repeat"] = 1


def main() -> int:
    restore = fake_reader.install()
    try:
        test_tag_store()
        test_backend()
    finally:
        restore()

    print("=" * 60)
    if FAILED:
        print(f"FAILED ({len(FAILED)}): " + ", ".join(FAILED))
        return 1
    print("ALL PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
