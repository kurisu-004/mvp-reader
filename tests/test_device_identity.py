#!/usr/bin/env python3
"""验证 HID 设备身份与接口选择（R4）。

    uv run python tests/test_device_identity.py

不接真实读写器：既直接构造枚举字典，也通过 fake_reader 的枚举替身
验证拔出（枚举为空）与厂商数据接口选择。
"""

from __future__ import annotations

import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.join(ROOT, "tests"))

import fake_reader  # noqa: E402

from reader_link import (  # noqa: E402
    VENDOR_USAGE_PAGE,
    device_identity,
    find_device,
    list_interfaces,
    pick_data_interface,
    select_data_interface,
)

FAILED: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -> {detail}" if detail else ""))
    if not ok:
        FAILED.append(name)


def make_dev(
    path: bytes = b"DevSrvsID:100",
    serial: str = "SN-100",
    usage_page: int = VENDOR_USAGE_PAGE,
    interface_number: int = 0,
    usage: int = 1,
) -> dict:
    """构造一个 HID 枚举字典（字段与 hid.enumerate 一致）。"""
    return {
        "path": path,
        "vendor_id": 0x03EB,
        "product_id": 0x2421,
        "serial_number": serial,
        "manufacturer_string": "GXWL-RFID",
        "product_string": "Keyboard in FS Mode",
        "usage_page": usage_page,
        "usage": usage,
        "interface_number": interface_number,
    }


def test_identity() -> None:
    dev = make_dev()
    identity = device_identity(dev)
    check(
        "身份为 (serial, usage_page, interface_number)",
        identity == ("SN-100", VENDOR_USAGE_PAGE, 0),
        str(identity),
    )

    # 拔插后 macOS 的 path 会变化，但身份必须保持不变
    moved = {**dev, "path": b"DevSrvsID:987654321"}
    check("path 变化后身份不变", device_identity(moved) == identity, str(device_identity(moved)))
    found = find_device([moved], identity)
    check("find_device 忽略 path 仍命中同一设备", found is moved, repr(found))

    # usage_page / serial_number / interface_number 任一不同都不算同一设备
    for label, changed in (
        ("usage_page", {**moved, "usage_page": 0x0001}),
        ("serial_number", {**moved, "serial_number": "SN-OTHER"}),
        ("interface_number", {**moved, "interface_number": 1}),
    ):
        check(f"{label} 不同则 find_device 返回 None", find_device([changed], identity) is None)

    check("空列表找不到设备", find_device([], identity) is None)
    check("非法身份返回 None", find_device([moved], ("only-one",)) is None)

    # 字段规范化：bytes 解码、缺失用 "" / -1
    check(
        "bytes 序列号解码为 str",
        device_identity({"serial_number": b"SN-BYTES"}) == ("SN-BYTES", -1, -1),
        str(device_identity({"serial_number": b"SN-BYTES"})),
    )
    check(
        "缺失字段规范化为空串 / -1",
        device_identity({}) == ("", -1, -1),
        str(device_identity({})),
    )


def test_selection() -> None:
    devices = [
        make_dev(path=b"DevSrvsID:1", serial="zzz", interface_number=5, usage=1),
        make_dev(
            path=b"DevSrvsID:2",
            serial="zzz",
            usage_page=0x0001,
            interface_number=1,
            usage=6,
        ),
        make_dev(path=b"DevSrvsID:3", serial="aaa", interface_number=2, usage=1),
        make_dev(path=b"DevSrvsID:4", serial="aaa", interface_number=0, usage=1),
    ]

    chosen = select_data_interface(devices)
    check(
        "多个 0xFF00 时按 (serial, interface) 字典序选第一个",
        chosen is not None and device_identity(chosen) == ("aaa", VENDOR_USAGE_PAGE, 0),
        repr(chosen),
    )

    # 枚举顺序变化不应影响选择结果
    reversed_devices = list(reversed(devices))
    chosen_reversed = select_data_interface(reversed_devices)
    check(
        "枚举顺序变化后选择结果一致",
        chosen_reversed is not None
        and device_identity(chosen_reversed) == device_identity(chosen),
        repr(chosen_reversed),
    )

    check("空列表返回 None", select_data_interface([]) is None)
    check(
        "没有 0xFF00 接口时返回 None",
        select_data_interface([devices[1]]) is None,
        str(devices[1].get("usage_page")),
    )

    # GUI 兼容：pick_data_interface 仍取枚举顺序里的第一个 0xFF00
    picked = pick_data_interface(devices)
    check(
        "pick_data_interface 保留取第一个 0xFF00 的旧行为",
        picked is devices[0],
        repr(picked),
    )
    check(
        "pick_data_interface 会跳过非厂商接口",
        pick_data_interface([devices[1], devices[0]]) is devices[0],
    )


def test_enumeration_and_hotplug() -> None:
    fake_reader.STATE["present"] = True
    devices = list_interfaces()
    check("假设备插入时枚举到 2 个接口", len(devices) == 2, str(len(devices)))
    vendor = select_data_interface(devices)
    check(
        "枚举结果里能选出厂商数据接口",
        vendor is not None and vendor.get("usage_page") == VENDOR_USAGE_PAGE,
        repr(vendor),
    )
    if vendor is not None:
        identity = device_identity(vendor)
        check(
            "假设备身份稳定可匹配",
            find_device(devices, identity) is vendor,
            str(identity),
        )

    # 拔出：枚举返回空列表，两个选择函数都应安全返回 None
    fake_reader.STATE["present"] = False
    check("拔出后 list_interfaces() 为空", list_interfaces() == [])
    check("拔出后 select_data_interface 返回 None", select_data_interface(list_interfaces()) is None)
    check("拔出后 pick_data_interface 返回 None", pick_data_interface(list_interfaces()) is None)
    fake_reader.STATE["present"] = True


def main() -> int:
    restore = fake_reader.install()
    original_present = fake_reader.STATE.get("present", True)
    try:
        test_identity()
        test_selection()
        test_enumeration_and_hotplug()
    finally:
        fake_reader.STATE["present"] = original_present
        restore()

    print("=" * 60)
    if FAILED:
        print(f"FAILED ({len(FAILED)}): " + ", ".join(FAILED))
        return 1
    print("ALL PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
