#!/usr/bin/env python3
"""不接硬件验证 TID 读取：盘点命令参数、TID 上报、缺 TID/读取失败时的兜底。

    uv run python tests/test_backend_tid.py
"""

from __future__ import annotations

import os
import sys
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


def reset_state(
    *, tid_present: bool = True, epc_result: int = 0, present: bool = True, epc_repeat: int = 1
) -> None:
    """每段用例开始前把假读写器恢复成默认配置。"""
    fake_reader.STATE["tid_present"] = tid_present
    fake_reader.STATE["epc_result"] = epc_result
    fake_reader.STATE["present"] = present
    fake_reader.STATE["epc_repeat"] = epc_repeat
    fake_reader.STATE["seen_mids"].clear()
    fake_reader.STATE["last_inventory_cdata_hex"] = ""
    fake_reader.STATE["last_inventory_tid"] = None


def _connect(backend):
    dev = backend.default_hid()
    assert dev is not None
    backend.connect_hid(dev)


def test_default_tid_parameter() -> None:
    from reader_backend import ReaderBackend

    reset_state()
    backend = ReaderBackend()  # 默认 tid_words=6
    check("默认 tid_words=6", backend.tid_words == 6, str(backend.tid_words))
    check("默认 TID 模式 Auto", backend.tid_mode == 0, str(backend.tid_mode))

    try:
        _connect(backend)
        rc = backend.start_inventory([1], continuous=True)
        check("连续盘点命令被受理", rc == 0, str(rc))

        # 实际 SDK 的 cData：antennaEnable(4B) + inventoryMode(1B)
        #                    + PID 0x02(1B) + mode(1B) + dataLen(1B)
        # 默认配置（1 号天线 + 连续模式 + Auto + 6 word）应为
        #   00000001 01 02 00 06
        # 注：任务书里的 "000000020000000000000006" 是按 4 字节整数编码推算的，
        # 与实际 SDK（DynamicBuffer.putInt 只写 1 字节）不符；这里按实机编码断言。
        cdata = fake_reader.STATE["last_inventory_cdata_hex"]
        check("盘点帧携带 readTid 参数", cdata == "0000000101020006", cdata)
        check(
            "readTid 参数为 Auto + 6 word",
            fake_reader.STATE["last_inventory_tid"] == (0, 6),
            str(fake_reader.STATE["last_inventory_tid"]),
        )
        check(
            "盘点命令含 TID 参数片段 020006",
            "020006" in cdata,
            cdata,
        )

        # 重发盘点同样要带 TID 参数
        rc2 = backend.reissue_inventory([1])
        check("重发盘点命令被受理", rc2 == 0, str(rc2))
        cdata2 = fake_reader.STATE["last_inventory_cdata_hex"]
        check("重发盘点帧携带 readTid 参数", "020006" in cdata2, cdata2)
        check(
            "重发盘点 readTid 参数不变",
            fake_reader.STATE["last_inventory_tid"] == (0, 6),
            str(fake_reader.STATE["last_inventory_tid"]),
        )

        check(
            "收到标签上报",
            wait_until(lambda: backend.store.total_reads >= 1),
            str(backend.store.total_reads),
        )
        record = backend.store.records()[0]
        check("EPC 正确", record.epc == fake_reader.FAKE_TAG["epc"].upper(), record.epc)
        check(
            "TID 已大写上报",
            record.tid == fake_reader.FAKE_TAG["tid"].upper(),
            record.tid,
        )
    finally:
        backend.disconnect()


def test_tid_missing_falls_back_to_epc() -> None:
    from reader_backend import ReaderBackend

    reset_state(tid_present=False)
    backend = ReaderBackend(tid_words=6)
    calls: list[str] = []
    backend.on_tag = lambda record, _is_new: calls.append(record.epc)

    try:
        _connect(backend)
        rc = backend.start_inventory([1], continuous=True)
        check("缺 TID 时盘点仍被受理", rc == 0, str(rc))
        check("盘点帧仍请求了 readTid", "020006" in fake_reader.STATE["last_inventory_cdata_hex"])
        check(
            "缺 TID 时仍收到上报",
            wait_until(lambda: backend.store.total_reads >= 1),
            str(backend.store.total_reads),
        )
        check("缺 TID 时仍记录一张卡", backend.store.unique_count == 1, str(backend.store.unique_count))
        record = backend.store.records()[0]
        check("缺 TID 时 tid 为空串", record.tid == "", repr(record.tid))
        check(
            "缺 TID 时 on_tag 仍被调用",
            wait_until(lambda: len(calls) >= 1),
            str(len(calls)),
        )
    finally:
        backend.disconnect()


def test_epc_result_nonzero_still_recorded() -> None:
    from reader_backend import ReaderBackend

    reset_state(epc_result=1, tid_present=True)
    backend = ReaderBackend(tid_words=6)

    try:
        _connect(backend)
        rc = backend.start_inventory([1], continuous=True)
        check("读取失败码场景盘点被受理", rc == 0, str(rc))
        check(
            "result!=0 但 EPC 非空仍记录",
            wait_until(lambda: backend.store.unique_count >= 1),
            str(backend.store.unique_count),
        )
        record = backend.store.records()[0]
        check("EPC 仍正确", record.epc == fake_reader.FAKE_TAG["epc"].upper(), record.epc)
        check("记录保留 result 码", record.result == 1, str(record.result))
        check("总读取次数仍累加", backend.store.total_reads >= 1, str(backend.store.total_reads))
    finally:
        backend.disconnect()


def test_invalid_tid_words() -> None:
    from reader_backend import ReaderBackend

    for value in (0, 17, -1):
        try:
            ReaderBackend(tid_words=value)
            check(f"非法 tid_words={value} 抛 ValueError", False, "没有抛异常")
        except ValueError as ex:
            check(f"非法 tid_words={value} 抛 ValueError", "tid_words" in str(ex), str(ex))

    for value in (1, 16):
        try:
            ReaderBackend(tid_words=value)
            check(f"边界 tid_words={value} 可用", True, str(value))
        except ValueError as ex:
            check(f"边界 tid_words={value} 可用", False, str(ex))

    backend = ReaderBackend(tid_words=4, tid_mode=1)
    check("可指定 tid_mode=Fixed", backend.tid_mode == 1 and backend.tid_words == 4)


def main() -> int:
    restore = fake_reader.install()
    try:
        test_default_tid_parameter()
        test_tid_missing_falls_back_to_epc()
        test_epc_result_nonzero_still_recorded()
        test_invalid_tid_words()
    finally:
        reset_state()
        restore()

    print("=" * 60)
    if FAILED:
        print(f"FAILED ({len(FAILED)}): " + ", ".join(FAILED))
        return 1
    print("ALL PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
