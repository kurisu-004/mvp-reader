#!/usr/bin/env python3
"""无显示环境下验证 PyQt6 界面：假读写器 + 离屏渲染。

    uv run python tests/test_gui_offscreen.py

覆盖：刷新设备 → 连接 → 开始读取 → 连续收到同一张卡（去重）→ 停止 → 清空。
不接真实读写器，也不需要显示器（QT_QPA_PLATFORM=offscreen）。
"""

from __future__ import annotations

import os
import sys
import time

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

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


def wait_until(app, predicate, timeout: float = 6.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        app.processEvents()
        if predicate():
            return True
        time.sleep(0.02)
    app.processEvents()
    return predicate()


def main() -> int:
    from PyQt6.QtWidgets import QApplication

    import reader_gui

    restore = fake_reader.install()
    fake_reader.STATE["epc_repeat"] = 3
    app = QApplication.instance() or QApplication([])
    # 2026-12-08 修改（review 第 1 轮修复）：离屏测试禁用 WS，避免绑定默认 8765。
    window = reader_gui.MainWindow(ws_enabled=False)
    window.show()
    try:
        # ---- 1. 枚举设备 ---- #
        check(
            "启动后自动枚举到 2 个接口",
            wait_until(app, lambda: window.device_combo.count() == 2),
            str(window.device_combo.count()),
        )
        if window._devices:
            check(
                "默认选中厂商数据接口",
                window._devices[window.device_combo.currentIndex()]["usage_page"] == 0xFF00,
            )
        check("未连接时开始按钮禁用", not window.start_btn.isEnabled())

        # ---- 2. TCP 页面切换 ---- #
        window.link_combo.setCurrentIndex(1)
        check("切到 TCP 显示地址输入", window.link_stack.currentIndex() == 1)
        window.link_combo.setCurrentIndex(0)
        check("切回 HID 显示设备列表", window.link_stack.currentIndex() == 0)

        # ---- 3. 连接 ---- #
        window.connect_btn.click()
        check(
            "连接成功",
            wait_until(app, lambda: window.backend.connected and window.start_btn.isEnabled()),
            window.backend.target,
        )
        check(
            "读到读写器序列号",
            wait_until(app, lambda: "R8008000019010000001" in window.reader_serial.text()),
            window.reader_serial.text(),
        )

        # ---- 4. 开始读取，去重后只占一行 ---- #
        window.start_btn.click()
        check(
            "读取状态已启动",
            wait_until(app, lambda: window._reading and window.stop_btn.isEnabled()),
        )
        check(
            "收到 3 次上报",
            wait_until(app, lambda: window.backend.store.total_reads >= 3),
            str(window.backend.store.total_reads),
        )
        check(
            "表格只有 1 行",
            wait_until(app, lambda: window.table.rowCount() == 1),
            str(window.table.rowCount()),
        )
        if window.table.rowCount() == 1:
            check(
                "EPC 正确",
                window.table.item(0, 1).text() == fake_reader.FAKE_TAG["epc"].upper(),
                window.table.item(0, 1).text(),
            )
            check("次数显示 3", window.table.item(0, 2).text() == "3")
            check(
                "TID 列显示实际 TID",
                window.table.item(0, 5).text() == fake_reader.FAKE_TAG["tid"].upper(),
                window.table.item(0, 5).text(),
            )
        check("统计显示 3 次 / 1 张", "3" in window.stats_label.text())
        check("第一轮 round_id 为 1", window.backend.store.round_id == 1, str(window.backend.store.round_id))

        # ---- 5. 停止 ---- #
        window.stop_btn.click()
        check(
            "停止后退出读取状态",
            wait_until(
                app,
                lambda: not window._reading
                and not window.backend.is_reading
                and window._busy == 0,
            ),
        )
        check("停止后开始按钮恢复", window.start_btn.isEnabled())

        # ---- 6. 再次读取：开启新一轮，计数从 0 重新累计（轮次语义） ---- #
        # 2026-12-08 修改：换轮后 total_reads 与表格次数都从本轮重新开始，
        # 不再断言跨轮累计的 6 次；同时让假读写器不返回 TID 验证空值显示 `-`。
        fake_reader.STATE["tid_present"] = False
        window.start_btn.click()
        check(
            "换轮后进入第 2 轮",
            wait_until(app, lambda: window.backend.store.round_id == 2),
            str(window.backend.store.round_id),
        )
        check(
            "换轮后本轮收到 3 次上报（计数归零重计）",
            wait_until(
                app,
                lambda: window.backend.store.round_id == 2
                and window.backend.store.total_reads >= 3,
            ),
            str(window.backend.store.total_reads),
        )
        check(
            "换轮后同一 EPC 仍只有 1 行且次数为 3",
            wait_until(
                app,
                lambda: window.table.rowCount() == 1 and window.table.item(0, 2).text() == "3",
            ),
            f"rows={window.table.rowCount()}",
        )
        check(
            "未请求到 TID 时 TID 列显示 -",
            wait_until(
                app,
                lambda: window.table.rowCount() == 1 and window.table.item(0, 5).text() == "-",
            ),
            window.table.item(0, 5).text() if window.table.rowCount() == 1 else "",
        )
        check(
            "换轮后统计只算本轮",
            "3" in window.stats_label.text(),
            window.stats_label.text(),
        )
        fake_reader.STATE["tid_present"] = True
        window.stop_btn.click()
        wait_until(
            app,
            lambda: not window._reading
            and not window.backend.is_reading
            and window._busy == 0,
        )

        # ---- 7. 清空 ---- #
        window.clear_btn.click()
        check("清空后表格为空", window.table.rowCount() == 0)
        check("清空后去重计数归零", window.backend.store.unique_count == 0)

        # ---- 8. 表格行上限（review 第 1 轮修复） ---- #
        from reader_backend import TagInfo

        window._max_rows = 4
        epcs = [f"E2CAP{index:08X}" for index in range(6)]
        for epc in epcs:
            added = window.backend.store.add(
                TagInfo(epc=epc, tid="E280689400000000000000A1", antenna=1, rssi=50)
            )
            if added is not None:
                window._on_tag(*added)
        app.processEvents()
        check("表格行数不超过上限", window.table.rowCount() <= 4, str(window.table.rowCount()))
        check(
            "超限后最后一行是最新标签",
            window.table.rowCount() > 0 and window.table.item(window.table.rowCount() - 1, 1).text() == epcs[-1],
            window.table.item(window.table.rowCount() - 1, 1).text() if window.table.rowCount() else "",
        )
        check(
            "超限后行键索引与表格行数一致",
            len(window._row_by_key) == window.table.rowCount()
            and len(window._row_keys) == window.table.rowCount(),
            f"dict={len(window._row_by_key)} keys={len(window._row_keys)} rows={window.table.rowCount()}",
        )

    finally:
        window.close()
        app.processEvents()
        restore()
        fake_reader.STATE["epc_repeat"] = 1
        fake_reader.STATE["tid_present"] = True

    print("=" * 60)
    if FAILED:
        print(f"FAILED ({len(FAILED)}): " + ", ".join(FAILED))
        return 1
    print("ALL PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
