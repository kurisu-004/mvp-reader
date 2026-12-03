#!/usr/bin/env python3
"""不接硬件验证整条链路：假读写器 + 两个脚本的主流程。

    uv run python tests/run_fake_tests.py
"""

from __future__ import annotations

import io
import os
import sys
from contextlib import redirect_stdout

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


def run(main_func, argv: list[str]) -> tuple[int, str]:
    buf = io.StringIO()
    with redirect_stdout(buf):
        code = main_func(argv)
    return code, buf.getvalue()


def main() -> int:
    restore = fake_reader.install()
    try:
        import read_epc_hid
        import read_epc_trigger
        import reader_link

        # ---- 1. 接口选择：必须挑中厂商接口而不是键盘模拟接口 ---- #
        devices = reader_link.list_interfaces()
        dev = reader_link.pick_data_interface(devices)
        check(
            "选中厂商数据接口(0xFF00)",
            dev is not None and dev["usage_page"] == 0xFF00,
            str(dev["path"]) if dev else "None",
        )

        # ---- 2. 触发绑定命令编码必须与协议文档 4.2.12 示例一致 ---- #
        from uhf.reader import EnumG, MsgBaseInventoryEpc

        cont = MsgBaseInventoryEpc(
            reader_link.antenna_mask([1]), EnumG.InventoryMode_Inventory.value
        )
        single = MsgBaseInventoryEpc(
            reader_link.antenna_mask([1]), EnumG.InventoryMode_Single.value
        )
        check(
            "绑定命令编码(连续读)",
            reader_link.bound_command_hex(cont) == "0001021000050000000101",
            reader_link.bound_command_hex(cont),
        )
        check(
            "绑定命令编码(单次读)",
            reader_link.bound_command_hex(single) == "0001021000050000000100",
            reader_link.bound_command_hex(single),
        )

        # ---- 3. read_epc_hid: 单次读卡 ---- #
        code, out = run(read_epc_hid.main, ["--timeout", "3"])
        check(
            "read_epc_hid 退出码",
            code == 0,
            f"code={code}",
        )
        check(
            "read_epc_hid 打印 EPC",
            fake_reader.FAKE_TAG["epc"].lower() in out.lower(),
            fake_reader.FAKE_TAG["epc"],
        )
        check("read_epc_hid 打印 RSSI", "RSSI" in out)

        # ---- 4. read_epc_trigger info ---- #
        code, out = run(read_epc_trigger.main, ["info"])
        check("trigger info 退出码", code == 0, f"code={code}")
        check("trigger info 显示序列号", "R8008000019010000001" in out)
        check("trigger info 显示标签上传参数", "重复过滤时间" in out)
        check("trigger info 显示 RFID 能力", "天线数量" in out)
        check("trigger info 关闭无噪声", "read error" not in out)

        # ---- 5. setup：写重复过滤时间与 RSSI 阈值，再回读 ---- #
        code, out = run(
            read_epc_trigger.main, ["setup", "--repeat-ms", "3000", "--rssi", "40"]
        )
        check("trigger setup 退出码", code == 0, f"code={code}")
        check(
            "repeatedTime 换算成 10ms 单位",
            fake_reader.STATE["repeated_time"] == 300,
            str(fake_reader.STATE["repeated_time"]),
        )
        check("rssiTV 写入", fake_reader.STATE["rssi_tv"] == 40, str(fake_reader.STATE["rssi_tv"]))

        code, out = run(read_epc_trigger.main, ["info"])
        check("setup 后回读一致", "3000 ms" in out, [l for l in out.splitlines() if "重复过滤" in l][:1])

        # ---- 6. gpi show / on / off ---- #
        # 尚未配置过 GPI 时，模拟的读写器回「端口参数硬件不支持」，
        # 厂商 SDK 的 MsgAppGetGpiTrigger.unPack 解析不了这个单字节应答，
        # 脚本必须优雅兜住而不是抛异常。
        code, out = run(read_epc_trigger.main, ["gpi", "show", "--port", "0"])
        check("gpi show(未配置) 退出码", code == 4, f"code={code}")
        check("gpi show(未配置) 给出提示", "不支持" in out, out.strip().splitlines()[-1:])

        code, out = run(
            read_epc_trigger.main,
            ["gpi", "on", "--port", "0", "--start", "low", "--stop", "delay", "--delay-ms", "500"],
        )
        check("gpi on 退出码", code == 0, f"code={code}")
        cfg = fake_reader.STATE["gpi_trigger"].get(0)
        check("gpi on 绑定了单次读命令", cfg and cfg["command"] == "0001021000050000000100", str(cfg))
        check("gpi on 延时停止 500ms->50 单位", cfg and cfg["delay"] == 50, str(cfg))

        code, out = run(read_epc_trigger.main, ["gpi", "show", "--port", "0"])
        check("gpi show 回读", "绑定命令=0001021000050000000100" in out)

        code, out = run(read_epc_trigger.main, ["gpi", "off", "--port", "0"])
        check("gpi off 退出码", code == 0, f"code={code}")
        check(
            "gpi off 触发条件归零",
            fake_reader.STATE["gpi_trigger"][0]["start"] == 0,
            str(fake_reader.STATE["gpi_trigger"][0]),
        )

        # ---- 7. listen：读到卡并按白名单判定 ---- #
        allow_file = os.path.join(ROOT, "tests", "_allow.tmp")
        with open(allow_file, "w", encoding="utf-8") as fh:
            fh.write("# 允许的门禁卡\n" + fake_reader.FAKE_TAG["epc"].lower() + "\n")
        try:
            code, out = run(
                read_epc_trigger.main,
                ["listen", "--duration", "2", "--allow", allow_file, "--continuous"],
            )
            check("listen 退出码", code == 0, f"code={code}")
            check("listen 判定放行", "放行" in out, [l for l in out.splitlines() if "放行" in l][:1])
            check("listen 打印 EPC", fake_reader.FAKE_TAG["epc"].lower() in out.lower())

            with open(allow_file, "w", encoding="utf-8") as fh:
                fh.write("DEADBEEF\n")
            code, out = run(
                read_epc_trigger.main,
                ["listen", "--duration", "2", "--allow", allow_file, "--continuous"],
            )
            check("listen 判定拒绝", "拒绝" in out)

            # 单次模式：读写器每轮扫完就停，脚本要周期性重发盘点命令
            code, out = run(read_epc_trigger.main, ["listen", "--duration", "2.5"])
            check("listen(单次模式) 退出码", code == 0, f"code={code}")
            check(
                "listen(单次模式) 能读到卡",
                fake_reader.FAKE_TAG["epc"].lower() in out.lower(),
            )
            check("listen(单次模式) 提示间隔重发", "间隔" in out)
        finally:
            os.remove(allow_file)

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
