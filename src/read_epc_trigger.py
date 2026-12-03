#!/usr/bin/env python3
"""门禁式被动触发读卡。

读写器侧共有三种"少读一点"的机制，按硬件依赖从低到高：

1. 单次盘点 + 标签上传参数（无额外硬件）
   - `InventoryMode_Single`：读写器在每个使能天线上只扫一轮就结束并回到空闲。
   - `标签上传参数`（Base MID 0x09/0x0A）：
       · 重复标签过滤时间：同一个读卡周期内，相同标签内容在该时间窗内只上报一次
       · RSSI 阈值：低于阈值的标签直接丢弃 → 相当于一个"距离门限"
   主机侧再按白名单判定放行/拒绝。这条路不接任何线就能跑。

2. GPI 硬件触发（真正的被动，App MID 0x0B/0x0C）
   把"触发绑定命令"设成单次读 EPC：读写器在 GPI1~GPI6 引脚收到满足条件的电平时，
   自主执行该命令并上报 EPC，全程上位机不参与轮询 —— 最省电、最像门禁读头。
   需要读写器有 GPI 端子并接线（按键 / 门磁 / 红外人体感应 / 韦根触发器）。
   设备不支持时 rtCode=1（"端口参数读写器硬件不支持"）。

3. 间隔读卡模式（占空比省电，Base MID 0x1C/0x1D，SDK 未封装）
   读卡 X ms / 空闲 Y ms 循环。属于"定时扫描"，不是"卡片触发"。

用法:
    # 查设备能力与当前配置（只读，不改设备）
    uv run python src/read_epc_trigger.py info

    # 配置去重与距离门限（持久化，断电保存）
    uv run python src/read_epc_trigger.py setup --repeat-ms 3000 --rssi 40

    # 常驻监听：读到卡就打印，可选白名单判定
    uv run python src/read_epc_trigger.py listen --duration 60
    uv run python src/read_epc_trigger.py listen --allow allow.txt

    # GPI 触发：查看 / 打开 / 关闭 / 只监听事件
    uv run python src/read_epc_trigger.py gpi show --port 0
    uv run python src/read_epc_trigger.py gpi on --port 0 --start low --stop delay --delay-ms 500
    uv run python src/read_epc_trigger.py gpi off --port 0
    uv run python src/read_epc_trigger.py gpi listen

参考:
    docs/RFID读写器数据通信协议.pdf  4.2.12 GPI 触发 / 5.2.8 标签上传参数
    python-api/RFID读写器开发指南-Python.pdf  §6.1.5 GPI 触发参数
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
    bound_command_hex,
    describe_interfaces,
    list_interfaces,
    open_hid_client,
    pick_data_interface,
)
from uhf.reader import (  # noqa: E402
    EnumG,
    GClient,
    LogBaseEpcInfo,
    MsgAppGetGpiState,
    MsgAppGetGpiTrigger,
    MsgAppGetReaderInfo,
    MsgAppSetGpiTrigger,
    MsgBaseGetCapabilities,
    MsgBaseGetTagLog,
    MsgBaseInventoryEpc,
    MsgBaseSetTagLog,
    MsgBaseStop,
)

TRIGGER_START = {0: "关闭", 1: "低电平", 2: "高电平", 3: "上升沿", 4: "下降沿", 5: "任意边沿"}
TRIGGER_OVER = {
    0: "不停止",
    1: "低电平",
    2: "高电平",
    3: "上升沿",
    4: "下降沿",
    5: "任意边沿",
    6: "延时停止",
}
START_ALIAS = {"off": 0, "low": 1, "high": 2, "rise": 3, "fall": 4, "edge": 5}
OVER_ALIAS = {"none": 0, "low": 1, "high": 2, "rise": 3, "fall": 4, "edge": 5, "delay": 6}


# --------------------------------------------------------------------------- #
# 连接
# --------------------------------------------------------------------------- #
def connect(args) -> tuple[GClient, bool]:
    """按 --tcp 或 USB-HID 建立连接。"""
    if args.tcp:
        host, _, port = args.tcp.partition(":")
        client = GClient()
        client.printLog = args.trace
        ok = client.openTcp((host, int(port or 8160)))
        if not ok:
            print(f"TCP 连接失败：{args.tcp}")
            return client, False
        print(f"已连接 TCP {host}:{port or 8160}")
        return client, True

    devices = list_interfaces()
    if not devices:
        print("没找到读写器 HID 设备，请检查 USB 连接。")
        return GClient(), False
    describe_interfaces(devices)
    dev = pick_data_interface(devices)
    if dev is None:
        print("\n没找到厂商数据接口（usage page 0xFF00）。")
        return GClient(), False
    print(f"\n打开厂商数据接口 {dev['path']!r} …")
    client, ok = open_hid_client(dev)
    if ok:
        client.printLog = args.trace
        print("已连接。")
    return client, ok


def load_allow_list(path: str | None) -> set[str]:
    """读取白名单：每行一个 EPC（十六进制），# 开头是注释。"""
    if not path:
        return set()
    allow: set[str] = set()
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.split("#", 1)[0].strip().lower()
            if line:
                allow.add(line)
    return allow


def safe_send(client, msg, timeout: float = 3.0):
    """sendSynMsg 的安全包装，解析失败时返回 None 而不是抛异常。

    厂商 SDK 有几个消息的 unPack 没判错误响应：例如 MsgAppGetGpiTrigger 收到
    「端口参数读写器硬件不支持」（单字节 0x01）时，会按成功格式去解析，
    直接抛 bitstring.ReadError。
    """
    try:
        return client.sendSynMsg(msg, timeout=timeout)
    except Exception as ex:
        print(f"  (应答无法解析：{type(ex).__name__} —— 通常表示读写器回了「不支持」)")
        return None


# --------------------------------------------------------------------------- #
# info
# --------------------------------------------------------------------------- #
def cmd_info(args) -> int:
    client, ok = connect(args)
    if not ok:
        return 3
    try:
        print("\n---- 读写器信息 ----")
        info = MsgAppGetReaderInfo()
        if safe_send(client, info, timeout=3.0) == 0:
            print(f"  序列号     : {info.readerSerialNumber}")
            print(f"  上电时长   : {info.powerOnTime}")
            print(f"  基带版本   : {info.baseCompileTime.strip()}")
            print(f"  程序版本   : {info.appVersions}")
            print(f"  系统版本   : {info.systemVersions}")
        else:
            print(f"  查询失败：{info.rtMsg}")

        print("\n---- 读写器 RFID 能力（Base MID 0x00）----")
        cap = MsgBaseGetCapabilities()
        if safe_send(client, cap, timeout=3.0) == 0:
            print(f"  功率范围   : {cap.minPower} ~ {cap.maxPower} dBm")
            print(f"  天线数量   : {cap.antennaCount}")
            print(f"  工作频点   : {cap.frequencyArray}")
            print(f"  支持协议   : {cap.protocolArray}")
        else:
            print(f"  查询失败：{cap.rtMsg}")

        print("\n---- 标签上传参数（Base MID 0x0A）----")
        log = MsgBaseGetTagLog()
        if safe_send(client, log, timeout=3.0) == 0:
            print(f"  重复过滤时间 : {log.repeatedTime} (×10ms = {log.repeatedTime * 10} ms)")
            print(f"  RSSI 阈值    : {log.rssiTV}")
        else:
            print(f"  查询失败：{log.rtMsg}")

        print("\n---- GPI 触发参数（App MID 0x0C，端口 0=GPI1）----")
        for port in range(6):
            trig = MsgAppGetGpiTrigger(port)
            rc = safe_send(client, trig, timeout=3.0)
            if rc is None:
                print(
                    f"  GPI{port + 1} : 读写器回了「不支持」—— 这台读写器很可能没有 GPI 硬件，"
                    "\n             请改用 listen 方案（软件轮询 + 去重 + RSSI 门限）。"
                )
                break
            if rc != 0:
                print(f"  GPI{port + 1} : 查询失败（{trig.rtMsg}）")
                break
            print(
                f"  GPI{port + 1} : 开始={TRIGGER_START.get(trig.triggerStart, trig.triggerStart)}"
                f"  绑定命令={trig.hexTriggerCommand or '(空)'}"
                f"  停止={TRIGGER_OVER.get(trig.triggerOver, trig.triggerOver)}"
                f"  延时={trig.overDelayTime} (×10ms)"
                f"  电平上传={trig.levelUploadSwitch}"
            )

        print("\n---- GPI 电平状态（App MID 0x0A）----")
        state = MsgAppGetGpiState()
        if safe_send(client, state, timeout=3.0) == 0:
            print(f"  {state.dicGpi or '(无 GPI 或全部无状态)'}")
        else:
            print(f"  查询失败：{state.rtMsg}")
    finally:
        client.close()
    return 0


# --------------------------------------------------------------------------- #
# setup —— 标签上传参数
# --------------------------------------------------------------------------- #
def cmd_setup(args) -> int:
    client, ok = connect(args)
    if not ok:
        return 3
    try:
        kwargs = {}
        if args.repeat_ms is not None:
            kwargs["repeatedTime"] = max(0, min(65535, round(args.repeat_ms / 10)))
        if args.rssi is not None:
            kwargs["rssiTV"] = max(0, min(255, args.rssi))

        if not kwargs:
            print("没有要改的项。用 --repeat-ms / --rssi 指定。")
            return 2

        print(f"写入标签上传参数：{kwargs}")
        print("  （repeatedTime 单位 10ms；这是持久化配置，断电保存）")
        msg = MsgBaseSetTagLog(**kwargs)
        if safe_send(client, msg, timeout=3.0) != 0:
            print(f"配置失败：rtCode={msg.rtCode} {msg.rtMsg}")
            return 4
        print(f"配置成功：{msg.rtMsg}")

        print("\n回读确认：")
        log = MsgBaseGetTagLog()
        if safe_send(client, log, timeout=3.0) == 0:
            print(f"  重复过滤时间 : {log.repeatedTime} (×10ms = {log.repeatedTime * 10} ms)")
            print(f"  RSSI 阈值    : {log.rssiTV}")
    finally:
        client.close()
    return 0


# --------------------------------------------------------------------------- #
# listen —— 连续盘点 + 白名单判定
# --------------------------------------------------------------------------- #
def cmd_listen(args) -> int:
    client, ok = connect(args)
    if not ok:
        return 3

    allow = load_allow_list(args.allow)
    if args.allow:
        print(f"白名单载入 {len(allow)} 条 EPC（来自 {args.allow}）")

    seen: dict[str, float] = {}
    hits: list[str] = []
    stop_flag = threading.Event()

    def on_epc(info: LogBaseEpcInfo) -> None:
        epc = (info.epc or "").lower()
        now = time.monotonic()
        if epc in seen and now - seen[epc] < args.dedup:
            return  # 主机侧再兜一层去重
        seen[epc] = now
        if allow:
            verdict = "放行" if epc in allow else "拒绝"
        else:
            verdict = "（无白名单，仅记录）"
        hits.append(epc)
        print(
            f"[{time.strftime('%H:%M:%S')}] {verdict}  EPC={info.epc}  "
            f"天线={info.antId}  RSSI={info.rssi}  PC={info.pc}"
        )

    def on_epc_over(_over) -> None:
        pass

    client.callEpcInfo = on_epc
    client.callEpcOver = on_epc_over

    try:
        mask = antenna_mask(args.antenna)
        single = not args.continuous
        mode = EnumG.InventoryMode_Single if single else EnumG.InventoryMode_Inventory
        print(
            f"\n启动盘点（天线 {args.antenna}，"
            f"模式 {'单次（每轮只扫一次，间隔 %.1fs 重发）' % args.interval if single else '连续'}）…"
        )

        def issue_inventory() -> bool:
            msg = MsgBaseInventoryEpc(mask, mode.value)
            if safe_send(client, msg, timeout=3.0) != 0:
                print(f"盘点命令失败：rtCode={msg.rtCode} {msg.rtMsg}")
                return False
            return True

        if not issue_inventory():
            return 4
        print("等待标签…（Ctrl+C 退出）")

        deadline = time.monotonic() + args.duration if args.duration else None
        next_issue = time.monotonic() + args.interval
        try:
            while not stop_flag.is_set():
                if deadline and time.monotonic() > deadline:
                    break
                # 单次模式下读写器扫完一轮就停，需要周期性重发盘点命令；
                # 连续模式下一次下发就一直读到停止指令。
                if single and time.monotonic() >= next_issue:
                    if not issue_inventory():
                        break
                    next_issue = time.monotonic() + args.interval
                time.sleep(0.05)
        except KeyboardInterrupt:
            print("\n收到 Ctrl+C，退出。")
    finally:
        client.sendSynMsg(MsgBaseStop(), timeout=3.0)
        client.close()

    print(f"\n本次共读到 {len(hits)} 张不同的卡。")
    return 0


# --------------------------------------------------------------------------- #
# gpi —— 硬件触发
# --------------------------------------------------------------------------- #
def cmd_gpi(args) -> int:
    client, ok = connect(args)
    if not ok:
        return 3

    try:
        if args.gpi_cmd == "show":
            trig = MsgAppGetGpiTrigger(args.port)
            rc = safe_send(client, trig, timeout=3.0)
            if rc is None:
                print(
                    "读写器回了「不支持」—— 这台读写器很可能没有 GPI 硬件，"
                    "\n请改用 listen（软件轮询 + 去重 + RSSI 门限）方案。"
                )
                return 4
            if rc != 0:
                print(f"查询失败：rtCode={trig.rtCode} {trig.rtMsg}")
                print("  rtCode=1 表示「端口参数读写器硬件不支持」—— 这台读写器没有 GPI 硬件。")
                return 4
            print(
                f"GPI{args.port + 1}: 开始={TRIGGER_START.get(trig.triggerStart, trig.triggerStart)}"
                f"  绑定命令={trig.hexTriggerCommand or '(空)'}"
                f"  停止={TRIGGER_OVER.get(trig.triggerOver, trig.triggerOver)}"
                f"  延时={trig.overDelayTime} (×10ms)"
            )
            return 0

        if args.gpi_cmd == "off":
            print(f"关闭 GPI{args.port + 1} 的触发…")
            msg = MsgAppSetGpiTrigger(args.port, 0, "", 0)
            if safe_send(client, msg, timeout=3.0) != 0:
                print(f"关闭失败：rtCode={msg.rtCode} {msg.rtMsg}")
                return 4
            print(f"已关闭：{msg.rtMsg}")
            return 0

        if args.gpi_cmd == "on":
            # 绑定命令 = 单次读 1 号天线 EPC，去掉帧头和 CRC
            bind_msg = MsgBaseInventoryEpc(
                antenna_mask(args.antenna), EnumG.InventoryMode_Single.value
            )
            bound = bound_command_hex(bind_msg)
            start = START_ALIAS[args.start]
            over = OVER_ALIAS[args.stop]
            print(f"绑定命令（单次读 {args.antenna} 号天线 EPC）：{bound}")
            print(f"  完整帧      : {bind_msg.toByte(False).hex()}")
            print(
                f"配置 GPI{args.port + 1}：开始={TRIGGER_START[start]}  停止={TRIGGER_OVER[over]}"
                + (f"  延时={args.delay_ms}ms" if over == 6 else "")
            )
            print("  注意：这是持久化配置，断电保存；用 `gpi off --port N` 还原。")

            kwargs = {}
            if over == 6:
                kwargs["overDelayTime"] = max(0, min(65535, round(args.delay_ms / 10)))
            kwargs["levelUploadSwitch"] = 1 if args.level_upload else 0
            msg = MsgAppSetGpiTrigger(args.port, start, bound, over, **kwargs)
            if safe_send(client, msg, timeout=3.0) != 0:
                print(f"配置失败：rtCode={msg.rtCode} {msg.rtMsg}")
                if msg.rtCode == 1:
                    print("  rtCode=1 = 「端口参数读写器硬件不支持」—— 这台读写器没有 GPI 硬件，")
                    print("  请改用 `listen`（软件轮询 + 去重 + RSSI 门限）方案。")
                return 4
            print(f"配置成功：{msg.rtMsg}")

            trig = MsgAppGetGpiTrigger(args.port)
            if safe_send(client, trig, timeout=3.0) == 0:
                print(f"回读确认：{trig}")
            return 0

        if args.gpi_cmd == "listen":
            started = threading.Event()

            def on_gpi_start(start_ev) -> None:
                print(
                    f"[{time.strftime('%H:%M:%S')}] GPI 触发开始  port={start_ev.gpiPort} "
                    f"level={start_ev.gpiPortLevel} time={start_ev.systemTime}"
                )
                started.set()

            def on_gpi_over(over_ev) -> None:
                print(
                    f"[{time.strftime('%H:%M:%S')}] GPI 触发结束  port={over_ev.gpiPort} "
                    f"level={over_ev.gpiPortLevel} time={over_ev.systemTime}"
                )

            def on_epc(info: LogBaseEpcInfo) -> None:
                print(
                    f"[{time.strftime('%H:%M:%S')}] EPC={info.epc}  天线={info.antId} "
                    f"RSSI={info.rssi}  PC={info.pc}  result={info.result}"
                )

            client.callGpiStart = on_gpi_start
            client.callGpiOver = on_gpi_over
            client.callEpcInfo = on_epc

            print("等待 GPI 触发…（读写器自己执行绑定命令并上报结果，Ctrl+C 退出）")
            deadline = time.monotonic() + args.duration if args.duration else None
            try:
                while True:
                    if deadline and time.monotonic() > deadline:
                        break
                    time.sleep(0.2)
            except KeyboardInterrupt:
                print("\n收到 Ctrl+C，退出。")
            return 0
    finally:
        client.close()

    return 0


# --------------------------------------------------------------------------- #
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="门禁式被动触发读卡", formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--tcp", help="改用 TCP 连接，形如 192.168.1.168:8160")
    parser.add_argument("--trace", action="store_true", help="打印收发报文 hex")

    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("info", help="查询设备能力与当前配置")

    p_setup = sub.add_parser("setup", help="配置标签上传参数（去重 / RSSI 门限）")
    p_setup.add_argument("--repeat-ms", type=int, help="重复标签过滤时间（毫秒，写入时换算成 10ms 单位）")
    p_setup.add_argument("--rssi", type=int, help="RSSI 阈值，低于此值的标签不上报")

    p_listen = sub.add_parser("listen", help="常驻监听并打印 EPC")
    p_listen.add_argument("--antenna", type=int, nargs="+", default=[1], help="天线号，默认 1")
    p_listen.add_argument("--duration", type=float, default=0, help="监听秒数，0=不限")
    p_listen.add_argument("--allow", help="白名单文件，每行一个 EPC 十六进制")
    p_listen.add_argument("--dedup", type=float, default=3.0, help="主机侧去重窗口（秒）")
    p_listen.add_argument(
        "--interval", type=float, default=1.0, help="单次模式下重发盘点命令的间隔（秒）"
    )
    p_listen.add_argument(
        "--continuous", action="store_true", help="连续盘点（默认每轮单次盘点）"
    )

    p_gpi = sub.add_parser("gpi", help="GPI 硬件触发")
    gsub = p_gpi.add_subparsers(dest="gpi_cmd", required=True)

    g_show = gsub.add_parser("show", help="查看 GPI 触发参数")
    g_show.add_argument("--port", type=int, default=0, help="GPI 端口，0=GPI1")

    g_on = gsub.add_parser("on", help="打开 GPI 触发")
    g_on.add_argument("--port", type=int, default=0, help="GPI 端口，0=GPI1")
    g_on.add_argument("--start", choices=list(START_ALIAS), default="low", help="触发开始条件")
    g_on.add_argument("--stop", choices=list(OVER_ALIAS), default="delay", help="触发停止条件")
    g_on.add_argument("--delay-ms", type=int, default=500, help="延时停止时间（毫秒）")
    g_on.add_argument("--antenna", type=int, nargs="+", default=[1], help="绑定命令用的天线号")
    g_on.add_argument("--level-upload", action="store_true", help="触发不停止时上传 IO 电平变化")

    g_off = gsub.add_parser("off", help="关闭 GPI 触发")
    g_off.add_argument("--port", type=int, default=0, help="GPI 端口，0=GPI1")

    g_listen = gsub.add_parser("listen", help="只监听 GPI 触发事件与上报的 EPC")
    g_listen.add_argument("--duration", type=float, default=0, help="监听秒数，0=不限")

    args = parser.parse_args(argv)

    if args.cmd == "info":
        return cmd_info(args)
    if args.cmd == "setup":
        return cmd_setup(args)
    if args.cmd == "listen":
        return cmd_listen(args)
    if args.cmd == "gpi":
        return cmd_gpi(args)
    return 2


if __name__ == "__main__":
    sys.exit(main())
