"""读写器连接小工具：HID 接口选择、客户端打开、天线掩码、触发绑定命令编码。

USB-HID 与 TCP 两条链路共用这一层。
"""

from __future__ import annotations

import hid
from uhf.reader import EnumG, GClient

VID = 0x03EB
PID = 0x2421
VENDOR_USAGE_PAGE = 0xFF00  # 厂商自定义 HID 接口的 usage page


def patch_hid_close_quietly() -> None:
    """修掉厂商 SDK HidClient 关闭时的竞态刷屏。

    uhf/reader/communication/hid.py 的 startReceived()：

        except Exception as ex:
            print(ex.args)          # ← 每次关闭都会多一行 ('read error',)
            self.keepReceived = False

    HidClient.close() 的顺序是「先 client.close() 关设备，再置 keepReceived=False」，
    正阻塞在 read(64, 1000) 的接收线程会因此抛 read error。
    这里把同一段逻辑换成静默退出——行为不变，只是不刷屏。
    """
    from uhf.reader.communication.hid import HidClient

    if getattr(HidClient, "_quiet_close_patched", False):
        return

    def start_received(self):  # noqa: N802
        while self.keepReceived:
            try:
                with self.ringLock:
                    recv = self.client.read(64, 1000)
                    if recv:
                        self.ringBuffer.writeData(recv)
                        self.ringLock.notify()
                        self.ringLock.wait()
            except Exception:
                # 关闭设备时的正常竞态：接收线程退出即可，不必刷屏
                self.keepReceived = False

    HidClient.startReceived = start_received
    HidClient._quiet_close_patched = True


def list_interfaces(vid: int = VID, pid: int = PID) -> list[dict]:
    """枚举读写器的所有 HID 接口。"""
    return list(hid.enumerate(vid, pid))


def _as_text(value: object) -> str:
    """把 HID 枚举字段规范成字符串：bytes 解码，缺失规范为空串。

    2026-12-08 新增：hid.enumerate 在不同平台/版本下可能返回 str 或 bytes，
    统一解码后再参与身份比较，避免同一设备因编码形式不同而匹配失败。
    """
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def _as_int(value: object, default: int = -1) -> int:
    """把 HID 枚举字段规范成整数，无法转换时用 default（默认 -1）。

    2026-12-08 新增：缺失或异常字段不抛异常，统一退化为 -1，
    保证 device_identity() 永远返回可比对的三元组。
    """
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def device_identity(dev: dict) -> tuple:
    """返回设备在拔插前后保持稳定的身份 (serial_number, usage_page, interface_number)。

    2026-12-08 新增（R4）。macOS 上 HID 的 path 形如 b'DevSrvsID:...'，
    设备拔插后会变化，不能作为持久身份；厂商序列号、usage_page 与
    接口号在同一台设备的生命周期内保持稳定。
    bytes 字段统一解码为 str，缺失字段规范为 "" / -1。
    """
    return (
        _as_text(dev.get("serial_number")),
        _as_int(dev.get("usage_page")),
        _as_int(dev.get("interface_number")),
    )


def find_device(devices: list[dict], identity: tuple) -> dict | None:
    """按稳定身份在枚举结果里重新定位设备，忽略 path。

    2026-12-08 新增（R4）：热插拔后接口列表会重新枚举、path 已变化，
    调用方保存 device_identity() 的结果即可用本函数找回同一台设备；
    身份不是三元组或没有匹配项时返回 None。
    """
    try:
        serial, usage_page, interface_number = identity
    except (TypeError, ValueError):
        return None
    target = (_as_text(serial), _as_int(usage_page), _as_int(interface_number))
    for dev in devices:
        if device_identity(dev) == target:
            return dev
    return None


def select_data_interface(devices: list[dict]) -> dict | None:
    """确定性地选出厂商数据接口（usage_page == 0xFF00）。

    2026-12-08 新增（R4）：同一台设备可能枚举出多个 0xFF00 接口，
    按 (serial_number, interface_number) 字典序取第一个，避免枚举顺序
    随系统或拔插变化导致每次连到不同接口。没有候选时返回 None。
    """
    candidates = [
        dev for dev in devices if _as_int(dev.get("usage_page")) == VENDOR_USAGE_PAGE
    ]
    if not candidates:
        return None
    return min(
        candidates,
        key=lambda dev: (device_identity(dev)[0], device_identity(dev)[2]),
    )


def pick_data_interface(devices: list[dict]) -> dict | None:
    """挑出厂商数据接口（usage page == 0xFF00）。

    读写器是复合 HID 设备，macOS 上会枚举出两个接口：
        interface 0  usage page 0xFF00 usage 0x01  厂商数据接口 ← 协议通道
        interface 1  usage page 0x0001 usage 0x06  键盘模拟接口（"Keyboard in FS Mode"）

    SDK 自带的 getUsbHidPathList() 靠 path 字符串里含不含 "kbd" 来排除键盘接口，
    那套判断只对 Windows 有效：macOS 的 path 形如 b'DevSrvsID:4295056066'，不含 "kbd"，
    两个接口都会被返回，直接取 [0] 有一半概率连到键盘模拟接口上。

    2026-12-08 说明：保留「返回枚举顺序里第一个 0xFF00」的旧行为，
    GUI 与命令行脚本都依赖它；多个候选时按稳定身份确定性选择的版本见
    select_data_interface()。
    """
    for dev in devices:
        if dev.get("usage_page") == VENDOR_USAGE_PAGE:
            return dev
    return None


def describe_interfaces(devices: list[dict]) -> None:
    """打印枚举到的 HID 接口。"""
    print(f"枚举到 {len(devices)} 个 HID 接口：")
    for dev in devices:
        kind = "厂商数据接口" if dev.get("usage_page") == VENDOR_USAGE_PAGE else "其它接口"
        print(
            f"  path={dev['path']!r} usage_page=0x{dev['usage_page']:04X} usage=0x{dev['usage']:02X} "
            f"iface={dev['interface_number']} product={dev.get('product_string')!r}  <- {kind}"
        )


def open_hid_client(dev: dict) -> tuple[GClient, bool]:
    """打开厂商数据接口，返回 (client, 是否成功)。"""
    patch_hid_close_quietly()
    client = GClient()
    try:
        opened = client.openUsbHid(dev["path"])
    except Exception as ex:  # open_path 失败时 SDK 只 print，不抛
        print(f"打开失败：{ex!r}")
        return client, False
    if not opened:
        print(
            "打开失败。macOS 上非交互/沙箱进程常被 TCC 拦下（IOReturn kIOReturnNotPermitted），"
            "请在「系统设置 → 隐私与安全性 → 输入监控」里给运行该脚本的终端（Terminal.app / iTerm）授权。"
        )
    return client, bool(opened)


def antenna_mask(antennas: list[int]) -> int:
    """天线号列表 -> 天线使能位掩码。"""
    mask = 0
    for n in antennas:
        mask |= getattr(EnumG, f"AntennaNo_{n}").value
    return mask


def bound_command_hex(msg) -> str:
    """GPI 触发绑定命令的编码。

    《RFID 读写器数据通信协议》4.2.12：「触发绑定的指令不包含帧头和 CRC16 校验字段」。
    例如单次读 1 号天线 EPC，完整帧是
        5a 00 01 02 10 00 05 00 00 00 01 00 <crc>
    绑定命令就是中间的 11 字节
        0001021000050000000100
    （协议文档 4.2.12 的示例绑的是连续读：0001021000050000000101，末位 1=连续 0=单次）
    """
    msg.pack()  # toByte 之前必须先 pack，否则 cData/dataLen 还是空的
    return msg.toByte(False)[1:-2].hex()
