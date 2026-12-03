"""假读写器：没有硬件（或没有 HID 权限）时也能验证整条链路。

把 `hid.device` / `hid.enumerate` 换成内存实现，模拟 GXWL 读写器的协议应答：
收到指令 → 回一条应答帧 → 盘点时再补一条 EPC 上报和一条读卡结束通知。

被 `tests/run_fake_tests.py` 使用，也可以单独拿来调试协议。
"""

from __future__ import annotations

import threading
import time

import hid
from uhf.reader.protocol import EnumG
from uhf.reader.protocol.message import Message
from uhf.reader.utils.byteBuffer import DynamicBuffer

VID = 0x03EB
PID = 0x2421

# 模拟的标签
FAKE_TAG = {
    "epc": "E20034120123456789000001",
    "tid": "E2806894000000000000000A",
    "pc": "3000",
    "ant_id": 1,
    "rssi": 72,
}

# 设备侧当前的配置（被 set 指令改写）
STATE = {
    "repeated_time": 0,
    "rssi_tv": 0,
    "gpi_trigger": {},  # port -> dict
    "gpi_state": {0: 0, 1: 0, 2: 0, 3: 0, 4: 0, 5: 0},
    "inventorying": False,
    "epc_repeat": 1,  # 每轮盘点上报告警次数，用来验证去重
}


def _frame(mt_8_11: int, msg_id: int, cdata: list[int], log: bool = False) -> bytes:
    """造一帧协议报文。log=True 表示主动上传（mt_12=1）。"""
    msg = Message()
    msg.mt_8_11 = mt_8_11
    msg.mt_12 = "1" if log else "0"
    msg.msgId = msg_id
    msg.dataLen = len(cdata)
    msg.cData = list(cdata)
    return msg.toByte(False)


def _epc_payload() -> list[int]:
    """按 LogBaseEpcInfo.unPack 的格式拼一条标签上报内容。"""
    buf = DynamicBuffer()
    epc = bytes.fromhex(FAKE_TAG["epc"])
    buf.putShort(len(epc))
    buf.putBytes(epc)
    buf.putShort(int(FAKE_TAG["pc"], 16))
    buf.putInt(FAKE_TAG["ant_id"])
    buf.putInt(0x01)  # PID 1: RSSI
    buf.putInt(FAKE_TAG["rssi"])
    buf.putInt(0x02)  # PID 2: 读取结果
    buf.putInt(0)
    tid = bytes.fromhex(FAKE_TAG["tid"])
    buf.putInt(0x03)  # PID 3: TID
    buf.putShort(len(tid))
    buf.putBytes(tid)
    return list(buf.tobytes())


class FakeHidDevice:
    """hid.device 的替身。"""

    def __init__(self, *args, **kwargs):
        self.path = None
        self._out: list[bytes] = []
        self._lock = threading.Lock()
        self._closed = False

    # --- hidapi 接口 --- #
    def open_path(self, path):
        self.path = path

    def set_nonblocking(self, flag):
        pass

    def close(self):
        self._closed = True

    def write(self, data):
        """data[0] 是 report id，后面是 64 字节载荷。"""
        payload = bytes(data[1:])
        frame = payload.rstrip(b"\x00")
        for reply in self._handle(frame):
            self._push(reply)

    def read(self, size, timeout_ms=0):
        with self._lock:
            if self._out:
                return self._out.pop(0)
        time.sleep(0.02)
        return b""

    # --- 协议应答 --- #
    def _push(self, frame: bytes):
        report = frame + b"\x00" * (64 - len(frame))
        with self._lock:
            self._out.append(report)

    def _handle(self, frame: bytes) -> list[bytes]:
        if not frame or frame[0] != 0x5A:
            return []
        msg = Message().new(frame.hex())
        if not msg or not msg.checkCrc():
            return []
        base = EnumG.Msg_Type_Bit_Base.value
        app = EnumG.Msg_Type_Bit_App.value
        out: list[bytes] = []

        if msg.mt_8_11 == base and msg.msgId == EnumG.BaseMid_InventoryEpc.value:
            STATE["inventorying"] = True
            out.append(_frame(base, msg.msgId, [0x00]))
            for _ in range(max(1, int(STATE["epc_repeat"]))):
                out.append(_frame(base, EnumG.BaseLogMid_Epc.value, _epc_payload(), log=True))
            out.append(_frame(base, EnumG.BaseLogMid_EpcOver.value, [0x00], log=True))
            return out

        if msg.mt_8_11 == base and msg.msgId == EnumG.BaseMid_Stop.value:
            STATE["inventorying"] = False
            return [_frame(base, msg.msgId, [0x00])]

        if msg.mt_8_11 == base and msg.msgId == EnumG.BaseMid_GetCapabilities.value:
            buf = DynamicBuffer()
            buf.putInt(0)  # min power
            buf.putInt(30)  # max power
            buf.putInt(1)  # antenna count
            buf.putShort(0)  # frequency array
            buf.putShort(0)  # protocol array
            return [_frame(base, msg.msgId, list(buf.tobytes()))]

        if msg.mt_8_11 == base and msg.msgId == EnumG.BaseMid_GetTagLog.value:
            buf = DynamicBuffer()
            buf.putShort(STATE["repeated_time"])
            buf.putInt(STATE["rssi_tv"])
            return [_frame(base, msg.msgId, list(buf.tobytes()))]

        if msg.mt_8_11 == base and msg.msgId == EnumG.BaseMid_SetTagLog.value:
            data = list(msg.cData)
            i = 0
            while i < len(data):
                pid = data[i]
                i += 1
                if pid == 0x01:
                    STATE["repeated_time"] = (data[i] << 8) | data[i + 1]
                    i += 2
                elif pid == 0x02:
                    STATE["rssi_tv"] = data[i]
                    i += 1
                else:
                    break
            return [_frame(base, msg.msgId, [0x00])]

        if msg.mt_8_11 == app and msg.msgId == EnumG.AppMid_GetReaderInfo.value:
            sn = b"R8008000019010000001"
            buf = DynamicBuffer()
            buf.putShort(len(sn))
            buf.putBytes(sn)
            buf.putLong(3600)
            buf.putShort(0)
            return [_frame(app, msg.msgId, list(buf.tobytes()))]

        if msg.mt_8_11 == app and msg.msgId == EnumG.AppMid_GetGpiTrigger.value:
            port = msg.cData[0] if msg.cData else 0
            cfg = STATE["gpi_trigger"].get(port)
            if cfg is None:
                return [_frame(app, msg.msgId, [0x01])]  # 1 = 端口参数读写器硬件不支持
            buf = DynamicBuffer()
            buf.putInt(cfg["start"])
            cmd = bytes.fromhex(cfg["command"])
            buf.putShort(len(cmd))
            buf.putBytes(cmd)
            buf.putInt(cfg["over"])
            buf.putShort(cfg.get("delay", 0))
            buf.putInt(cfg.get("level_upload", 0))
            return [_frame(app, msg.msgId, list(buf.tobytes()))]

        if msg.mt_8_11 == app and msg.msgId == EnumG.AppMid_SetGpiTrigger.value:
            data = list(msg.cData)
            port = data[0]
            start = data[1]
            cmd_len = (data[2] << 8) | data[3]
            command = bytes(data[4 : 4 + cmd_len]).hex()
            idx = 4 + cmd_len
            over = data[idx]
            idx += 1
            delay = 0
            level_upload = 0
            while idx < len(data):
                pid = data[idx]
                idx += 1
                if pid == 0x01:
                    delay = (data[idx] << 8) | data[idx + 1]
                    idx += 2
                elif pid == 0x02:
                    level_upload = data[idx]
                    idx += 1
                else:
                    break
            STATE["gpi_trigger"][port] = {
                "start": start,
                "command": command,
                "over": over,
                "delay": delay,
                "level_upload": level_upload,
            }
            return [_frame(app, msg.msgId, [0x00])]

        if msg.mt_8_11 == app and msg.msgId == EnumG.AppMid_GetGpiState.value:
            buf = DynamicBuffer()
            for port, level in STATE["gpi_state"].items():
                buf.putInt(port)
                buf.putInt(level)
            return [_frame(app, msg.msgId, list(buf.tobytes()))]

        return [_frame(msg.mt_8_11, msg.msgId, [0x02])]  # 2 = 其他错误


def install():
    """把 hid 模块换成假实现，返回还原函数。"""

    def fake_device(*args, **kwargs):
        return FakeHidDevice()

    def fake_enumerate(vid=0, pid=0):
        if vid != VID or pid != PID:
            return []
        return [
            {
                "path": b"DevSrvsID:4295056066",
                "vendor_id": VID,
                "product_id": PID,
                "serial_number": "15CE682B0000",
                "release_number": 512,
                "manufacturer_string": "GXWL-RFID",
                "product_string": "Keyboard in FS Mode",
                "usage_page": 0xFF00,
                "usage": 1,
                "interface_number": 0,
            },
            {
                "path": b"DevSrvsID:4295056065",
                "vendor_id": VID,
                "product_id": PID,
                "serial_number": "15CE682B0000",
                "release_number": 512,
                "manufacturer_string": "GXWL-RFID",
                "product_string": "Keyboard in FS Mode",
                "usage_page": 0x0001,
                "usage": 6,
                "interface_number": 1,
            },
        ]

    orig_device = hid.device
    orig_enumerate = hid.enumerate
    hid.device = fake_device
    hid.enumerate = fake_enumerate

    # SDK 的 hid.py 里是 `from hid import *`，名字在导入时就绑定了，要单独替换
    import uhf.reader.communication.hid as sdk_hid

    orig_sdk_device = sdk_hid.device
    sdk_hid.device = fake_device

    def restore():
        hid.device = orig_device
        hid.enumerate = orig_enumerate
        sdk_hid.device = orig_sdk_device

    return restore
