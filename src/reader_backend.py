"""读写器后端：连接、盘点启停、标签上报与 EPC 去重。

这一层不依赖任何 GUI 库，方便在无显示环境（CI / 无 HID 权限）下用假读写器测试。
界面层 `reader_gui.py` 只负责把这里的状态和回调画到窗口上。

链路：
    USB-HID  GClient.openUsbHid(path)   读写器作 USB 设备
    TCP      GClient.openTcp((host, port))  读写器作 TCP Server，本机作 Client
"""

from __future__ import annotations

import os
import sys
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from reader_link import (  # noqa: E402
    antenna_mask,
    list_interfaces,
    open_hid_client,
    pick_data_interface,
)
from uhf.reader import (  # noqa: E402
    EnumG,
    GClient,
    LogBaseEpcInfo,
    MsgAppGetReaderInfo,
    MsgBaseInventoryEpc,
    MsgBaseStop,
)

ALL_ANTENNA_MASK = 0xFF


def _normalize_epc(epc: str) -> str:
    """去重键：去掉空白并统一大写，避免大小写/空格造成重复行。"""
    return "".join((epc or "").split()).upper()


# --------------------------------------------------------------------------- #
# 标签数据
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class TagInfo:
    """一次标签上报的不可变快照。"""

    epc: str = ""
    pc: str = ""
    antenna: int = 0
    rssi: int = 0
    result: int = 0
    tid: str = ""
    user_data: str = ""
    reserved: str = ""

    @classmethod
    def from_sdk(cls, info: LogBaseEpcInfo) -> TagInfo:
        """把厂商 SDK 的 LogBaseEpcInfo 转成纯数据对象。"""
        pc = info.pc
        if isinstance(pc, int):
            pc = f"{pc:04X}"
        return cls(
            epc=info.epc or "",
            pc=pc or "",
            antenna=info.antId if isinstance(info.antId, int) else 0,
            rssi=info.rssi if isinstance(info.rssi, int) else 0,
            result=info.result if isinstance(info.result, int) else 0,
            tid=info.tid or "",
            user_data=info.userData or "",
            reserved=info.reserved or "",
        )


@dataclass
class TagRecord:
    """去重后的标签记录。同一个 EPC 只占一条，重复读到只累加计数。"""

    epc: str
    pc: str = ""
    antenna: int = 0
    rssi: int = 0
    tid: str = ""
    count: int = 1
    first_seen: float = field(default_factory=time.time)
    last_seen: float = field(default_factory=time.time)
    best_rssi: int = 0


class TagStore:
    """线程安全的 EPC 去重容器。

    读写器的上报回调运行在 SDK 的接收线程里，界面线程同时可能清空列表，
    所以计数和字典操作都放在锁里。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._records: dict[str, TagRecord] = {}
        self._total_reads = 0

    # ---- 读 ---- #
    @property
    def total_reads(self) -> int:
        """所有上报次数之和（含重复读到的同一张卡）。"""
        with self._lock:
            return self._total_reads

    @property
    def unique_count(self) -> int:
        with self._lock:
            return len(self._records)

    def get(self, epc: str) -> TagRecord | None:
        with self._lock:
            return self._records.get(_normalize_epc(epc))

    def records(self) -> list[TagRecord]:
        """按首次读取时间排序的记录快照。"""
        with self._lock:
            return sorted(self._records.values(), key=lambda r: r.first_seen)

    # ---- 写 ---- #
    def add(self, tag: TagInfo) -> tuple[TagRecord, bool] | None:
        """记录一次上报，返回 (记录, 是否新 EPC)；EPC 为空时返回 None。"""
        key = _normalize_epc(tag.epc)
        if not key:
            return None
        now = time.time()
        with self._lock:
            self._total_reads += 1
            record = self._records.get(key)
            if record is None:
                record = TagRecord(
                    epc=key,
                    pc=tag.pc,
                    antenna=tag.antenna,
                    rssi=tag.rssi,
                    tid=(tag.tid or "").upper(),
                    count=1,
                    first_seen=now,
                    last_seen=now,
                    best_rssi=tag.rssi,
                )
                self._records[key] = record
                return record, True

            record.count += 1
            record.last_seen = now
            record.rssi = tag.rssi
            record.best_rssi = max(record.best_rssi, tag.rssi)
            if tag.pc:
                record.pc = tag.pc
            if tag.antenna:
                record.antenna = tag.antenna
            if tag.tid:
                record.tid = tag.tid.upper()
            return record, False

    def clear(self) -> int:
        """清空去重表，返回清掉的条数。"""
        with self._lock:
            count = len(self._records)
            self._records.clear()
            self._total_reads = 0
            return count


# --------------------------------------------------------------------------- #
# 连接 / 盘点
# --------------------------------------------------------------------------- #
class ReaderBackend:
    """读写器的连接与盘点控制。

    回调都在 SDK 的接收线程里触发，界面层必须自己把它们转到 UI 线程
    （PyQt 里用 signal 即可；Qt 会自动排队到主线程）。
    """

    def __init__(self, store: TagStore | None = None) -> None:
        self.client: GClient | None = None
        self.target = ""
        self.store = store or TagStore()
        self.trace = False

        self.on_tag: Callable[[TagRecord, bool], None] | None = None
        self.on_inventory_over: Callable[[object], None] | None = None
        self.on_status: Callable[[str], None] | None = None
        self.on_link_lost: Callable[[], None] | None = None

        self._send_lock = threading.RLock()
        self._reading = False
        self._stop_requested = False

    # ---- 状态 ---- #
    @property
    def connected(self) -> bool:
        return self.client is not None

    @property
    def is_reading(self) -> bool:
        return self._reading

    # ---- 设备枚举 ---- #
    def scan_hid(self) -> list[dict]:
        return list_interfaces()

    def default_hid(self) -> dict | None:
        return pick_data_interface(list_interfaces())

    # ---- 连接 ---- #
    def connect_hid(self, dev: dict) -> str:
        """打开指定 HID 接口，返回连接目标描述。"""
        self.disconnect()
        client, opened = open_hid_client(dev)
        if not opened:
            try:
                client.close()
            except Exception:
                pass
            raise RuntimeError(
                "打开 USB-HID 读写器失败。macOS 常见原因是进程没有「输入监控」权限：\n"
                "系统设置 → 隐私与安全性 → 输入监控 → 给运行本程序的终端授权后重试。"
            )
        path = dev.get("path", "")
        if isinstance(path, bytes):
            path = path.decode("utf-8", "replace")
        self._attach(client)
        self.target = f"USB-HID {path}"
        return self.target

    def connect_tcp(self, host: str, port: int = 8160) -> str:
        """连接 TCP Server 模式的读写器，返回连接目标描述。"""
        self.disconnect()
        client = GClient()
        client.printLog = self.trace
        try:
            opened = client.openTcp((host, int(port)))
        except Exception as ex:  # 网络异常时 SDK 可能直接抛
            raise RuntimeError(f"TCP 连接失败：{host}:{port}（{ex}）") from ex
        if not opened:
            try:
                client.close()
            except Exception:
                pass
            raise RuntimeError(f"TCP 连接失败：{host}:{port}")
        self._attach(client)
        self.target = f"TCP {host}:{port}"
        return self.target

    def _attach(self, client: GClient) -> None:
        client.printLog = self.trace
        client.callEpcInfo = self._handle_epc
        client.callEpcOver = self._handle_epc_over
        client.callTcpDisconnect = self._handle_tcp_disconnect
        self.client = client
        self._reading = False
        self._stop_requested = False

    def disconnect(self) -> None:
        """停止盘点并关闭连接；重复调用无副作用。"""
        client = self.client
        self.client = None
        self.target = ""
        was_reading = self._reading
        self._reading = False
        self._stop_requested = True
        if client is None:
            return
        if was_reading:
            try:
                with self._send_lock:
                    client.sendSynMsg(MsgBaseStop(), timeout=1.5)
            except Exception:
                pass
        try:
            client.close()
        except Exception:
            pass

    # ---- 设备信息 ---- #
    def reader_info(self) -> dict:
        """读取序列号与版本信息；失败时返回 {"error": 原因}。"""
        client = self._require_client()
        info = MsgAppGetReaderInfo()
        with self._send_lock:
            rc = client.sendSynMsg(info, timeout=3.0)
        if rc is None:
            return {"error": "查询超时"}
        if rc != 0:
            return {"error": getattr(info, "rtMsg", "") or f"rtCode={rc}"}
        return {
            "serial": getattr(info, "readerSerialNumber", "") or "",
            "power_on": getattr(info, "powerOnTime", ""),
            "base": getattr(info, "baseCompileTime", ""),
            "app": getattr(info, "appVersions", ""),
            "system": getattr(info, "systemVersions", ""),
        }

    # ---- 盘点启停 ---- #
    def start_inventory(self, antennas: list[int], continuous: bool = True) -> int:
        """下发盘点命令。continuous=True 时读写器持续上报，直到调用 stop_inventory()。"""
        return self._start_inventory(antennas, continuous, reset_stop=True)

    def reissue_inventory(self, antennas: list[int]) -> int:
        """单次盘点模式下重发一轮盘点；已经请求停止时不再发送。"""
        return self._start_inventory(antennas, continuous=False, reset_stop=False)

    def _start_inventory(
        self, antennas: list[int], continuous: bool, *, reset_stop: bool
    ) -> int:
        client = self._require_client()
        mask = antenna_mask(antennas) if antennas else ALL_ANTENNA_MASK
        mode = EnumG.InventoryMode_Inventory.value if continuous else EnumG.InventoryMode_Single.value
        msg = MsgBaseInventoryEpc(mask, mode)
        with self._send_lock:
            # 停止请求可能和单次重发同时发生；在锁内判断，避免停止之后又发一轮盘点。
            if reset_stop:
                self._stop_requested = False
            elif self._stop_requested:
                raise RuntimeError("已请求停止读取")
            rc = client.sendSynMsg(msg, timeout=3.0)
        if rc is None:
            raise RuntimeError("盘点命令超时，读写器没有应答")
        if rc != 0:
            detail = getattr(msg, "rtMsg", "") or ""
            raise RuntimeError(f"盘点命令失败：rtCode={rc} {detail}".strip())
        self._reading = True
        return rc

    def stop_inventory(self) -> int | None:
        """下发停止命令，返回读写器应答码（None 表示无应答但本地已按停止处理）。"""
        client = self._require_client()
        self._stop_requested = True
        try:
            with self._send_lock:
                return client.sendSynMsg(MsgBaseStop(), timeout=3.0)
        finally:
            self._reading = False

    def set_trace(self, on: bool) -> None:
        self.trace = bool(on)
        if self.client is not None:
            self.client.printLog = self.trace

    # ---- SDK 回调（运行在 SDK 接收线程）---- #
    def _require_client(self) -> GClient:
        if self.client is None:
            raise RuntimeError("尚未连接读写器")
        return self.client

    def _handle_epc(self, info: LogBaseEpcInfo) -> None:
        tag = TagInfo.from_sdk(info)
        if tag.result != 0 or not tag.epc.strip():
            return
        added = self.store.add(tag)
        if added is not None:
            record, is_new = added
            _notify(self.on_tag, record, is_new)

    def _handle_epc_over(self, over: object) -> None:
        _notify(self.on_inventory_over, over)

    def _handle_tcp_disconnect(self, addr, client) -> None:
        if client is not self.client:
            return
        self.client = None
        self.target = ""
        self._reading = False
        _notify(self.on_status, "TCP 连接已断开")
        _notify(self.on_link_lost)


# --------------------------------------------------------------------------- #
# 小工具
# --------------------------------------------------------------------------- #
def _notify(callback, *args) -> None:
    """回调异常不能打断 SDK 接收线程。"""
    if callback is None:
        return
    try:
        callback(*args)
    except Exception:
        pass


def describe_interface(dev: dict) -> str:
    """界面下拉框里的一行设备描述。"""
    path = dev.get("path", "")
    if isinstance(path, bytes):
        path = path.decode("utf-8", "replace")
    usage_page = dev.get("usage_page", 0)
    kind = "厂商数据接口" if usage_page == 0xFF00 else "其它接口"
    product = dev.get("product_string") or "?"
    iface = dev.get("interface_number", -1)
    return f"iface {iface} · 0x{usage_page:04X} · {kind} · {product} · {path}"


def format_tag(tag: TagInfo | TagRecord) -> str:
    """把一条标签格式化成多行文本，供日志/复制使用。"""
    if isinstance(tag, TagRecord):
        lines = [
            f"EPC    : {tag.epc}",
            f"PC     : {tag.pc}",
            f"天线   : {tag.antenna}",
            f"RSSI   : {tag.rssi}",
            f"读取次数: {tag.count}",
            f"TID    : {tag.tid or '-'}",
        ]
    else:
        lines = [
            f"EPC    : {tag.epc}",
            f"PC     : {tag.pc}",
            f"天线   : {tag.antenna}",
            f"RSSI   : {tag.rssi}",
            f"结果码 : {tag.result} ({'成功' if tag.result == 0 else '失败'})",
            f"TID    : {tag.tid or '-'}",
        ]
        if tag.user_data:
            lines.append(f"UserData: {tag.user_data}")
        if tag.reserved:
            lines.append(f"Reserved: {tag.reserved}")
    return "\n".join(lines)
