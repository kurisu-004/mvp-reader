"""读写器后端：连接、盘点启停、标签上报与按轮 EPC/TID 去重。

2026-12-08 修改：去重语义从「仅按 EPC」升级为「按轮 + EPC/TID 复合键」——
一次盘点算一轮，轮内 TID 非空按 EPC+TID 去重，TID 缺失退回仅按 EPC；
同一张卡在 TID 时有时无时不会拆成两行。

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
    patch_sdk_runtime,
    pick_data_interface,
)
from uhf.reader import (  # noqa: E402
    EnumG,
    GClient,
    LogBaseEpcInfo,
    MsgAppGetReaderInfo,
    MsgBaseInventoryEpc,
    MsgBaseStop,
    ParamEpcReadTid,
)

ALL_ANTENNA_MASK = 0xFF

# 2026-12-08 新增：盘点时请求 TID 的长度范围（单位 word，1 word = 2 字节）。
# 厂商示例统一用 Auto + 6 word（最多 12 字节），这里只限制合理区间。
TID_WORDS_MIN = 1
TID_WORDS_MAX = 16

# 2026-12-08 新增：连续 sendSynMsg 超时达到该次数即判定链路不健康（review 第 1 轮修复）。
SEND_TIMEOUT_LIMIT = 3


def _normalize_epc(epc: str) -> str:
    """去重键：去掉空白并统一大写，避免大小写/空格造成重复行。"""
    return "".join((epc or "").split()).upper()


def _normalize_tid(tid: str) -> str:
    """TID 归一：去掉空白并统一大写（2026-12-08 新增）。"""
    return "".join((tid or "").split()).upper()


def tag_key(epc: str, tid: str = "") -> str:
    """去重键：TID 非空时用 EPC+TID 复合键，TID 为空退回仅 EPC。

    2026-12-08 新增。用 `|` 分隔，避免 EPC 与 TID 拼接后产生歧义。
    """
    epc_n = _normalize_epc(epc)
    tid_n = _normalize_tid(tid)
    return f"{epc_n}|{tid_n}" if tid_n else epc_n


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
            # 2026-12-08 修改：TID 进后端时统一大写，避免大小写混杂的去重键/展示。
            tid=_normalize_tid(info.tid or ""),
            user_data=info.userData or "",
            reserved=info.reserved or "",
        )


@dataclass
class TagRecord:
    """去重后的标签记录。同一个去重键只占一条，重复读到只累加计数。"""

    epc: str
    pc: str = ""
    antenna: int = 0
    rssi: int = 0
    tid: str = ""
    # 2026-12-08 新增：保留本次读取结果码。result!=0（例如 TID 访问失败）时
    # 只要 EPC 非空仍要记录，不能把整张卡丢掉。
    result: int = 0
    count: int = 1
    first_seen: float = field(default_factory=time.time)
    last_seen: float = field(default_factory=time.time)
    best_rssi: int = 0
    # 2026-12-08 新增：轮次编号与去重键。上游（GUI/推送）可以直接用 key
    # 作为行键，避免同一 EPC 不同 TID 时互相覆盖。
    round_id: int = 0
    key: str = ""


class TagStore:
    """线程安全的标签去重容器（按轮次隔离）。

    读写器的上报回调运行在 SDK 的接收线程里，界面线程同时可能清空列表，
    所以计数和字典操作都放在锁里。

    2026-12-08 新增：
    - 轮次语义：`begin_round()` 自增 round_id 并清空记录，`start_read→stop_read`
      之间算一轮；`clear()` 只清数据、不改 round_id。
    - 有界内存：按 TTL（默认 600s）淘汰长时间未再读到的记录；记录数超过
      max_records（默认 4096）时淘汰最久未读的一条。
    """

    def __init__(self, ttl: float = 600.0, max_records: int = 4096) -> None:
        self.ttl = float(ttl)
        self.max_records = max(1, int(max_records))
        self._lock = threading.Lock()
        self._records: dict[str, TagRecord] = {}
        # 2026-12-08 新增：epc -> 当前 key 的二级索引，供 add 的 O(1) 查找，
        # 避免同一张卡 TID 时有时无时被拆成两行（review 第 1 轮修复）。
        self._epc_index: dict[str, str] = {}
        self._total_reads = 0
        self._round_id = 0
        # 2026-12-08 新增（review 第 2 轮修复）：过期扫描改为周期触发。
        # 常态读/写只比较一次 monotonic 时间，不再每帧全表扫描。
        # `_next_expire_at` 为下一次允许全表扫描的 monotonic 时间点。
        self._next_expire_at = 0.0
        # 测试用扫描计数器：每真正全表扫描一次 +1，便于断言常态不扫描。
        self._expire_scan_count = 0

    # ---- 轮次 ---- #
    @property
    def round_id(self) -> int:
        """当前轮次编号，从 0 开始；每次 begin_round() 自增。"""
        with self._lock:
            return self._round_id

    def begin_round(self) -> int:
        """开始新一轮：自增轮次、清空记录与总计数，返回新的 round_id。"""
        with self._lock:
            self._round_id += 1
            self._records.clear()
            self._epc_index.clear()
            self._total_reads = 0
            return self._round_id

    # ---- 读 ---- #
    @property
    def total_reads(self) -> int:
        """本轮所有上报次数之和（含重复读到的同一张卡）。"""
        with self._lock:
            return self._total_reads

    @property
    def unique_count(self) -> int:
        with self._lock:
            self._maybe_expire_locked(time.time())
            return len(self._records)

    def get(self, epc: str, tid: str = "") -> TagRecord | None:
        """按 EPC（可选 TID）取记录。

        2026-12-08 修改（review 第 1 轮修复）：TID 非空时**只查精确复合键**，
        不再回退到不同 TID 的记录（旧实现可能误命中另一 TID）；TID 为空时
        先查仅 EPC 键，再线性回退到同 EPC 的复合键记录，保持 `get(epc)`
        作为兼容入口的既有语义。
        """
        epc_n = _normalize_epc(epc)
        tid_n = _normalize_tid(tid)
        with self._lock:
            self._maybe_expire_locked(time.time())
            if tid_n:
                return self._records.get(tag_key(epc_n, tid_n))
            record = self._records.get(epc_n)
            if record is not None:
                return record
            index_key = self._epc_index.get(epc_n)
            if index_key is not None:
                return self._records.get(index_key)
            for candidate in self._records.values():
                if candidate.epc == epc_n:
                    return candidate
            return None

    def get_by_key(self, key: str) -> TagRecord | None:
        """按精确实体键（`TagRecord.key`）取记录，O(1)（2026-12-08 新增）。

        GUI 每个标签事件都用它做存在性过滤，避免 `get(epc)` 的线性回退
        在高码率下拖慢 UI 线程（review 第 1 轮修复）。
        """
        with self._lock:
            self._maybe_expire_locked(time.time())
            return self._records.get(key)

    def records(self) -> list[TagRecord]:
        """按首次读取时间排序的记录快照（只返回未超时的记录）。"""
        with self._lock:
            self._maybe_expire_locked(time.time())
            return sorted(self._records.values(), key=lambda r: r.first_seen)

    # ---- 写 ---- #
    def add(self, tag: TagInfo) -> tuple[TagRecord, bool] | None:
        """记录一次上报，返回 (记录, 是否新记录)；EPC 为空时返回 None。

        2026-12-08 修改（review 第 1 轮修复）：用 `_epc_index` 维护 epc→key，
        保证同一张卡 TID 时有时无时不会拆成两行：
        - TID 非空且精确复合键存在 → 更新；
        - TID 非空且精确键不存在、索引指向该 EPC 的「仅 EPC」记录 → 迁移到复合键；
        - TID 为空 → 用索引找到已有记录更新（无论复合还是仅 EPC），不新建；
        - 都没有 → 新建。
        写入前按周期触发的 TTL 淘汰清理过期记录，新增后按 max_records 淘汰
        最久未读的一条（review 第 2 轮修复：淘汰时只删对应 epc 索引，不整表重建）。
        """
        epc_n = _normalize_epc(tag.epc)
        if not epc_n:
            return None
        key = tag_key(epc_n, tag.tid)
        tid_n = _normalize_tid(tag.tid)
        now = time.time()
        with self._lock:
            self._maybe_expire_locked(now)
            self._total_reads += 1

            existing_key: str | None = None
            if tid_n:
                if key in self._records:
                    existing_key = key
                else:
                    # 索引指向「仅 EPC」记录时，把旧记录迁移到复合键，避免拆行。
                    indexed = self._epc_index.get(epc_n)
                    if indexed is not None and indexed == epc_n:
                        record = self._records.pop(indexed, None)
                        if record is not None:
                            record.key = key
                            record.tid = tid_n
                            self._records[key] = record
                            existing_key = key
            else:
                indexed = self._epc_index.get(epc_n)
                if indexed is not None and indexed in self._records:
                    existing_key = indexed

            if existing_key is None:
                # 2026-12-08 修改（review 第 2 轮修复）：一次 O(n) 找出最久未读的
                # 一条并淘汰，同时只删除该 EPC 的索引项（O(1)），不再全量重建索引。
                while len(self._records) >= self.max_records:
                    oldest_key = min(
                        self._records,
                        key=lambda k: self._records[k].last_seen,
                    )
                    oldest = self._records.pop(oldest_key)
                    if self._epc_index.get(oldest.epc) == oldest_key:
                        self._epc_index.pop(oldest.epc, None)
                record = TagRecord(
                    epc=epc_n,
                    pc=tag.pc,
                    antenna=tag.antenna,
                    rssi=tag.rssi,
                    tid=tid_n,
                    result=tag.result,
                    count=1,
                    first_seen=now,
                    last_seen=now,
                    best_rssi=tag.rssi,
                    round_id=self._round_id,
                    key=key,
                )
                self._records[key] = record
                self._epc_index[epc_n] = key
                return record, True

            record = self._records[existing_key]
            # 索引指向最新一次命中的记录，供后续 TID 缺失时复用。
            self._epc_index[epc_n] = existing_key
            record.count += 1
            record.last_seen = now
            record.rssi = tag.rssi
            record.best_rssi = max(record.best_rssi, tag.rssi)
            # 2026-12-08 新增：保留最近一次读取结果码，供界面/推送按需展示。
            record.result = tag.result
            if tag.pc:
                record.pc = tag.pc
            if tag.antenna:
                record.antenna = tag.antenna
            if tid_n:
                record.tid = tid_n
            return record, False

    def clear(self) -> int:
        """清空去重表，返回清掉的条数。2026-12-08 起不改变 round_id。"""
        with self._lock:
            count = len(self._records)
            self._records.clear()
            self._epc_index.clear()
            self._total_reads = 0
            return count

    def _maybe_expire_locked(self, now: float) -> None:
        """按周期触发过期扫描（调用方必须已持锁）。

        2026-12-08 新增（review 第 2 轮修复）：常态读/写只做一次时间比较，
        只有到达 `_next_expire_at` 才全表扫描一次，扫描间隔取
        `max(0.05, min(ttl, 60.0))` 秒；ttl<=0 时每次命中都扫描。
        """
        if now < self._next_expire_at:
            return
        if self.ttl <= 0:
            interval = 0.0
        else:
            interval = max(0.05, min(self.ttl, 60.0))
        self._next_expire_at = now + interval
        self._expire_locked(now)

    def _expire_locked(self, now: float) -> None:
        """淘汰 last_seen 超过 TTL 的记录（调用方必须已持锁）。

        2026-12-08 修改（review 第 2 轮修复）：只删除被淘汰记录各自的 epc
        索引项，避免每次扫描都全量重建索引。
        """
        self._expire_scan_count += 1
        stale = [key for key, record in self._records.items() if now - record.last_seen > self.ttl]
        for key in stale:
            record = self._records.pop(key, None)
            if record is not None and self._epc_index.get(record.epc) == key:
                self._epc_index.pop(record.epc, None)


# --------------------------------------------------------------------------- #
# 连接 / 盘点
# --------------------------------------------------------------------------- #
class ReaderBackend:
    """读写器的连接与盘点控制。

    回调都在 SDK 的接收线程里触发，界面层必须自己把它们转到 UI 线程
    （PyQt 里用 signal 即可；Qt 会自动排队到主线程）。
    """

    def __init__(
        self,
        store: TagStore | None = None,
        tid_words: int = 6,
        tid_mode: int | None = None,
    ) -> None:
        # 2026-12-08 新增：盘点时请求 TID。dataLen 单位是 word，1..16 之外视为调用错误。
        if not isinstance(tid_words, int) or not (TID_WORDS_MIN <= tid_words <= TID_WORDS_MAX):
            raise ValueError(
                f"tid_words 必须在 {TID_WORDS_MIN}..{TID_WORDS_MAX} 之间，收到 {tid_words!r}"
            )
        self.tid_words = tid_words
        self.tid_mode = EnumG.ParamTidMode_Auto.value if tid_mode is None else int(tid_mode)

        # 2026-12-09 新增：SDK 线程必须 daemon 且可回收，否则连接未干净关闭时
        # 进程会在解释器退出阶段卡死（SIGTERM 失效）。TCP 路径同样需要。
        patch_sdk_runtime()

        self.client: GClient | None = None
        self.target = ""
        self.store = store or TagStore()
        self.trace = False

        self.on_tag: Callable[[TagRecord, bool], None] | None = None
        self.on_inventory_over: Callable[[object], None] | None = None
        self.on_status: Callable[[str], None] | None = None
        self.on_link_lost: Callable[[], None] | None = None
        # 2026-12-08 新增：每轮盘点成功后回调一次，参数是新的 round_id。
        self.on_round_start: Callable[[int], None] | None = None

        self._send_lock = threading.RLock()
        self._reading = False
        self._stop_requested = False
        # 2026-12-08 新增（review 第 2 轮修复）：盘点命令执行中的串行化标志。
        # 防止网页端双击等并发 start 在命令窗口内重复开轮/清表。
        self._starting = False
        # 2026-12-08 新增（review 第 1 轮修复）：是否接受标签帧。盘点命令发出前
        # 就置 True，停止命令发出前置 False；`_reading` 仍只表示「界面处于读取中」。
        # 这样真实读写器在盘点应答前/交错上报的首批标签不会被误当停止后在途帧丢弃。
        self._accept_frames = False
        # 2026-12-08 新增：连续 sendSynMsg 无应答的计数，成功一次即清零，供上层判断链路。
        self.send_timeout_count = 0

    # ---- 状态 ---- #
    @property
    def connected(self) -> bool:
        return self.client is not None

    @property
    def is_reading(self) -> bool:
        return self._reading

    @property
    def is_starting(self) -> bool:
        """盘点命令是否正在下发中（2026-12-08，review 第 2 轮修复）。"""
        return self._starting

    @property
    def link_healthy(self) -> bool:
        """链路是否健康（2026-12-08 新增）。

        未连接返回 False；已连接时同时看 SDK transport 的 keepReceived 与
        连续发送超时计数（>= SEND_TIMEOUT_LIMIT 视为半死链路，review 第 1 轮修复）。
        取不到 transport 时按 True 处理，避免不同 SDK 版本字段差异造成误报。
        """
        client = self.client
        if client is None:
            return False
        if self.send_timeout_count >= SEND_TIMEOUT_LIMIT:
            return False
        transport = _find_transport(client)
        if transport is None:
            return True
        return bool(getattr(transport, "keepReceived", True))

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

    def connect_tcp(self, host: str, port: int = 8160, timeout: float = 2.0) -> str:
        """连接 TCP Server 模式的读写器，返回连接目标描述。

        2026-12-09 修改：SDK 的 TcpClient.open 支持 timeout 关键字（缺省 3 秒），
        这里显式传 2 秒，缩短「连接尝试中收到 SIGTERM」的最坏退出时间。
        """
        self.disconnect()
        client = GClient()
        client.printLog = self.trace
        try:
            opened = client.openTcp((host, int(port)), timeout=timeout)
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
        self._accept_frames = False
        self._stop_requested = False
        self._starting = False
        # 2026-12-08 新增（review 第 2 轮修复）：新连接的超时计数从 0 开始，
        # 避免复用同一 backend 重连后沿用上一次连接的失败计数误判链路不健康。
        self.send_timeout_count = 0

    def disconnect(self, timeout: float = 1.5) -> None:
        """停止盘点并关闭连接；重复调用无副作用。

        2026-12-08 修改（review 第 1 轮修复）：新增可选 timeout，便于退出时
        用更短的停止应答等待，避免 SIGTERM 被阻塞的 SDK 调用拖过 2 秒。
        """
        client = self.client
        self.client = None
        self.target = ""
        was_reading = self._reading
        self._reading = False
        self._accept_frames = False
        self._stop_requested = True
        # 2026-12-08 新增（review 第 2 轮修复）：断开后超时计数清零，
        # 下一次连接（_attach）也从 0 开始，不继承旧连接的失败计数。
        self.send_timeout_count = 0
        self._starting = False
        if client is None:
            return
        if was_reading:
            try:
                with self._send_lock:
                    self._send_syn(client, MsgBaseStop(), timeout=timeout)
            except Exception:
                pass
        try:
            client.close()
        except Exception:
            pass

    # ---- 设备信息 ---- #
    def _send_syn(self, client: GClient, msg, timeout: float = 3.0) -> int | None:
        """统一的同步发送入口（2026-12-08 新增）：顺带维护超时计数。"""
        rc = client.sendSynMsg(msg, timeout=timeout)
        if rc is None:
            self.send_timeout_count += 1
        else:
            # 只要收到应答（无论 rtCode 是否为 0），链路就没有超时。
            self.send_timeout_count = 0
        return rc

    def reader_info(self, timeout: float = 3.0) -> dict:
        """读取序列号与版本信息；失败时返回 {"error": 原因}。

        2026-12-08 修改（review 第 2 轮修复）：新增可选 timeout，
        服务退出路径可用更短等待，避免 SDK 卡顿拖过 SIGTERM 时限。
        """
        client = self._require_client()
        info = MsgAppGetReaderInfo()
        with self._send_lock:
            rc = self._send_syn(client, info, timeout=timeout)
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
    def start_inventory(
        self, antennas: list[int], continuous: bool = True, timeout: float = 3.0
    ) -> int:
        """下发盘点命令。continuous=True 时读写器持续上报，直到调用 stop_inventory()。

        2026-12-08 修改（review 第 2 轮修复）：**先开轮再放行标签**——在发送
        盘点命令之前就 `begin_round()` 并打开 `_accept_frames`，这样盘点应答
        之前到达的首批标签会落在新轮里，不会被随后清表误删。命令失败时本轮
        保持为空（不回滚已清空的上一轮），`_reading` 不变。
        """
        return self._start_inventory(
            antennas, continuous, reset_stop=True, new_round=True, timeout=timeout
        )

    def reissue_inventory(self, antennas: list[int], timeout: float = 3.0) -> int:
        """单次盘点模式下重发一轮盘点；已经请求停止时不再发送。

        2026-12-08 修改：重发属于同一轮，不开启新轮、不清空去重表。
        """
        return self._start_inventory(
            antennas, continuous=False, reset_stop=False, new_round=False, timeout=timeout
        )

    def _start_inventory(
        self,
        antennas: list[int],
        continuous: bool,
        *,
        reset_stop: bool,
        new_round: bool = False,
        timeout: float = 3.0,
    ) -> int:
        client = self._require_client()
        mask = antenna_mask(antennas) if antennas else ALL_ANTENNA_MASK
        mode = EnumG.InventoryMode_Inventory.value if continuous else EnumG.InventoryMode_Single.value
        # 2026-12-08 修改：盘点命令同时请求 TID（Auto 模式，默认 6 word）。
        msg = MsgBaseInventoryEpc(
            mask,
            mode,
            readTid=ParamEpcReadTid(self.tid_mode, self.tid_words),
        )
        with self._send_lock:
            # 2026-12-08 新增（review 第 2 轮修复）：串行化盘点命令，
            # 并发 start（如网页端双击）直接拒绝，避免重复开轮/清表。
            if self._starting:
                raise RuntimeError("启动中")
            # 停止请求可能和单次重发同时发生；在锁内判断，避免停止之后又发一轮盘点。
            if reset_stop:
                self._stop_requested = False
            elif self._stop_requested:
                raise RuntimeError("已请求停止读取")
            self._starting = True
            try:
                # 2026-12-08 修改（review 第 2 轮修复）：开新轮/清表/回调都放在
                # 发送盘点命令之前、仍在锁内完成。真实读写器可能在应答帧之前
                # 上报首批标签，此时它们已经属于新轮，不会被 begin_round 清掉。
                if new_round:
                    round_id = self.store.begin_round()
                    _notify(self.on_round_start, round_id)
                # 2026-12-08 修改（review 第 1 轮修复）：盘点命令发出前就接受标签帧。
                self._accept_frames = True
                try:
                    rc = self._send_syn(client, msg, timeout=timeout)
                except Exception:
                    self._accept_frames = False
                    raise
                if rc is None:
                    self._accept_frames = False
                    raise RuntimeError("盘点命令超时，读写器没有应答")
                if rc != 0:
                    self._accept_frames = False
                    detail = getattr(msg, "rtMsg", "") or ""
                    raise RuntimeError(f"盘点命令失败：rtCode={rc} {detail}".strip())
                # 2026-12-08 修改（review 第 2 轮修复）：并发 stop 可能已在等待锁时
                # 置 `_stop_requested=True`，这里不再把 `_reading` 改回 True。
                if not self._stop_requested:
                    self._reading = True
                return rc
            finally:
                self._starting = False

    def stop_inventory(self, timeout: float = 3.0) -> int | None:
        """下发停止命令，返回读写器应答码（None 表示无应答但本地已按停止处理）。

        2026-12-08 起停止不清理去重表：start_inventory 在发送盘点命令前开启新轮；
        命令失败时上一轮已清空。
        2026-12-08 修改（review 第 1 轮修复）：发送停止命令**之前**关闭标签帧
        接收门控，避免停止应答返回后仍有尾帧进入本轮；新增可选 timeout 便于退出。
        2026-12-08 修改（review 第 2 轮修复）：停止标志在 `_send_lock` 内再次设置，
        与并发 start 的「开轮 + _reading=True」严格串行，避免 stop 完成后又变回读取中。
        """
        client = self._require_client()
        self._stop_requested = True
        self._accept_frames = False
        try:
            with self._send_lock:
                self._stop_requested = True
                self._accept_frames = False
                return self._send_syn(client, MsgBaseStop(), timeout=timeout)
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
        # 2026-12-08 修改（review 第 1 轮修复）：用 `_accept_frames` 门控，
        # 盘点命令发出前即打开、停止命令发出前即关闭；`_reading` 只表示界面状态。
        if not self._accept_frames:
            return
        tag = TagInfo.from_sdk(info)
        # 2026-12-08 修改：只有 EPC 为空才丢弃。请求 TID 后，某些卡 TID 访问失败会
        # 让 result!=0，但 EPC 仍然有效；旧逻辑会把整张卡一起丢掉，这里保留结果码。
        if not tag.epc.strip():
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
        self._accept_frames = False
        _notify(self.on_status, "TCP 连接已断开")
        _notify(self.on_link_lost)


# --------------------------------------------------------------------------- #
# 小工具
# --------------------------------------------------------------------------- #
def _find_transport(client: GClient):
    """从 GClient 上取到底层 transport（HidClient/TcpClient）。

    2026-12-08 新增：SDK 把 transport 放在私有属性里，这里不直接写 name-mangled
    属性名，而是遍历实例字段找带 keepReceived 的对象；不同 SDK 版本都安全。
    """
    for value in vars(client).values():
        if value is not None and hasattr(value, "keepReceived"):
            return value
    return None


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
