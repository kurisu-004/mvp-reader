#!/usr/bin/env python3
"""无界面常驻服务：自动连接读写器，通过 WebSocket 供网页前端读取/控制。

2026-12-08 新增（R3）。本模块只依赖 stdlib、读写器 SDK 与 `websockets`
（经由 reader_backend / epc_ws_server 间接使用），**不 import PyQt**，
因此可以在无显示器、无桌面环境的机器上作为常驻进程运行。

职责：
    · HID：周期枚举 VID/PID + usage_page=0xFF00，热插拔后自动重连
    · TCP：启动即尝试连接，断线/失败按 backoff_delays 退避重连
    · 只有收到网页端 `start_read` 才下发盘点；重连后不会自动恢复盘点
    · 轮次语义沿用后端：start_read→stop_read 算一轮，桥负责广播 clear(round)
    · 写命令只做校验并回 `not_implemented`，绝不下发任何写操作
    · 控制指令统一进有界队列，由主循环串行执行，SDK 调用不在 WS 线程里跑

启动：
    uv run python src/reader_service.py
    uv run python src/reader_service.py --tcp 192.168.1.168:8160
    uv run python src/reader_service.py --ws-host 0.0.0.0 --ws-port 8765
"""

from __future__ import annotations

import argparse
import io
import logging
import logging.handlers
import math
import os
import queue
import signal
import sys
import threading
import time
from dataclasses import dataclass

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from epc_ws_server import (  # noqa: E402
    COMMAND_CLEAR,
    COMMAND_START_READ,
    COMMAND_STOP_READ,
    COMMAND_WRITE,
    EpcWebSocketBridge,
)
from reader_backend import ReaderBackend, TagRecord, TagStore  # noqa: E402
from reader_link import (  # noqa: E402
    device_identity,
    find_device,
    list_interfaces,
    select_data_interface,
)
from write_commands import (  # noqa: E402
    ERROR_INVALID_WRITE,
    not_implemented_response,
    parse_write_command,
)

LOGGER = logging.getLogger("reader_service")

# 2026-12-08 新增：控制队列里除 WS 指令外的内部事件：链路断开回调。
_LINK_LOST = "__link_lost__"
# 2026-12-08 新增：停止时投递的唤醒哨兵，让主循环立刻退出 queue.get，
# 而不是等满 poll_interval；否则 SIGTERM 最坏要等一个完整轮询周期。
_WAKE = "__wake__"
# 2026-12-08 新增：控制队列上限，前端狂发指令时丢新指令，保证内存有界（R6）。
CONTROL_QUEUE_MAXSIZE = 256
# 2026-12-08 新增（review 第 1 轮修复）：主循环最长阻塞时间，保证收到停止请求后
# 0.2 秒内就能感知，而不必等满 poll_interval。
POLL_WAIT_CAP = 0.2
# 2026-12-08 新增：退出时等待断连接线程的上限，配合 SIGTERM 2 秒要求。
# 2026-12-08 修改（review 第 2 轮修复）：join 收紧到 1.2 秒，桥 stop 再等 0.5 秒，
# 最坏退出 ~1.7 秒，给 2 秒目标留出余量。
SHUTDOWN_JOIN_TIMEOUT = 1.2

DEFAULT_TCP_PORT = 8160

# 2026-12-09 新增：--log-file 的滚动策略（无人值守时防止日志撑爆磁盘）。
LOG_FILE_MAX_BYTES = 5 * 1024 * 1024
LOG_FILE_BACKUP_COUNT = 3


@dataclass
class ServiceConfig:
    """服务启动配置；全部字段都有明确默认值（R9）。"""

    tcp: tuple[str, int] | None = None
    ws_host: str = "127.0.0.1"
    ws_port: int = 8765
    poll_interval: float = 2.0
    ttl: float = 600.0
    tid_words: int = 6
    max_records: int = 4096
    # 2026-12-08 新增：失败重连的退避序列（秒），最后一个值会一直重复。
    backoff_delays: tuple[float, ...] = (1, 2, 4, 8, 16, 30)
    log_level: str = "info"


class ReaderService:
    """读写器常驻服务：连接管理 + 指令队列 + WebSocket 广播。"""

    def __init__(self, config: ServiceConfig | None = None) -> None:
        self.config = config or ServiceConfig()
        self.store = TagStore(ttl=self.config.ttl, max_records=self.config.max_records)
        self.backend = ReaderBackend(store=self.store, tid_words=self.config.tid_words)
        self.bridge = EpcWebSocketBridge(
            host=self.config.ws_host,
            port=self.config.ws_port,
            snapshot_provider=self.snapshot_provider,
            status_provider=self.status_provider,
            command_handler=self.command_handler,
        )

        # 2026-12-08 新增：控制指令/链路事件队列。WS 线程与 SDK 回调只入队，
        # 由主循环串行执行，避免在事件循环线程里调用阻塞的 SDK 接口。
        self._commands: queue.Queue[tuple[str, dict]] = queue.Queue(
            maxsize=CONTROL_QUEUE_MAXSIZE
        )
        # 2026-12-08 修改（review 第 2 轮修复）：停止标志改为普通 bool。
        # 信号 handler 只做原子赋值，不触碰 Event/Condition/锁，彻底消除
        # 「信号打断主线程持锁代码」的理论死锁窗口。
        self._stop_requested = False
        # 2026-12-08 新增：可注入时钟，测试退避序列时无需真的等 30 秒。
        self._clock = time.monotonic
        self._backoff_delays = tuple(float(d) for d in self.config.backoff_delays)
        self._backoff_index = 0
        self._next_retry_at = 0.0
        self._next_poll_at = 0.0

        self._serial = ""
        self._current_identity: tuple | None = None
        # 2026-12-09 新增：WebSocket 桥自愈。只有 run() 真正起过桥才允许重启，
        # 避免测试里直接调 _poll() 时意外占用端口。
        self._bridge_started = False
        self._bridge_restart_failures = 0
        self._next_bridge_retry_at = 0.0
        # 2026-12-08 新增（review 第 1 轮修复）：连接代次。每次成功连接 +1，
        # 链路断开事件携带发生时代次，handler 只处理当前代次，避免抖动/重连竞态。
        self._connection_generation = 0
        # 2026-12-08 新增：轮询状态变化时才广播 status，避免每次 poll 都刷屏。
        self._last_state_key: tuple | None = None

        self.backend.on_tag = self._on_tag
        self.backend.on_round_start = self._on_round_start
        self.backend.on_status = self._on_status
        self.backend.on_link_lost = self._on_link_lost

    # ------------------------------------------------------------------ #
    # 供桥调用的 provider（运行在 WS 事件循环线程）
    # ------------------------------------------------------------------ #
    def snapshot_provider(self) -> list[dict]:
        """当前去重后的标签全量，字段与前端约定的 epc 结构一致。"""
        return [
            {
                "epc": r.epc,
                "pc": r.pc,
                "antenna": r.antenna,
                "rssi": r.rssi,
                "tid": r.tid,
                "count": r.count,
                "first_seen": r.first_seen,
                "last_seen": r.last_seen,
                "round": r.round_id,
            }
            for r in self.store.records()
        ]

    def status_provider(self) -> dict:
        """桌面端/服务端当前状态，供前端判断能否下发指令。"""
        return {
            "connected": self.backend.connected,
            "reading": self.backend.is_reading,
            "serial": self._serial,
            "round": self.store.round_id,
            "totalReads": self.store.total_reads,
            "unique": self.store.unique_count,
            "target": self.backend.target,
        }

    # ------------------------------------------------------------------ #
    # SDK 回调（运行在 SDK 接收线程，只做非阻塞入队）
    # ------------------------------------------------------------------ #
    def _on_tag(self, record: TagRecord, _is_new: bool) -> None:
        self.bridge.publish_tag(
            {
                "epc": record.epc,
                "pc": record.pc,
                "antenna": record.antenna,
                "rssi": record.rssi,
                "tid": record.tid,
                "round": record.round_id,
                "count": record.count,
                "first_seen": record.first_seen,
                "last_seen": record.last_seen,
            }
        )

    def _on_round_start(self, round_id: int) -> None:
        self.bridge.begin_round(round_id)

    def _on_status(self, message: str) -> None:
        self.bridge.notify("info", message)

    def _on_link_lost(self) -> None:
        # 2026-12-08 修改（review 第 1 轮修复）：带上发生时代的连接代次，
        # 主循环据此丢弃旧连接迟到的断线事件。
        self._enqueue(_LINK_LOST, {"generation": self._connection_generation})

    def command_handler(self, action: str, data: dict) -> None:
        """WS 线程的回调：只入队，不在事件循环线程里调用 SDK。"""
        self._enqueue(action, data if isinstance(data, dict) else {})

    def _enqueue(self, action: str, data: dict) -> None:
        try:
            self._commands.put_nowait((action, data))
        except queue.Full:
            # 队列满说明前端指令异常密集；丢弃新指令并记录，绝不阻塞发送方。
            LOGGER.warning("控制队列已满，丢弃指令：%s", action)

    # ------------------------------------------------------------------ #
    # 生命周期
    # ------------------------------------------------------------------ #
    def request_stop(self) -> None:
        """信号处理函数专用：只置普通 bool 停止标志。

        2026-12-08 修改（review 第 1 轮修复）：handler 不再调用 stop()、也不向
        队列 put，避免在信号打断主线程时触碰任何锁，杜绝死锁风险。
        2026-12-08 修改（review 第 2 轮修复）：改用 plain bool，连 Event 的
        内部锁也不触碰。
        """
        self._stop_requested = True

    def stop(self) -> None:
        """请求退出；可从普通线程调用（置标志并投递唤醒哨兵）。"""
        self._stop_requested = True
        try:
            self._commands.put_nowait((_WAKE, {}))
        except queue.Full:
            pass

    def run(self) -> None:
        """启动 WebSocket 桥并进入主循环；阻塞直到 stop()。"""
        self._next_poll_at = 0.0
        try:
            self.bridge.start()
            self._bridge_started = True
            LOGGER.info("服务已启动，WebSocket：%s", self.bridge.url)
            while not self._stop_requested:
                try:
                    self._tick()
                except Exception:  # noqa: BLE001 - 常驻服务不能因单次异常退出
                    # 2026-12-09 新增：任何未预期异常只记日志，服务继续跑。
                    LOGGER.exception("主循环出现未预期异常，已忽略并继续运行")
                    # 异常路径也要推进轮询周期，避免下一轮立刻空转。
                    self._next_poll_at = self._clock() + self.config.poll_interval
                    time.sleep(0.05)
        finally:
            self._shutdown()

    def _tick(self) -> None:
        """主循环的一次迭代：取指令 → 必要时轮询连接（2026-12-09 拆出，便于容错）。"""
        now = self._clock()
        wait = self._next_poll_at - now
        if wait < 0:
            wait = 0.0
        # 2026-12-08 修改（review 第 1 轮修复）：最长阻塞 0.2 秒，
        # 收到 SIGTERM（只置标志）后也能很快退出 queue.get。
        cap = max(0.01, min(float(self.config.poll_interval), POLL_WAIT_CAP))
        wait = min(wait, cap)
        try:
            action, data = self._commands.get(timeout=wait)
        except queue.Empty:
            pass
        else:
            if action != _WAKE:
                self._handle_command(action, data)
            self._drain_commands()

        if self._stop_requested:
            return
        now = self._clock()
        if now >= self._next_poll_at:
            self._poll()
            self._next_poll_at = self._clock() + self.config.poll_interval

    def _drain_commands(self) -> None:
        """非阻塞取空队列里已排队的指令。"""
        while True:
            try:
                action, data = self._commands.get_nowait()
            except queue.Empty:
                return
            if action != _WAKE:
                self._handle_command(action, data)

    def _shutdown(self) -> None:
        """退出：停盘点 → 断连接 → 停桥；每一步失败都不能拖住退出。

        2026-12-08 修改（review 第 1 轮修复）：把可能阻塞的 stop_inventory /
        disconnect 放到独立 daemon 线程并最多 join 1.5 秒，避免 SDK 卡顿把
        SIGTERM 后的退出时间拖过 2 秒。
        2026-12-08 修改（review 第 2 轮修复）：join 降到 1.2 秒、bridge.stop 限时
        0.5 秒，最坏约 1.7 秒退出，给 2 秒目标留出机器噪声余量。
        """

        def _close_backend() -> None:
            try:
                if self.backend.connected and self.backend.is_reading:
                    self.backend.stop_inventory(timeout=0.8)
            except Exception:
                pass
            try:
                self.backend.disconnect(timeout=0.8)
            except Exception:
                pass

        closer = threading.Thread(target=_close_backend, name="service-shutdown", daemon=True)
        closer.start()
        closer.join(SHUTDOWN_JOIN_TIMEOUT)
        self._serial = ""
        try:
            self.bridge.stop(timeout=0.5)
        except Exception:
            pass
        LOGGER.info("服务已停止")

    # ------------------------------------------------------------------ #
    # 指令执行（主循环线程）
    # ------------------------------------------------------------------ #
    def _handle_command(self, action: str, data: dict) -> None:
        # 2026-12-08 新增（review 第 2 轮修复）：已收到停止请求时不再下发任何
        # 阻塞 SDK 调用，缩短退出路径。
        if self._stop_requested:
            return
        if action == _LINK_LOST:
            self._handle_link_lost(data)
            return
        if action == COMMAND_START_READ:
            self._start_reading()
        elif action == COMMAND_STOP_READ:
            self._stop_reading()
        elif action == COMMAND_CLEAR:
            self._clear_tags()
        elif action == COMMAND_WRITE:
            self._write_rejected(data)
        else:
            self.bridge.notify("error", f"未知指令：{action or '(空)'}")
        # R5：任何指令执行完都广播最新状态，前端不必轮询。
        self._publish_status()

    def _start_reading(self) -> None:
        """只有手动开始才下发盘点；空天线列表 = 全天线。

        2026-12-08 修改（review 第 1 轮修复）：读取中重复收到 start_read 只提示
        「已经在读取中」，不重开轮、不清表，与 GUI 语义一致。
        2026-12-08 修改（review 第 2 轮修复）：同时检查后端「启动中」状态，
        并给盘点命令 1.0 秒超时，避免退出路径被 SDK 阻塞。
        """
        if self._stop_requested:
            return
        if self.backend.is_reading or self.backend.is_starting:
            self.bridge.notify("info", "已经在读取中" if self.backend.is_reading else "正在启动，请稍候")
            return
        if not self.backend.connected:
            self.bridge.notify("error", "未连接读写器，请等待自动连接后再开始读取")
            return
        try:
            self.backend.start_inventory([], continuous=True, timeout=1.0)
            LOGGER.info("开始盘点（全天线）")
        except Exception as ex:  # noqa: BLE001 - 指令失败要回给前端
            self.bridge.notify("error", f"开始盘点失败：{ex}")
            LOGGER.warning("开始盘点失败：%s", ex)

    def _stop_reading(self) -> None:
        if self._stop_requested:
            return
        if not self.backend.connected:
            self.bridge.notify("error", "未连接读写器，无法停止盘点")
            return
        try:
            self.backend.stop_inventory(timeout=0.8)
            LOGGER.info("停止盘点")
        except Exception as ex:  # noqa: BLE001
            self.bridge.notify("error", f"停止盘点失败：{ex}")
            LOGGER.warning("停止盘点失败：%s", ex)

    def _clear_tags(self) -> None:
        count = self.store.clear()
        self.bridge.publish_event("clear")
        LOGGER.info("手动清空标签列表，共 %s 条", count)

    def _write_rejected(self, data: dict) -> None:
        """写命令只校验 + 拒绝；绝不构造/发送任何 SDK 写消息（R7）。"""
        request, reason = parse_write_command(data)
        if request is None:
            request_id = str(data.get("requestId", "") or "")
            self.bridge.publish_event(
                "notice",
                level="error",
                message=f"写命令校验失败：{reason}（requestId={request_id}）",
                code=ERROR_INVALID_WRITE,
                requestId=request_id,
            )
            return
        response = not_implemented_response(request)
        LOGGER.info("拒绝写命令 requestId=%s", response.get("requestId"))
        self.bridge.publish_event(
            "notice",
            level="warn",
            message=response.get("message", ""),
            code=response.get("code", ""),
            requestId=response.get("requestId", ""),
        )

    def _publish_status(self) -> None:
        self.bridge.publish_event("status", **self.status_provider())

    # ------------------------------------------------------------------ #
    # 连接管理（主循环周期调用）
    # ------------------------------------------------------------------ #
    def _ensure_bridge(self) -> None:
        """WebSocket 桥线程意外退出时自愈重启（2026-12-09 新增）。

        桥线程一旦死掉，publish_* 会静默丢弃、前端再也连不上，而服务进程还活着——
        无人值守时等于「假活」。这里在轮询周期里检查并重启，失败按指数退避。
        """
        if not self._bridge_started or self.bridge.running:
            return
        now = self._clock()
        if now < self._next_bridge_retry_at:
            return
        LOGGER.error("WebSocket 桥线程已停止，尝试自动重启")
        try:
            self.bridge.stop(timeout=1.0)
        except Exception:  # noqa: BLE001
            pass
        try:
            self.bridge.start(timeout=5.0)
        except Exception as ex:  # noqa: BLE001 - 重启失败继续退避，不让服务退出
            self._bridge_restart_failures += 1
            delay = min(30.0, 2.0 ** min(self._bridge_restart_failures, 5))
            self._next_bridge_retry_at = self._clock() + delay
            LOGGER.error("WebSocket 桥重启失败：%s（%.1f 秒后再试）", ex, delay)
            return
        self._bridge_restart_failures = 0
        self._next_bridge_retry_at = 0.0
        LOGGER.info("WebSocket 桥已重启：%s", self.bridge.url)
        self.bridge.notify("warn", "推送服务已自动重启，前端请重新连接")

    def _poll(self) -> None:
        """一次周期检查：按配置走 TCP 或 HID 自动发现。"""
        if self._stop_requested:
            return
        self._ensure_bridge()
        try:
            if self.config.tcp is not None:
                self._poll_tcp()
            else:
                self._poll_hid()
        except Exception as ex:  # noqa: BLE001 - 单次 poll 失败不能让服务退出
            LOGGER.warning("连接轮询失败：%s", ex)
        self._publish_state_if_changed()

    def _poll_hid(self) -> None:
        try:
            devices = list_interfaces()
        except Exception as ex:  # noqa: BLE001
            LOGGER.debug("枚举 HID 接口失败：%s", ex)
            return

        if self.backend.connected:
            # 热插拔检测：稳定身份消失或链路不健康都视为拔出。
            if self._current_identity is None or find_device(
                devices, self._current_identity
            ) is None or not self.backend.link_healthy:
                self._mark_disconnected("读写器已断开（USB-HID），等待重新插入")
            return

        dev = select_data_interface(devices)
        if dev is None:
            return
        now = self._clock()
        if now < self._next_retry_at:
            return
        try:
            target = self.backend.connect_hid(dev)
        except Exception as ex:  # noqa: BLE001 - 常见为 macOS TCC 拒绝
            self._note_attempt_failure("打开 USB-HID 读写器失败", ex)
            return

        self._note_attempt_success()
        self._current_identity = device_identity(dev)
        self._refresh_reader_info()
        LOGGER.info("已连接读写器：%s（序列号 %s）", target, self._serial or "-")
        self.bridge.notify("info", f"已连接读写器 {self._serial or target}")

    def _poll_tcp(self) -> None:
        if self.backend.connected:
            return
        now = self._clock()
        if now < self._next_retry_at:
            return
        try:
            target = self._connect_tcp()
        except Exception as ex:  # noqa: BLE001
            self._note_attempt_failure("TCP 连接读写器失败", ex)
            return

        self._note_attempt_success()
        self._refresh_reader_info()
        LOGGER.info("已连接读写器：%s（序列号 %s）", target, self._serial or "-")
        self.bridge.notify("info", f"已连接读写器 {self._serial or target}")

    def _connect_tcp(self) -> str:
        """可被测试替换的连接入口（便于注入退避时钟）。"""
        host, port = self.config.tcp
        return self.backend.connect_tcp(host, port)

    def _refresh_reader_info(self) -> None:
        if self._stop_requested:
            return
        try:
            # 2026-12-08 修改（review 第 2 轮修复）：查询设备信息用 1.0 秒超时。
            info = self.backend.reader_info(timeout=1.0)
        except Exception:  # noqa: BLE001
            self._serial = ""
            return
        self._serial = str(info.get("serial", "") or "") if "error" not in info else ""

    def _handle_link_lost(self, data: dict | None = None) -> None:
        """SDK 断线回调落到主循环：断开并安排退避重连，绝不自动开始盘点。

        2026-12-08 修改（review 第 1 轮修复）：只处理当前连接代次的断线事件；
        旧连接迟到的回调在已重连后会被丢弃，避免抖动式断连。
        """
        data = data if isinstance(data, dict) else {}
        generation = data.get("generation")
        if generation is not None and generation != self._connection_generation:
            LOGGER.debug("忽略旧连接代次的断线事件：%s", generation)
            return
        # 2026-12-08 修改（review 第 2 轮修复）：断连接用 0.8 秒超时。
        self.backend.disconnect(timeout=0.8)
        self._reset_connection_state()
        if self.config.tcp is not None and self._backoff_delays:
            # 先等第一个退避时长，再尝试重连。
            self._backoff_index = 1
            self._next_retry_at = self._clock() + self._backoff_delays[0]
        LOGGER.warning("读写器链路已断开")
        self.bridge.notify("warn", "读写器连接已断开，稍后自动重连")
        self._publish_status()

    def _reset_connection_state(self) -> None:
        self._serial = ""
        self._current_identity = None

    def _mark_disconnected(self, message: str) -> None:
        # 2026-12-08 修改（review 第 2 轮修复）：断连接用 0.8 秒超时。
        self.backend.disconnect(timeout=0.8)
        self._reset_connection_state()
        LOGGER.warning(message)
        self.bridge.notify("warn", message)

    def _note_attempt_failure(self, prefix: str, error: Exception) -> None:
        """记录一次失败并安排下一次退避；只在真正尝试时才提示，避免刷屏。"""
        if not self._backoff_delays:
            delay = 0.0
        else:
            delay = self._backoff_delays[min(self._backoff_index, len(self._backoff_delays) - 1)]
        self._backoff_index += 1
        self._next_retry_at = self._clock() + delay
        LOGGER.warning("%s：%s（%.1f 秒后重试）", prefix, error, delay)
        self.bridge.notify("warn", f"{prefix}，{delay:g} 秒后重试")

    def _note_attempt_success(self) -> None:
        self._backoff_index = 0
        self._next_retry_at = 0.0
        # 2026-12-08 新增（review 第 1 轮修复）：成功连接即进入新代次。
        self._connection_generation += 1

    def _publish_state_if_changed(self) -> None:
        """连接/读取状态变化时主动广播 status，前端无需重连取快照。"""
        key = (
            self.backend.connected,
            self.backend.is_reading,
            self._serial,
            self.backend.target,
        )
        if key == self._last_state_key:
            return
        self._last_state_key = key
        self._publish_status()


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def _parse_tcp(text: str) -> tuple[str, int]:
    """`HOST[:PORT]` -> (host, port)，缺省端口 8160。"""
    host, sep, port_text = text.partition(":")
    host = host.strip()
    if not host:
        raise argparse.ArgumentTypeError("TCP 地址不能为空，格式为 HOST[:PORT]")
    if not sep:
        return host, DEFAULT_TCP_PORT
    port_text = port_text.strip()
    try:
        port = int(port_text)
    except ValueError as ex:
        raise argparse.ArgumentTypeError(f"端口必须是整数：{port_text!r}") from ex
    if not (1 <= port <= 65535):
        raise argparse.ArgumentTypeError(f"端口必须在 1..65535 之间：{port}")
    return host, port


def _parse_tid_words(text: str) -> int:
    try:
        value = int(text)
    except ValueError as ex:
        raise argparse.ArgumentTypeError(f"tid-words 必须是整数：{text!r}") from ex
    if not (1 <= value <= 16):
        raise argparse.ArgumentTypeError(f"tid-words 必须在 1..16 之间：{value}")
    return value


def _parse_positive_float(text: str) -> float:
    """校验严格大于 0 的有限浮点数（2026-12-08，review 第 1 轮修复）。"""
    try:
        value = float(text)
    except ValueError as ex:
        raise argparse.ArgumentTypeError(f"必须是数字：{text!r}") from ex
    if not math.isfinite(value) or value <= 0:
        raise argparse.ArgumentTypeError(f"必须大于 0：{text!r}")
    return value


def _parse_ws_port(text: str) -> int:
    """校验 WS 端口范围 1..65535（2026-12-08，review 第 1 轮修复）。"""
    try:
        value = int(text)
    except ValueError as ex:
        raise argparse.ArgumentTypeError(f"ws-port 必须是整数：{text!r}") from ex
    if not (1 <= value <= 65535):
        raise argparse.ArgumentTypeError(f"ws-port 必须在 1..65535 之间：{value}")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="UHF 读写器无界面常驻服务（不依赖 PyQt，通过 WebSocket 供前端控制）"
    )
    parser.add_argument(
        "--tcp",
        type=_parse_tcp,
        default=None,
        metavar="HOST[:PORT]",
        help=f"连接 TCP Server 模式的读写器（缺省端口 {DEFAULT_TCP_PORT}）；不填则自动发现 USB-HID",
    )
    parser.add_argument(
        "--ws-host",
        default="127.0.0.1",
        help="WebSocket 监听地址（默认 127.0.0.1；局域网访问用 0.0.0.0）",
    )
    parser.add_argument(
        "--ws-port",
        type=_parse_ws_port,
        default=8765,
        help="WebSocket 监听端口（默认 8765，范围 1..65535）",
    )
    parser.add_argument(
        "--poll-interval",
        type=_parse_positive_float,
        default=2.0,
        help="连接/热插拔检查周期，单位秒（默认 2.0，必须大于 0）",
    )
    parser.add_argument(
        "--ttl",
        type=_parse_positive_float,
        default=600.0,
        help="去重表记录保留秒数（默认 600，必须大于 0）",
    )
    parser.add_argument(
        "--tid-words",
        type=_parse_tid_words,
        default=6,
        help="盘点请求的 TID 长度，单位 word（默认 6，范围 1..16）",
    )
    parser.add_argument(
        "--log-level",
        type=str.lower,
        default="info",
        choices=("debug", "info", "warning", "error", "critical"),
        help="日志级别（默认 info，输出到 stderr）",
    )
    parser.add_argument(
        "--log-file",
        default=None,
        metavar="PATH",
        help=(
            "同时把日志写到文件（滚动：单文件 5MiB，保留 3 份）；"
            "无人值守/后台运行时建议开启"
        ),
    )
    return parser


class _LoggingStream:
    """把 SDK 的 print 输出转到日志（2026-12-09 新增）。

    厂商 SDK 在多处 except 里直接 print()。后台常驻时 stdout 可能不可写
    （nohup、已关闭的管道、Windows 服务），print 会在 SDK 接收线程里抛异常
    并把线程打死；改走日志后既留痕又不会崩。
    """

    def __init__(self, logger: logging.Logger, level: int = logging.INFO) -> None:
        self._logger = logger
        self._level = level

    def write(self, text: str) -> int:
        for line in str(text).splitlines():
            line = line.strip()
            if line:
                self._logger.log(self._level, "stdout: %s", line)
        return len(text)

    def flush(self) -> None:
        pass

    def isatty(self) -> bool:
        return False

    def fileno(self) -> int:
        raise io.UnsupportedOperation("stdout 已重定向到日志")


def _install_thread_excepthook() -> None:
    """后台线程里未捕获的异常写进日志（2026-12-09 新增）。

    默认只会打到 stderr；无人值守时 stderr 往往无处可查，SDK 线程「悄悄死掉」
    就成了无头案。
    """

    def _hook(args) -> None:
        name = getattr(args.thread, "name", "?")
        LOGGER.error(
            "线程 %s 未捕获异常：%s",
            name,
            args.exc_value,
            exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
        )

    threading.excepthook = _hook


def _ensure_utf8_stdio() -> None:
    """把 stdout/stderr 配成 UTF-8 容错输出。

    Windows 英文 locale 的控制台/管道默认是 cp1252，--help 与日志里的中文会
    直接抛 UnicodeEncodeError；PyInstaller 冻结后的 Python 又忽略 PYTHONUTF8 /
    PYTHONIOENCODING，所以入口处显式 reconfigure。
    """
    for name in ("stdout", "stderr"):
        stream = getattr(sys, name, None)
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is None:
            continue
        try:
            reconfigure(encoding="utf-8", errors="replace")
        except (OSError, ValueError):
            pass


def main(argv: list[str] | None = None) -> int:
    _ensure_utf8_stdio()
    args = build_parser().parse_args(argv)
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stderr)]
    if args.log_file:
        try:
            handlers.append(
                logging.handlers.RotatingFileHandler(
                    args.log_file,
                    maxBytes=LOG_FILE_MAX_BYTES,
                    backupCount=LOG_FILE_BACKUP_COUNT,
                    encoding="utf-8",
                )
            )
        except OSError as ex:
            print(f"无法打开日志文件 {args.log_file}：{ex}", file=sys.stderr)
            return 2
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=handlers,
    )
    # 2026-12-09 新增：SDK 的 print 走日志；后台线程异常留痕。
    _install_thread_excepthook()
    sys.stdout = _LoggingStream(LOGGER)
    config = ServiceConfig(
        tcp=args.tcp,
        ws_host=args.ws_host,
        ws_port=args.ws_port,
        poll_interval=args.poll_interval,
        ttl=args.ttl,
        tid_words=args.tid_words,
        log_level=args.log_level,
    )
    service = ReaderService(config)

    def _on_signal(_signum, _frame) -> None:
        # 2026-12-08 修改（review 第 1 轮修复）：handler 只置停止事件，
        # 不加锁、不操作队列，避免打断主线程时死锁。
        service.request_stop()

    # 2026-12-09 修改：SIGBREAK（Windows 工控机 Ctrl+Break / 服务停止）也注册。
    for _name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        _sig = getattr(signal, _name, None)
        if _sig is None:
            continue
        try:
            signal.signal(_sig, _on_signal)
        except (ValueError, OSError):  # 非主线程或平台不支持时忽略
            pass
    try:
        service.run()
    except Exception as ex:  # noqa: BLE001 - 启动失败（如端口被占）要留下明确原因
        LOGGER.critical("服务启动或运行失败：%s", ex, exc_info=True)
        return 1
    finally:
        service.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
