#!/usr/bin/env python3
"""UHF 读写器 EPC 读取工具（PyQt6）。

功能：
    · USB-HID / TCP 两种链路连接读写器
    · 「开始读取 / 停止读取」控制连续盘点
    · 主机侧按轮 + EPC/TID 复合键去重：一次盘点算一轮，轮内 TID 非空按
      EPC+TID 去重、TID 缺失退回仅按 EPC；同一张卡只占一行，重复读到累加次数
    · 标签表格（有界，默认最多 4096 行）、读取统计、运行日志
    · 把按轮去重后的 EPC 通过 WebSocket 推给网页前端（给「新增企业资源」表单绑定 EPC 用）

2026-12-08 修改（review 第 1 轮修复）：轮次语义 + TID 展示 + 表格行上限，
换轮/手动清空时同步清掉行键索引与序号计数器。

启动：
    uv run python src/reader_gui.py
    uv run python src/reader_gui.py --trace          # 终端打印收发报文 hex
    uv run python src/reader_gui.py --tcp 192.168.1.168:8160
    uv run python src/reader_gui.py --ws-port 8765   # 网页推送（默认已开启）

协议与设备说明见 README.md / python-api/。
"""

from __future__ import annotations

import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from PyQt6.QtCore import QObject, QRunnable, Qt, QThreadPool, QTimer, pyqtSignal
from PyQt6.QtGui import QAction, QColor, QFont
from PyQt6.QtWidgets import (
    QAbstractItemView,
    QApplication,
    QCheckBox,
    QComboBox,
    QGridLayout,
    QGroupBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QLineEdit,
    QMainWindow,
    QMenu,
    QPlainTextEdit,
    QPushButton,
    QSpinBox,
    QStackedWidget,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from reader_backend import ReaderBackend, TagRecord, describe_interface
from epc_ws_server import (
    COMMAND_CLEAR,
    COMMAND_START_READ,
    COMMAND_STOP_READ,
    COMMAND_WRITE,
    EpcWebSocketBridge,
)
# 2026-12-08 新增：写命令只做校验与拒绝提示，本版本不下发任何写操作。
from write_commands import (
    ERROR_INVALID_WRITE,
    not_implemented_response,
    parse_write_command,
)

# 2026-12-08 新增（review 第 1 轮修复）：GUI 表格行上限，避免长轮次内界面上
# 唯一标签无限增长（TagStore 的 TTL/4096 淘汰只作用于 store，不会移除界面行）。
MAX_TABLE_ROWS = 4096
# 超过上限时一次淘汰多少最旧行；批量淘汰把 O(n) 的索引重建摊薄。
TABLE_EVICT_BATCH = 256

COLUMNS = ("序号", "EPC", "读取次数", "天线", "RSSI", "TID", "首次读取", "最近读取")

STYLE = """
QMainWindow, QWidget#central { background: #f5f6f8; }
QGroupBox {
    font-weight: 600; color: #374151;
    border: 1px solid #dcdfe6; border-radius: 8px;
    margin-top: 10px; padding: 10px 10px 8px 10px;
}
QGroupBox::title {
    subcontrol-origin: margin; subcontrol-position: top left;
    left: 12px; padding: 0 4px; background: #f5f6f8;
}
QPushButton {
    padding: 6px 16px; border-radius: 6px;
    border: 1px solid #d0d7de; background: #ffffff; color: #24292f;
}
QPushButton:hover { background: #f3f4f6; }
QPushButton:pressed { background: #e5e7eb; }
QPushButton:disabled { color: #9ca3af; background: #f3f4f6; border-color: #e5e7eb; }
QPushButton#startButton {
    background: #16a34a; border-color: #15803d; color: #ffffff; font-weight: 600;
}
QPushButton#startButton:hover { background: #15803d; }
QPushButton#startButton:disabled { background: #e5e7eb; border-color: #e5e7eb; color: #9ca3af; }
QPushButton#stopButton {
    background: #dc2626; border-color: #b91c1c; color: #ffffff; font-weight: 600;
}
QPushButton#stopButton:hover { background: #b91c1c; }
QPushButton#stopButton:disabled { background: #e5e7eb; border-color: #e5e7eb; color: #9ca3af; }
QComboBox, QLineEdit, QSpinBox {
    padding: 5px 8px; border: 1px solid #d0d7de; border-radius: 5px; background: #ffffff;
}
QComboBox:disabled, QLineEdit:disabled, QSpinBox:disabled { background: #f3f4f6; color: #9ca3af; }
QTableWidget {
    background: #ffffff; border: 1px solid #dcdfe6; border-radius: 6px;
    gridline-color: #eef0f3; selection-background-color: #dbeafe; selection-color: #111827;
}
QTableWidget::item { padding: 4px 6px; }
QHeaderView::section {
    background: #f3f4f6; border: none; border-bottom: 1px solid #dcdfe6;
    padding: 6px; font-weight: 600; color: #374151;
}
QPlainTextEdit {
    background: #111827; color: #d1d5db; border: 1px solid #111827;
    border-radius: 6px; font-family: Menlo, Consolas, monospace; font-size: 12px;
}
QStatusBar { background: #f5f6f8; color: #4b5563; }
"""


# --------------------------------------------------------------------------- #
# 后台任务：连接 / 盘点等会阻塞的 SDK 调用放到线程池，避免卡住界面
# --------------------------------------------------------------------------- #
class _TaskSignals(QObject):
    ok = pyqtSignal(object)
    failed = pyqtSignal(str)
    finished = pyqtSignal()


class _Task(QRunnable):
    def __init__(self, fn) -> None:
        super().__init__()
        self.fn = fn
        self.signals = _TaskSignals()

    def run(self) -> None:  # noqa: D401 - QRunnable 接口
        try:
            result = self.fn()
        except Exception as ex:  # 统一转成界面可展示的错误文本
            self.signals.failed.emit(str(ex) or type(ex).__name__)
        else:
            self.signals.ok.emit(result)
        finally:
            self.signals.finished.emit()


class Bridge(QObject):
    """把 SDK 接收线程里的回调安全地转成 Qt 信号。"""

    tag = pyqtSignal(object, bool)
    inventory_over = pyqtSignal()
    link_lost = pyqtSignal()
    status = pyqtSignal(str)
    # 2026-12-08 修改：轮次开始信号（int round_id）与带原始 data 的指令信号。
    round_started = pyqtSignal(int)
    command = pyqtSignal(str, object)


# --------------------------------------------------------------------------- #
# 主窗口
# --------------------------------------------------------------------------- #
class MainWindow(QMainWindow):
    def __init__(
        self,
        trace: bool = False,
        ws_host: str = "127.0.0.1",
        ws_port: int = 8765,
        ws_enabled: bool = True,
        max_rows: int = MAX_TABLE_ROWS,
    ) -> None:
        super().__init__()
        self.backend = ReaderBackend()
        self.backend.trace = trace

        self._devices: list[dict] = []
        # 2026-12-08 修改（review 第 2 轮修复）：行键一律按 EPC。
        # TagStore 内部仍按 EPC+TID 迁移去重，但展示层同一 EPC 只占一行，
        # TID 只作为可更新字段；这样 TID 从无到有不会拆成两行。
        self._row_by_key: dict[str, int] = {}
        # 2026-12-08 新增（review 第 1 轮修复）：按行序保存 EPC、序号计数器与行上限，
        # 供超限时批量淘汰最旧行并重建索引。
        self._row_keys: list[str] = []
        self._row_seq = 0
        self._max_rows = max(1, int(max_rows))
        self._reading = False
        self._started_at = 0.0
        self._busy = 0
        self._tasks: set[_Task] = set()
        self._pool = QThreadPool(self)
        self._pool.setMaxThreadCount(4)

        self._ws_bridge: EpcWebSocketBridge | None = None

        self._bridge = Bridge(self)
        self._bridge.tag.connect(self._on_tag)
        self._bridge.link_lost.connect(self._on_link_lost)
        self._bridge.inventory_over.connect(self._on_inventory_over)
        self._bridge.status.connect(lambda msg: self._log(msg))
        self._bridge.command.connect(self._handle_ws_command)
        # 2026-12-08 新增：后端开启新一轮后，在 UI 线程清表并同步轮次给前端。
        self._bridge.round_started.connect(self._on_round_started)

        self.backend.on_tag = lambda record, is_new: self._bridge.tag.emit(record, is_new)
        self.backend.on_inventory_over = lambda _over: self._bridge.inventory_over.emit()
        self.backend.on_status = lambda msg: self._bridge.status.emit(msg)
        self.backend.on_link_lost = lambda: self._bridge.link_lost.emit()
        self.backend.on_round_start = lambda round_id: self._bridge.round_started.emit(round_id)

        self._elapsed_timer = QTimer(self)
        self._elapsed_timer.setInterval(1000)
        self._elapsed_timer.timeout.connect(self._update_elapsed)

        self._single_timer = QTimer(self)
        self._single_timer.setInterval(1000)
        self._single_timer.timeout.connect(self._reissue_single)
        self._reissuing = False

        self._build_ui()
        self._sync_ui()
        self._update_stats()
        self.statusBar().showMessage("就绪")

        self.trace_check.setChecked(trace)
        QTimer.singleShot(0, self._refresh_devices)

        self._ws_timer = QTimer(self)
        self._ws_timer.setInterval(1000)
        self._ws_timer.timeout.connect(self._refresh_ws_status)

        if ws_enabled:
            self._start_ws_bridge(ws_host, ws_port)

    # ------------------------------------------------------------------ #
    # 网页推送（WebSocket）
    # ------------------------------------------------------------------ #
    def _start_ws_bridge(self, host: str, port: int) -> None:
        bridge = EpcWebSocketBridge(
            host=host,
            port=port,
            snapshot_provider=self._snapshot_tags,
            status_provider=self._ws_status_payload,
            command_handler=self._on_ws_command,
        )
        try:
            bridge.start()
        except Exception as ex:  # noqa: BLE001 - 推送失败不该拖垮读卡
            self.ws_status.setText("● 推送未启动")
            self.ws_status.setStyleSheet("color:#dc2626; font-weight:600;")
            self._log(f"WebSocket 推送启动失败：{ex}", level="error")
            return
        self._ws_bridge = bridge
        self.ws_status.setText(f"● 推送中 · {bridge.url}")
        self.ws_status.setStyleSheet("color:#16a34a; font-weight:600;")
        self._log(f"网页推送已启动：{bridge.url}（前端连这个地址取去重后的 EPC）")
        self._ws_timer.start()
        self._refresh_ws_status()

    def _ws_status_payload(self) -> dict:
        """桌面端当前状态，供前端判断「读取中 / 可编辑」。"""
        return {
            "reading": self._reading,
            "connected": self.backend.connected,
            "totalReads": self.backend.store.total_reads,
            "unique": self.backend.store.unique_count,
            # 2026-12-08 新增：前端按轮次清空表格依赖这个字段。
            "round": self.backend.store.round_id,
        }

    def _on_ws_command(self, action: str, data: dict) -> None:
        """处理前端下发的指令。

        这个回调运行在 WebSocket 的事件循环线程，必须切回 UI 线程再操作界面。
        2026-12-08 修改：连同原始 data（含 requestId）一起转交 UI 线程。
        """
        self._bridge.command.emit(action, data if isinstance(data, dict) else {})

    def _handle_ws_command(self, action: str, data: dict | None = None) -> None:
        """在 UI 线程里执行前端下发的指令。"""
        data = data if isinstance(data, dict) else {}
        if action == COMMAND_START_READ:
            self._ws_start_reading()
        elif action == COMMAND_STOP_READ:
            self._ws_stop_reading()
        elif action == COMMAND_CLEAR:
            self._clear_tags()
        elif action == COMMAND_WRITE:
            self._ws_write_rejected(data)

    def _ws_write_rejected(self, data: dict) -> None:
        """写命令：只做校验并回拒绝提示，绝不下发任何写操作（2026-12-08）。

        2026-12-08 修改（review 第 1 轮修复）：校验失败也走结构化 notice，
        带 code / requestId，前端可据此追溯本次拒绝。
        """
        request, reason = parse_write_command(data)
        request_id = str(data.get("requestId", "") or "")
        if request is None:
            message = f"写命令校验失败：{reason}"
            self._log(f"拒绝写命令 {message}（requestId={request_id or '(空)'}）", level="warn")
            bridge = self._ws_bridge
            if bridge is not None:
                bridge.publish_event(
                    "notice",
                    level="error",
                    message=message,
                    code=ERROR_INVALID_WRITE,
                    requestId=request_id,
                )
            return
        response = dict(not_implemented_response(request))
        self._log(f"拒绝写命令 requestId={response.get('requestId')}：{response.get('message')}")
        bridge = self._ws_bridge
        if bridge is not None:
            # notice 里带回 code 与 requestId，前端据此可追溯本次拒绝。
            bridge.publish_event(
                "notice",
                level="warn",
                message=response.get("message", ""),
                code=response.get("code", ""),
                requestId=response.get("requestId", ""),
            )

    def _ws_start_reading(self) -> None:
        """前端点「开始读取」。

        2026-12-08 修改（review 第 2 轮修复）：`_reading` 要等后台 start 完成
        才置 True，命令窗口内网页双击会重复下发。这里同时检查后端真实读取
        状态、后端「启动中」标志与 UI busy 计数，命令窗口内只提示、不重复启动。
        """
        if self._reading or self.backend.is_reading:
            self._ws_notify("info", "已经在读取中")
            return
        if self._busy > 0 or self.backend.is_starting:
            self._ws_notify("info", "正在启动，请稍候")
            return
        if not self.backend.connected:
            self._ws_notify("error", "桌面端未连接读写器，请先在桌面端点「连接」")
            self._publish_status(reading=False)
            return
        antennas = self._selected_antennas()
        if not antennas:
            self._ws_notify("error", "桌面端没有勾选天线")
            return
        continuous = bool(self.inventory_combo.currentData())
        self._log(f"网页端请求开始读取（天线 {antennas}）")
        self._run_async(
            lambda: self.backend.start_inventory(antennas, continuous),
            on_ok=lambda _rc: self._reading_started(continuous),
            on_fail=self._start_failed,
        )

    def _ws_stop_reading(self) -> None:
        """前端点「停止读取」。"""
        if not self._reading:
            self._ws_notify("info", "当前没有在读取")
            return
        self._log("网页端请求停止读取")
        self._reading = False
        self._stop_timers()
        self._sync_ui()
        self._run_async(
            self.backend.stop_inventory,
            on_ok=self._stop_finished,
            on_fail=self._stop_failed,
        )

    def _ws_notify(self, level: str, message: str) -> None:
        """把提示同步给前端。"""
        bridge = self._ws_bridge
        if bridge is not None:
            bridge.notify(level, message)

    def _refresh_ws_status(self) -> None:
        bridge = self._ws_bridge
        if bridge is None:
            return
        clients = bridge.client_count
        text = f"● 推送中 · {bridge.url} · {clients} 个客户端"
        if clients == 0:
            text += "（等待前端连接）"
        self.ws_status.setText(text)

    def _snapshot_tags(self) -> list[dict]:
        """新前端连上时补一份当前标签全量。"""
        return [
            {
                "epc": r.epc,
                "pc": r.pc,
                "antenna": r.antenna,
                "rssi": r.rssi,
                "tid": r.tid,
                "round": r.round_id,
                "count": r.count,
                "first_seen": r.first_seen,
                "last_seen": r.last_seen,
            }
            for r in self.backend.store.records()
        ]

    def _publish_tag(self, record: TagRecord) -> None:
        bridge = self._ws_bridge
        if bridge is None:
            return
        bridge.publish_tag(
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

    def _publish_status(self, reading: bool | None = None) -> None:
        bridge = self._ws_bridge
        if bridge is None:
            return
        bridge.publish_event(
            "status",
            reading=self._reading if reading is None else reading,
            connected=self.backend.connected,
            totalReads=self.backend.store.total_reads,
            unique=self.backend.store.unique_count,
            round=self.backend.store.round_id,
        )

    # ------------------------------------------------------------------ #
    # 界面搭建
    # ------------------------------------------------------------------ #
    def _build_ui(self) -> None:
        self.setWindowTitle("UHF 读写器 · EPC 读取工具")
        self.resize(1080, 780)
        self.setMinimumSize(880, 620)

        central = QWidget()
        central.setObjectName("central")
        self.setCentralWidget(central)
        root = QVBoxLayout(central)
        root.setContentsMargins(14, 8, 14, 10)
        root.setSpacing(8)

        root.addWidget(self._build_connection_group())
        root.addWidget(self._build_control_group())
        root.addWidget(self._build_table_group(), 1)
        root.addWidget(self._build_log_group())

        self.setStyleSheet(STYLE)

    def _build_connection_group(self) -> QGroupBox:
        box = QGroupBox("连接")
        grid = QGridLayout(box)
        grid.setHorizontalSpacing(8)
        grid.setVerticalSpacing(6)

        self.link_combo = QComboBox()
        self.link_combo.addItem("USB-HID", "hid")
        self.link_combo.addItem("TCP", "tcp")
        self.link_combo.currentIndexChanged.connect(self._on_link_changed)

        self.link_stack = QStackedWidget()
        self.link_stack.addWidget(self._build_hid_page())
        self.link_stack.addWidget(self._build_tcp_page())
        self.link_stack.setMinimumWidth(380)

        self.connect_btn = QPushButton("连接")
        self.connect_btn.clicked.connect(self._connect)
        self.disconnect_btn = QPushButton("断开")
        self.disconnect_btn.clicked.connect(self._disconnect)

        self.conn_status = QLabel("● 未连接")
        self.conn_status.setStyleSheet("color:#6b7280; font-weight:600;")
        self.reader_serial = QLabel("")
        self.reader_serial.setStyleSheet("color:#6b7280;")
        self.ws_status = QLabel("● 推送未启动")
        self.ws_status.setStyleSheet("color:#6b7280; font-weight:600;")

        grid.addWidget(QLabel("链路"), 0, 0)
        grid.addWidget(self.link_combo, 0, 1)
        grid.addWidget(self.link_stack, 0, 2, 1, 3)
        grid.addWidget(self.connect_btn, 0, 5)
        grid.addWidget(self.disconnect_btn, 0, 6)
        grid.addWidget(self.conn_status, 1, 0, 1, 3)
        grid.addWidget(self.reader_serial, 1, 3, 1, 4)
        grid.addWidget(self.ws_status, 2, 0, 1, 7)
        grid.setColumnStretch(2, 1)
        grid.setColumnStretch(3, 1)
        return box

    def _build_hid_page(self) -> QWidget:
        page = QWidget()
        layout = QHBoxLayout(page)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(8)
        layout.addWidget(QLabel("设备"))
        self.device_combo = QComboBox()
        self.device_combo.setMinimumWidth(260)
        layout.addWidget(self.device_combo, 1)
        self.refresh_btn = QPushButton("刷新")
        self.refresh_btn.clicked.connect(self._refresh_devices)
        layout.addWidget(self.refresh_btn)
        return page

    def _build_tcp_page(self) -> QWidget:
        page = QWidget()
        layout = QHBoxLayout(page)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(8)
        layout.addWidget(QLabel("地址"))
        self.host_edit = QLineEdit("192.168.1.168")
        self.host_edit.setPlaceholderText("读写器 IP")
        layout.addWidget(self.host_edit, 1)
        layout.addWidget(QLabel("端口"))
        self.port_spin = QSpinBox()
        self.port_spin.setRange(1, 65535)
        self.port_spin.setValue(8160)
        layout.addWidget(self.port_spin)
        return page

    def _build_control_group(self) -> QGroupBox:
        box = QGroupBox("读取控制")
        layout = QVBoxLayout(box)
        layout.setSpacing(8)

        top = QHBoxLayout()
        top.setSpacing(8)
        top.addWidget(QLabel("天线"))
        self.antenna_checks: list[tuple[int, QCheckBox]] = []
        for n in range(1, 5):
            cb = QCheckBox(str(n))
            cb.setChecked(n == 1)
            self.antenna_checks.append((n, cb))
            top.addWidget(cb)
        top.addSpacing(16)
        top.addWidget(QLabel("盘点模式"))
        self.inventory_combo = QComboBox()
        self.inventory_combo.addItem("连续盘点（持续读取，直到停止）", True)
        self.inventory_combo.addItem("单次盘点（每秒重发一轮）", False)
        top.addWidget(self.inventory_combo)
        top.addStretch(1)
        self.trace_check = QCheckBox("报文日志")
        self.trace_check.setToolTip("勾选后厂商 SDK 会把收发报文 hex 打印到终端")
        self.trace_check.toggled.connect(self.backend.set_trace)
        top.addWidget(self.trace_check)
        layout.addLayout(top)

        bottom = QHBoxLayout()
        bottom.setSpacing(8)
        self.start_btn = QPushButton("开始读取")
        self.start_btn.setObjectName("startButton")
        self.start_btn.setMinimumWidth(120)
        self.start_btn.clicked.connect(self._start_reading)
        self.stop_btn = QPushButton("停止读取")
        self.stop_btn.setObjectName("stopButton")
        self.stop_btn.setMinimumWidth(120)
        self.stop_btn.clicked.connect(self._stop_reading)
        self.clear_btn = QPushButton("清空列表")
        self.clear_btn.clicked.connect(self._clear_tags)
        self.autoscroll_check = QCheckBox("自动滚动")
        self.autoscroll_check.setChecked(True)

        bottom.addWidget(self.start_btn)
        bottom.addWidget(self.stop_btn)
        bottom.addWidget(self.clear_btn)
        bottom.addSpacing(10)
        bottom.addWidget(self.autoscroll_check)
        bottom.addStretch(1)
        self.elapsed_label = QLabel("读取时长 00:00")
        self.elapsed_label.setStyleSheet("color:#6b7280;")
        bottom.addWidget(self.elapsed_label)
        self.stats_label = QLabel()
        self.stats_label.setStyleSheet("color:#374151;")
        bottom.addWidget(self.stats_label)
        layout.addLayout(bottom)
        return box

    def _build_table_group(self) -> QGroupBox:
        box = QGroupBox("标签列表（按轮 EPC/TID 去重）")
        layout = QVBoxLayout(box)
        layout.setContentsMargins(10, 14, 10, 10)

        self.table = QTableWidget(0, len(COLUMNS))
        self.table.setHorizontalHeaderLabels(COLUMNS)
        self.table.verticalHeader().setVisible(False)
        self.table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        self.table.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
        self.table.setAlternatingRowColors(True)
        self.table.setShowGrid(False)
        self.table.verticalHeader().setDefaultSectionSize(28)
        header = self.table.horizontalHeader()
        header.setSectionResizeMode(QHeaderView.ResizeMode.ResizeToContents)
        header.setSectionResizeMode(1, QHeaderView.ResizeMode.Stretch)
        self.table.setContextMenuPolicy(Qt.ContextMenuPolicy.CustomContextMenu)
        self.table.customContextMenuRequested.connect(self._table_menu)
        layout.addWidget(self.table)
        return box

    def _build_log_group(self) -> QGroupBox:
        box = QGroupBox("运行日志")
        layout = QVBoxLayout(box)
        layout.setContentsMargins(10, 14, 10, 10)
        self.log_view = QPlainTextEdit()
        self.log_view.setReadOnly(True)
        self.log_view.setMaximumBlockCount(1000)
        self.log_view.setFixedHeight(118)
        layout.addWidget(self.log_view)
        return box

    # ------------------------------------------------------------------ #
    # 异步任务
    # ------------------------------------------------------------------ #
    def _run_async(
        self,
        fn,
        *,
        on_ok=None,
        on_fail=None,
        on_finished=None,
        quiet: bool = False,
    ) -> _Task:
        if not quiet:
            self._busy += 1
            self._sync_ui()
        task = _Task(fn)
        self._tasks.add(task)
        if on_ok is not None:
            task.signals.ok.connect(on_ok)
        if on_fail is not None:
            task.signals.failed.connect(on_fail)

        def _finish() -> None:
            if not quiet:
                self._busy = max(0, self._busy - 1)
            self._tasks.discard(task)
            if on_finished is not None:
                on_finished()
            self._sync_ui()

        task.signals.finished.connect(_finish)
        self._pool.start(task)
        return task

    # ------------------------------------------------------------------ #
    # 连接
    # ------------------------------------------------------------------ #
    def _on_link_changed(self, index: int) -> None:
        self.link_stack.setCurrentIndex(index)
        self._sync_ui()

    def _is_tcp(self) -> bool:
        return self.link_combo.currentData() == "tcp"

    def _refresh_devices(self) -> None:
        if self.backend.connected:
            return
        self._log("正在枚举 USB-HID 接口…")
        self._run_async(
            self.backend.scan_hid,
            on_ok=self._devices_loaded,
            on_fail=lambda msg: self._log(f"枚举 HID 接口失败：{msg}", level="error"),
        )

    def _devices_loaded(self, devices: list[dict]) -> None:
        self._devices = devices
        self.device_combo.clear()
        for dev in devices:
            self.device_combo.addItem(self._describe(dev))
        default = next((i for i, d in enumerate(devices) if d.get("usage_page") == 0xFF00), -1)
        if default >= 0:
            self.device_combo.setCurrentIndex(default)
            self._log(f"发现 {len(devices)} 个 HID 接口，已选中厂商数据接口")
        elif devices:
            self._log(f"发现 {len(devices)} 个 HID 接口，但没有厂商数据接口（0xFF00）", level="warn")
        else:
            self._log("未发现 USB-HID 读写器；可检查 USB 连接，或改用 TCP 方式", level="warn")
        self._sync_ui()

    @staticmethod
    def _describe(dev: dict) -> str:
        return describe_interface(dev)

    def _connect(self) -> None:
        if self._is_tcp():
            host = self.host_edit.text().strip()
            if not host:
                self._log("请先填写读写器 IP 地址", level="warn")
                return
            port = self.port_spin.value()
            self._log(f"正在连接 TCP {host}:{port} …")
            fn = lambda: self.backend.connect_tcp(host, port)  # noqa: E731
        else:
            index = self.device_combo.currentIndex()
            if index < 0 or index >= len(self._devices):
                self._log("没有可连接的 HID 设备，请点「刷新」重新枚举", level="warn")
                return
            dev = self._devices[index]
            self._log("正在打开厂商数据接口…")
            fn = lambda: self.backend.connect_hid(dev)  # noqa: E731

        self._run_async(fn, on_ok=self._connected, on_fail=self._connect_failed)

    def _connected(self, target: str) -> None:
        self.conn_status.setText("● 已连接")
        self.conn_status.setStyleSheet("color:#16a34a; font-weight:600;")
        self._log(f"已连接：{target}")
        self.statusBar().showMessage(f"已连接：{target}", 6000)
        self._sync_ui()
        self._publish_status()
        self._run_async(
            self.backend.reader_info,
            on_ok=self._info_loaded,
            on_fail=lambda msg: self._log(f"读取设备信息失败：{msg}", level="warn"),
            quiet=True,
        )

    def _connect_failed(self, message: str) -> None:
        self.conn_status.setText("● 连接失败")
        self.conn_status.setStyleSheet("color:#dc2626; font-weight:600;")
        self._log(message, level="error")
        self.statusBar().showMessage("连接失败", 8000)
        self._publish_status()

    def _info_loaded(self, info: dict) -> None:
        if not self.backend.connected:
            return
        if "error" in info:
            self._log(f"读取设备信息失败：{info['error']}", level="warn")
            return
        serial = info.get("serial") or "-"
        self.reader_serial.setText(f"序列号：{serial}")
        self._log(f"读写器序列号：{serial}，上电 {info.get('power_on', '-')} 秒")
        base = str(info.get("base", "")).strip()
        app = str(info.get("app", "")).strip()
        system = str(info.get("system", "")).strip()
        if base or app or system:
            self._log(f"版本：基带 {base or '-'} / 程序 {app or '-'} / 系统 {system or '-'}")

    def _disconnect(self) -> None:
        self._stop_timers()
        self._reading = False
        self._log("正在断开…")
        self._run_async(self.backend.disconnect, on_ok=self._disconnected)

    def _disconnected(self, _result=None) -> None:
        self.conn_status.setText("● 未连接")
        self.conn_status.setStyleSheet("color:#6b7280; font-weight:600;")
        self.reader_serial.setText("")
        self._reading = False
        self._stop_timers()
        self._log("已断开")
        self.statusBar().showMessage("已断开", 5000)
        self._sync_ui()
        self._publish_status(reading=False)

    def _on_link_lost(self) -> None:
        self._reading = False
        self._stop_timers()
        self.conn_status.setText("● 连接已断开")
        self.conn_status.setStyleSheet("color:#dc2626; font-weight:600;")
        self.reader_serial.setText("")
        self._log("读写器连接意外断开", level="error")
        self._sync_ui()
        self._publish_status(reading=False)
        self._ws_notify("error", "读写器连接已断开")

    # ------------------------------------------------------------------ #
    # 读取
    # ------------------------------------------------------------------ #
    def _selected_antennas(self) -> list[int]:
        return [n for n, cb in self.antenna_checks if cb.isChecked()]

    def _start_reading(self) -> None:
        if self._busy > 0 or self.backend.is_starting:
            self._log("正在启动，请稍候", level="warn")
            return
        if not self.backend.connected:
            self._log("尚未连接读写器", level="warn")
            return
        antennas = self._selected_antennas()
        if not antennas:
            self._log("请至少勾选一根天线", level="warn")
            return
        continuous = bool(self.inventory_combo.currentData())
        mode_text = "连续盘点" if continuous else "单次盘点"

        self._log(f"启动{mode_text}：天线 {antennas} …")
        self._run_async(
            lambda: self.backend.start_inventory(antennas, continuous),
            on_ok=lambda _rc: self._reading_started(continuous),
            on_fail=self._start_failed,
        )

    def _reading_started(self, continuous: bool) -> None:
        self._reading = True
        self._started_at = time.monotonic()
        self._update_elapsed()
        self._elapsed_timer.start()
        if continuous:
            self._single_timer.stop()
        else:
            self._single_timer.start()
        mode_text = "连续盘点" if continuous else "单次盘点（每秒重发）"
        self._log(f"正在读取（{mode_text}）。点击「停止读取」结束。")
        self.statusBar().showMessage("正在读取 EPC…")
        self._sync_ui()
        self._publish_status(reading=True)

    def _start_failed(self, message: str) -> None:
        self._reading = False
        self._stop_timers()
        self._log(message, level="error")
        self.statusBar().showMessage("启动盘点失败", 8000)
        self._sync_ui()
        self._publish_status(reading=False)
        self._ws_notify("error", message)

    def _stop_reading(self) -> None:
        if not self.backend.connected or not self._reading:
            return
        # 先让界面立即进入“停止中”，避免单次重发定时器再发盘点命令
        self._reading = False
        self._stop_timers()
        self._sync_ui()
        self._log("正在停止读取…")
        self._run_async(
            self.backend.stop_inventory,
            on_ok=self._stop_finished,
            on_fail=self._stop_failed,
        )

    def _stop_finished(self, rc) -> None:
        if rc is None:
            self._log("停止命令无应答，已按本地停止处理", level="warn")
        else:
            self._log(f"已停止读取（rtCode={rc}）")
        self.statusBar().showMessage("已停止读取", 5000)
        self._publish_status(reading=False)

    def _stop_failed(self, message: str) -> None:
        self._log(f"停止命令失败：{message}（已按本地停止处理）", level="error")
        self._publish_status(reading=False)
        self._ws_notify("error", message)

    def _reissue_single(self) -> None:
        if not self._reading or self._reissuing:
            return
        antennas = self._selected_antennas()
        if not antennas:
            return
        self._reissuing = True
        self._run_async(
            lambda: self.backend.reissue_inventory(antennas),
            on_fail=self._reissue_failed,
            on_finished=self._reissue_done,
            quiet=True,
        )

    def _reissue_failed(self, message: str) -> None:
        if "已请求停止" not in message:
            self._log(f"单次盘点重发失败：{message}", level="warn")

    def _reissue_done(self) -> None:
        self._reissuing = False

    def _on_inventory_over(self) -> None:
        if self._reading:
            self.statusBar().showMessage("本轮盘点结束，等待下一轮…", 2000)

    def _on_round_started(self, round_id: int) -> None:
        """后端开启新一轮后，在 UI 线程重置表格并同步轮次（2026-12-08 新增）。

        后端 `begin_round()` 已经清空 TagStore，这里只清界面状态，不能再次
        store.clear()；日志与状态栏用「第 N 轮」文案，避免和手动清空混淆。
        2026-12-08 修改（review 第 2 轮修复）：开轮信号与首批标签信号可能
        交错到达；清表后立即按 store 当前记录重建行，避免把先到的标签行清掉。
        """
        self.table.setRowCount(0)
        self._row_by_key.clear()
        self._row_keys.clear()
        self._row_seq = 0
        current_round = self.backend.store.round_id
        for record in self.backend.store.records():
            if record.round_id != current_round:
                continue
            row = self.table.rowCount()
            self.table.insertRow(row)
            self._row_keys.append(record.epc)
            self._row_by_key[record.epc] = row
            self._row_seq += 1
            self._fill_row(row, record, self._row_seq)
        self._update_stats()
        bridge = self._ws_bridge
        if bridge is not None:
            # 广播 clear(reason=round)，前端据此先清空再接收本轮标签。
            bridge.begin_round(round_id)
        self._log(f"开始第 {round_id} 轮盘点，标签表格按轮次重置")
        self.statusBar().showMessage(f"第 {round_id} 轮盘点", 3000)

    def _stop_timers(self) -> None:
        self._elapsed_timer.stop()
        self._single_timer.stop()
        self._reissuing = False

    def _update_elapsed(self) -> None:
        if not self._reading:
            return
        seconds = int(time.monotonic() - self._started_at)
        self.elapsed_label.setText(f"读取时长 {seconds // 60:02d}:{seconds % 60:02d}")

    # ------------------------------------------------------------------ #
    # 标签表格
    # ------------------------------------------------------------------ #
    def _on_tag(self, record: TagRecord, is_new: bool) -> None:
        # 2026-12-08 新增：换轮后丢弃上一轮的迟到信号，避免污染新轮表格。
        if record.round_id != self.backend.store.round_id:
            return
        # 2026-12-08 修改（review 第 1 轮修复）：按精确 key 做 O(1) 存在性过滤，
        # 不再调用 get(epc) 线性回退，避免高码率下 UI 线程每帧 O(n)。
        key = record.key or record.epc
        if self.backend.store.get_by_key(key) is None:
            return

        # 2026-12-08 修改（review 第 2 轮修复）：行键一律按 EPC，TID 只更新单元格。
        # 同一张卡 TID 时有时无/迁移键时复用同一行，不会拆成两行。
        row_key = record.epc
        row = self._row_by_key.get(row_key)
        if row is None:
            if self.table.rowCount() >= self._max_rows:
                evict = max(1, min(TABLE_EVICT_BATCH, self._max_rows // 4))
                self._evict_oldest_rows(evict)
            row = self.table.rowCount()
            self.table.insertRow(row)
            self._row_keys.append(row_key)
            self._row_by_key[row_key] = row
            self._row_seq += 1
            self._fill_row(row, record, self._row_seq)
            if self.autoscroll_check.isChecked():
                self.table.scrollToBottom()
        else:
            self._update_row(row, record)
        self._update_stats()
        self._publish_tag(record)

    def _evict_oldest_rows(self, count: int) -> None:
        """删除最旧的若干行并重建行键索引（2026-12-08 新增）。

        序号列保留插入时分配的自增序号、不做整体重排（review 允许），
        这样淘汰成本只与批量大小和索引重建相关，不会每帧重排序号。
        """
        count = min(max(1, int(count)), self.table.rowCount())
        for _ in range(count):
            self.table.removeRow(0)
        del self._row_keys[:count]
        self._row_by_key = {key: index for index, key in enumerate(self._row_keys)}

    @staticmethod
    def _time_text(timestamp: float) -> str:
        return time.strftime("%H:%M:%S", time.localtime(timestamp))

    def _fill_row(self, row: int, record: TagRecord, seq: int) -> None:
        values = [
            str(seq),
            record.epc,
            str(record.count),
            str(record.antenna),
            str(record.rssi),
            record.tid or "-",
            self._time_text(record.first_seen),
            self._time_text(record.last_seen),
        ]
        for col, value in enumerate(values):
            item = QTableWidgetItem(value)
            if col in (0, 2, 3, 4):
                item.setTextAlignment(Qt.AlignmentFlag.AlignCenter)
            if col == 1:
                font = QFont("Menlo")
                font.setStyleHint(QFont.StyleHint.Monospace)
                item.setFont(font)
                item.setToolTip(f"{record.epc}\nPC: {record.pc}\n最佳 RSSI: {record.best_rssi}")
            if col in (6, 7):
                item.setForeground(QColor("#6b7280"))
            self.table.setItem(row, col, item)

    def _update_row(self, row: int, record: TagRecord) -> None:
        self.table.item(row, 2).setText(str(record.count))
        self.table.item(row, 3).setText(str(record.antenna))
        self.table.item(row, 4).setText(str(record.rssi))
        self.table.item(row, 5).setText(record.tid or "-")
        self.table.item(row, 7).setText(self._time_text(record.last_seen))

    def _update_stats(self) -> None:
        total = self.backend.store.total_reads
        unique = self.backend.store.unique_count
        self.stats_label.setText(f"读取次数 <b>{total}</b>　去重后 <b>{unique}</b> 张")

    def _clear_tags(self) -> None:
        self.backend.store.clear()
        self.table.setRowCount(0)
        self._row_by_key.clear()
        self._row_keys.clear()
        self._row_seq = 0
        self._update_stats()
        self._log("已清空标签列表")
        bridge = self._ws_bridge
        if bridge is not None:
            bridge.publish_event("clear")

    def _table_menu(self, pos) -> None:
        item = self.table.itemAt(pos)
        menu = QMenu(self)
        copy_one = QAction("复制 EPC", self)
        copy_one.setEnabled(item is not None)
        copy_all = QAction("复制全部 EPC", self)
        copy_all.setEnabled(self.table.rowCount() > 0)
        menu.addAction(copy_one)
        menu.addAction(copy_all)
        action = menu.exec(self.table.viewport().mapToGlobal(pos))
        if action is copy_one and item is not None:
            QApplication.clipboard().setText(self.table.item(item.row(), 1).text())
            self.statusBar().showMessage("已复制 EPC", 3000)
        elif action is copy_all:
            self._copy_all_epcs()

    def _copy_all_epcs(self) -> None:
        epcs = [self.table.item(row, 1).text() for row in range(self.table.rowCount())]
        QApplication.clipboard().setText("\n".join(epcs))
        self.statusBar().showMessage(f"已复制 {len(epcs)} 个 EPC", 3000)

    # ------------------------------------------------------------------ #
    # 日志 / 状态
    # ------------------------------------------------------------------ #
    def _log(self, message: str, level: str = "info") -> None:
        prefix = {"info": "[--:--:--]", "warn": "[警告]", "error": "[错误]"}.get(level, "[----]")
        stamp = time.strftime("%H:%M:%S")
        if level == "info":
            prefix = f"[{stamp}]"
        self.log_view.appendPlainText(f"{prefix} {message}")
        bar = self.log_view.verticalScrollBar()
        bar.setValue(bar.maximum())

    def _sync_ui(self) -> None:
        connected = self.backend.connected
        reading = self._reading
        busy = self._busy > 0

        self.refresh_btn.setEnabled(not connected and not busy)
        self.connect_btn.setEnabled(not connected and not busy)
        self.disconnect_btn.setEnabled(connected and not busy)
        self.start_btn.setEnabled(connected and not reading and not busy)
        self.stop_btn.setEnabled(connected and reading and not busy)
        self.clear_btn.setEnabled(not busy)
        self.trace_check.setEnabled(not connected and not busy)
        self.link_combo.setEnabled(not connected and not busy)
        self.link_stack.setEnabled(not connected and not busy)
        self.inventory_combo.setEnabled(not reading and not busy)
        for _n, cb in self.antenna_checks:
            cb.setEnabled(not reading and not busy)

    # ------------------------------------------------------------------ #
    def closeEvent(self, event) -> None:  # noqa: N802 - Qt 接口
        self._reading = False
        self._stop_timers()
        self._pool.waitForDone(2000)
        try:
            self.backend.disconnect()
        except Exception:
            pass
        bridge = self._ws_bridge
        if bridge is not None:
            bridge.stop()
            self._ws_bridge = None
        event.accept()


# --------------------------------------------------------------------------- #
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="UHF 读写器 EPC 读取工具（PyQt6）")
    parser.add_argument("--trace", action="store_true", help="打印收发报文 hex 到终端")
    parser.add_argument("--tcp", help="启动时填好 TCP 地址，形如 192.168.1.168:8160")
    parser.add_argument(
        "--ws-host",
        default="127.0.0.1",
        help="WebSocket 推送监听地址；局域网内其它机器访问用 0.0.0.0（默认 127.0.0.1）",
    )
    parser.add_argument("--ws-port", type=int, default=8765, help="WebSocket 推送端口（默认 8765）")
    parser.add_argument("--no-ws", action="store_true", help="不启动网页推送")
    args, qt_args = parser.parse_known_args(argv)

    app = QApplication([sys.argv[0], *qt_args])
    app.setApplicationName("UHF EPC Reader")
    app.setApplicationDisplayName("UHF 读写器 · EPC 读取工具")

    window = MainWindow(
        trace=args.trace,
        ws_host=args.ws_host,
        ws_port=args.ws_port,
        ws_enabled=not args.no_ws,
    )
    if args.tcp:
        host, _, port = args.tcp.partition(":")
        window.link_combo.setCurrentIndex(1)
        window.host_edit.setText(host or "192.168.1.168")
        if port.isdigit():
            window.port_spin.setValue(int(port))
    window.show()
    return app.exec()


if __name__ == "__main__":
    sys.exit(main())
