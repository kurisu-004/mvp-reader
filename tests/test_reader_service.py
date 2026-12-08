#!/usr/bin/env python3
"""无界面常驻服务验收脚本（手写 check，假读写器，串行跑）。

    uv run python tests/test_reader_service.py

覆盖：
    1. --help 的 7 个参数与默认值；main(["--help"]) 退出码 0
    2. import reader_service 后 sys.modules 无 PyQt6
    3. HID 自动连接：connected=true、serial 正确、未手动开始不盘点
    4. 拔出后自动断开，重插后自动重连且不自动恢复盘点
    5. 读取中拔出 → reading=false；重插后仍 false，盘点 MID 不增加
    6. 重连后 WS start_read/stop_read 正常驱动盘点
    7. TCP 退避序列 [1,2,4,8,16,30,30]；断线回调后不自动 start
    8. WS write 只回 not_implemented（含 requestId），不下发写 MID
    9. 单轮 2000 个不同 EPC：去重表与桥队列都有界
   10. 子进程收到 SIGTERM 后 2 秒内以退出码 0 结束

测试端口固定 8770-8772（服务测试），逐个串行；每个桥/服务线程都在 finally 里 stop。
"""

from __future__ import annotations

import asyncio
import contextlib
import io
import json
import os
import queue
import signal
import socket
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.join(ROOT, "tests"))

import fake_reader  # noqa: E402
import reader_service  # noqa: E402
from reader_backend import TagInfo  # noqa: E402
from uhf.reader import EnumG  # noqa: E402

FAILED: list[str] = []

SERIAL = "R8008000019010000001"
INVENTORY_MID = EnumG.BaseMid_InventoryEpc.value
WRITE_MID = EnumG.BaseMid_WriteEpc.value
WS_PORT = 8770
SIGTERM_WS_PORT = 8771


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


def reset_fake() -> None:
    fake_reader.STATE["present"] = True
    fake_reader.STATE["inventorying"] = False
    fake_reader.STATE["epc_repeat"] = 1
    fake_reader.STATE["tid_present"] = True
    fake_reader.STATE["epc_result"] = 0
    fake_reader.STATE["seen_mids"].clear()
    fake_reader.STATE["last_inventory_cdata_hex"] = ""
    fake_reader.STATE["last_inventory_tid"] = None


class WsClient:
    """后台线程里的 WebSocket 客户端；测试主线程轮询 messages。"""

    def __init__(self, url: str) -> None:
        self.url = url
        self.messages: list[dict] = []
        self._lock = threading.Lock()
        self._ready = threading.Event()
        self._stop = threading.Event()
        self._outbox: "queue.Queue[dict]" = queue.Queue()
        self._thread = threading.Thread(target=self._run, name="ws-client", daemon=True)

    def start(self) -> bool:
        self._thread.start()
        return self._ready.wait(5.0)

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=3.0)

    def send(self, payload: dict) -> None:
        self._outbox.put(payload)

    def snapshot(self) -> list[dict]:
        with self._lock:
            return list(self.messages)

    def wait_for(self, predicate, timeout: float = 3.0) -> list[dict]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            msgs = self.snapshot()
            if predicate(msgs):
                return msgs
            time.sleep(0.03)
        return self.snapshot()

    def _run(self) -> None:
        from websockets.asyncio.client import connect

        async def run() -> None:
            async with connect(self.url) as ws:
                self._ready.set()
                while not self._stop.is_set():
                    try:
                        payload = self._outbox.get_nowait()
                    except queue.Empty:
                        payload = None
                    if payload is not None:
                        await ws.send(json.dumps(payload))
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=0.1)
                    except asyncio.TimeoutError:
                        continue
                    except Exception:
                        break
                    try:
                        msg = json.loads(raw)
                    except ValueError:
                        continue
                    with self._lock:
                        self.messages.append(msg)

        try:
            asyncio.run(run())
        except Exception:
            self._ready.set()


def start_service(**overrides) -> tuple[reader_service.ReaderService, threading.Thread]:
    config = reader_service.ServiceConfig(
        ws_port=overrides.pop("ws_port", WS_PORT),
        ws_host="127.0.0.1",
        poll_interval=overrides.pop("poll_interval", 0.1),
        **overrides,
    )
    service = reader_service.ReaderService(config)
    thread = threading.Thread(target=service.run, name="reader-service", daemon=True)
    thread.start()
    if not wait_until(lambda: service.bridge.running, timeout=5.0):
        service.stop()
        thread.join(timeout=3.0)
        raise RuntimeError("reader_service 启动超时（WebSocket 未就绪）")
    return service, thread


def stop_service(service: reader_service.ReaderService, thread: threading.Thread) -> None:
    service.stop()
    thread.join(timeout=5.0)
    if thread.is_alive():
        check("reader_service 线程已退出", False, "join 超时")
    else:
        check("reader_service 线程已退出", True)


def status_messages(messages: list[dict]) -> list[dict]:
    return [m for m in messages if m.get("type") == "status"]


def last_status(messages: list[dict]) -> dict | None:
    stats = status_messages(messages)
    return stats[-1] if stats else None


# --------------------------------------------------------------------------- #
# 1 / 2：CLI 与依赖
# --------------------------------------------------------------------------- #
def test_help() -> None:
    script = os.path.join(ROOT, "src", "reader_service.py")
    proc = subprocess.run(
        [sys.executable, script, "--help"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=20,
    )
    output = proc.stdout + proc.stderr
    check("服务 --help 退出码 0", proc.returncode == 0, str(proc.returncode))
    for flag in (
        "--tcp",
        "--ws-host",
        "--ws-port",
        "--poll-interval",
        "--ttl",
        "--tid-words",
        "--log-level",
    ):
        check(f"--help 含参数 {flag}", flag in output)

    for label, token in (
        ("TCP 缺省端口 8160", "8160"),
        ("WebSocket 默认地址", "127.0.0.1"),
        ("WebSocket 默认端口", "8765"),
        ("默认轮询周期", "2.0"),
        ("默认 TTL", "600"),
        ("默认 tid-words", "6"),
        ("默认日志级别", "info"),
    ):
        check(f"--help 显示{label}", token in output, token)

    buf = io.StringIO()
    try:
        with contextlib.redirect_stdout(buf):
            rc = reader_service.main(["--help"])
    except SystemExit as ex:
        rc = 0 if ex.code in (None, 0) else int(ex.code)
    check("main(['--help']) 退出码 0", rc == 0, str(rc))

    # 2026-12-08 新增（review 第 1 轮修复）：CLI 非法值必须以退出码 2 拒绝。
    def _rejects(args: list[str]) -> bool:
        err = io.StringIO()
        try:
            with contextlib.redirect_stderr(err):
                reader_service.build_parser().parse_args(args)
        except SystemExit as ex:
            return ex.code == 2
        return False

    for label, args in (
        ("--poll-interval=0", ["--poll-interval", "0"]),
        ("--ttl=-1", ["--ttl", "-1"]),
        ("--ws-port=70000", ["--ws-port", "70000"]),
        ("--ws-port=0", ["--ws-port", "0"]),
        ("--tid-words=17", ["--tid-words", "17"]),
    ):
        check(f"CLI 拒绝 {label}", _rejects(args))


def test_no_pyqt() -> None:
    pyqt_modules = [name for name in sys.modules if name.startswith("PyQt6")]
    check("import reader_service 后 sys.modules 无 PyQt6", pyqt_modules == [], str(pyqt_modules))


# --------------------------------------------------------------------------- #
# 3-6：HID 自动连接 / 热插拔 / 手动盘点
# --------------------------------------------------------------------------- #
def test_hid_lifecycle() -> None:
    reset_fake()
    service, thread = start_service(poll_interval=0.1)
    client = WsClient(service.bridge.url)
    ready = client.start()
    check("WebSocket 客户端已连上服务", ready)
    try:
        msgs = client.wait_for(
            lambda m: any(
                s.get("connected") and s.get("serial") == SERIAL for s in status_messages(m)
            ),
            timeout=4.0,
        )
        status = last_status(msgs)
        check(
            "自动连接 status connected=true",
            bool(status) and status.get("connected") is True,
            str(status),
        )
        check(
            "自动连接 serial 正确",
            bool(status) and status.get("serial") == SERIAL,
            str(status.get("serial") if status else None),
        )
        check(
            "未手动开始时 reading=false",
            bool(status) and status.get("reading") is False,
            str(status),
        )
        check(
            "未手动开始不发送盘点 MID",
            INVENTORY_MID not in fake_reader.STATE["seen_mids"],
            str(fake_reader.STATE["seen_mids"]),
        )

        # ---- 拔出：2 个 poll 内断开，reading=false ---- #
        fake_reader.STATE["present"] = False
        check(
            "拔出后自动断开（backend.client=None）",
            wait_until(
                lambda: not service.backend.connected and service.backend.client is None,
                timeout=1.0,
            ),
            f"connected={service.backend.connected}",
        )
        check("拔出后 reading=false", service.backend.is_reading is False)
        msgs = client.wait_for(
            lambda m: any(s.get("connected") is False for s in status_messages(m)),
            timeout=1.5,
        )
        check(
            "拔出后广播 connected=false",
            any(s.get("connected") is False for s in status_messages(msgs)),
            str([s.get("connected") for s in status_messages(msgs)][-3:]),
        )

        # ---- 重插：3 个 poll 内自动重连，serial 恢复，仍不自动盘点 ---- #
        status_before_replug = len(client.snapshot())
        fake_reader.STATE["present"] = True
        check(
            "重插后 3 个 poll 内自动重连",
            wait_until(
                lambda: service.backend.connected and service._serial == SERIAL,
                timeout=1.0,
            ),
            f"connected={service.backend.connected} serial={service._serial}",
        )
        check("重连后 reading=false（不自动恢复盘点）", service.backend.is_reading is False)
        check(
            "重连后仍未下发盘点 MID",
            INVENTORY_MID not in fake_reader.STATE["seen_mids"],
            str(fake_reader.STATE["seen_mids"]),
        )
        msgs = client.wait_for(
            lambda m: any(
                s.get("connected") and s.get("serial") == SERIAL
                for s in status_messages(m[status_before_replug:])
            ),
            timeout=1.5,
        )
        check(
            "重连后广播 connected=true 且 serial 恢复",
            any(
                s.get("connected") and s.get("serial") == SERIAL
                for s in status_messages(msgs[status_before_replug:])
            ),
            str(last_status(msgs)),
        )

        # ---- 读取中拔出：reading 立即变 false，重插后仍 false ---- #
        before_start = list(fake_reader.STATE["seen_mids"])
        client.send({"type": "command", "action": "start_read"})
        check(
            "WS start_read 下发盘点且 reading=true",
            wait_until(
                lambda: service.backend.is_reading
                and fake_reader.STATE["seen_mids"].count(INVENTORY_MID)
                > before_start.count(INVENTORY_MID),
                timeout=2.0,
            ),
            f"reading={service.backend.is_reading} mids={fake_reader.STATE['seen_mids']}",
        )

        fake_reader.STATE["present"] = False
        check(
            "读取中拔出 reading 变 false",
            wait_until(
                lambda: not service.backend.is_reading and not service.backend.connected,
                timeout=1.5,
            ),
            f"reading={service.backend.is_reading} connected={service.backend.connected}",
        )
        inventory_count_after_unplug = fake_reader.STATE["seen_mids"].count(INVENTORY_MID)

        fake_reader.STATE["present"] = True
        check(
            "重插后自动重连",
            wait_until(lambda: service.backend.connected, timeout=1.0),
            f"connected={service.backend.connected}",
        )
        check(
            "重插后 reading 仍 false（不自动恢复盘点）",
            service.backend.is_reading is False,
            str(service.backend.is_reading),
        )
        check(
            "重插后盘点 MID 次数不增加",
            fake_reader.STATE["seen_mids"].count(INVENTORY_MID) == inventory_count_after_unplug,
            f"{inventory_count_after_unplug} -> {fake_reader.STATE['seen_mids'].count(INVENTORY_MID)}",
        )

        # ---- 重连后手动开始 / 停止 ---- #
        before_restart = fake_reader.STATE["seen_mids"].count(INVENTORY_MID)
        status_before_start = len(client.snapshot())
        client.send({"type": "command", "action": "start_read"})
        check(
            "重连后 start_read 重新下发盘点",
            wait_until(
                lambda: service.backend.is_reading
                and fake_reader.STATE["seen_mids"].count(INVENTORY_MID) > before_restart,
                timeout=2.0,
            ),
            f"reading={service.backend.is_reading} mids={fake_reader.STATE['seen_mids']}",
        )
        msgs = client.wait_for(
            lambda m: any(
                s.get("reading") is True for s in status_messages(m[status_before_start:])
            ),
            timeout=1.5,
        )
        check(
            "start_read 后广播 reading=true",
            any(
                s.get("reading") is True
                for s in status_messages(msgs[status_before_start:])
            ),
            str(last_status(msgs)),
        )

        # 2026-12-08 新增（review 第 1 轮修复）：读取中重复 start_read 不重开轮。
        round_before_dup = service.store.round_id
        inventory_before_dup = fake_reader.STATE["seen_mids"].count(INVENTORY_MID)
        client.send({"type": "command", "action": "start_read"})
        msgs = client.wait_for(
            lambda m: any(
                x.get("type") == "notice"
                and x.get("level") == "info"
                and "已经在读取中" in x.get("message", "")
                for x in m
            ),
            timeout=1.5,
        )
        check(
            "读取中重复 start_read 回「已经在读取中」",
            any(
                x.get("type") == "notice"
                and x.get("level") == "info"
                and "已经在读取中" in x.get("message", "")
                for x in msgs
            ),
            str([x for x in msgs if x.get("type") == "notice"][-1:]),
        )
        check(
            "重复 start_read 不重开轮、不重发盘点",
            service.store.round_id == round_before_dup
            and fake_reader.STATE["seen_mids"].count(INVENTORY_MID) == inventory_before_dup,
            f"round={service.store.round_id} mids={fake_reader.STATE['seen_mids']}",
        )

        status_before_stop = len(client.snapshot())
        client.send({"type": "command", "action": "stop_read"})
        check(
            "stop_read 后 reading=false",
            wait_until(lambda: not service.backend.is_reading, timeout=2.0),
            str(service.backend.is_reading),
        )
        msgs = client.wait_for(
            lambda m: any(
                s.get("reading") is False for s in status_messages(m[status_before_stop:])
            ),
            timeout=1.5,
        )
        check(
            "stop_read 后广播 reading=false",
            any(
                s.get("reading") is False
                for s in status_messages(msgs[status_before_stop:])
            ),
            str(last_status(msgs)),
        )
    finally:
        client.stop()
        stop_service(service, thread)
        reset_fake()


# --------------------------------------------------------------------------- #
# 8：写命令拒绝
# --------------------------------------------------------------------------- #
def test_write_rejected() -> None:
    reset_fake()
    service, thread = start_service(poll_interval=0.1)
    client = WsClient(service.bridge.url)
    client.start()
    try:
        wait_until(lambda: service.backend.connected, timeout=2.0)
        payload = {
            "type": "command",
            "action": "write",
            "requestId": "svc-req-1",
            "area": 1,
            "start": 1,
            "data": "3000" + fake_reader.FAKE_TAG["epc"],
        }
        client.send(payload)
        msgs = client.wait_for(
            lambda m: any(
                x.get("type") == "notice" and x.get("requestId") == "svc-req-1" for x in m
            ),
            timeout=2.5,
        )
        notices = [
            x
            for x in msgs
            if x.get("type") == "notice" and x.get("requestId") == "svc-req-1"
        ]
        check(
            "write 回 not_implemented",
            bool(notices) and notices[-1].get("code") == "not_implemented",
            str(notices[-1:]),
        )
        check(
            "write 回显 requestId",
            bool(notices) and notices[-1].get("requestId") == "svc-req-1",
            str(notices[-1:]),
        )
        check(
            "write 拒绝级别为 warn",
            bool(notices) and notices[-1].get("level") == "warn",
            str(notices[-1:]),
        )
        check(
            "未向读卡器下发写 MID",
            WRITE_MID not in fake_reader.STATE["seen_mids"],
            str(fake_reader.STATE["seen_mids"]),
        )

        # 非法参数回 invalid_write，同样不下发写 MID。
        client.send(
            {
                "type": "command",
                "action": "write",
                "requestId": "svc-req-bad",
                "area": 9,
                "start": 1,
                "data": "3000",
            }
        )
        msgs = client.wait_for(
            lambda m: any(
                x.get("type") == "notice" and x.get("requestId") == "svc-req-bad"
                for x in m
            ),
            timeout=2.5,
        )
        bad_notices = [
            x
            for x in msgs
            if x.get("type") == "notice" and x.get("requestId") == "svc-req-bad"
        ]
        check(
            "非法写命令回 invalid_write",
            bool(bad_notices) and bad_notices[-1].get("code") == "invalid_write",
            str(bad_notices[-1:]),
        )
    finally:
        client.stop()
        stop_service(service, thread)
        reset_fake()


# --------------------------------------------------------------------------- #
# 7：TCP 退避与断线不自动盘点
# --------------------------------------------------------------------------- #
def test_tcp_backoff() -> None:
    config = reader_service.ServiceConfig(
        tcp=("127.0.0.1", 8160),
        poll_interval=0.1,
        backoff_delays=(1, 2, 4, 8, 16, 30),
    )
    service = reader_service.ReaderService(config)
    fake_now = [100.0]
    service._clock = lambda: fake_now[0]
    attempts: list[float] = []

    def fake_connect() -> str:
        attempts.append(fake_now[0])
        raise RuntimeError("连接被拒绝")

    service._connect_tcp = fake_connect  # type: ignore[method-assign]
    service._poll()
    deadline = 200.0
    while len(attempts) < 8 and fake_now[0] < deadline:
        fake_now[0] = round(fake_now[0] + 0.05, 4)
        service._poll()

    intervals = [round(attempts[i + 1] - attempts[i], 2) for i in range(len(attempts) - 1)]
    expected = [1, 2, 4, 8, 16, 30, 30]
    check(
        "TCP 失败重试间隔序列 [1,2,4,8,16,30,30]",
        intervals == expected,
        f"attempts={attempts} intervals={intervals}",
    )

    # 断线回调只应断开并安排退避，绝不能自动开始盘点。
    started: list[bool] = []
    service.backend.start_inventory = lambda *a, **k: started.append(True) or 0  # type: ignore[method-assign]
    service._on_link_lost()
    service._drain_commands()
    service._poll()
    check("断线回调后不自动开始盘点", not started and not service.backend.is_reading, str(started))


def test_stale_link_lost_ignored() -> None:
    """2026-12-08 新增（review 第 1 轮修复）：旧连接代次的断线事件被忽略。"""
    config = reader_service.ServiceConfig(tcp=("127.0.0.1", 8160), poll_interval=0.1)
    service = reader_service.ReaderService(config)
    service._clock = lambda: 100.0
    service._connection_generation = 3
    service._next_retry_at = 100.0
    service._on_link_lost()  # 捕获发生时代次 3
    service._connection_generation = 4  # 模拟已重连进入新代次
    service._drain_commands()
    check(
        "旧连接代次的断线事件不触发退避",
        service._next_retry_at == 100.0,
        str(service._next_retry_at),
    )

    # 当前代次的事件仍然生效。
    service._next_retry_at = 100.0
    service._on_link_lost()
    service._drain_commands()
    check(
        "当前连接代次的断线事件触发退避",
        service._next_retry_at > 100.0,
        str(service._next_retry_at),
    )


# --------------------------------------------------------------------------- #
# 9：内存有界
# --------------------------------------------------------------------------- #
def test_bounded_memory() -> None:
    # 2026-12-08 修改（review 第 1 轮修复）：显式指定 8772，避免默认 8765
    # 与运行中的 GUI/demo 抢端口导致脚本直接抛 RuntimeError。
    service = reader_service.ReaderService(
        reader_service.ServiceConfig(
            ws_port=8772, max_records=256, ttl=600.0, tid_words=6
        )
    )
    service.bridge.start()
    try:
        for index in range(2000):
            record, is_new = service.store.add(
                TagInfo(
                    epc=f"E200{index:012X}",
                    pc="3000",
                    antenna=1,
                    rssi=50,
                    tid="E2806894000000000000000A",
                )
            )
            service._on_tag(record, is_new)
        check(
            "2000 个不同 EPC 后 unique_count <= max_records",
            service.store.unique_count <= service.store.max_records,
            f"{service.store.unique_count} <= {service.store.max_records}",
        )
        check(
            "records() 长度 <= max_records（无列表式无限增长）",
            len(service.store.records()) <= service.store.max_records,
            str(len(service.store.records())),
        )
        check(
            "桥 pending_qsize <= pending_maxsize",
            0 <= service.bridge.pending_qsize <= service.bridge.pending_maxsize,
            f"{service.bridge.pending_qsize} <= {service.bridge.pending_maxsize}",
        )
    finally:
        service.bridge.stop()
    check("桥已停止", not service.bridge.running)


# --------------------------------------------------------------------------- #
# 10b：读取中请求停止（模拟 SIGTERM）2 秒内退出
# --------------------------------------------------------------------------- #
def test_stop_while_reading() -> None:
    """2026-12-08 新增（review 第 1 轮修复）：fake 读写器立即应答，

    验证「读取中」退出路径（stop_inventory + disconnect 放到独立线程）也能
    在 2 秒内结束，而不是只测空闲场景。
    """
    reset_fake()
    service, thread = start_service(poll_interval=0.1, ws_port=8772)
    client = WsClient(service.bridge.url)
    client.start()
    try:
        check("读取中用例：服务已连接", wait_until(lambda: service.backend.connected, timeout=2.0))
        client.send({"type": "command", "action": "start_read"})
        check(
            "读取中用例：已进入读取状态",
            wait_until(lambda: service.backend.is_reading, timeout=2.0),
            str(service.backend.is_reading),
        )
        started = time.monotonic()
        # 与信号处理函数相同：只置停止标志，不碰队列/锁。
        service.request_stop()
        thread.join(timeout=2.5)
        elapsed = time.monotonic() - started
        check(
            "读取中请求停止 2 秒目标内退出（阈值 2.5s）",
            not thread.is_alive() and elapsed <= 2.5,
            f"alive={thread.is_alive()} elapsed={elapsed:.2f}s",
        )
    finally:
        client.stop()
        if thread.is_alive():
            service.stop()
            thread.join(timeout=3.0)
        reset_fake()


# --------------------------------------------------------------------------- #
# 10：SIGTERM
# --------------------------------------------------------------------------- #
def test_sigterm() -> None:
    script = os.path.join(ROOT, "src", "reader_service.py")
    proc = subprocess.Popen(
        [
            sys.executable,
            script,
            "--ws-host",
            "127.0.0.1",
            "--ws-port",
            str(SIGTERM_WS_PORT),
            "--poll-interval",
            "0.1",
        ],
        cwd=ROOT,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        ready = False
        deadline = time.monotonic() + 6.0
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                break
            try:
                with socket.create_connection(("127.0.0.1", SIGTERM_WS_PORT), timeout=0.2):
                    ready = True
                    break
            except OSError:
                time.sleep(0.1)
        check("服务子进程已启动（WS 端口可连）", ready, f"returncode={proc.poll()}")
        if ready:
            proc.send_signal(signal.SIGTERM)
            try:
                returncode = proc.wait(timeout=2.5)
                check("SIGTERM 后 2 秒目标内退出（阈值 2.5s）", True)
                check("退出码 0", returncode == 0, str(returncode))
            except subprocess.TimeoutExpired:
                check("SIGTERM 后 2 秒目标内退出（阈值 2.5s）", False, "超时未退出")
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=3.0)


def test_sigterm_during_tcp_connect() -> None:
    """2026-12-09 新增：TCP 连接尝试中收到 SIGTERM 不能挂死，且必须以 0 退出。

    用 TEST-NET-1（192.0.2.1）当黑洞地址，让 SDK 的 connect 挂满超时。
    只断言「不挂死 + 退出码 0」，不断言精确耗时：不同网络环境可能立刻拒绝连接。
    """
    script = os.path.join(ROOT, "src", "reader_service.py")
    proc = subprocess.Popen(
        [
            sys.executable,
            script,
            "--tcp",
            "192.0.2.1:8160",
            "--ws-host",
            "127.0.0.1",
            "--ws-port",
            "8773",
            "--poll-interval",
            "0.1",
        ],
        cwd=ROOT,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        ready = False
        deadline = time.monotonic() + 6.0
        while time.monotonic() < deadline and proc.poll() is None:
            try:
                with socket.create_connection(("127.0.0.1", 8773), timeout=0.2):
                    ready = True
                    break
            except OSError:
                time.sleep(0.05)
        check("TCP 用例：服务已启动（WS 端口可连）", ready, f"returncode={proc.poll()}")
        started = time.monotonic()
        proc.send_signal(signal.SIGTERM)
        try:
            rc = proc.wait(timeout=8.0)
            elapsed = time.monotonic() - started
            check("TCP 连接尝试中 SIGTERM 不挂死", True, f"{elapsed:.2f}s")
            check("TCP 连接尝试中 SIGTERM 退出码 0", rc == 0, str(rc))
        except subprocess.TimeoutExpired:
            check("TCP 连接尝试中 SIGTERM 不挂死", False, "8 秒内未退出")
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=3.0)


# --------------------------------------------------------------------------- #
# 11：常驻韧性（2026-12-09 新增）
# --------------------------------------------------------------------------- #
def test_resilience() -> None:
    """主循环保活 + WebSocket 桥线程自愈。"""
    reset_fake()
    service, thread = start_service(poll_interval=0.1, ws_port=8772)
    try:
        check("韧性用例：服务已连接", wait_until(lambda: service.backend.connected, timeout=2.0))

        # 1) 指令处理抛异常时，主循环必须记日志并继续运行，不能让进程退出
        calls = {"n": 0}
        original = service._handle_command

        def exploding(action, data):
            calls["n"] += 1
            raise RuntimeError("模拟未预期异常")

        service._handle_command = exploding  # type: ignore[method-assign]
        service._enqueue("start_read", {})
        check(
            "指令抛异常后主循环仍在运行",
            wait_until(lambda: calls["n"] >= 1, timeout=2.0) and thread.is_alive(),
            f"calls={calls['n']} alive={thread.is_alive()}",
        )
        # 恢复后仍能正常执行指令（用 recording 包一层，确认指令真的被执行了）
        handled: list[str] = []

        def recording(action, data):
            handled.append(action)
            original(action, data)

        service._handle_command = recording  # type: ignore[method-assign]
        service._enqueue("clear", {})
        check(
            "异常之后服务仍能执行指令",
            wait_until(lambda: "clear" in handled, timeout=2.0),
            str(handled),
        )
        service._handle_command = original  # type: ignore[method-assign]

        # 2) 桥线程意外退出后，轮询周期内必须自愈重启
        service.bridge.stop(timeout=2.0)
        check("桥已停止（模拟线程崩溃）", not service.bridge.running)
        service._next_poll_at = 0.0
        service._poll()
        check(
            "桥线程自愈重启",
            wait_until(lambda: service.bridge.running, timeout=5.0),
            str(service.bridge.running),
        )
        client = WsClient(service.bridge.url)
        check("重启后前端能重新连上", client.start())
        client.stop()
    finally:
        stop_service(service, thread)
        reset_fake()


def test_log_file() -> None:
    """--log-file 落盘 + 子进程 SIGTERM 正常退出（含 daemon 线程修复）。"""
    log_path = os.path.join(ROOT, "tests", "_service_log_test.log")
    script = os.path.join(ROOT, "src", "reader_service.py")
    proc = subprocess.Popen(
        [
            sys.executable,
            script,
            "--ws-host",
            "127.0.0.1",
            "--ws-port",
            "8772",
            "--poll-interval",
            "0.1",
            "--log-file",
            log_path,
        ],
        cwd=ROOT,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        ready = False
        deadline = time.monotonic() + 6.0
        while time.monotonic() < deadline and proc.poll() is None:
            try:
                with socket.create_connection(("127.0.0.1", 8772), timeout=0.2):
                    ready = True
                    break
            except OSError:
                time.sleep(0.1)
        check("带 --log-file 的服务能启动", ready, f"returncode={proc.poll()}")
        if ready:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                pass
        content = ""
        if os.path.exists(log_path):
            with open(log_path, encoding="utf-8") as fh:
                content = fh.read()
        check("日志文件写入了启动记录", "服务已启动" in content, content[:120])
        check("带 --log-file 时 SIGTERM 退出码 0", proc.returncode == 0, str(proc.returncode))
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=3.0)
        for suffix in ("", ".1", ".2", ".3"):
            path = log_path + suffix
            if os.path.exists(path):
                os.remove(path)


# --------------------------------------------------------------------------- #
def main() -> int:
    restore = fake_reader.install()
    try:
        test_help()
        test_no_pyqt()
        test_hid_lifecycle()
        test_write_rejected()
        test_tcp_backoff()
        test_stale_link_lost_ignored()
        test_bounded_memory()
        test_stop_while_reading()
        test_sigterm()
        test_sigterm_during_tcp_connect()
        test_resilience()
        test_log_file()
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
