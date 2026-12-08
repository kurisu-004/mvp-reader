#!/usr/bin/env python3
"""不接硬件验证轮次语义、TTL/容量上限与在途帧门控。

    uv run python tests/test_round_store.py
"""

from __future__ import annotations

import os
import sys
import time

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


def wait_until(predicate, timeout: float = 4.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


def reset_state(*, epc_repeat: int = 1) -> None:
    fake_reader.STATE["tid_present"] = True
    fake_reader.STATE["epc_result"] = 0
    fake_reader.STATE["present"] = True
    fake_reader.STATE["epc_repeat"] = epc_repeat
    fake_reader.STATE["tag_before_ack"] = False
    fake_reader.STATE["seen_mids"].clear()
    fake_reader.STATE["last_inventory_cdata_hex"] = ""
    fake_reader.STATE["last_inventory_tid"] = None


def test_store_round_semantics() -> None:
    from reader_backend import TagInfo, TagStore

    store = TagStore()
    check("初始 round_id 为 0", store.round_id == 0, str(store.round_id))
    store.add(TagInfo(epc="AAA111", tid="E280", antenna=1))
    store.add(TagInfo(epc="BBB222", tid="E280", antenna=1))
    check("起始轮两张卡", store.unique_count == 2, str(store.unique_count))
    check("起始轮总读取 2", store.total_reads == 2, str(store.total_reads))

    round_id = store.begin_round()
    check("begin_round 返回自增后的轮次", round_id == 1, str(round_id))
    check("begin_round 后 round_id 递增", store.round_id == 1, str(store.round_id))
    check("begin_round 后记录清空", store.unique_count == 0, str(store.unique_count))
    check("begin_round 后总读取归零", store.total_reads == 0, str(store.total_reads))
    check("begin_round 后 records 为空", store.records() == [])

    added = store.add(TagInfo(epc="AAA111", tid="E280", antenna=1))
    check("两轮之间同一 EPC 重新是新记录", added is not None and added[1] is True)
    if added:
        record = added[0]
        check("新一轮首次计数为 1", record.count == 1, str(record.count))
        check("记录带当前轮 round_id", record.round_id == 1, str(record.round_id))
        check("记录带去重键", record.key == "AAA111|E280", record.key)

    again = store.add(TagInfo(epc="AAA111", tid="E280", antenna=2))
    check("轮内同一 EPC+TID 去重", again is not None and again[1] is False)
    if again:
        check("轮内重复计数累加", again[0].count == 2, str(again[0].count))

    other_tid = store.add(TagInfo(epc="AAA111", tid="E281", antenna=1))
    check("同 EPC 不同 TID 算新记录", other_tid is not None and other_tid[1] is True)
    check("复合键下共 2 条", store.unique_count == 2, str(store.unique_count))

    # 兼容旧的仅 EPC 入参：应能在复合键记录里找到同 EPC 的记录
    found = store.get("aaa111")
    check("get(epc) 兼容复合键记录", found is not None and found.epc == "AAA111", repr(found))

    # clear 不改 round_id
    cleared = store.clear()
    check("clear 返回条数", cleared == 2, str(cleared))
    check("clear 不改 round_id", store.round_id == 1, str(store.round_id))
    check("clear 后记录为空", store.unique_count == 0 and store.total_reads == 0)


def test_store_ttl_and_capacity() -> None:
    from reader_backend import TagInfo, TagStore

    store = TagStore(ttl=0.2)
    store.add(TagInfo(epc="TTL111", tid="E280"))
    check("TTL 内记录存在", store.unique_count == 1, str(store.unique_count))
    time.sleep(0.3)
    check("超过 TTL 后 records 为空", store.records() == [], str(store.records()))
    check("超过 TTL 后 unique_count 归零", store.unique_count == 0, str(store.unique_count))

    bounded = TagStore(max_records=3)
    for i in range(5):
        bounded.add(TagInfo(epc=f"CAP{i}", tid="E280", antenna=1))
    check("超过上限后只保留 3 条", bounded.unique_count == 3, str(bounded.unique_count))
    kept = {r.epc for r in bounded.records()}
    check("淘汰最久未读，保留最近 3 条", kept == {"CAP2", "CAP3", "CAP4"}, str(sorted(kept)))
    check("总读取次数不受容量淘汰影响", bounded.total_reads == 5, str(bounded.total_reads))


def test_tid_mixed_single_row() -> None:
    """2026-12-08 新增（review 第 1 轮修复）：同一 EPC 的 TID 时有时无不拆成两行。"""
    from reader_backend import TagInfo, TagStore

    store = TagStore()
    first = store.add(TagInfo(epc="MIX111", tid="", antenna=1))
    check("先无 TID 时新建仅 EPC 记录", first is not None and first[1] is True, repr(first))
    check("仅 EPC 键为 EPC", first is not None and first[0].key == "MIX111", repr(first))

    second = store.add(TagInfo(epc="MIX111", tid="E280", antenna=1))
    check("后到 TID 时迁移而非新建", second is not None and second[1] is False, repr(second))
    check("迁移后仍只有一条", store.unique_count == 1, str(store.unique_count))
    migrated = store.get("MIX111", "E280")
    check("迁移后 key 为复合键", migrated is not None and migrated.key == "MIX111|E280", repr(migrated))
    check("迁移后索引已更新", store.get_by_key("MIX111|E280") is not None)
    check("旧仅 EPC 键已不存在", store.get_by_key("MIX111") is None)

    third = store.add(TagInfo(epc="MIX111", tid="", antenna=2))
    check("再缺失 TID 时更新同一记录", third is not None and third[1] is False, repr(third))
    check("仍只有一条", store.unique_count == 1, str(store.unique_count))
    check("空 TID 不覆盖已有 TID", store.get("MIX111", "E280").tid == "E280")

    # get(epc, tid) 必须精确：不存在的 TID 不回退到别的 TID。
    check("get(epc, 不存在的 TID) 返回 None", store.get("MIX111", "E999") is None)
    # get(epc) 兼容入口仍能命中复合键记录。
    check("get(epc) 仍命中复合键记录", store.get("MIX111") is not None)


def test_periodic_expiry_scan() -> None:
    """2026-12-08 新增（review 第 2 轮修复）：过期扫描按周期触发。"""
    from reader_backend import TagInfo, TagStore

    store = TagStore(ttl=600.0)
    store.add(TagInfo(epc="SCAN111", tid="E280"))
    scans_after_first = store._expire_scan_count
    next_at = store._next_expire_at
    check("首次写入做过一次全表扫描", scans_after_first == 1, str(scans_after_first))
    for _ in range(1000):
        store.unique_count
        store.get_by_key("SCAN111|E280")
        store.add(TagInfo(epc="SCAN111", tid=""))
    check(
        "连续 1000 次读/写不再全表扫描",
        store._expire_scan_count == scans_after_first,
        f"{scans_after_first} -> {store._expire_scan_count}",
    )
    check(
        "下次扫描排到 ttl 周期之后",
        store._next_expire_at >= next_at,
        f"{next_at:.3f} -> {store._next_expire_at:.3f}",
    )

    # 容量淘汰只删对应 epc 索引（不残留已淘汰 EPC 的索引项）。
    bounded = TagStore(max_records=3)
    for i in range(5):
        bounded.add(TagInfo(epc=f"CAP{i}", tid="E280"))
    check(
        "容量淘汰后的 epc 索引与记录一致",
        set(bounded._epc_index) == {"CAP2", "CAP3", "CAP4"},
        str(sorted(bounded._epc_index)),
    )


def test_start_guard() -> None:
    """2026-12-08 新增（review 第 2 轮修复）：并发 start 被串行化拒绝。"""
    from reader_backend import ReaderBackend

    backend = ReaderBackend()
    backend.client = object()  # type: ignore[assignment]
    backend._starting = True
    try:
        try:
            backend.start_inventory([1])
            check("启动中重复 start 抛 RuntimeError", False, "没有抛异常")
        except RuntimeError as ex:
            check("启动中重复 start 抛 RuntimeError", "启动中" in str(ex), str(ex))
    finally:
        backend._starting = False
        backend.client = None


def test_tags_before_ack_enter_new_round() -> None:
    """2026-12-08 新增（review 第 2 轮修复）：盘点应答前的首批标签属于新轮。"""
    from reader_backend import ReaderBackend, TagInfo

    reset_state(epc_repeat=1)
    fake_reader.STATE["tag_before_ack"] = True
    backend = ReaderBackend()
    rounds: list[int] = []
    backend.on_round_start = rounds.append
    try:
        dev = backend.default_hid()
        assert dev is not None
        backend.connect_hid(dev)
        # 人为塞一条旧轮数据，验证 start 仍然会清掉旧数据。
        backend.store.add(TagInfo(epc="OLDACK01", tid="E280", antenna=1))
        check("应答前用例：开始前有一张旧卡", backend.store.unique_count == 1)

        rc = backend.start_inventory([1], continuous=True)
        check("应答前用例：盘点命令被受理", rc == 0, str(rc))
        check("应答前用例：开新轮回调一次", rounds == [1], str(rounds))
        check("应答前用例：round_id 为 1", backend.store.round_id == 1, str(backend.store.round_id))
        check("应答前用例：旧数据被清空", backend.store.get("OLDACK01") is None)
        check(
            "应答前到达的标签进入新轮",
            wait_until(lambda: backend.store.unique_count >= 1),
            str(backend.store.unique_count),
        )
        record = backend.store.get(fake_reader.FAKE_TAG["epc"])
        check(
            "应答前标签的 round_id 为新轮",
            record is not None and record.round_id == 1,
            repr(record),
        )
        check("新轮内仍然只有一张卡", backend.store.unique_count == 1, str(backend.store.unique_count))
    finally:
        fake_reader.STATE["tag_before_ack"] = False
        backend.disconnect()


def test_link_healthy() -> None:
    """2026-12-08 新增（review 第 1 轮修复）：连续发送超时参与链路健康判断。"""
    from reader_backend import ReaderBackend, SEND_TIMEOUT_LIMIT

    backend = ReaderBackend()
    check("未连接时 link_healthy=False", backend.link_healthy is False)

    class _DummyTransport:
        keepReceived = True

    class _DummyClient:
        def __init__(self) -> None:
            self.transport = _DummyTransport()

    backend.client = _DummyClient()
    backend.send_timeout_count = 0
    check("keepReceived 且无超时 -> link_healthy=True", backend.link_healthy is True)
    backend.send_timeout_count = SEND_TIMEOUT_LIMIT - 1
    check("超时低于阈值 -> link_healthy=True", backend.link_healthy is True)
    backend.send_timeout_count = SEND_TIMEOUT_LIMIT
    check("连续超时达到阈值 -> link_healthy=False", backend.link_healthy is False)
    backend.client = None


def test_backend_round_lifecycle() -> None:
    from reader_backend import ReaderBackend, TagInfo

    reset_state(epc_repeat=1)
    backend = ReaderBackend()
    rounds: list[int] = []
    backend.on_round_start = rounds.append

    try:
        dev = backend.default_hid()
        assert dev is not None
        backend.connect_hid(dev)

        # 开始前人为塞一条旧数据，验证 start 成功后会被清空
        backend.store.add(TagInfo(epc="OLD0001", tid="E280", antenna=1))
        check("开始前有一张旧卡", backend.store.unique_count == 1, str(backend.store.unique_count))

        rc = backend.start_inventory([1], continuous=True)
        check("连续盘点命令被受理", rc == 0, str(rc))
        check("start 成功后 round_id 变为 1", backend.store.round_id == 1, str(backend.store.round_id))
        check("start 成功后旧记录被清空", backend.store.get("OLD0001") is None)
        check("on_round_start 恰好回调一次", rounds == [1], str(rounds))
        check("start 后进入读取状态", backend.is_reading)

        # reissue 属于同一轮，不改变 round_id、不回调
        rc2 = backend.reissue_inventory([1])
        check("重发盘点命令被受理", rc2 == 0, str(rc2))
        check("reissue 不改变 round_id", backend.store.round_id == 1, str(backend.store.round_id))
        check("reissue 不回调 on_round_start", rounds == [1], str(rounds))

        check(
            "本轮收到标签上报",
            wait_until(lambda: backend.store.total_reads >= 1),
            str(backend.store.total_reads),
        )

        # 停止不清空；下一次 start 才清空
        stop_rc = backend.stop_inventory()
        check("停止命令被受理", stop_rc == 0, str(stop_rc))
        check("停止后退出读取状态", not backend.is_reading)
        check("停止后本轮记录保留", backend.store.unique_count == 1, str(backend.store.unique_count))

        # 停止后的在途帧（直接调用回调）必须被丢弃
        before = backend.store.total_reads
        backend._handle_epc(
            fake_reader.make_epc_info(epc="LATE001", tid="E280", result=0)
        )
        check(
            "停止后的在途标签帧被丢弃",
            backend.store.total_reads == before and backend.store.get("LATE001") is None,
            str(backend.store.total_reads),
        )

        # 第二次 start 开新轮
        rc3 = backend.start_inventory([1], continuous=True)
        check("第二次 start 被受理", rc3 == 0, str(rc3))
        check("第二次 start 后 round_id 变为 2", backend.store.round_id == 2, str(backend.store.round_id))
        check("on_round_start 每轮各回调一次", rounds == [1, 2], str(rounds))
        check(
            "新轮重新累计计数",
            wait_until(lambda: backend.store.total_reads >= 1),
            str(backend.store.total_reads),
        )
        record = backend.store.records()[0]
        check("新轮同一张卡重新计数为 1", record.count == 1, str(record.count))
        check("新轮记录 round_id 为 2", record.round_id == 2, str(record.round_id))
        check("新轮 total_reads 等于本轮次数", backend.store.total_reads == 1, str(backend.store.total_reads))

        # 读取中 result!=0 但 EPC 非空仍记录
        backend._handle_epc(
            fake_reader.make_epc_info(epc="FAIL001", tid="E280", result=1)
        )
        failed = backend.store.get("FAIL001")
        check("result!=0 且 EPC 非空仍记录", failed is not None, repr(failed))
        if failed is not None:
            check("记录保留 result 码", failed.result == 1, str(failed.result))
    finally:
        backend.disconnect()


def main() -> int:
    restore = fake_reader.install()
    try:
        test_store_round_semantics()
        test_store_ttl_and_capacity()
        test_tid_mixed_single_row()
        test_periodic_expiry_scan()
        test_start_guard()
        test_tags_before_ack_enter_new_round()
        test_link_healthy()
        test_backend_round_lifecycle()
    finally:
        reset_state()
        restore()

    print("=" * 60)
    if FAILED:
        print(f"FAILED ({len(FAILED)}): " + ", ".join(FAILED))
        return 1
    print("ALL PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
