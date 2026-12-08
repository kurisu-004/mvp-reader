#!/usr/bin/env bash
# 一键串行全量回归（2026-12-08 新增，R8）。
#
#   scripts/run_tests.sh
#
# 必须串行执行：各测试使用 8770-8799 的固定端口，并发会互相抢端口。
# 任一测试失败立即以非 0 退出；全部通过才打印 ALL PASSED。

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [ ! -x "$ROOT/.venv/bin/python" ]; then
  echo "工程 venv 不存在，先运行：uv sync" >&2
  exit 1
fi

run_step() {
  local name="$1"
  shift
  printf '\n===== %s =====\n' "$name"
  if "$@"; then
    echo "[PASS] $name"
  else
    local rc=$?
    echo "[FAIL] $name (exit $rc)" >&2
    exit "$rc"
  fi
}

run_step "test_gui_backend.py" uv run python tests/test_gui_backend.py
run_step "test_gui_offscreen.py" uv run python tests/test_gui_offscreen.py
run_step "test_ws_bridge.py" uv run python tests/test_ws_bridge.py
run_step "test_gui_ws.py" uv run python tests/test_gui_ws.py
run_step "run_fake_tests.py" uv run python tests/run_fake_tests.py
run_step "test_backend_tid.py" uv run python tests/test_backend_tid.py
run_step "test_round_store.py" uv run python tests/test_round_store.py
run_step "test_ws_round.py" uv run python tests/test_ws_round.py
run_step "test_device_identity.py" uv run python tests/test_device_identity.py
run_step "test_write_commands.py" uv run python tests/test_write_commands.py
run_step "test_reader_service.py" uv run python tests/test_reader_service.py
run_step "test_web_static.py" uv run python tests/test_web_static.py
run_step "test_docs_static.py" uv run python tests/test_docs_static.py

echo
echo "ALL PASSED"
