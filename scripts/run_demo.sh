#!/usr/bin/env bash
# 无硬件演示：起模拟标签流 + WebSocket 推送 + 网页静态服务。
#
#   scripts/run_demo.sh
#   scripts/run_demo.sh --port 9000 --http-port 8080
#
# 打开 http://127.0.0.1:8000/ 就能看到 EPC 自动填进「新增企业资源」表单。

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [ ! -x "$ROOT/.venv/bin/python" ]; then
  echo "工程 venv 不存在，先运行：uv sync" >&2
  exit 1
fi

exec uv run python src/epc_simulator.py "$@"
