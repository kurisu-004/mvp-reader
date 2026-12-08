#!/usr/bin/env bash
# 启动无界面常驻服务（不依赖 PyQt，通过 WebSocket 供网页前端控制）。
#
#   scripts/run_service.sh
#   scripts/run_service.sh --tcp 192.168.1.168:8160
#   scripts/run_service.sh --ws-host 0.0.0.0 --ws-port 8765
#
# 参数会原样传给 src/reader_service.py。

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [ ! -x "$ROOT/.venv/bin/python" ]; then
  echo "工程 venv 不存在，先运行：uv sync" >&2
  exit 1
fi

exec uv run python src/reader_service.py "$@"
