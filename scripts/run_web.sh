#!/usr/bin/env bash
# 只起网页静态服务（不模拟标签），让页面连真实的桌面端。
#
#   scripts/run_web.sh                    # 默认 http://127.0.0.1:8000
#   scripts/run_web.sh --port 8080
#
# 页面会自动连 ws://<当前页面主机名>:8765，也就是正在运行的桌面端。
# 桌面端用 `scripts/run_gui.sh --ws-host 0.0.0.0` 启动时，别的机器也能访问。

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [ ! -x "$ROOT/.venv/bin/python" ]; then
  echo "工程 venv 不存在，先运行：uv sync" >&2
  exit 1
fi

exec uv run python -m http.server "${1:-8000}" --bind 0.0.0.0 --directory web
