#!/usr/bin/env bash
# 启动 PyQt6 读写器界面。
#
#   scripts/run_gui.sh
#   scripts/run_gui.sh --trace
#   scripts/run_gui.sh --tcp 192.168.1.168:8160
#
# 参数会原样传给 src/reader_gui.py。

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [ ! -x "$ROOT/.venv/bin/python" ]; then
  echo "工程 venv 不存在，先运行：uv sync" >&2
  exit 1
fi

exec uv run python src/reader_gui.py "$@"
