#!/usr/bin/env bash
# 打包可执行文件（PyInstaller，onedir 模式）。
#
#   scripts/build_dist.sh            # 打包当前平台
#
# 产物落在 dist/（已 gitignore）：
#   macOS   dist/UHF EPC Reader.app 、 dist/uhf-reader-service/uhf-reader-service
#   Windows dist/uhf-reader/uhf-reader.exe 、 dist/uhf-reader-service/uhf-reader-service.exe
#
# 不能交叉编译：macOS 的 .app 必须在 mac 上打，Windows 的 .exe 必须在 Windows 上打
# （Windows 走 .github/workflows/build-desktop.yml 的 windows-latest runner）。
#
# 依赖装在独立的 packaging 依赖组里，普通开发环境不受影响：
#   uv sync --group packaging

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [ ! -x "$ROOT/.venv/bin/python" ]; then
  echo "工程 venv 不存在，先运行：uv sync --group packaging" >&2
  exit 1
fi

mkdir -p "$ROOT/build" "$ROOT/dist"

echo "== 打包图形界面（reader_gui.py）=="
uv run --group packaging pyinstaller packaging/reader_gui.spec \
  --noconfirm --distpath "$ROOT/dist" --workpath "$ROOT/build"

echo
echo "== 打包常驻服务（reader_service.py）=="
uv run --group packaging pyinstaller packaging/reader_service.spec \
  --noconfirm --distpath "$ROOT/dist" --workpath "$ROOT/build"

echo
echo "== 产物 =="
if [ "$(uname -s)" = "Darwin" ]; then
  ls -d "$ROOT/dist/UHF EPC Reader.app"
  ls -l "$ROOT/dist/uhf-reader-service/uhf-reader-service"
  echo
  echo "提示：macOS 上首次运行 .app 要在「系统设置 → 隐私与安全性 → 输入监控」"
  echo "      里给这个 App 本身授权（不是给终端），否则 HID 连接会报 open failed。"
  echo "      分发到别的 Mac 需要 Developer ID 签名 + 公证，否则会被 Gatekeeper 拦。"
else
  ls -l "$ROOT/dist/uhf-reader/uhf-reader.exe"
  ls -l "$ROOT/dist/uhf-reader-service/uhf-reader-service.exe"
fi
