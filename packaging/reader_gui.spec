# -*- mode: python ; coding: utf-8 -*-
"""PyInstaller 打包配置：PyQt6 图形界面。

产物：
    macOS   dist/UHF EPC Reader.app   （arm64 / x86_64 取决于构建机架构）
    Windows dist/uhf-reader/uhf-reader.exe

用法（推荐走 scripts/build_dist.sh）：
    uv run --group packaging pyinstaller packaging/reader_gui.spec --noconfirm

注意：PyInstaller 只能打**当前平台**的产物，不能交叉编译。
Windows 的 .exe 必须在 Windows 上构建（GitHub Actions windows-latest），
macOS 的 .app 必须在这台 mac 上构建。
"""

import os
import sys

from PyInstaller.utils.hooks import collect_submodules

ROOT = os.path.abspath(os.path.join(SPECPATH, ".."))
SRC = os.path.join(ROOT, "src")

# 厂商 SDK 是纯 Python，但 uhf.reader 下模块很多（protocol/ 里有上百个协议类），
# 全部显式收进来，避免只按静态引用收集时漏掉运行时才用到的协议模块。
hiddenimports = collect_submodules("uhf") + collect_submodules("websockets")

a = Analysis(
    [os.path.join(SRC, "reader_gui.py")],
    pathex=[SRC],
    binaries=[],
    datas=[],
    hiddenimports=hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    # 界面用不到 tkinter；其余 Qt 模块由 PyQt6 官方 hook 按实际导入收集。
    excludes=["tkinter"],
    noarchive=False,
    optimize=0,
)

pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name="uhf-reader",
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    # 无控制台窗口：Windows 上不弹黑框，macOS 上走 .app。
    console=False,
    disable_windowed_traceback=False,
)

coll = COLLECT(
    exe,
    a.binaries,
    a.datas,
    strip=False,
    upx=False,
    name="uhf-reader",
)

if sys.platform == "darwin":
    app = BUNDLE(
        coll,
        name="UHF EPC Reader.app",
        icon=None,
        bundle_identifier="com.mvp.uhfreader",
        info_plist={
            "CFBundleName": "UHF EPC Reader",
            "CFBundleDisplayName": "UHF 读写器 · EPC 读取工具",
            "NSHighResolutionCapable": True,
            # hidapi 0.13.1 的 macOS 轮子要求 macOS 11+。
            "LSMinimumSystemVersion": "11.0",
        },
    )
