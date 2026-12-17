# -*- mode: python ; coding: utf-8 -*-
"""PyInstaller 打包配置：无界面常驻服务（工控机后台跑）。

产物：
    macOS   dist/uhf-reader-service/uhf-reader-service
    Windows dist/uhf-reader-service/uhf-reader-service.exe

用法（推荐走 scripts/build_dist.sh）：
    uv run --group packaging pyinstaller packaging/reader_service.spec --noconfirm

保留控制台（console=True）：工控机上要看日志，--log-file 之外的 stderr 输出仍然有用。
"""

import os

from PyInstaller.utils.hooks import collect_submodules

ROOT = os.path.abspath(os.path.join(SPECPATH, ".."))
SRC = os.path.join(ROOT, "src")

hiddenimports = collect_submodules("uhf") + collect_submodules("websockets")

a = Analysis(
    [os.path.join(SRC, "reader_service.py")],
    pathex=[SRC],
    binaries=[],
    datas=[],
    hiddenimports=hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=["tkinter", "PyQt6"],
    noarchive=False,
    optimize=0,
)

pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name="uhf-reader-service",
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    console=True,
)

coll = COLLECT(
    exe,
    a.binaries,
    a.datas,
    strip=False,
    upx=False,
    name="uhf-reader-service",
)
