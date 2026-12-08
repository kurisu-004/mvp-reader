#!/usr/bin/env python3
"""静态检查网页前端（web/index.html、app.js、style.css）。

    uv run python tests/test_web_static.py

只读取三份文件做断言，不启动浏览器、不引入前端构建工具或新依赖。
2026-12-08 新增：覆盖 R2（TID 列）、R5（换轮清空）、R6（标签/日志有界）、
R7（写命令提示可追溯）、R8（旧消息字段缺失兜底）。
"""

from __future__ import annotations

import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WEB = os.path.join(ROOT, "web")

FAILED: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -> {detail}" if detail else ""))
    if not ok:
        FAILED.append(name)


def read(name: str) -> str:
    path = os.path.join(WEB, name)
    with open(path, encoding="utf-8") as fh:
        return fh.read()


def td_classes(template: str) -> list[str]:
    """从行模板里提取每个 <td> 的 class（没有 class 的返回空串）。"""
    classes: list[str] = []
    for attrs in re.findall(r"<td([^>]*)>", template):
        match = re.search(r'class="([^"]*)"', attrs)
        classes.append(match.group(1) if match else "")
    return classes


def main() -> int:
    html = read("index.html")
    js = read("app.js")
    css = read("style.css")

    # ---- 1. EPC 表格表头顺序（含 TID） ---- #
    header_match = re.search(
        r'<table class="epc-table">.*?<thead>(.*?)</thead>', html, re.S
    )
    check("index.html 有 EPC 表格", header_match is not None)
    headers = (
        [h.strip() for h in re.findall(r"<th[^>]*>(.*?)</th>", header_match.group(1), re.S)]
        if header_match
        else []
    )
    expected_headers = ["EPC", "次数", "RSSI", "天线", "TID", "最近读取", ""]
    check(
        "表头含 TID 且顺序正确",
        headers == expected_headers,
        str(headers),
    )
    check(
        "TID 位于天线与最近读取之间",
        "TID" in headers and headers.index("TID") == 4,
        str(headers),
    )

    # ---- 2. 空行 colspan 与实际列数一致 ---- #
    empty_match = re.search(r'<tbody id="epcBody">.*?<td colspan="(\d+)"', html, re.S)
    check("空行 colspan 与表头列数一致", bool(empty_match) and int(empty_match.group(1)) == len(headers),
          f"colspan={empty_match.group(1) if empty_match else '?'} headers={len(headers)}")

    # ---- 3. 行模板列数与表头一致，TID 单元在正确位置 ---- #
    template_match = re.search(r"row\.innerHTML = `(.*?)`;", js, re.S)
    check("app.js 有行模板", template_match is not None)
    template = template_match.group(1) if template_match else ""
    classes = td_classes(template)
    check(
        "行模板单元格数与表头一致",
        len(classes) == len(headers),
        f"td={len(classes)} th={len(headers)}",
    )
    expected_classes = ["epc-cell", "num", "num", "num", "tid-cell", "num", ""]
    check("行模板列顺序与表头一致", classes == expected_classes, str(classes))
    check(
        "TID 单元格与表头同一列",
        "TID" in headers and "tid-cell" in classes and headers.index("TID") == classes.index("tid-cell"),
    )
    check("每行渲染 TID（空显示 -）", 'row.querySelector(".tid-cell").textContent = t.tid || "-"' in js)

    # ---- 4. 按 EPC 建键 / 有界标签表（R2 / R6，review 第 2 轮修复） ---- #
    check("app.js 定义了 MAX_TAGS = 500", "const MAX_TAGS = 500" in js)
    check("超过上限时淘汰最旧标签", "while (tags.size > MAX_TAGS)" in js and "evictOldestTags" in js)
    check(
        "标签键为 EPC（TID 只作为可更新字段）",
        "TAG_KEY_SEP" not in js and "return t.epc" in js,
        "仍在使用 EPC+TID 复合键" if "TAG_KEY_SEP" in js else "",
    )
    check("空 TID 不覆盖已有 TID", 'tid: tid || (prev ? prev.tid : "")' in js)
    check("upsert 使用 t.tid", "t.tid" in js)
    check("事件日志保留 300 行", "childElementCount > 300" in js)

    # ---- 5. 换轮清空日志分支（R5） ---- #
    check('clear 区分 reason === "round"', 'msg.reason === "round"' in js)
    check("clear 事件清空标签表", "tags.clear()" in js)

    # ---- 6. 旧消息字段缺失兜底（R8） ---- #
    check('snapshot/epc 缺失 tid 用 ?? "" 兜底', '?? ""' in js)
    check("缺失 round 用 ?? 0 兜底", "?? 0" in js)
    check("snapshot 渲染不依赖 round 必填", "msg.round ?? 0" in js)

    # ---- 7. 不引入构建工具 / 新依赖 ---- #
    check("只引用本地 style.css", '<link rel="stylesheet" href="./style.css"' in html)
    check("只引用本地 app.js", '<script src="./app.js"></script>' in html)
    check(
        "没有外部脚本/CDN 依赖",
        re.search(r'<script[^>]+src="(?:https?:)?//', html) is None,
        "",
    )
    check(
        "前端未使用 require/import 等打包语法",
        "require(" not in js and re.search(r"^\s*import\s", js, re.M) is None,
    )
    check(
        "web 目录没有 package.json 等构建配置",
        not os.path.exists(os.path.join(WEB, "package.json")),
    )
    check("style.css 有 TID 列样式", ".tid-cell" in css)

    print("=" * 60)
    if FAILED:
        print(f"FAILED ({len(FAILED)}): " + ", ".join(FAILED))
        return 1
    print("ALL PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
