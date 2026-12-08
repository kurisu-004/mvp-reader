"""写命令的解析、校验与「当前版本不支持」拒绝响应。

2026-12-08 新增（R7）：预留写命令框架。本模块是纯校验/构造层，
只解析前端下发的参数并返回结构化请求，不导入任何读写器 SDK，
不打开设备，也不向读卡器下发写指令；真正的写操作留待后续版本接入。
"""

from __future__ import annotations

import re
import secrets
from dataclasses import dataclass

# 写区域编号，与读写器协议一致：0=Reserved，1=EPC，2=TID，3=UserData
AREA_RESERVED = 0
AREA_EPC = 1
AREA_TID = 2
AREA_USER = 3
VALID_AREAS = (AREA_RESERVED, AREA_EPC, AREA_TID, AREA_USER)

# 校验失败的统一错误码；原因文本由 parse_write_command() 以中文返回。
ERROR_INVALID_WRITE = "invalid_write"
NOT_IMPLEMENTED_MESSAGE = "写命令框架已预留，当前版本不下发写操作"

_HEX_CHARS_RE = re.compile(r"[0-9a-fA-F]+")


@dataclass
class WriteRequest:
    """一条通过校验的写请求（只描述参数，不代表已经下发）。

    字段对应前端 WS 写命令：
        area         写区域 0..3
        start        起始地址，单位 word
        data         十六进制写入数据（已统一为小写）
        password     访问密码，空串表示不校验
        antenna_mask 天线使能掩码，默认 1 号天线
        filter       可选的 EPC 过滤参数
    """

    request_id: str
    area: int
    start: int
    data: str
    password: str = ""
    antenna_mask: int = 0x01
    filter: dict | None = None


def _is_int(value: object) -> bool:
    """判断是否为真整数（bool 是 int 子类，这里明确排除）。"""
    return isinstance(value, int) and not isinstance(value, bool)


def _normalize_request_id(payload: dict) -> str:
    """取前端请求 id；缺省时生成 write-<8 位 hex>，保证响应可关联。"""
    raw = payload.get("requestId", payload.get("request_id", ""))
    text = str(raw).strip() if raw is not None else ""
    if text:
        return text
    return f"write-{secrets.token_hex(4)}"


def parse_write_command(payload: dict) -> tuple[WriteRequest | None, str | None]:
    """解析并校验一条 WS 写命令。

    返回 (WriteRequest, None) 表示通过校验；失败返回 (None, 中文原因)。
    错误码由调用方统一使用 ERROR_INVALID_WRITE。
    """
    if not isinstance(payload, dict):
        return None, "写命令参数必须是对象"

    area = payload.get("area")
    if not _is_int(area) or area not in VALID_AREAS:
        return None, "字段 area 必须是 0~3 的整数（0=Reserved，1=EPC，2=TID，3=UserData）"

    start = payload.get("start")
    if not _is_int(start) or start < 0:
        return None, "字段 start 必须是 >=0 的整数（单位：word）"

    data = payload.get("data")
    if not isinstance(data, str):
        return None, "字段 data 必须是十六进制字符串"
    data = data.strip()
    if not data:
        return None, "字段 data 不能为空"
    if len(data) % 2 != 0:
        return None, "字段 data 必须是偶数长度的十六进制字符串（按字节对齐）"
    if _HEX_CHARS_RE.fullmatch(data) is None:
        return None, "字段 data 只能包含十六进制字符 0-9 / a-f / A-F"
    data = data.lower()

    if area == AREA_EPC:
        if start != 1:
            return None, "EPC 区写入要求 start=1（跳过 2 字节 PC）"
        if len(data) < 8:
            return None, "EPC 区数据至少 4 字节（2 字节 PC + 至少 2 字节 EPC）"

    password = payload.get("password", "")
    if password is None:
        password = ""
    if not isinstance(password, str):
        return None, "字段 password 必须是字符串"
    password = password.strip()
    if password:
        if len(password) != 8 or _HEX_CHARS_RE.fullmatch(password) is None:
            return None, "字段 password 非空时必须是 8 位十六进制访问密码"
        password = password.lower()

    antenna_mask = payload.get("antennaMask", payload.get("antenna_mask", 0x01))
    if not _is_int(antenna_mask) or antenna_mask <= 0:
        antenna_mask = 0x01

    filter_payload = payload.get("filter")
    filter_payload = dict(filter_payload) if isinstance(filter_payload, dict) else None

    return (
        WriteRequest(
            request_id=_normalize_request_id(payload),
            area=area,
            start=start,
            data=data,
            password=password,
            antenna_mask=antenna_mask,
            filter=filter_payload,
        ),
        None,
    )


def not_implemented_response(request: WriteRequest) -> dict:
    """构造写命令的拒绝响应：框架已预留，本版本不下发写操作。"""
    return {
        "ok": False,
        "code": "not_implemented",
        "requestId": request.request_id,
        "message": NOT_IMPLEMENTED_MESSAGE,
    }
