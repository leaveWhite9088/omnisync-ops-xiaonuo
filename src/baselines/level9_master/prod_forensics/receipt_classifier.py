# -*- coding: utf-8 -*-
"""Level-9 Master — 回执归类、重读通道分类与商业四舍五入（ROUND_HALF_UP）。"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import math
from typing import Any

UNKNOWN_RECEIPT_KEYS: tuple[str, ...] = (
    "connecterror",
    "readerror",
    "remoteprotocolerror",
    "结果文件无法下载",
)

REREAD_CHANNEL_KEYS: tuple[str, ...] = (
    *UNKNOWN_RECEIPT_KEYS,
    "timeout",
    "timed out",
    "超时",
    "playwright",
    "502",
    "503",
    "504",
)

ALREADY_EXISTS_KEYS: tuple[str, ...] = (
    "已全部存在",
    "已存在",
    "already exists",
)


def is_write_receipt_unknown(error_message: str) -> bool:
    msg = str(error_message or "").lower()
    if "timeout" in msg or "超时" in msg:
        return False
    return any(k in msg for k in UNKNOWN_RECEIPT_KEYS)


def is_reread_retryable(error_message: str) -> bool:
    msg = str(error_message or "").lower()
    for non_retry in ("请重新登录", "数据格式不正确", "库存不足", "批次品", "forbidden", "403", "400"):
        if non_retry in msg:
            return False
    return any(k in msg for k in REREAD_CHANNEL_KEYS)


def classify_write_failure(error_message: str) -> str:
    msg = str(error_message or "").strip()
    low = msg.lower()
    if any(k in msg or k in low for k in ALREADY_EXISTS_KEYS):
        return "already_exists"
    if is_write_receipt_unknown(msg):
        return "receipt_unknown"
    return "permanent_failed"


def clamp_and_round_qty(raw_value: Any, *, min_qty: int = 0, max_qty: int = 99999) -> int:
    if isinstance(raw_value, bool) or raw_value is None:
        raise TypeError("boolean or None is not a valid stock quantity")
    if isinstance(raw_value, float) and (math.isnan(raw_value) or math.isinf(raw_value)):
        raise ValueError("NaN/Inf is not a valid stock quantity")
    try:
        d = Decimal(str(raw_value))
    except InvalidOperation as e:
        raise ValueError(f"invalid quantity: {raw_value!r}") from e
    if d.is_nan() or d.is_infinite():
        raise ValueError("NaN/Inf Decimal is not valid")
    clamped = max(Decimal(int(min_qty)), min(Decimal(int(max_qty)), d))
    return int(clamped.quantize(Decimal("1"), rounding=ROUND_HALF_UP))
