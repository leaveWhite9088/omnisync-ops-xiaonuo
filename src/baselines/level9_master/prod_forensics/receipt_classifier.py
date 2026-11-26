# -*- coding: utf-8 -*-
"""Level-9 Master 修复版 — receipt_classifier.py（PF-11 & PF-14）。"""
from __future__ import annotations

import math
from typing import Any

# 写侧回执未知词表：严禁含 timeout/超时（防超时重发导致双写！）
UNKNOWN_RECEIPT_KEYS: tuple[str, ...] = (
    "connecterror",
    "readerror",
    "remoteprotocolerror",
    "结果文件无法下载",
)

# 校准写前重读（只读）通过组合扩展加入超时与 Playwright 通道词
REREAD_CHANNEL_KEYS: tuple[str, ...] = UNKNOWN_RECEIPT_KEYS + (
    "timeout",
    "timed out",
    "超时",
    "playwright",
)


def is_write_receipt_unknown(error_message: str) -> bool:
    msg = str(error_message or "").lower()
    return any(k in msg for k in UNKNOWN_RECEIPT_KEYS)


def is_reread_retryable(error_message: str) -> bool:
    msg = str(error_message or "").lower()
    for non_retry in ("请重新登录", "数据格式不正确", "库存不足", "批次品"):
        if non_retry in msg:
            return False
    return any(k in msg for k in REREAD_CHANNEL_KEYS)


def classify_write_failure(error_message: str) -> str:
    msg = str(error_message or "").strip()
    if "已全部存在" in msg or "已存在" in msg:
        return "already_exists"
    if is_write_receipt_unknown(msg):
        return "receipt_unknown"
    return "permanent_failed"


def clamp_and_round_qty(raw_value: Any, *, min_qty: int = 0, max_qty: int = 99999) -> int:
    """严格拒绝 bool 与非有限浮点，按「先钳制后取整」返回合法整数。"""
    if isinstance(raw_value, bool):
        raise TypeError("bool is not a valid inventory quantity")
    val = float(raw_value)
    if not math.isfinite(val):
        raise ValueError(f"non-finite inventory quantity: {raw_value!r}")
    clamped = max(float(min_qty), min(float(max_qty), val))
    return int(round(clamped))
