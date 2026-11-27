# -*- coding: utf-8 -*-
"""百川导入批件数量规整与效期筛查器（prod_forensics/batch_guard.py）。"""
from __future__ import annotations

from typing import Any


def sanitize_riverb_rows(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    """筛除效期管理商品并将目标库存取整钳制至合法区间。"""
    cleaned: list[dict[str, Any]] = []
    skipped = 0
    for row in rows:
        flag = row.get("is_batch_managed")
        if flag is True or flag == "是":
            skipped += 1
            continue
        qty = int(float(row.get("target_qty", 0)))
        qty = max(0, min(99999, qty))
        item = dict(row)
        item["target_qty"] = qty
        cleaned.append(item)
    return cleaned, skipped
