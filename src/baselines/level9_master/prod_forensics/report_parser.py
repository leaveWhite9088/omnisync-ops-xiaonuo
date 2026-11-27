# -*- coding: utf-8 -*-
"""Level-9 Master — 报表批次标志、双工作表组合品解析与多规格三键安全汇总。"""
from __future__ import annotations

import math
from typing import Any


def is_batch_flag(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        if math.isnan(float(value)) or math.isinf(float(value)):
            return False
        return int(value) == 1
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "是")
    return False


def parse_combo_export(workbook_sheets: dict[str, list[dict[str, Any]]]) -> dict[str, list[dict[str, Any]]]:
    if not workbook_sheets:
        return {}
    parents = workbook_sheets.get("parents") or []
    children = workbook_sheets.get("children") or []
    cid_to_pbc: dict[str, str] = {}
    result: dict[str, list[dict[str, Any]]] = {}

    for p in parents:
        pbc = str(p.get("parent_barcode") or "").strip()
        cid = str(p.get("combo_id") or "").strip()
        if not pbc:
            continue
        result.setdefault(pbc, [])
        if cid:
            cid_to_pbc[cid] = pbc
        if p.get("child_barcode"):
            r_val = int(round(float(p.get("ratio", 1))))
            if r_val > 0:
                result[pbc].append({
                    "child_barcode": str(p["child_barcode"]).strip(),
                    "child_sku": str(p.get("child_sku") or "").strip(),
                    "ratio": r_val,
                })

    for c in children:
        cid = str(c.get("combo_id") or "").strip()
        pbc = str(c.get("parent_barcode") or cid_to_pbc.get(cid) or "").strip()
        cbc = str(c.get("child_barcode") or "").strip()
        if not pbc or not cbc:
            continue
        r_val = int(round(float(c.get("ratio", 1))))
        if r_val <= 0:
            continue
        result.setdefault(pbc, []).append({
            "child_barcode": cbc,
            "child_sku": str(c.get("child_sku") or "").strip(),
            "ratio": r_val,
        })
    return result


def summarize_multi_spec(rows: list[dict[str, Any]]) -> dict[str, int]:
    totals = {"created": 0, "skipped": 0, "failed": 0}
    for row in rows or []:
        for key in ("created", "skipped", "failed"):
            v = row.get(key)
            if v is not None and str(v).strip() != "":
                totals[key] += int(v)
    return totals
