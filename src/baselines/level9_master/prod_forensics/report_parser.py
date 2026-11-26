# -*- coding: utf-8 -*-
"""Level-9 Master 修复版 — report_parser.py。"""
from __future__ import annotations

from typing import Any


def is_batch_flag(value: Any) -> bool:
    """兼容布尔、数值 1、中文是、Excel 归一化字符串 '1' 与 'true'。"""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return int(value) == 1
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "是", "yes")
    return False


def parse_combo_export(workbook_sheets: dict[str, list[dict[str, Any]]]) -> dict[str, list[dict[str, Any]]]:
    """解析双工作表组合品导出（parents + children 按 combo_id 关联）。"""
    if not workbook_sheets:
        return {}
    sheet_names = list(workbook_sheets.keys())
    parent_rows = workbook_sheets.get("parents") if "parents" in workbook_sheets else (workbook_sheets.get(sheet_names[0]) or [])
    child_rows = workbook_sheets.get("children") if "children" in workbook_sheets else (workbook_sheets.get(sheet_names[1]) if len(sheet_names) > 1 else [])

    combo_to_parent: dict[str, str] = {}
    result: dict[str, list[dict[str, Any]]] = {}
    for row in parent_rows or []:
        pbc = str(row.get("parent_barcode") or "").strip()
        cid = str(row.get("combo_id") or "").strip()
        if not pbc:
            continue
        result.setdefault(pbc, [])
        if cid:
            combo_to_parent[cid] = pbc
        if row.get("child_barcode"):
            result[pbc].append(
                {"child_barcode": str(row["child_barcode"]).strip(), "child_sku": str(row.get("child_sku") or "").strip(), "ratio": int(row.get("ratio", 1))}
            )

    for crow in child_rows or []:
        cid = str(crow.get("combo_id") or "").strip()
        pbc = str(crow.get("parent_barcode") or combo_to_parent.get(cid) or "").strip()
        cbc = str(crow.get("child_barcode") or "").strip()
        if not pbc or not cbc:
            continue
        result.setdefault(pbc, []).append(
            {"child_barcode": cbc, "child_sku": str(crow.get("child_sku") or "").strip(), "ratio": int(crow.get("ratio", 1))}
        )
    return result


def summarize_multi_spec(rows: list[dict[str, Any]]) -> dict[str, int]:
    """容错处理字段为 None 的行，避免 TypeError 崩溃。"""
    totals = {"created": 0, "skipped": 0, "failed": 0}
    for row in rows or []:
        for key in ("created", "skipped", "failed"):
            val = row.get(key)
            totals[key] += int(val) if val is not None else 0
    return totals
