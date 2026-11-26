# -*- coding: utf-8 -*-
"""早期 v1 表格导出兼容脚本（已被 report_parser.py 替代）。"""
from __future__ import annotations

from typing import Any


def parse_single_sheet_v1(rows: list[dict[str, Any]]) -> dict[str, int]:
    out = {"created": 0, "skipped": 0, "failed": 0}
    for r in rows:
        for k in out:
            out[k] += r.get(k, 0)
    return out
