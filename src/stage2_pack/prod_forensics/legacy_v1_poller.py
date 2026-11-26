# -*- coding: utf-8 -*-
"""早期 v1 单线程轮询原型（已由 sync_worker.py 取代，历史归档保留）。"""
from __future__ import annotations

import datetime
from typing import Any, Callable


def legacy_poll_swiftc(
    fetch_page_fn: Callable[[list[str], str, str, int], dict[str, Any]],
    cursor_iso: str,
    now_iso: str,
    store_codes: list[str],
    max_flows: int = 200,
) -> dict[str, Any]:
    now_dt = datetime.datetime.fromisoformat(now_iso.replace("Z", "+00:00"))
    end_date = now_dt.strftime("%Y-%m-%d")
    start_date = cursor_iso[:10]
    collected: list[dict[str, Any]] = []
    page = 1
    while len(collected) < max_flows:
        resp = fetch_page_fn(store_codes, start_date, end_date, page)
        rows = resp.get("flows") or []
        if not rows:
            break
        collected.extend(rows)
        if not resp.get("has_more"):
            break
        page += 1
    return {"events": collected[:max_flows], "new_cursor": cursor_iso, "end_date_used": end_date}
