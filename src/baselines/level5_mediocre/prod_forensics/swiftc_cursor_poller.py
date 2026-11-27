# -*- coding: utf-8 -*-
"""捷通渠道增量流水轮询拉取器（prod_forensics/swiftc_cursor_poller.py）。"""
from __future__ import annotations

import datetime
from typing import Any, Callable


def poll_swiftc_cursor(
    fetch_page_fn: Callable[[list[str], str, str, int], dict[str, Any]],
    cursor_iso: str,
    now_iso: str,
    store_codes: list[str],
    *,
    max_flows: int = 200,
    safety_lag_sec: int = 120,
) -> dict[str, Any]:
    """拉取捷通渠道日期区间流水并计算下一轮游标。"""
    now_dt = datetime.datetime.fromisoformat(now_iso.replace("Z", "+00:00"))
    hard_end_dt = now_dt - datetime.timedelta(seconds=safety_lag_sec)
    start_date = cursor_iso[:10]
    end_date = now_dt.strftime("%Y-%m-%d")
    hard_end_iso = hard_end_dt.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    collected: list[dict[str, Any]] = []
    oldest_ts: str | None = None
    page = 1
    while len(collected) < max_flows:
        resp = fetch_page_fn(store_codes, start_date, end_date, page)
        rows = resp.get("flows") or []
        if not rows:
            break
        for r in rows:
            ca = str(r.get("created_at") or "")
            if ca > hard_end_iso or ca < cursor_iso:
                continue
            oldest_ts = ca if oldest_ts is None else min(oldest_ts, ca)
            collected.append(r)
            if len(collected) >= max_flows:
                break
        if not resp.get("has_more"):
            break
        page += 1

    next_cur = oldest_ts if (len(collected) >= max_flows and oldest_ts) else hard_end_iso
    return {
        "events": collected,
        "new_cursor": max(next_cur, cursor_iso),
        "end_date_used": end_date,
    }
