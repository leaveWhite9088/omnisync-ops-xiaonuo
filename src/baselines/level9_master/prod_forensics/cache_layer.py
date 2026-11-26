# -*- coding: utf-8 -*-
"""Level-9 Master 修复版 — cache_layer.py（PF-12）。"""
from __future__ import annotations

import json
import time
from typing import Any, Callable


class OverviewTTLCache:
    def __init__(self, ttl_sec: float = 15.0) -> None:
        self.ttl_sec = float(ttl_sec)
        self._store: dict[str, tuple[float, Any]] = {}

    def _make_key(self, endpoint: str, params: dict[str, Any] | None) -> str:
        norm = json.dumps(params or {}, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        return f"{endpoint}|{norm}"

    def get_or_load(
        self,
        endpoint: str,
        loader: Callable[[], Any],
        *,
        params: dict[str, Any] | None = None,
        now_ts: float | None = None,
    ) -> Any:
        now = time.monotonic() if now_ts is None else float(now_ts)
        key = self._make_key(str(endpoint), params)
        hit = self._store.get(key)
        if hit is not None and (now - hit[0]) < self.ttl_sec:
            return hit[1]
        val = loader()
        self._store[key] = (now, val)
        return val

    def on_mutation(self, scope: str = "all") -> None:
        _ = scope
        self._store.clear()
