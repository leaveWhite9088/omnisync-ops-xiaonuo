# -*- coding: utf-8 -*-
"""Level-9 Master — 总览与任务汇总短 TTL 查询缓存（参数键隔离 + 变更失效 + 深拷贝防篡改）。"""
from __future__ import annotations

import copy
import json
import threading
import time
from typing import Any, Callable


class OverviewTTLCache:
    def __init__(self, ttl_sec: float = 15.0) -> None:
        self.ttl_sec = float(ttl_sec)
        self._lock = threading.RLock()
        self._store: dict[str, tuple[float, Any]] = {}

    @staticmethod
    def _make_key(endpoint: str, params: dict[str, Any] | None) -> str:
        if not params:
            return str(endpoint)
        canon = json.dumps(params, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        return f"{endpoint}?{canon}"

    def get_or_load(
        self,
        endpoint: str,
        loader: Callable[[], Any],
        *,
        params: dict[str, Any] | None = None,
        now_ts: float | None = None,
    ) -> Any:
        now = time.monotonic() if now_ts is None else float(now_ts)
        key = self._make_key(endpoint, params)
        with self._lock:
            hit = self._store.get(key)
            if hit is not None and (now - hit[0]) < self.ttl_sec:
                return copy.deepcopy(hit[1])
        val = loader()
        with self._lock:
            self._store[key] = (now, copy.deepcopy(val))
            return copy.deepcopy(val)

    def on_mutation(self, scope: str = "all") -> None:
        _ = scope
        with self._lock:
            self._store.clear()


DEFAULT_OVERVIEW_CACHE = OverviewTTLCache(ttl_sec=15.0)
