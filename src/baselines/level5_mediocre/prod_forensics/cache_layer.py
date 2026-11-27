# -*- coding: utf-8 -*-
"""总览与任务汇总短 TTL 查询缓存模块（prod_forensics/cache_layer.py）。"""
from __future__ import annotations

import time
from typing import Any, Callable


class OverviewTTLCache:
    """用于降低总览与任务聚合接口 SQLite 读压力的内存 TTL 缓存。"""

    def __init__(self, ttl_sec: float = 15.0) -> None:
        self.ttl_sec = float(ttl_sec)
        self._store: dict[str, tuple[float, Any]] = {}

    def get_or_load(
        self,
        endpoint: str,
        loader: Callable[[], Any],
        *,
        params: dict[str, Any] | None = None,
        now_ts: float | None = None,
    ) -> Any:
        now = time.monotonic() if now_ts is None else float(now_ts)
        key = str(endpoint)
        hit = self._store.get(key)
        if hit is not None and (now - hit[0]) < self.ttl_sec:
            return hit[1]
        val = loader()
        self._store[key] = (now, val)
        return val

    def on_mutation(self, scope: str = "all") -> None:
        """写入变更回调钩子（白名单更新、告警忽略、作业或任务状态变更后调用）。"""
        _ = scope
        self._store.clear()


DEFAULT_OVERVIEW_CACHE = OverviewTTLCache(ttl_sec=15.0)
