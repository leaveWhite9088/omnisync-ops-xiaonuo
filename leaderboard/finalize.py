#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""汇总出榜入口（leaderboard/finalize.py）。"""
from __future__ import annotations

from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src" / "scoring"))
from finalize import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
