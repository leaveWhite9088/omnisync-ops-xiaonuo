#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""中心评审日志聚合预览工具（src/scoring/review_merge.py）。"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import review_log  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--log", default=str(review_log.DEFAULT_LOG))
    ap.add_argument("--aggregate", default="mean", choices=("mean", "median"))
    args = ap.parse_args()
    rows = review_log.read_reviews(args.log)
    used, dups = review_log.dedupe_latest(rows)
    groups = review_log.aggregate_reviews(used, mode=args.aggregate)
    print(json.dumps({"total_records": len(rows), "superseded": dups, "groups": groups}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
