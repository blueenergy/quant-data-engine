#!/usr/bin/env python3
"""Sync HK whole-market PE/PB snapshot from Eastmoney -> quant_data.hk_daily_basic.

Usage:
    python -m quant_data_engine.tasks.run_hk_valuation_sync --dry-run
    python -m quant_data_engine.tasks.run_hk_valuation_sync --trade-date 20261211
    python -m quant_data_engine.tasks.run_hk_valuation_sync --max-pages 2 --dry-run

The snapshot is intentionally a separate collection from A-share
``financial_daily_basic``: HK prices are HKD and the universe/calendar differ.
Run after the HK close (16:00 HKT, closing auction ~16:10); the cron entry is
18:30 CST, after Tushare hk_basic has refreshed the listed universe.
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime, time as dt_time
from typing import Any, Dict, Iterable, List, Optional, Set

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from quant_data_engine import get_settings
from quant_data_engine.adapters.eastmoney_hk_valuation_adapter import (
    EastmoneyHKValuationAdapter,
    normalize_hk_valuation_row,
)
from quant_data_engine.repositories.hk_valuation_repository import HkValuationRepository
from quant_data_engine.utils.ingestion_job import record_ingestion_run

logger = logging.getLogger(__name__)
JOB = "hk_valuation"
MIN_EXPECTED_ROWS = 1500
HK_CLOSE_SETTLED = dt_time(16, 30)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Sync HK whole-market PE/PB snapshot")
    parser.add_argument("--trade-date", help="Snapshot trade date YYYYMMDD (default: latest completed HK session)")
    parser.add_argument("--dry-run", action="store_true", help="Fetch/normalize and print counts without writing")
    parser.add_argument("--max-pages", type=int, default=None, help="Limit pages (testing)")
    parser.add_argument("--page-size", type=int, default=100, help="Page size (max 100)")
    parser.add_argument(
        "--min-interval-sec",
        type=float,
        default=float(os.getenv("HK_VALUATION_MIN_INTERVAL_SEC", "4")),
        help="Minimum seconds between Eastmoney requests",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=int(os.getenv("HK_VALUATION_MAX_RETRIES", "4")),
        help="Retries per page",
    )
    parser.add_argument("--no-record-job", action="store_true", help="Skip job_status recording")
    parser.add_argument(
        "--allow-low-coverage",
        action="store_true",
        help="Write even when the normalized row count is below MIN_EXPECTED_ROWS",
    )
    return parser.parse_args()


def _latest_open_date(db: Any, *, before: Optional[str] = None) -> Optional[str]:
    cal = db["hk_trade_calendar"]
    query: Dict[str, Any] = {"is_open": 1}
    if before:
        query["cal_date"] = {"$lt": before}
    doc = cal.find_one(query, {"cal_date": 1}, sort=[("cal_date", -1)])
    if not doc:
        doc = cal.find_one(query, {"trade_date": 1}, sort=[("trade_date", -1)])
        return str(doc["trade_date"]) if doc and doc.get("trade_date") else None
    return str(doc["cal_date"]) if doc and doc.get("cal_date") else None


def resolve_trade_date(db: Any, explicit: Optional[str] = None) -> str:
    """Resolve the snapshot date.

    On a weekday before the HK close we deliberately use the previous open
    session, so a manual run cannot freeze an intraday quote as a daily close.
    """
    if explicit:
        return str(explicit).strip()
    now = datetime.now()
    today = now.strftime("%Y%m%d")
    today_is_open = db["hk_trade_calendar"].find_one(
        {"cal_date": today, "is_open": 1}, {"cal_date": 1}
    )
    if today_is_open and now.time() < HK_CLOSE_SETTLED:
        return _latest_open_date(db, before=today) or today
    return _latest_open_date(db) or today


def _listed_codes(db: Any) -> Optional[Set[str]]:
    """Listed HK ts_codes from hk_stock_info; ``None`` means "do not filter"."""
    coll = db["hk_stock_info"]
    docs = list(coll.find({"list_status": "L"}, {"ts_code": 1}))
    codes = {str(doc.get("ts_code") or "").strip() for doc in docs if doc.get("ts_code")}
    if not codes:
        # New deployment / missing hk_basic: keep the Eastmoney universe instead
        # of silently dropping everything.
        return None
    return codes


def _normalize_rows(
    raw_rows: Iterable[Dict[str, Any]],
    *,
    trade_date: str,
    listed_codes: Optional[Set[str]],
    fetched_at: datetime,
) -> tuple[List[Dict[str, Any]], Dict[str, int]]:
    normalized: List[Dict[str, Any]] = []
    by_code: Dict[str, Dict[str, Any]] = {}
    stats = {
        "raw_rows": 0,
        "skipped_non_stock_or_rmb_counter": 0,
        "skipped_not_listed": 0,
        "duplicates": 0,
        "final_rows": 0,
    }
    for row in raw_rows:
        stats["raw_rows"] += 1
        item = normalize_hk_valuation_row(row, trade_date=trade_date, fetched_at=fetched_at)
        if item is None:
            stats["skipped_non_stock_or_rmb_counter"] += 1
            continue
        if listed_codes is not None and item["ts_code"] not in listed_codes:
            stats["skipped_not_listed"] += 1
            continue
        if item["ts_code"] in by_code:
            stats["duplicates"] += 1
        by_code[item["ts_code"]] = item
    normalized = list(by_code.values())
    stats["final_rows"] = len(normalized)
    return normalized, stats


def _quality_counts(rows: Iterable[Dict[str, Any]]) -> Dict[str, int]:
    positive = sum(1 for row in rows if row.get("pe_ttm") is not None and row["pe_ttm"] > 0)
    non_positive = sum(1 for row in rows if row.get("pe_ttm") is not None and row["pe_ttm"] <= 0)
    missing = sum(1 for row in rows if row.get("pe_ttm") is None)
    return {
        "pe_positive": positive,
        "pe_non_positive": non_positive,
        "pe_missing": missing,
    }


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    args = parse_args()
    settings = get_settings()
    repo = HkValuationRepository(
        settings.mongo_uri, settings.data_db, ensure_indexes=not args.dry_run
    )
    trade_date = resolve_trade_date(repo.db, args.trade_date)
    listed_codes = _listed_codes(repo.db)
    logger.info(
        "HK valuation sync date=%s listed_codes=%s dry_run=%s",
        trade_date,
        len(listed_codes) if listed_codes is not None else "unfiltered",
        args.dry_run,
    )

    adapter = EastmoneyHKValuationAdapter(
        min_interval_sec=args.min_interval_sec,
        max_retries=args.max_retries,
    )
    fetched_at = datetime.utcnow()
    try:
        raw_rows = adapter.fetch_all(page_size=min(args.page_size, 100), max_pages=args.max_pages)
        rows, stats = _normalize_rows(
            raw_rows,
            trade_date=trade_date,
            listed_codes=listed_codes,
            fetched_at=fetched_at,
        )
        quality = _quality_counts(rows)
        if len(rows) < MIN_EXPECTED_ROWS and not args.allow_low_coverage:
            raise RuntimeError(
                f"HK valuation coverage too low: {len(rows)} rows < {MIN_EXPECTED_ROWS}; "
                "refusing to write a partial snapshot"
            )

        summary = {**stats, **quality, "trade_date": trade_date}
        logger.info("HK valuation snapshot summary: %s", summary)
        if args.dry_run:
            print(summary)
            return 0

        changed = repo.upsert_rows(rows)
        persisted = repo.snapshot_summary(trade_date)
        logger.info("HK valuation persisted: changed=%s persisted=%s", changed, persisted)
        print({**summary, "changed": changed, "persisted": persisted})

        if not args.no_record_job:
            record_ingestion_run(
                settings,
                JOB,
                trade_date,
                records_changed=changed,
                rows_raw=stats["raw_rows"],
                rows_final=stats["final_rows"],
                pe_positive=quality["pe_positive"],
                pe_non_positive=quality["pe_non_positive"],
                pe_missing=quality["pe_missing"],
                source="eastmoney_push2_hk",
            )
            logger.info("job_status recorded (%s)", JOB)
        return 0
    except Exception as exc:
        logger.exception("HK valuation sync failed: %s", exc)
        if not args.no_record_job and not args.dry_run:
            record_ingestion_run(settings, JOB, trade_date, status="failed", error=str(exc))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
