#!/usr/bin/env python3
"""Sync HK whole-market PE/PB snapshot -> quant_data.hk_daily_basic.

Primary source: Tencent ``qt.gtimg.cn`` batch quotes (100 codes/request,
PE/PB/market cap).  Fallback: Eastmoney ``push2`` list (full universe, but
blocks the host after a handful of pages).

Usage:
    python -m quant_data_engine.tasks.run_hk_valuation_sync --dry-run
    python -m quant_data_engine.tasks.run_hk_valuation_sync --source tencent
    python -m quant_data_engine.tasks.run_hk_valuation_sync --source eastmoney --dry-run
    python -m quant_data_engine.tasks.run_hk_valuation_sync --trade-date 20261211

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
from quant_data_engine.adapters.tencent_hk_valuation_adapter import (
    TencentHKValuationAdapter,
    normalize_tencent_hk_row,
    quote_trade_date,
)
from quant_data_engine.repositories.hk_valuation_repository import HkValuationRepository
from quant_data_engine.utils.ingestion_job import record_ingestion_run

logger = logging.getLogger(__name__)
JOB = "hk_valuation"
MIN_EXPECTED_ROWS = 1500
HK_CLOSE_SETTLED = dt_time(16, 30)
EASTMONEY_MIN_INTERVAL_SEC = 8.0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Sync HK whole-market PE/PB snapshot")
    parser.add_argument("--trade-date", help="Snapshot trade date YYYYMMDD (default: latest completed HK session)")
    parser.add_argument("--dry-run", action="store_true", help="Fetch/normalize and print counts without writing")
    parser.add_argument(
        "--source",
        choices=("tencent", "eastmoney", "auto"),
        default="auto",
        help="tencent (batch quotes, default) | eastmoney (push2 list) | auto (Tencent first, fallback Eastmoney)",
    )
    parser.add_argument("--batch-size", type=int, default=100, help="Tencent codes per request (max 100)")
    parser.add_argument("--max-batches", type=int, default=None, help="Limit Tencent batches (testing)")
    parser.add_argument("--max-pages", type=int, default=None, help="Limit Eastmoney pages (testing)")
    parser.add_argument("--page-size", type=int, default=100, help="Eastmoney page size (max 100)")
    parser.add_argument(
        "--min-interval-sec",
        type=float,
        default=float(os.getenv("HK_VALUATION_MIN_INTERVAL_SEC", "0.5")),
        help="Minimum seconds between Tencent requests; Eastmoney is forced to >=8s",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=int(os.getenv("HK_VALUATION_MAX_RETRIES", "2")),
        help="Retries per batch/page",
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
    """Resolve the snapshot date from the HK calendar.

    On a weekday before the HK close we deliberately use the previous open
    session, so a manual run cannot freeze an intraday quote as a daily close.

    If the calendar has no row for today (e.g. hk_tradecal has not run since
    last Sunday — 2026-12-14 incident), fall back to a weekday heuristic
    instead of the last known open date; the Tencent source additionally
    re-derives the date from the quote timestamps themselves.
    """
    if explicit:
        return str(explicit).strip()
    now = datetime.now()
    today = now.strftime("%Y%m%d")
    before_close = now.time() < HK_CLOSE_SETTLED
    today_doc = db["hk_trade_calendar"].find_one({"cal_date": today}, {"is_open": 1})
    if today_doc is not None:
        if int(today_doc.get("is_open") or 0) == 1 and not before_close:
            return today
        return _latest_open_date(db, before=today) or today
    if before_close or not _is_weekday(today):
        return _latest_open_date(db, before=today) or today
    return today


def _is_weekday(date_str: str) -> bool:
    try:
        return datetime.strptime(str(date_str), "%Y%m%d").weekday() < 5
    except ValueError:
        return False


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
) -> tuple[List[Dict[str, Any]], Dict[str, Any]]:
    by_code: Dict[str, Dict[str, Any]] = {}
    stats: Dict[str, Any] = {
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


def _fetch_tencent_rows(
    db: Any, trade_date: str, args: argparse.Namespace, fetched_at: datetime
) -> tuple[List[Dict[str, Any]], Dict[str, Any], str]:
    listed = _listed_codes(db)
    if not listed:
        raise RuntimeError("hk_stock_info has no listed codes; run hk_basic first")
    raw_codes = sorted({str(code).split(".")[0].zfill(5) for code in listed})
    adapter = TencentHKValuationAdapter(
        min_interval_sec=args.min_interval_sec,
        max_retries=args.max_retries,
    )
    records = adapter.fetch_all(
        raw_codes, batch_size=args.batch_size, max_batches=args.max_batches
    )
    # The quote payload carries its own session date (field 30).  Prefer it
    # over the calendar guess so a stale calendar or a holiday cannot stamp
    # today's close onto an older trade_date (2026-12-14 incident).
    quote_dates = [
        d
        for d in (quote_trade_date(r.get("fields") or []) for r in records)
        if d
    ]
    actual_date = max(quote_dates) if quote_dates else trade_date
    if actual_date != trade_date:
        logger.warning(
            "Resolved trade_date=%s but Tencent quotes carry %s; using %s",
            trade_date,
            actual_date,
            actual_date,
        )
    by_code: Dict[str, Dict[str, Any]] = {}
    stats: Dict[str, Any] = {
        "raw_rows": len(raw_codes),
        "skipped_non_stock_or_rmb_counter": 0,
        "skipped_not_listed": 0,
        "duplicates": 0,
        "missing_quotes": max(len(raw_codes) - len(records), 0),
        "final_rows": 0,
        "source": "tencent_qt_hk",
    }
    for record in records:
        item = normalize_tencent_hk_row(
            record.get("code", ""),
            record.get("fields") or [],
            trade_date=actual_date,
            fetched_at=fetched_at,
        )
        if item is None:
            stats["skipped_non_stock_or_rmb_counter"] += 1
            continue
        if item["ts_code"] not in listed:
            stats["skipped_not_listed"] += 1
            continue
        if item["ts_code"] in by_code:
            stats["duplicates"] += 1
        by_code[item["ts_code"]] = item
    stats["final_rows"] = len(by_code)
    return list(by_code.values()), stats, actual_date


def _fetch_eastmoney_rows(
    db: Any, trade_date: str, args: argparse.Namespace, fetched_at: datetime
) -> tuple[List[Dict[str, Any]], Dict[str, Any], str]:
    listed = _listed_codes(db)
    adapter = EastmoneyHKValuationAdapter(
        min_interval_sec=max(args.min_interval_sec, EASTMONEY_MIN_INTERVAL_SEC),
        max_retries=args.max_retries,
    )
    raw_rows = adapter.fetch_all(
        page_size=min(args.page_size, 100), max_pages=args.max_pages
    )
    rows, stats = _normalize_rows(
        raw_rows,
        trade_date=trade_date,
        listed_codes=listed,
        fetched_at=fetched_at,
    )
    stats["source"] = "eastmoney_push2_hk"
    return rows, stats, trade_date


def _quality_counts(rows: Iterable[Dict[str, Any]]) -> Dict[str, int]:
    positive = sum(1 for row in rows if row.get("pe_ttm") is not None and row["pe_ttm"] > 0)
    non_positive = sum(1 for row in rows if row.get("pe_ttm") is not None and row["pe_ttm"] <= 0)
    missing = sum(1 for row in rows if row.get("pe_ttm") is None)
    return {
        "pe_positive": positive,
        "pe_non_positive": non_positive,
        "pe_missing": missing,
    }


def _fetch_rows(
    db: Any, trade_date: str, args: argparse.Namespace, fetched_at: datetime
) -> tuple[List[Dict[str, Any]], Dict[str, Any], str]:
    if args.source == "tencent":
        return _fetch_tencent_rows(db, trade_date, args, fetched_at)
    if args.source == "eastmoney":
        return _fetch_eastmoney_rows(db, trade_date, args, fetched_at)

    try:
        rows, stats, actual_date = _fetch_tencent_rows(db, trade_date, args, fetched_at)
        if len(rows) >= MIN_EXPECTED_ROWS or args.allow_low_coverage:
            return rows, stats, actual_date
        raise RuntimeError(
            f"Tencent coverage too low: {len(rows)} rows < {MIN_EXPECTED_ROWS}"
        )
    except Exception as exc:
        logger.warning("Tencent HK source failed/low coverage (%s); falling back to Eastmoney", exc)
        return _fetch_eastmoney_rows(db, trade_date, args, fetched_at)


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
    logger.info(
        "HK valuation sync date=%s dry_run=%s source=%s",
        trade_date,
        args.dry_run,
        args.source,
    )

    fetched_at = datetime.utcnow()
    try:
        rows, stats, trade_date = _fetch_rows(repo.db, trade_date, args, fetched_at)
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
                rows_raw=stats.get("raw_rows"),
                rows_final=stats.get("final_rows"),
                pe_positive=quality["pe_positive"],
                pe_non_positive=quality["pe_non_positive"],
                pe_missing=quality["pe_missing"],
                source=stats.get("source"),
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
