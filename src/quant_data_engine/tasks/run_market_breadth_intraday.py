"""Aggregate the live full-market snapshot into same-caliber intraday breadth.

Reads ``quant_realtime.volume_price_realtime_latest`` (the bridge refreshes it
roughly once a minute) and appends one row per snapshot to
``quant_realtime.market_breadth_intraday``.

The universe filter is shared with the EOD ``market_breadth_daily`` task via
``build_normal_universe``: active listings, non-ST, non-delisted, and listed for
at least 250 trading days.  Only advances / declines / unchanged are computed
intraday; 52-week new-high/new-low remain EOD-only because they need a 250-day
history scan and are not meaningful at minute granularity here.
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from datetime import datetime, time as dtime, timedelta
from typing import Any, Dict, List, Optional

import pandas as pd

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from quant_data_engine.config.settings import get_settings
from quant_data_engine.repositories.market_breadth_repository import (
    MarketBreadthIntradayRepository,
)
from quant_data_engine.tools.risk_scanner.breadth_realtime import (
    compute_realtime_breadth,
)
from quant_data_engine.tools.risk_scanner.instruments import BREADTH_THRESHOLDS

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

SCHEMA_VERSION = 1
SESSION_OPEN = dtime(9, 25)
SESSION_CLOSE = dtime(15, 5)
DEFAULT_MIN_STOCKS = 4000
CALIBER = "market_breadth_daily_normal_universe"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="盘中实时市场广度（与日频 market_breadth_daily 同筛股口径）")
    parser.add_argument("--loop", action="store_true", help="持续运行（默认跑一次）")
    parser.add_argument("--interval", type=float, default=60.0, help="loop 模式下的间隔秒数")
    parser.add_argument("--dry-run", action="store_true", help="打印结果但不写 MongoDB")
    parser.add_argument("--ignore-session", action="store_true", help="忽略交易时段检查")
    parser.add_argument("--min-stocks", type=int, default=DEFAULT_MIN_STOCKS, help="原始快照股票数下限，低于此跳过")
    parser.add_argument("--verbose", action="store_true", help="打印每条聚合结果")
    return parser.parse_args()


def _in_session(now: Optional[datetime] = None) -> bool:
    current = (now or datetime.now()).time()
    return SESSION_OPEN <= current <= SESSION_CLOSE


def _load_stock_info(data_db: Any) -> List[Dict[str, Any]]:
    return list(
        data_db["stock_info"].find(
            {},
            {
                "_id": 0,
                "symbol": 1,
                "ts_code": 1,
                "name": 1,
                "list_date": 1,
                "list_status": 1,
                "delist_date": 1,
            },
        )
    )


def _load_trade_calendar(data_db: Any, trade_date: str) -> pd.DataFrame:
    """Open trading days ending at ``trade_date`` (today included if it traded).

    The EOD builder derives its calendar from ``index_prices``; intraday has to
    include today before the index close is written, otherwise an IPO that
    reaches 250 trading days today would be counted differently at 14:00 and
    after tonight's EOD run.
    """
    start = (datetime.strptime(trade_date, "%Y%m%d") - timedelta(days=800)).strftime("%Y%m%d")
    docs = list(
        data_db["trade_calendar"].find(
            {
                "trade_date": {"$gte": start, "$lte": trade_date},
                "is_open": {"$in": [1, "1"]},
            },
            {"_id": 0, "trade_date": 1},
        ).sort("trade_date", 1)
    )
    dates = sorted(
        str(doc.get("trade_date") or "")
        for doc in docs
        if len(str(doc.get("trade_date") or "")) == 8
    )
    if not dates:
        # Fallback for environments without trade_calendar: mirror the EOD
        # builder's benchmark index dates.
        benchmark = str(BREADTH_THRESHOLDS["hindenburg_benchmark"])
        index_docs = list(
            data_db["index_prices"]
            .find(
                {"ts_code": benchmark, "trade_date": {"$lte": trade_date}},
                {"_id": 0, "trade_date": 1},
            )
            .sort("trade_date", -1)
            .limit(460)
        )
        dates = sorted(
            str(doc.get("trade_date") or "")
            for doc in index_docs
            if len(str(doc.get("trade_date") or "")) == 8
        )
    if trade_date not in dates:
        # A realtime snapshot exists for trade_date, so it is an open day.
        dates = sorted(set(dates) | {trade_date})
    return pd.DataFrame({"cal_date": dates, "is_open": 1})


def _load_snapshot_rows(latest_coll: Any, trade_date: str, snapshot_time: str) -> List[Dict[str, Any]]:
    return list(
        latest_coll.find(
            {
                "trade_date": trade_date,
                "snapshot_time": snapshot_time,
                "asset_type": "stock",
            },
            {
                "_id": 0,
                "symbol": 1,
                "trade_date": 1,
                "snapshot_time": 1,
                "pct_chg": 1,
                "close": 1,
                "pre_close": 1,
            },
        )
    )


def run_once(
    repo: MarketBreadthIntradayRepository,
    *,
    dry_run: bool = False,
    ignore_session: bool = False,
    min_stocks: int = DEFAULT_MIN_STOCKS,
    verbose: bool = False,
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Aggregate the current snapshot once. Returns a small status dict."""
    if not ignore_session and not _in_session(now):
        return {"status": "outside_session"}

    latest = repo.realtime_db["volume_price_realtime_latest"]
    head = latest.find_one(
        {},
        {"_id": 0, "snapshot_time": 1, "trade_date": 1},
        sort=[("trade_date", -1), ("snapshot_time", -1)],
    )
    if not head or not head.get("snapshot_time"):
        return {"status": "no_snapshot"}

    snapshot_time = str(head["snapshot_time"])
    trade_date = str(head.get("trade_date") or snapshot_time[:8])

    if repo.has_snapshot(trade_date, snapshot_time):
        return {"status": "duplicate", "trade_date": trade_date, "snapshot_time": snapshot_time}

    rows = _load_snapshot_rows(latest, trade_date, snapshot_time)
    if len(rows) < min_stocks:
        logger.warning(
            "Skipping breadth snapshot %s: only %d raw stocks (min %d) — bridge likely mid-refresh",
            snapshot_time,
            len(rows),
            min_stocks,
        )
        return {
            "status": "low_coverage",
            "trade_date": trade_date,
            "snapshot_time": snapshot_time,
            "total_raw": len(rows),
        }

    warnings: List[str] = []
    breadth = compute_realtime_breadth(
        rows,
        _load_stock_info(repo.data_db),
        trade_date,
        _load_trade_calendar(repo.data_db, trade_date),
        exclude_ipo_trading_days=int(BREADTH_THRESHOLDS["breadth_exclude_ipo_trading_days"]),
        warnings=warnings,
    )
    if breadth["total_normal"] < min_stocks:
        logger.warning(
            "Skipping breadth snapshot %s: normal universe only %d stocks (min %d)",
            snapshot_time,
            breadth["total_normal"],
            min_stocks,
        )
        return {
            "status": "low_universe_coverage",
            "trade_date": trade_date,
            "snapshot_time": snapshot_time,
            **breadth,
        }

    doc: Dict[str, Any] = {
        "trade_date": trade_date,
        "snapshot_time": snapshot_time,
        "schema_version": SCHEMA_VERSION,
        "source": "miniqmt",
        "caliber": CALIBER,
        "total_raw": breadth["total_raw"],
        "total_normal": breadth["total_normal"],
        "advances": breadth["advances"],
        "declines": breadth["declines"],
        "unchanged": breadth["unchanged"],
    }
    if warnings:
        doc["warnings"] = warnings[:10]

    if verbose:
        logger.info(
            "%s normal=%d adv=%d dec=%d flat=%d raw=%d",
            snapshot_time,
            doc["total_normal"],
            doc["advances"],
            doc["declines"],
            doc["unchanged"],
            doc["total_raw"],
        )
    if not dry_run:
        repo.upsert_snapshot(doc)
    return {
        "status": "computed_dry_run" if dry_run else "written",
        "trade_date": trade_date,
        "snapshot_time": snapshot_time,
        "total_normal": doc["total_normal"],
        "advances": doc["advances"],
        "declines": doc["declines"],
        "unchanged": doc["unchanged"],
        "total_raw": doc["total_raw"],
    }


def main() -> None:
    args = parse_args()
    settings = get_settings()
    repo = MarketBreadthIntradayRepository(
        settings.mongo_uri,
        settings.data_db,
        settings.realtime_db,
        ensure_indexes=not args.dry_run,
    )

    if not args.loop:
        result = run_once(
            repo,
            dry_run=args.dry_run,
            ignore_session=args.ignore_session,
            min_stocks=args.min_stocks,
            verbose=args.verbose,
        )
        logger.info("run_market_breadth_intraday: %s", result)
        return

    logger.info("market breadth intraday loop started (interval=%ss)", args.interval)
    while True:
        try:
            result = run_once(
                repo,
                dry_run=args.dry_run,
                ignore_session=args.ignore_session,
                min_stocks=args.min_stocks,
                verbose=args.verbose,
            )
            if result["status"] not in ("duplicate", "outside_session"):
                logger.info("market breadth intraday: %s", result)
        except Exception as exc:  # keep the loop alive across transient Mongo errors
            logger.error("market breadth intraday iteration failed: %s", exc)
        time.sleep(max(5.0, args.interval))


if __name__ == "__main__":
    main()
