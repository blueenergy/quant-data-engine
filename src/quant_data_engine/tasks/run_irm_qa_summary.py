"""Enqueue a daily IRM Q&A summary task for holdings/watchlist + Q&A Top20.

Builds a compact payload from ``quant_data.irm_qa`` and ``finance`` holdings /
watchlists, then inserts one ``irm_qa_summary`` task into
``finance.analysis_tasks``.  quantAnalyzer consumes it in one LLM call and
writes ``quant_analyzer.irm_qa_analysis``.

Usage::

    python -m quant_data_engine.tasks.run_irm_qa_summary
    python -m quant_data_engine.tasks.run_irm_qa_summary --date 20261211
    python -m quant_data_engine.tasks.run_irm_qa_summary --force
    python -m quant_data_engine.tasks.run_irm_qa_summary --dry-run
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Set

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from pymongo import MongoClient

from quant_data_engine.config.settings import get_settings
from quant_data_engine.sentiment.schema import to_ts_code

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

TASK_TYPE = "irm_qa_summary"
IRM_COLLECTION = "irm_qa"
WINDOW_DAYS = 7
MAX_STOCKS = 40
MAX_QA_PER_STOCK = 3
MAX_Q_CHARS = 300
MAX_A_CHARS = 600


def resolve_date(irm_col, requested: str = "") -> str:
    if requested:
        return requested.strip()
    row = irm_col.find_one({}, {"answer_date": 1}, sort=[("answer_date", -1)])
    return str((row or {}).get("answer_date") or "")


def _norm_code(value: Any) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    return raw if "." in raw else to_ts_code(raw)


def _holdings(finance_db) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for doc in finance_db["trader_positions"].find(
        {"qty": {"$gt": 0}},
        {"symbol": 1, "stock_name": 1},
    ):
        code = _norm_code(doc.get("symbol"))
        if code:
            out[code] = str(doc.get("stock_name") or "")
    return out


def _watchlist(finance_db) -> Set[str]:
    out: Set[str] = set()
    for doc in finance_db["user_watchlists"].find({}, {"symbols": 1}):
        for sym in doc.get("symbols") or []:
            code = _norm_code(sym)
            if code:
                out.add(code)
    return out


def _qa_top(irm_col, start_date: str, limit: int = 20) -> List[Dict[str, Any]]:
    return list(
        irm_col.aggregate([
            {"$match": {"answer_date": {"$gte": start_date}}},
            {"$group": {
                "_id": "$ts_code",
                "n": {"$sum": 1},
                "name": {"$first": "$name"},
            }},
            {"$sort": {"n": -1}},
            {"$limit": limit},
        ])
    )


def build_payload(data_db, finance_db, trade_date: str, *, max_stocks: int = MAX_STOCKS,
                  window_days: int = WINDOW_DAYS) -> Optional[Dict[str, Any]]:
    irm = data_db[IRM_COLLECTION]
    start = (datetime.strptime(trade_date, "%Y%m%d") - timedelta(days=window_days)).strftime("%Y%m%d")

    holdings = _holdings(finance_db)
    watchlist = _watchlist(finance_db)
    qa_top = _qa_top(irm, start, limit=20)
    qa_top_codes = {row["_id"] for row in qa_top}
    qa_top_names = {row["_id"]: row.get("name") for row in qa_top}

    candidates = set(holdings) | set(watchlist) | qa_top_codes
    counts: Dict[str, int] = {}
    if candidates:
        for row in irm.aggregate([
            {"$match": {"ts_code": {"$in": sorted(candidates)}, "answer_date": {"$gte": start}}},
            {"$group": {"_id": "$ts_code", "n": {"$sum": 1}}},
        ]):
            counts[row["_id"]] = int(row["n"])

    # Prioritise holdings with Q&A, then Q&A Top20 (market view), then
    # watchlist with Q&A.  Filtering by actual Q&A count before capping avoids
    # a large ETF/watchlist list crowding out the Top20.
    codes: List[str] = []
    for code in holdings:
        if counts.get(code, 0) > 0 and code not in codes:
            codes.append(code)
    for row in qa_top:
        code = row["_id"]
        if counts.get(code, 0) > 0 and code not in codes:
            codes.append(code)
    for code in sorted(watchlist):
        if counts.get(code, 0) > 0 and code not in codes:
            codes.append(code)
    codes = codes[:max_stocks]

    stocks: List[Dict[str, Any]] = []
    for code in codes:
        qa_count = counts.get(code, 0)
        if qa_count <= 0:
            continue
        qa_docs = list(
            irm.find(
                {"ts_code": code, "answer_date": {"$gte": start}},
                {"q": 1, "a": 1, "answer_date": 1, "pub_time": 1, "url": 1, "name": 1},
            ).sort("answer_date", -1).limit(MAX_QA_PER_STOCK)
        )
        name = holdings.get(code) or qa_top_names.get(code) or (qa_docs[0].get("name") if qa_docs else "")
        stocks.append({
            "ts_code": code,
            "name": name,
            "in_holdings": code in holdings,
            "in_watchlist": code in watchlist,
            "qa_top": code in qa_top_codes,
            "qa_count": qa_count,
            "qa": [
                {
                    "q": str(d.get("q") or "")[:MAX_Q_CHARS],
                    "a": str(d.get("a") or "")[:MAX_A_CHARS],
                    "answer_date": d.get("answer_date"),
                    "pub_time": d.get("pub_time"),
                    "url": d.get("url"),
                }
                for d in qa_docs
            ],
        })

    if not stocks:
        logger.warning("no Q&A stocks for %s (window %s)", trade_date, start)
        return None
    return {
        "trade_date": trade_date,
        "window_days": window_days,
        "window_start": start,
        "stock_count": len(stocks),
        "stocks": stocks,
    }


def enqueue_task(finance_db, trade_date: str, payload: Dict[str, Any], *, force: bool = False) -> Optional[str]:
    col = finance_db["analysis_tasks"]
    existing = col.find_one({
        "type": TASK_TYPE,
        "params.trade_date": trade_date,
        "status": {"$in": ["pending", "processing", "completed"]},
    })
    if existing and not force:
        logger.info("%s already exists for %s (status=%s), skipping", TASK_TYPE, trade_date, existing.get("status"))
        return None
    if existing and force:
        col.delete_many({"type": TASK_TYPE, "params.trade_date": trade_date})
        logger.info("Deleted existing tasks for %s (force mode)", trade_date)

    result = col.insert_one({
        "type": TASK_TYPE,
        "task_type": TASK_TYPE,
        "status": "pending",
        "priority": 10,
        "user_id": "system",
        "params": payload,
        "created_at": datetime.now(),
    })
    task_id = str(result.inserted_id)
    logger.info("Enqueued %s task %s for %s (%d stocks)", TASK_TYPE, task_id, trade_date, payload.get("stock_count", 0))
    return task_id


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default="", help="Trade date YYYYMMDD (default: latest answer_date)")
    parser.add_argument("--force", action="store_true", help="Delete existing task and re-enqueue")
    parser.add_argument("--dry-run", action="store_true", help="Print payload only")
    parser.add_argument("--max-stocks", type=int, default=MAX_STOCKS)
    parser.add_argument("--window-days", type=int, default=WINDOW_DAYS)
    args = parser.parse_args()

    settings = get_settings()
    client = MongoClient(settings.mongo_uri)
    data_db = client[settings.data_db]
    finance_db = client[settings.mongo_db]

    trade_date = resolve_date(data_db[IRM_COLLECTION], args.date)
    if not trade_date:
        logger.error("no irm_qa data; run run_irm_qa_sync first")
        client.close()
        return

    payload = build_payload(
        data_db, finance_db, trade_date,
        max_stocks=args.max_stocks, window_days=args.window_days,
    )
    if not payload:
        client.close()
        return

    if args.dry_run:
        print(json.dumps(payload, ensure_ascii=False, indent=2, default=str)[:20000])
        client.close()
        return

    task_id = enqueue_task(finance_db, trade_date, payload, force=args.force)
    if task_id:
        print(f"✅ Enqueued task {task_id} for {trade_date} ({payload['stock_count']} stocks)")
    else:
        print(f"⏭  Skipped — task already exists for {trade_date} (use --force to re-run)")
    client.close()


if __name__ == "__main__":
    main()
