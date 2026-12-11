"""Enqueue a ``sentiment_board_narrative`` task from the sentiment board data.

Reads ``quant_data.stock_comment_daily`` / ``sentiment_docs_raw``, builds a
compact payload (summary / top / divergence / keywords / news / previous-day
summary) and inserts one task into ``finance.analysis_tasks``.  quantAnalyzer
consumes it and writes ``quant_analyzer.sentiment_board_narrative``.

Usage::

    python -m quant_data_engine.tasks.run_sentiment_narrative
    python -m quant_data_engine.tasks.run_sentiment_narrative --date 20261211
    python -m quant_data_engine.tasks.run_sentiment_narrative --force
    python -m quant_data_engine.tasks.run_sentiment_narrative --dry-run
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import datetime
from typing import Any, Dict, List, Optional

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from pymongo import MongoClient

from quant_data_engine.config.settings import get_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

TASK_TYPE = "sentiment_board_narrative"
COMMENT_COLLECTION = "stock_comment_daily"
DOCS_COLLECTION = "sentiment_docs_raw"

KEYWORDS = [
    "涨停", "跌停", "央行", "降息", "降准", "政策", "并购", "重组",
    "回购", "减持", "增持", "业绩", "关税", "美联储", "AI", "算力",
    "机器人", "新能源", "医药", "白酒", "半导体", "军工", "地产",
]


def _num(value: Any) -> Optional[float]:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    return None


def _quantile(values: List[float], q: float) -> Optional[float]:
    if not values:
        return None
    vals = sorted(values)
    if len(vals) == 1:
        return vals[0]
    pos = (len(vals) - 1) * q
    lo = int(pos)
    hi = min(lo + 1, len(vals) - 1)
    frac = pos - lo
    return vals[lo] * (1 - frac) + vals[hi] * frac


def _summary(docs: List[Dict[str, Any]]) -> Dict[str, Any]:
    pct = [x for d in docs if (x := _num(d.get("pct_chg"))) is not None]
    attn = [x for d in docs if (x := _num(d.get("attention_index"))) is not None]
    inst = [x for d in docs if (x := _num(d.get("inst_participation"))) is not None]
    up = sum(1 for x in pct if x > 0)
    down = sum(1 for x in pct if x < 0)
    return {
        "total": len(docs),
        "up": up,
        "down": down,
        "flat": len(docs) - up - down,
        "median_pct_chg": _quantile(pct, 0.5),
        "attention_p80": _quantile(attn, 0.8),
        "inst_p20": _quantile(inst, 0.2),
    }


def _pick(doc: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "ts_code": doc.get("ts_code"),
        "name": doc.get("name"),
        "attention_index": doc.get("attention_index"),
        "inst_participation": doc.get("inst_participation"),
        "pct_chg": doc.get("pct_chg"),
        "turnover_rate": doc.get("turnover_rate"),
        "composite_score": doc.get("composite_score"),
        "rank": doc.get("rank"),
        "rank_change_raw": doc.get("rank_change_raw"),
    }


def _keyword_counts(news: List[Dict[str, Any]]) -> Dict[str, int]:
    counts: Dict[str, int] = {}
    for doc in news:
        text = f"{doc.get('title') or ''} {doc.get('content') or ''}"
        for kw in KEYWORDS:
            if kw.lower() in text.lower():
                counts[kw] = counts.get(kw, 0) + 1
    return dict(sorted(counts.items(), key=lambda kv: kv[1], reverse=True))


def resolve_date(comment_col, requested: str = "") -> str:
    if requested:
        return requested.strip()
    row = comment_col.find_one({}, {"trade_date": 1}, sort=[("trade_date", -1)])
    return str((row or {}).get("trade_date") or "")


def build_payload(data_db, trade_date: str) -> Optional[Dict[str, Any]]:
    comment = data_db[COMMENT_COLLECTION]
    docs = list(comment.find({"trade_date": trade_date}, {"_id": 0}))
    if not docs:
        logger.warning("no stock_comment_daily rows for %s", trade_date)
        return None

    summary = _summary(docs)
    attn_key = lambda d: _num(d.get("attention_index")) or -1.0  # noqa: E731
    top = sorted(docs, key=attn_key, reverse=True)[:20]
    top_pct = [_num(d.get("pct_chg")) for d in top]
    top_up = sum(1 for x in top_pct if x is not None and x > 0)
    top_down = sum(1 for x in top_pct if x is not None and x < 0)
    top_flat = len(top) - top_up - top_down

    divergence: List[Dict[str, Any]] = []
    if summary.get("attention_p80") is not None and summary.get("inst_p20") is not None:
        divergence = [
            d for d in docs
            if (_num(d.get("attention_index")) or -1) >= summary["attention_p80"]
            and (_num(d.get("inst_participation")) or 1) <= summary["inst_p20"]
        ]
        divergence.sort(key=attn_key, reverse=True)
        divergence = divergence[:10]

    # Previous day: same collection, nearest earlier trade_date.
    prev_row = comment.find_one(
        {"trade_date": {"$lt": trade_date}},
        {"trade_date": 1},
        sort=[("trade_date", -1)],
    )
    prev_date = (prev_row or {}).get("trade_date")
    prev_summary = None
    if prev_date:
        prev_docs = list(comment.find({"trade_date": prev_date}, {"_id": 0}))
        if prev_docs:
            prev_summary = {
                "trade_date": prev_date,
                **_summary(prev_docs),
            }

    news_docs = list(
        data_db[DOCS_COLLECTION]
        .find({"trade_date": trade_date}, {"_id": 0})
        .sort("published_at", -1)
        .limit(20)
    )
    news = [
        {
            "title": d.get("title"),
            "source": d.get("news_source") or d.get("source"),
            "pub_time_bj": d.get("pub_time_bj"),
            "ts_code": d.get("ts_code"),
        }
        for d in news_docs[:10]
    ]
    keywords = _keyword_counts(news_docs)

    return {
        "trade_date": trade_date,
        "summary": summary,
        "top_summary": {"up": top_up, "down": top_down, "flat": top_flat},
        "divergence_count": len(divergence),
        "top": [_pick(d) for d in top],
        "divergence": [_pick(d) for d in divergence],
        "keywords": keywords,
        "news": news,
        "prev_summary": prev_summary,
        "payload_version": "v1",
    }


def enqueue_task(finance_db, trade_date: str, payload: Dict[str, Any], *, force: bool = False) -> Optional[str]:
    col = finance_db["analysis_tasks"]
    existing = col.find_one({
        "type": TASK_TYPE,
        "params.trade_date": trade_date,
        "status": {"$in": ["pending", "processing", "completed"]},
    })
    if existing and not force:
        logger.info(
            "%s already exists for %s (status=%s), skipping. Use --force to re-enqueue.",
            TASK_TYPE, trade_date, existing.get("status"),
        )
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
    logger.info("Enqueued %s task %s for %s", TASK_TYPE, task_id, trade_date)
    return task_id


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default="", help="Trade date YYYYMMDD (default: latest)")
    parser.add_argument("--force", action="store_true", help="Delete existing task and re-enqueue")
    parser.add_argument("--dry-run", action="store_true", help="Print payload only")
    args = parser.parse_args()

    settings = get_settings()
    client = MongoClient(settings.mongo_uri)
    data_db = client[settings.data_db]
    finance_db = client[settings.mongo_db]

    trade_date = resolve_date(data_db[COMMENT_COLLECTION], args.date)
    if not trade_date:
        logger.error("no stock_comment_daily data; run sentiment_demo first")
        client.close()
        return

    payload = build_payload(data_db, trade_date)
    if not payload:
        client.close()
        return

    if args.dry_run:
        print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
        client.close()
        return

    task_id = enqueue_task(finance_db, trade_date, payload, force=args.force)
    if task_id:
        print(f"✅ Enqueued task {task_id} for {trade_date}")
    else:
        print(f"⏭  Skipped — task already exists for {trade_date} (use --force to re-run)")
    client.close()


if __name__ == "__main__":
    main()
