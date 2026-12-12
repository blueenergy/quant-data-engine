"""Daily gap report: CNINFO raw announcements vs Eastmoney event layer.

Read-only. For each date, compares ``quant_data.announcements`` and
``quant_data.corporate_announcements`` on ``(ts_code, title_norm)`` and writes
one doc per date to ``quant_data.corporate_event_gap_daily``:

    raw_count, event_count, overlap, raw_only, event_only, match_rate,
    raw_only_samples, event_only_samples

This is the "don't merge blindly" monitor: it tells us whether the event layer
misses material announcements, without creating a unified collection.

Usage::

    python -m quant_data_engine.tasks.run_corporate_event_gap_report
    python -m quant_data_engine.tasks.run_corporate_event_gap_report --days 7
    python -m quant_data_engine.tasks.run_corporate_event_gap_report --date 20261211
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Set, Tuple

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from pymongo import MongoClient

from quant_data_engine.config.settings import get_settings
from quant_data_engine.utils.ingestion_job import record_ingestion_run

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

JOB = "corporate_event_gap_report"
COLLECTION = "corporate_event_gap_daily"
RAW_COLLECTION = "announcements"
EVENT_COLLECTION = "corporate_announcements"


def _keys(docs: List[Dict[str, Any]]) -> Set[Tuple[str, str]]:
    out: Set[Tuple[str, str]] = set()
    for doc in docs:
        ts_code = str(doc.get("ts_code") or "").strip()
        title_norm = str(doc.get("title_norm") or "").strip()
        if ts_code and title_norm:
            out.add((ts_code, title_norm))
    return out


def _samples(docs: List[Dict[str, Any]], keys: Set[Tuple[str, str]], limit: int = 10) -> List[Dict[str, str]]:
    out: List[Dict[str, str]] = []
    for doc in docs:
        key = (str(doc.get("ts_code") or "").strip(), str(doc.get("title_norm") or "").strip())
        if key in keys:
            out.append({
                "ts_code": key[0],
                "title": str(doc.get("title") or "")[:120],
                "ann_date": str(doc.get("ann_date") or ""),
            })
        if len(out) >= limit:
            break
    return out


def gap_for_date(data_db, date: str) -> Optional[Dict[str, Any]]:
    raw_docs = list(data_db[RAW_COLLECTION].find(
        {"ann_date": date},
        {"_id": 0, "ts_code": 1, "ann_date": 1, "title": 1, "title_norm": 1},
    ))
    event_docs = list(data_db[EVENT_COLLECTION].find(
        {"ann_date": date},
        {"_id": 0, "ts_code": 1, "ann_date": 1, "title": 1, "title_norm": 1},
    ))
    if not raw_docs and not event_docs:
        return None

    raw_keys = _keys(raw_docs)
    event_keys = _keys(event_docs)
    overlap = raw_keys & event_keys
    raw_only = raw_keys - event_keys
    event_only = event_keys - raw_keys
    match_rate = round(len(overlap) / len(raw_keys), 4) if raw_keys else 0.0
    return {
        "date": date,
        "raw_count": len(raw_docs),
        "event_count": len(event_docs),
        "overlap": len(overlap),
        "raw_only": len(raw_only),
        "event_only": len(event_only),
        "match_rate": match_rate,
        "raw_only_samples": _samples(raw_docs, raw_only),
        "event_only_samples": _samples(event_docs, event_only),
        "generated_at": datetime.now(),
    }


def resolve_dates(days: int, date: str = "") -> List[str]:
    if date:
        return [date.strip()]
    today = datetime.now()
    return [(today - timedelta(days=offset)).strftime("%Y%m%d") for offset in range(max(1, days))]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default="", help="Single date YYYYMMDD")
    parser.add_argument("--days", type=int, default=7, help="Look back N calendar days")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    settings = get_settings()
    client = MongoClient(settings.mongo_uri)
    data_db = client[settings.data_db]
    coll = data_db[COLLECTION]

    dates = resolve_dates(args.days, args.date)
    written = 0
    for date in dates:
        report = gap_for_date(data_db, date)
        if not report:
            logger.info("%s: no announcements", date)
            continue
        logger.info(
            "%s raw=%d event=%d overlap=%d raw_only=%d event_only=%d match=%.1f%%",
            date, report["raw_count"], report["event_count"], report["overlap"],
            report["raw_only"], report["event_only"], report["match_rate"] * 100,
        )
        if not args.dry_run:
            coll.update_one({"date": date}, {"$set": report}, upsert=True)
            written += 1

    if not args.dry_run:
        coll.create_index("date", unique=True)
        try:
            record_ingestion_run(
                settings,
                JOB,
                dates[-1],
                status="complete",
                records_changed=written,
                dates=dates,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("record_ingestion_run failed: %s", exc)
    logger.info("gap report written=%d dates=%d", written, len(dates))
    client.close()


if __name__ == "__main__":
    main()
