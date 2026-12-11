"""CNINFO announcement sync into ``quant_data.announcements``.

This is the Tushare ``anns_d``-compatible raw layer: ``ann_date, ts_code,
name, title, url, rec_time`` plus source-specific extras.  It is deliberately
separate from ``corporate_announcements`` (the East Money event/alert layer),
so the live alert pipeline is not disturbed while the new collection proves
itself.

Usage::

    python -m quant_data_engine.tasks.run_cninfo_announcement_sync
    python -m quant_data_engine.tasks.run_cninfo_announcement_sync --days 3
    python -m quant_data_engine.tasks.run_cninfo_announcement_sync --date 20261211 --dry-run
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime, timedelta
from typing import Any, Dict, List

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from pymongo import MongoClient

from quant_data_engine.config.settings import get_settings
from quant_data_engine.sentiment.adapters import cninfo_announcement
from quant_data_engine.sentiment.alerts import build_failure_message, send_failure_alert
from quant_data_engine.sentiment.http import RateLimiter
from quant_data_engine.sentiment.schema import BJ_TZ, utc_now
from quant_data_engine.utils.ingestion_job import record_ingestion_run

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

JOB = "cninfo_announcement_sync"
COLLECTION = "announcements"


def upsert_announcements(coll, rows: List[Dict[str, Any]]) -> int:
    """Idempotent upsert keyed by content hash; merge sources without duplicates."""
    if not rows:
        return 0

    deduped: Dict[str, Dict[str, Any]] = {}
    for row in rows:
        key = str(row.get("dedup_key") or "")
        if key:
            deduped[key] = row
    if not deduped:
        return 0

    now = utc_now()
    changed = 0
    for row in deduped.values():
        source = str(row.get("source") or "")
        source_id = str(row.get("source_id") or "")
        body = {
            key: value
            for key, value in row.items()
            if key not in {"source", "source_id", "first_seen_at", "last_seen_at", "updated_at"}
        }
        body["last_seen_at"] = now
        body["updated_at"] = now
        if source and source_id:
            body[f"source_ids.{source}"] = source_id

        result = coll.update_one(
            {"dedup_key": row["dedup_key"]},
            {
                "$set": body,
                "$setOnInsert": {
                    "first_seen_at": now,
                    "source": source,
                    "source_id": source_id,
                },
                "$addToSet": {"sources": source},
            },
            upsert=True,
        )
        changed += int(result.upserted_id is not None) + int(result.modified_count)

    return changed


def ensure_indexes(coll) -> None:
    coll.create_index("dedup_key", unique=True)
    coll.create_index([("ts_code", 1), ("ann_date", -1)])
    coll.create_index("ann_date")
    coll.create_index("announcement_type_code")
    coll.create_index("sources")
    coll.create_index("source_ids.cninfo")


def resolve_dates(args) -> List[str]:
    today = datetime.now(BJ_TZ)
    if args.date:
        return [args.date.replace("-", "")]
    days = max(1, int(args.days))
    return sorted(
        (today - timedelta(days=i)).strftime("%Y%m%d") for i in range(days)
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="CNINFO announcement sync (Tushare anns_d-compatible)")
    parser.add_argument("--date", help="Single date YYYYMMDD (default: today, Asia/Shanghai)")
    parser.add_argument("--days", type=int, default=1, help="Backfill N calendar days incl. today")
    parser.add_argument("--columns", default="szse", help="Comma-separated: sse,szse (full-market ignores column)")
    parser.add_argument("--max-pages", type=int, default=100, help="Max pages per exchange")
    parser.add_argument("--rate-limit", type=float, default=1.0, help="Requests per second (default 1)")
    parser.add_argument("--dry-run", action="store_true", help="Fetch/parse but do not write")
    parser.add_argument("--no-alert", action="store_true", help="Skip failure alert")
    args = parser.parse_args()

    dates = resolve_dates(args)
    columns = [col.strip() for col in args.columns.split(",") if col.strip()]
    logger.info("cninfo announcement sync dates=%s columns=%s", dates, columns)

    settings = get_settings()
    client = MongoClient(settings.mongo_uri)
    coll = client[settings.data_db][COLLECTION]
    if not args.dry_run:
        ensure_indexes(coll)

    rate_limiter = RateLimiter(args.rate_limit)
    total_rows = 0
    total_written = 0
    failures: List[str] = []
    counts: Dict[str, int] = {}

    for date in dates:
        try:
            ymd = date.replace("-", "")
            rows = cninfo_announcement.fetch_announcements(
                start_date=ymd,
                end_date=ymd,
                columns=columns,
                max_pages=args.max_pages,
                rate_limiter=rate_limiter,
            )
        except Exception as exc:  # noqa: BLE001
            logger.error("cninfo fetch %s failed: %s", date, exc, exc_info=True)
            failures.append(f"{date}: {exc}")
            continue

        counts[date] = len(rows)
        total_rows += len(rows)
        if args.dry_run:
            for row in rows[:2]:
                logger.info(
                    "[dry-run] %s %s %s %s",
                    row.get("ts_code"),
                    row.get("ann_date"),
                    row.get("title")[:60],
                    row.get("url")[:80],
                )
        else:
            total_written += upsert_announcements(coll, rows)
        logger.info("%s announcements=%d", date, len(rows))

    logger.info(
        "cninfo announcement sync: rows=%d written=%d failures=%d counts=%s",
        total_rows,
        total_written,
        len(failures),
        counts,
    )

    if not args.dry_run:
        status = "failed" if failures else "complete"
        try:
            record_ingestion_run(
                settings,
                JOB,
                dates[-1],
                status=status,
                error="; ".join(failures)[:500] or None,
                records_changed=total_written,
                columns=columns,
                counts=counts,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("record_ingestion_run failed: %s", exc)

        if failures and not args.no_alert:
            alert_status = send_failure_alert(
                build_failure_message(
                    job=JOB,
                    date=dates[-1],
                    failures=failures,
                    counts=counts,
                    rows=total_rows,
                )
            )
            if alert_status:
                logger.warning("failure alert not sent: %s", alert_status)

    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
