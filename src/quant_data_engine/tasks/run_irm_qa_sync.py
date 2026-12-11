"""Incremental IRM Q&A sync (Shenzhen 互动易 + Shanghai e互动).

Writes ``quant_data.irm_qa`` with Tushare-compatible core fields and
source-specific extras.  Only answered Q&A is collected, matching Tushare's
``irm_qa_sh`` / ``irm_qa_sz`` payload.

Usage::

    python -m quant_data_engine.tasks.run_irm_qa_sync
    python -m quant_data_engine.tasks.run_irm_qa_sync --source cninfo
    python -m quant_data_engine.tasks.run_irm_qa_sync --lookback-days 3 --dry-run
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
from quant_data_engine.sentiment.adapters import irm_cninfo, irm_sse
from quant_data_engine.sentiment.alerts import build_failure_message, send_failure_alert
from quant_data_engine.sentiment.http import RateLimiter
from quant_data_engine.sentiment.schema import BJ_TZ, utc_now
from quant_data_engine.utils.ingestion_job import record_ingestion_run

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

JOB = "irm_qa_sync"
COLLECTION = "irm_qa"


def upsert_irm_qa(coll, rows: List[Dict[str, Any]]) -> int:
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
    coll.create_index([("ts_code", 1), ("trade_date", -1)])
    coll.create_index("trade_date")
    coll.create_index("answer_date")
    coll.create_index([("published_at", -1)])
    coll.create_index("sources")
    coll.create_index("source_ids.irm_cninfo")
    coll.create_index("source_ids.irm_sse")


def _collect(source: str, *, stop_before, args, rate_limiter: RateLimiter) -> List[Dict[str, Any]]:
    if source == "cninfo":
        return irm_cninfo.fetch_recent_qa(
            max_pages=args.max_pages_cninfo,
            stop_before=stop_before,
            rate_limiter=rate_limiter,
        )
    if source == "sse":
        return irm_sse.fetch_recent_qa(
            max_pages=args.max_pages_sse,
            stop_before=stop_before,
            rate_limiter=rate_limiter,
        )
    raise ValueError(f"unsupported source: {source}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Incremental IRM Q&A sync (Tushare-compatible)")
    parser.add_argument("--source", choices=["all", "cninfo", "sse"], default="all")
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=3,
        help="Fetch items updated in the last N days (default 3; covers weekends/reruns)",
    )
    parser.add_argument("--max-pages-cninfo", type=int, default=20)
    parser.add_argument("--max-pages-sse", type=int, default=120)
    parser.add_argument("--rate-limit", type=float, default=1.0, help="Requests per second (default 1)")
    parser.add_argument("--dry-run", action="store_true", help="Fetch/parse but do not write")
    parser.add_argument("--no-alert", action="store_true", help="Skip failure alert")
    args = parser.parse_args()

    now_bj = datetime.now(BJ_TZ)
    today = now_bj.strftime("%Y%m%d")
    stop_before = (now_bj - timedelta(days=max(0, args.lookback_days))).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    sources = [args.source] if args.source != "all" else ["cninfo", "sse"]
    rate_limiter = RateLimiter(args.rate_limit)

    settings = get_settings()
    client = MongoClient(settings.mongo_uri)
    coll = client[settings.data_db][COLLECTION]
    if not args.dry_run:
        ensure_indexes(coll)

    total_rows = 0
    total_written = 0
    failures: List[str] = []
    counts: Dict[str, int] = {}

    for source in sources:
        try:
            rows = _collect(source, stop_before=stop_before, args=args, rate_limiter=rate_limiter)
        except Exception as exc:  # noqa: BLE001 - one source must not block the other
            logger.error("irm_qa source=%s failed: %s", source, exc, exc_info=True)
            failures.append(f"{source}: {exc}")
            continue

        counts[source] = len(rows)
        total_rows += len(rows)
        if args.dry_run:
            for row in rows[:2]:
                logger.info(
                    "[dry-run] %s %s %s %s q=%s",
                    source,
                    row.get("ts_code"),
                    row.get("trade_date"),
                    row.get("pub_time"),
                    str(row.get("q"))[:80],
                )
        else:
            total_written += upsert_irm_qa(coll, rows)
        logger.info("irm_qa source=%s rows=%d", source, len(rows))

    logger.info(
        "irm_qa sync: rows=%d written=%d failures=%d counts=%s",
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
                today,
                status=status,
                error="; ".join(failures)[:500] or None,
                records_changed=total_written,
                sources=sources,
                counts=counts,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("record_ingestion_run failed: %s", exc)

        if failures and not args.no_alert:
            alert_status = send_failure_alert(
                build_failure_message(
                    job=JOB,
                    date=today,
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
