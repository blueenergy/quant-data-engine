"""Read-only audit for market event outcome news coverage."""

from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from pymongo import MongoClient

from quant_data_engine import get_settings
from quant_data_engine.market_events.health import build_health_counters


def _iso(value: Any) -> Optional[str]:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat()
    return str(value) if value not in (None, "") else None


def _event_sample(event: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "identity_key": event.get("identity_key"),
        "title": event.get("title"),
        "event_time": _iso(event.get("event_time")),
        "category": event.get("category"),
        "importance": event.get("importance"),
        "metric_code": event.get("metric_code"),
        "ref_period": event.get("ref_period"),
        "outcome_match_status": event.get("outcome_match_status"),
        "outcome_attempt_count": event.get("outcome_attempt_count"),
        "outcome_last_attempt_at": _iso(event.get("outcome_last_attempt_at")),
        "outcome_count": len(event.get("outcome_news") or []),
        "outcome_titles": [
            item.get("title")
            for item in (event.get("outcome_news") or [])[:3]
            if isinstance(item, dict) and item.get("title")
        ],
    }


def build_audit_report(
    db: Any,
    *,
    days: int = 1,
    event_window_days: int = 3,
    health_window_days: int = 14,
    sample_limit: int = 5,
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Build a read-only report; callers may use a real or mocked database."""
    now = now or datetime.now(timezone.utc)
    cutoff = now - timedelta(hours=max(1, days) * 24)
    event_cutoff = now - timedelta(hours=max(1, event_window_days) * 24)

    news_col = db["news_articles"]
    news_total = news_col.count_documents({})
    news_recent = news_col.count_documents({"published_at": {"$gte": cutoff}})
    sources = sorted(news_col.distinct("source"), key=lambda source: str(source or ""))
    source_counts = {
        source or "(empty)": {
            "total": news_col.count_documents({"source": source}),
            "recent": news_col.count_documents(
                {"source": source, "published_at": {"$gte": cutoff}}
            ),
        }
        for source in sources
    }
    oldest = news_col.find_one({}, sort=[("published_at", 1)])
    newest = news_col.find_one({}, sort=[("published_at", -1)])

    events = list(
        db["market_events"]
        .find({"event_time": {"$gte": event_cutoff}})
        .sort("event_time", 1)
        .limit(2000)
    )
    outcome_counts = Counter(
        event.get("outcome_match_status") or "untouched" for event in events
    )
    status_counts = Counter(event.get("status") or "unknown" for event in events)
    category_counts = Counter(event.get("category") or "unknown" for event in events)
    importance_counts = Counter(
        str(event.get("importance") or "unknown") for event in events
    )

    past_events = [
        event for event in events if (event.get("status") or "") == "happened"
    ]
    no_match_samples = [
        _event_sample(event)
        for event in reversed(past_events)
        if event.get("outcome_match_status") == "no_match"
    ][:sample_limit]
    matched_samples = [
        _event_sample(event)
        for event in reversed(past_events)
        if event.get("outcome_news")
    ][:sample_limit]

    return {
        "generated_at": _iso(now),
        "window": {
            "news_days": days,
            "event_days": event_window_days,
            "news_cutoff": _iso(cutoff),
            "event_cutoff": _iso(event_cutoff),
        },
        "news_articles": {
            "total": news_total,
            "recent": news_recent,
            "oldest_published_at": _iso((oldest or {}).get("published_at")),
            "newest_published_at": _iso((newest or {}).get("published_at")),
            "by_source": source_counts,
        },
        "market_events": {
            "total": len(events),
            "by_status": dict(status_counts),
            "by_category": dict(category_counts),
            "by_importance": dict(importance_counts),
            "by_outcome_status": dict(outcome_counts),
            "no_match_samples": no_match_samples,
            "matched_samples": matched_samples,
        },
        "health": build_health_counters(
            db, window_days=health_window_days, now=now, sample_limit=sample_limit
        ),
    }


def _print_human(report: Dict[str, Any]) -> None:
    news = report["news_articles"]
    print(f"generated_at={report['generated_at']}")
    print(
        "news_articles="
        f"{news['total']} recent={news['recent']} "
        f"oldest={news['oldest_published_at']} newest={news['newest_published_at']}"
    )
    for source, counts in news["by_source"].items():
        print(f"  source={source} total={counts['total']} recent={counts['recent']}")

    events = report["market_events"]
    print(f"market_events={events['total']}")
    print(f"  by_status={events['by_status']}")
    print(f"  by_outcome_status={events['by_outcome_status']}")
    print(f"  by_category={events['by_category']}")
    print(f"  by_importance={events['by_importance']}")

    print("no_match_samples:")
    for sample in events["no_match_samples"]:
        print(
            f"  - {sample['event_time']} [{sample['category']}] "
            f"{sample['title']} attempts={sample['outcome_attempt_count']}"
        )
    print("matched_samples:")
    for sample in events["matched_samples"]:
        print(
            f"  - {sample['event_time']} [{sample['category']}] "
            f"{sample['title']} -> {sample['outcome_titles']}"
        )


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Read-only audit for market event outcome news coverage"
    )
    parser.add_argument("--days", type=int, default=1, help="news ingress window")
    parser.add_argument(
        "--event-window-days",
        type=int,
        default=3,
        help="market_events lookback window",
    )
    parser.add_argument("--sample-limit", type=int, default=5)
    parser.add_argument("--json", action="store_true", help="print JSON")
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    settings = get_settings()
    client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=5000)
    try:
        report = build_audit_report(
            client[settings.data_db],
            days=args.days,
            event_window_days=args.event_window_days,
            sample_limit=args.sample_limit,
        )
    finally:
        client.close()

    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        _print_human(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
