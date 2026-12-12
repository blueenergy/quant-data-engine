"""Calendar health counters for market_events.

Every failure mode this pipeline has actually hit gets a number here, so a
broken calendar shows up in the job status instead of waiting for someone to
notice a phantom ★4 event:

- scheduled_but_past   state machine leak — an event whose time passed but is
                        still advertised as upcoming
- unreachable_keys     a *upcoming* row whose stored key no longer matches the
                        v2 formula, so the next sync will insert a duplicate
                        (past rows are excluded: retention removes them)
- duplicate_title_groups  two live rows for the same date/region/title
- outcome_untouched    happened events whose outcome_news was never evaluated
- orphan_pending       rows the sweep has counted but not yet retired
- placeholder_rows     rows whose date is still a forecast ("（预计12月上旬召开）")
- synthetic_time_rows  rows carrying the source's default clock time (12:02/00:00)
"""

from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

from quant_data_engine.market_events.identity import (
    build_identity_key,
    event_date_utc8,
    normalize_title,
)
from quant_data_engine.market_events.normalizer import (
    has_synthetic_time,
    is_placeholder_title,
)

_SH_TZ = ZoneInfo("Asia/Shanghai")
_MAX_EVENTS = 5000
_SAMPLE_LIMIT = 3


def _utc(value: Any) -> Optional[datetime]:
    if not isinstance(value, datetime):
        return None
    return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


def expected_v2_key(event: Dict[str, Any]) -> Optional[str]:
    """The key this event should carry under the v2 formula, from stored fields.

    Returns None when the row has no calendar identity yet (e.g. a corporate
    row missing symbol/subtype) — those rows are not judged unreachable.
    """
    et = _utc(event.get("event_time"))
    if et is None:
        return None
    ed = event_date_utc8(et)
    sources = {str(s.get("name") or "") for s in event.get("sources") or [] if s.get("name")}
    row_ids = event.get("source_row_ids") or {}

    ws_ids = [str(x) for x in (row_ids.get("wallstreetcn") or []) if str(x)]
    if "wallstreetcn" in sources and ws_ids:
        return f"v2:wallstreetcn:{ws_ids[0]}"

    key = str(event.get("identity_key") or "")
    if "seed" in sources:
        if key.startswith("v2:seed:"):
            return key
        if key.startswith("seed|"):
            return build_identity_key(kind="seed", seed_id=key.split("|", 1)[1])
        return None

    region = str(event.get("region") or "")
    if event.get("symbol") and event.get("event_subtype"):
        return build_identity_key(
            kind="corporate",
            region=region,
            symbol=event.get("symbol"),
            event_subtype=event.get("event_subtype"),
            event_date=ed,
        )
    if str(event.get("category") or "") == "aggregate" and event.get("event_subtype"):
        return build_identity_key(
            kind="aggregate",
            region=region,
            event_subtype=event.get("event_subtype"),
            event_date=ed,
        )
    return build_identity_key(
        kind="macro",
        region=region,
        title=str(event.get("title") or ""),
        event_date=ed,
    )


def _sample(event: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "title": event.get("title"),
        "event_time": _iso(event.get("event_time")),
        "status": event.get("status"),
        "identity_key": event.get("identity_key"),
    }


def _iso(value: Any) -> Optional[str]:
    et = _utc(value)
    return et.astimezone(timezone.utc).isoformat() if et else None


def build_health_counters(
    db: Any,
    *,
    window_days: int = 14,
    now: Optional[datetime] = None,
    sample_limit: int = _SAMPLE_LIMIT,
) -> Dict[str, Any]:
    """Read-only health snapshot over the events still inside the window."""
    now = now or datetime.now(timezone.utc)
    cutoff = now - timedelta(days=max(1, int(window_days)))
    col = db["market_events"]
    events = list(col.find({"event_time": {"$gte": cutoff}}).limit(_MAX_EVENTS))
    live = [e for e in events if str(e.get("status") or "") != "cancelled"]

    scheduled_past: List[Dict[str, Any]] = []
    unreachable: List[Dict[str, Any]] = []
    untouched: List[Dict[str, Any]] = []
    for event in live:
        et = _utc(event.get("event_time"))
        status = str(event.get("status") or "")
        if status == "scheduled" and et is not None and et < now:
            scheduled_past.append(event)
        # Only upcoming rows matter: a past row on a stale key is already
        # scheduled for retention deletion and cannot spawn a duplicate.
        expected = expected_v2_key(event)
        if expected is not None and expected != event.get("identity_key") and et is not None and et >= now:
            unreachable.append(event)
        if status == "happened" and not event.get("outcome_match_status"):
            untouched.append(event)

    groups: Counter = Counter()
    for event in live:
        et = _utc(event.get("event_time"))
        if et is None:
            continue
        groups[
            (
                et.astimezone(_SH_TZ).strftime("%Y-%m-%d"),
                str(event.get("region") or ""),
                normalize_title(str(event.get("title") or "")),
            )
        ] += 1
    duplicate_groups = {k: v for k, v in groups.items() if v > 1}

    orphan_pending = [
        e for e in events if int(e.get("orphan_absent_cycles") or 0) > 0
    ]
    # Computed from the stored title/time rather than the persisted flags:
    # the flags only exist on rows a sync has touched, and most of the
    # calendar predates them.
    placeholder_rows = [
        e for e in live if e.get("is_placeholder") or is_placeholder_title(str(e.get("title") or ""))
    ]
    synthetic_time_rows = [
        e
        for e in live
        if e.get("time_is_default") or has_synthetic_time(_utc(e.get("event_time")))
    ]

    counters = {
        "scheduled_but_past": len(scheduled_past),
        "unreachable_keys": len(unreachable),
        "duplicate_title_groups": len(duplicate_groups),
        "outcome_untouched": len(untouched),
        "orphan_pending": len(orphan_pending),
        "placeholder_rows": len(placeholder_rows),
        "synthetic_time_rows": len(synthetic_time_rows),
    }

    return {
        "window_days": window_days,
        "events": len(events),
        "live_events": len(live),
        **counters,
        "ok": all(value == 0 for value in counters.values()),
        "samples": {
            "scheduled_but_past": [_sample(e) for e in scheduled_past[:sample_limit]],
            "unreachable_keys": [_sample(e) for e in unreachable[:sample_limit]],
            "outcome_untouched": [_sample(e) for e in untouched[:sample_limit]],
            "duplicate_title_groups": [
                {"date": k[0], "region": k[1], "title": k[2][:40], "count": v}
                for k, v in list(duplicate_groups.items())[:sample_limit]
            ],
            "placeholder_rows": [_sample(e) for e in placeholder_rows[:sample_limit]],
            "synthetic_time_rows": [_sample(e) for e in synthetic_time_rows[:sample_limit]],
        },
    }
