"""Orchestrate market event sync cycle."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set
from zoneinfo import ZoneInfo

from pymongo import MongoClient

from quant_data_engine.market_events.adapters import (
    fetch_cn_gsrl,
    fetch_cn_report,
    fetch_cn_unlock,
    fetch_futures_listings,
    fetch_macro_baidu_with_status,
    fetch_macro_ws_with_status,
    fetch_seed_events,
)
from quant_data_engine.market_events.adapters.macro import date_range_yyyymmdd
from quant_data_engine.market_events.filters import MarketEventsFilterConfig
from quant_data_engine.market_events.health import build_health_counters
from quant_data_engine.market_events.normalizer import apply_status_rules, build_document, merge_documents
from quant_data_engine.market_events.repository import (
    cleanup_old_events,
    get_collection,
    get_tombstone_collection,
    mark_past_events_happened,
    sweep_orphan_events,
    upsert_events,
)
from quant_data_engine.market_events.news_store import get_news_collection
from quant_data_engine.market_events.related_news import attach_related_news

logger = logging.getLogger(__name__)


def run_sync_cycle(
    client: MongoClient,
    db_name: str,
    *,
    cfg: Optional[MarketEventsFilterConfig] = None,
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    cfg = cfg or MarketEventsFilterConfig.from_yaml()
    now = now or datetime.now(timezone.utc)
    sh_now = now.astimezone(ZoneInfo("Asia/Shanghai"))
    lookback = max(0, int(cfg.lookback_days))
    window_start = now - timedelta(days=lookback)
    window_end = now + timedelta(days=cfg.lookahead_days)

    day0 = sh_now.replace(hour=0, minute=0, second=0, microsecond=0)
    dates = date_range_yyyymmdd(day0, cfg.lookahead_days, back_days=lookback)

    raw_events: List[Dict[str, Any]] = []
    ws_result = fetch_macro_ws_with_status(dates)
    baidu_result = fetch_macro_baidu_with_status(dates)
    raw_events.extend(ws_result.rows)
    raw_events.extend(baidu_result.rows)
    raw_events.extend(fetch_cn_report(cfg, window_start, window_end))
    raw_events.extend(fetch_cn_unlock(cfg, window_start, window_end))
    raw_events.extend(fetch_cn_gsrl(cfg, dates))
    try:
        raw_events.extend(
            fetch_futures_listings(lookahead_days=cfg.lookahead_days, now=now)
        )
    except Exception as exc:
        logger.warning("[MarketEventsSync] futures listing adapter failed: %s", exc)
    raw_events.extend(fetch_seed_events())

    docs: List[Dict[str, Any]] = []
    for raw in raw_events:
        doc = build_document(raw, cfg)
        if doc:
            docs.append(apply_status_rules(doc, now))

    merged = merge_documents(docs)
    col = get_collection(client, db_name)
    upserted = upsert_events(col, merged)
    status_flipped = mark_past_events_happened(col, now)

    sweep_stats: Dict[str, int] = {}
    if cfg.orphan_sweep_enabled:
        # Only judge a source when every requested day was fetched: a failed
        # fetch means "we could not look", not "upstream removed the row".
        row_ids: Dict[str, Set[str]] = {}
        if ws_result.complete:
            row_ids["wallstreetcn"] = ws_result.row_ids.get("wallstreetcn", set())
        if baidu_result.complete:
            row_ids["baidu"] = baidu_result.row_ids.get("baidu", set())
        sweep_stats = sweep_orphan_events(
            col,
            row_ids_by_source=row_ids,
            sweep_sources=cfg.orphan_sweep_sources,
            min_absent_cycles=cfg.orphan_sweep_absent_cycles,
            window_start=window_start,
            window_end=window_end,
            now=now,
        )

    deleted = cleanup_old_events(
        col,
        cfg.retention_days,
        now,
        tombstone_col=get_tombstone_collection(client, db_name),
    )

    intl_doc = None
    try:
        intl_doc = client[db_name]["international_news_cache"].find_one({"_id": "latest"})
    except Exception:
        pass
    domestic_fetcher = None
    try:
        from quant_data_engine.market_events.domestic_news_pool import fetch_domestic_news_grouped

        domestic_fetcher = fetch_domestic_news_grouped
    except Exception:
        domestic_fetcher = None
    news_store_col = get_news_collection(client, db_name)
    related_updated = attach_related_news(
        col,
        international_news_doc=intl_doc,
        domestic_news_fetcher=domestic_fetcher,
        news_store_col=news_store_col,
        # Re-running the outcome check is cheap and revalidates stored matches
        # against the current rules, so cover every event still inside the
        # retention window instead of just the sync lookback: legacy
        # misattachments older than 72h would otherwise survive until deletion.
        lookback_hours=max(72, cfg.retention_days * 24),
    )

    health: Dict[str, Any] = {}
    try:
        health = build_health_counters(
            client[db_name], window_days=cfg.retention_days, now=now
        )
    except Exception as exc:
        logger.warning("[MarketEventsSync] health counters failed: %s", exc)

    logger.info(
        "[MarketEventsSync] raw=%s merged=%s upserted=%s status_flipped=%s "
        "deleted_old=%s related_updated=%s lookback=%sd orphan_sweep=%s health=%s",
        len(raw_events),
        len(merged),
        upserted,
        status_flipped,
        deleted,
        related_updated,
        lookback,
        sweep_stats,
        {k: v for k, v in (health or {}).items() if k in (
            "scheduled_but_past", "unreachable_keys", "duplicate_title_groups",
            "outcome_untouched", "orphan_pending", "placeholder_rows",
            "synthetic_time_rows", "ok",
        )},
    )
    return {
        "raw_count": len(raw_events),
        "merged_count": len(merged),
        "upserted": upserted,
        "status_flipped": status_flipped,
        "deleted_old": deleted,
        "related_updated": related_updated,
        "lookback_days": lookback,
        "orphan_sweep": sweep_stats,
        "health": health,
    }
