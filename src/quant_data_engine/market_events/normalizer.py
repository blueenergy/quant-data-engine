"""Normalize raw adapter rows into Mongo-ready market event documents."""

from __future__ import annotations

import re
from copy import deepcopy
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

from quant_data_engine.market_events.filters import MarketEventsFilterConfig
from quant_data_engine.market_events.identity import (
    build_identity_key,
    build_legacy_identity_key,
    event_date_utc8,
    extract_ref_period,
    normalize_region,
    normalize_symbol,
    resolve_metric_code,
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def infer_macro_category(title: str) -> str:
    t = title or ""
    if any(k in t for k in ("财报", "业绩", "earnings", "Q1", "Q2", "Q3", "Q4")):
        return "earnings"
    if any(k in t for k in ("央行", "联储", "FOMC", "ECB", "BOJ", "利率", "Powell", "鲍威尔")):
        return "central_bank"
    if any(k in t for k in ("财政", "减税", "专项债")):
        return "fiscal"
    if any(k in t for k in ("证监会", "监管", "SEC")):
        return "regulator"
    return "macro_data"


def score_unlock_importance(mktcap: Optional[float], cfg: MarketEventsFilterConfig) -> int:
    if mktcap is None:
        return 3
    if mktcap >= 10_000_000_000:
        return 4
    if mktcap >= cfg.unlock_min_mktcap_yuan:
        return 3
    return 2


def score_report_importance(symbol: str, cfg: MarketEventsFilterConfig) -> int:
    return 4 if cfg.symbol_allowed(symbol) else 3


def maybe_boost_us_earnings(title: str, importance: int, cfg: MarketEventsFilterConfig) -> int:
    upper = (title or "").upper()
    for sym in cfg.us_earnings_boost_symbols:
        if sym in upper:
            return max(importance, 4)
    return importance


# A calendar row whose date is still a guess. Only a parenthetical forecast
# counts: 「中共中央政治局会议（预计12月上旬召开）」 is a placeholder, while
# 「英伟达财务团队预计将于周三提交季度财报文件」 states a fact and is not.
_PLACEHOLDER_RE = re.compile(r"[（(]\s*(?:预计|拟于|拟定|拟于|暂定|待定|初步|预计于)[^）)]*[）)]")
# Wall Street CN stamps events without a real time of day at 12:02 and Baidu
# uses 00:00; those are synthetic, not "the event happens at 12:02".
_SYNTHETIC_TIMES = {"00:00", "12:02"}


def is_placeholder_title(title: str) -> bool:
    return bool(_PLACEHOLDER_RE.search(title or ""))


def has_synthetic_time(event_time: datetime) -> bool:
    """True when the stored time is the source's default, not a real clock time."""
    if event_time is None:
        return False
    if event_time.tzinfo is None:
        event_time = event_time.replace(tzinfo=timezone.utc)
    local = event_time.astimezone(ZoneInfo("Asia/Shanghai"))
    return local.strftime("%H:%M") in _SYNTHETIC_TIMES


def build_document(raw: Dict[str, Any], cfg: MarketEventsFilterConfig) -> Optional[Dict[str, Any]]:
    title = str(raw.get("title") or "").strip()
    if not title:
        return None
    event_time: datetime = raw["event_time"]
    region = normalize_region(str(raw.get("region") or "GLOBAL"))
    category = str(raw.get("category") or infer_macro_category(title))
    event_subtype = raw.get("event_subtype")
    symbol = normalize_symbol(raw.get("symbol") or "") or None
    symbol_name = raw.get("symbol_name")
    metric_code = raw.get("metric_code") or resolve_metric_code(title)
    ref_period = raw.get("ref_period") or extract_ref_period(title, event_time)
    event_date = event_date_utc8(event_time)

    kind = str(raw.get("identity_kind") or "macro")
    seed_id = raw.get("seed_id")
    source_name = str(raw.get("source_name") or "unknown")
    raw_row_id = str(raw.get("source_row_id") or "").strip()
    identity_key = build_identity_key(
        kind=kind,
        region=region,
        metric_code=metric_code,
        ref_period=ref_period,
        symbol=symbol,
        event_subtype=event_subtype,
        event_date=event_date,
        title=title,
        seed_id=seed_id,
        source_name=source_name,
        source_row_id=raw_row_id or None,
    )
    # Kept so upsert_events() can find and migrate a row written under the
    # pre-v2 formula instead of inserting a duplicate next to it.
    legacy_identity_key = build_legacy_identity_key(
        kind=kind,
        region=region,
        metric_code=metric_code,
        ref_period=ref_period,
        symbol=symbol,
        event_subtype=event_subtype,
        event_date=event_date,
        title=title,
        seed_id=seed_id,
    )

    importance = raw.get("importance")
    if importance is None:
        importance = 3
    importance = int(importance)
    if category == "earnings" and kind == "macro":
        importance = maybe_boost_us_earnings(title, importance, cfg)
    if importance < cfg.min_importance:
        return None

    source_row_ids: Dict[str, List[str]] = {}
    if raw_row_id:
        source_row_ids = {source_name: [raw_row_id]}
    source_entry = {
        "name": source_name,
        "url": raw.get("url") or "",
        "raw_title": title,
        "seen_at": _utc_now(),
    }
    metrics = dict(raw.get("metrics") or {})
    now = _utc_now()
    return {
        "identity_key": identity_key,
        "legacy_identity_key": legacy_identity_key,
        "title": title,
        "sources": [source_entry],
        "event_time": event_time,
        "region": region,
        "category": category,
        "event_subtype": event_subtype,
        "symbol": symbol,
        "symbol_name": symbol_name,
        "metric_code": metric_code,
        "ref_period": ref_period,
        "importance": importance,
        "status": str(raw.get("status") or "scheduled"),
        "metrics": metrics,
        "source_row_ids": source_row_ids,
        "is_placeholder": is_placeholder_title(title),
        "time_is_default": has_synthetic_time(event_time),
        "impact_tags": list(raw.get("impact_tags") or []),
        "llm_brief": None,
        "related_news": [],
        "fetched_at": now,
        "updated_at": now,
    }


def merge_metrics(
    existing: Optional[Dict[str, Any]],
    incoming: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    """Field-wise merge: prefer non-null incoming, else keep existing."""
    out = dict(existing or {})
    for key, value in (incoming or {}).items():
        if value is None or value == "":
            continue
        out[key] = value
    return out


def merge_source_row_ids(
    existing: Optional[Dict[str, Any]],
    incoming: Optional[Dict[str, Any]],
) -> Dict[str, List[str]]:
    """Union of upstream native row ids per source (ids are append-only)."""
    out: Dict[str, List[str]] = {}
    for source, ids in (existing or {}).items():
        vals = [str(x) for x in (ids or []) if str(x)]
        if vals:
            out[str(source)] = vals
    for source, ids in (incoming or {}).items():
        vals = [str(x) for x in (ids or []) if str(x)]
        if not vals:
            continue
        cur = out.setdefault(str(source), [])
        for val in vals:
            if val not in cur:
                cur.append(val)
    return out


# Prefer wallstreetcn over baidu when both describe the same event.
_SOURCE_RANK = {
    "wallstreetcn": 0,
    "cninfo_disclosure": 0,
    "em_restricted": 0,
    "em_gsrl": 0,
    "seed": 0,
    "baidu": 1,
}


def _rank_of(doc: Dict[str, Any]) -> int:
    return min(
        (_SOURCE_RANK.get(str(s.get("name") or ""), 9) for s in doc.get("sources") or []),
        default=9,
    )


def _variant_of(doc: Dict[str, Any]) -> Dict[str, Any]:
    """Compact snapshot of a merged-in row, kept instead of silently dropped.

    Two genuinely different series can collide on one identity key (e.g. the
    one-year and five-year LPR, or official PMI vs a private PMI). The previous
    "last row wins" merge overwrote the first one without a trace; variants
    preserve its title, timing and values.
    """
    return {
        "title": doc.get("title"),
        "event_time": doc.get("event_time"),
        "importance": doc.get("importance"),
        "metric_code": doc.get("metric_code"),
        "ref_period": doc.get("ref_period"),
        "region": doc.get("region"),
        "metrics": dict(doc.get("metrics") or {}),
        "sources": [s.get("name") for s in doc.get("sources") or [] if s.get("name")],
    }


def merge_documents(docs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Merge in-memory rows sharing one identity key.

    Picks a primary row by (higher importance, then lower source rank) and
    keeps every other row's distinguishing fields in `variants[]` instead of
    letting the last arrival overwrite the primary.
    """
    merged: Dict[str, Dict[str, Any]] = {}
    for doc in docs:
        key = doc["identity_key"]
        if key not in merged:
            merged[key] = deepcopy(doc)
            continue
        existing = merged[key]
        seen_names = {s.get("name") for s in existing.get("sources") or []}
        for src in doc.get("sources") or []:
            if src.get("name") not in seen_names:
                existing.setdefault("sources", []).append(src)
                seen_names.add(src.get("name"))

        # The primary is the more important row; ties go to the better source.
        incoming_wins = (
            int(doc.get("importance") or 0),
            -_rank_of(doc),
        ) > (
            int(existing.get("importance") or 0),
            -_rank_of(existing),
        )

        if incoming_wins:
            # Snapshot the row we are about to replace before overwriting it.
            variant = _variant_of(existing)
            for field in ("event_time", "title", "importance", "status", "metric_code", "ref_period"):
                if doc.get(field) is not None:
                    existing[field] = doc[field]
        else:
            variant = _variant_of(doc)
            for field in ("event_time", "title", "importance", "status", "metric_code", "ref_period"):
                if existing.get(field) is None and doc.get(field) is not None:
                    existing[field] = doc[field]

        existing["metrics"] = merge_metrics(existing.get("metrics"), doc.get("metrics"))
        existing["source_row_ids"] = merge_source_row_ids(
            existing.get("source_row_ids"), doc.get("source_row_ids")
        )
        # Preserve the losing row instead of silently dropping it.
        if variant.get("title") != existing.get("title"):
            variants = existing.setdefault("variants", [])
            if variant not in variants:
                variants.append(variant)
        existing["updated_at"] = _utc_now()
    return list(merged.values())


def apply_status_rules(doc: Dict[str, Any], now: Optional[datetime] = None) -> Dict[str, Any]:
    now = now or _utc_now()
    et: datetime = doc["event_time"]
    if et.tzinfo is None:
        et = et.replace(tzinfo=timezone.utc)
    if doc.get("status") == "cancelled":
        return doc
    # Any event past its scheduled time is "happened" (actual may still be pending).
    if et < now:
        doc["status"] = "happened"
    else:
        doc["status"] = "scheduled"
    return doc
