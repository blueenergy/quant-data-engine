"""Attach related headlines to upcoming and recently happened market events."""

from __future__ import annotations

import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from pymongo.collection import Collection

from quant_data_engine.market_events.news_store import (
    domestic_published_at,
    parse_published_at,
    search_news_articles,
    to_utc,
    upsert_news_articles,
)

logger = logging.getLogger(__name__)


def _keywords_from_title(title: str) -> List[str]:
    title = title or ""
    parts = re.split(r"[\s,，、:：/()（）]+", title)
    out = []
    for p in parts:
        p = p.strip()
        if len(p) >= 2:
            out.append(p.lower())
    return out[:6]


def _match_score(text: str, keywords: List[str]) -> int:
    t = (text or "").lower()
    return sum(1 for k in keywords if k and k in t)


def _clean_snippet(text: str, limit: int = 180) -> str:
    s = re.sub(r"<[^>]+>", " ", text or "")
    s = re.sub(r"\s+", " ", s).strip()
    if len(s) <= limit:
        return s
    return s[: limit - 1].rstrip() + "…"


def _news_item(
    *,
    title: str,
    title_original: str = "",
    title_zh: str = "",
    url: str = "",
    published: str = "",
    source: str = "",
    summary: str = "",
    published_at: Optional[datetime] = None,
) -> Dict[str, Any]:
    return {
        "title": (title or "").strip(),
        "title_original": (title_original or title or "").strip(),
        "title_zh": (title_zh or "").strip(),
        "url": url or "",
        "published": published or "",
        "source": source or "",
        "summary": _clean_snippet(summary),
        "published_at": published_at,
    }


def _build_news_pool(
    *,
    international_news_doc: Optional[Dict[str, Any]],
    domestic_news_fetcher,
) -> List[Dict[str, Any]]:
    pool: List[Dict[str, Any]] = []
    if international_news_doc:
        for items in (international_news_doc.get("categories") or {}).values():
            for item in items or []:
                pool.append(
                    _news_item(
                        title=item.get("title_zh") or item.get("title") or "",
                        title_original=item.get("title") or "",
                        title_zh=item.get("title_zh") or "",
                        url=item.get("url") or "",
                        published=item.get("published") or "",
                        source=item.get("source") or "intl",
                        summary=item.get("summary") or item.get("summary_zh") or "",
                        published_at=parse_published_at(
                            item.get("published_at") or item.get("published")
                        ),
                    )
                )

    if domestic_news_fetcher:
        try:
            grouped = domestic_news_fetcher(days=3)
            for items in grouped.values():
                for item in items or []:
                    pool.append(
                        _news_item(
                            title=item.get("title") or "",
                            title_original=item.get("title") or "",
                            url=item.get("url") or "",
                            published=item.get("datetime") or item.get("pub_time") or "",
                            source=item.get("source") or item.get("src") or "domestic",
                            summary=item.get("summary") or item.get("content") or "",
                            published_at=(
                                parse_published_at(item["published_at"])
                                if item.get("published_at")
                                else domestic_published_at(
                                    item.get("datetime") or item.get("pub_time")
                                )
                            ),
                        )
                    )
        except Exception as exc:
            logger.warning("domestic news for related_news failed: %s", exc)
    return pool


def _event_keywords(event: Dict[str, Any]) -> List[str]:
    keywords = _keywords_from_title(event.get("title") or "")
    if event.get("metric_code"):
        keywords.append(str(event["metric_code"]).lower())
    if event.get("symbol"):
        keywords.append(str(event["symbol"]).split(".")[0].lower())
    return keywords


def _rank_news(pool: List[Dict[str, Any]], keywords: List[str], limit: int) -> List[Dict[str, Any]]:
    scored = []
    for item in pool:
        if not item.get("title"):
            continue
        score = _match_score(item.get("title", ""), keywords)
        if item.get("title_zh"):
            score += _match_score(item["title_zh"], keywords)
        if item.get("title_original"):
            score += _match_score(item["title_original"], keywords)
        if item.get("summary"):
            score += _match_score(item["summary"], keywords)
        if score > 0:
            scored.append((score, item))
    scored.sort(key=lambda x: x[0], reverse=True)
    return [it for _, it in scored[:limit]]


def _stored_news_item(doc: Dict[str, Any]) -> Dict[str, Any]:
    published_at = doc.get("published_at")
    return _news_item(
        title=doc.get("title_zh") or doc.get("title") or "",
        title_original=doc.get("title") or "",
        title_zh=doc.get("title_zh") or "",
        url=doc.get("url") or "",
        published=doc.get("published") or "",
        source=doc.get("source") or "",
        summary=doc.get("summary") or "",
        published_at=to_utc(published_at) if published_at else None,
    )


def _has_actual_result(event: Dict[str, Any]) -> bool:
    actual = (event.get("metrics") or {}).get("actual")
    return actual is not None and actual != ""


def attach_related_news(
    col: Collection,
    *,
    domestic_news_fetcher=None,
    international_news_doc: Dict[str, Any] | None = None,
    news_store_col: Collection | None = None,
    horizon_hours: int = 48,
    lookback_hours: int = 72,
    limit_per_event: int = 5,
    post_window_hours: int = 48,
) -> int:
    """
    Populate:
    - related_news for upcoming scheduled events (pre-event context)
    - outcome_news for recently happened events (post-event coverage)
    Does not overwrite the other field.
    """
    now = datetime.now(timezone.utc)
    future_horizon = now + timedelta(hours=horizon_hours)
    past_cutoff = now - timedelta(hours=lookback_hours)
    pool = _build_news_pool(
        international_news_doc=international_news_doc,
        domestic_news_fetcher=domestic_news_fetcher,
    )
    if not pool and news_store_col is None:
        return 0
    if news_store_col is not None and pool:
        upsert_news_articles(news_store_col, pool)

    updated = 0

    if pool:
        upcoming = col.find(
            {
                "status": {"$in": ["scheduled", "happened"]},
                "event_time": {"$gte": now, "$lte": future_horizon},
                "importance": {"$gte": 3},
            }
        )
        for event in upcoming:
            related = _rank_news(pool, _event_keywords(event), limit_per_event)
            if related != (event.get("related_news") or []):
                col.update_one(
                    {"identity_key": event["identity_key"]},
                    {"$set": {"related_news": related}},
                )
                updated += 1

    # Post-event: keep pre-event related_news, add separate outcome_news.
    past = col.find(
        {
            "event_time": {"$gte": past_cutoff, "$lt": now},
            "importance": {"$gte": 3},
        }
    )
    store_items: List[Dict[str, Any]] = []
    if news_store_col is not None:
        store_items = search_news_articles(
            news_store_col,
            start=past_cutoff - timedelta(minutes=15),
            end=now,
            limit=10000,
        )
    for event in past:
        existing_outcome = event.get("outcome_news") or []
        if news_store_col is None:
            fresh_outcome = _rank_news(pool, _event_keywords(event), limit_per_event)
        else:
            event_time = to_utc(event["event_time"])
            window_start = event_time - timedelta(minutes=15)
            window_end = min(event_time + timedelta(hours=post_window_hours), now)
            candidates = [
                _stored_news_item(item)
                for item in store_items
                if window_start <= to_utc(item["published_at"]) <= window_end
            ]
            fresh_outcome = _rank_news(candidates, _event_keywords(event), limit_per_event)
        attempt_count = int(event.get("outcome_attempt_count") or 0) + 1

        if fresh_outcome:
            outcome = fresh_outcome
            match_status = "matched"
            matched_at = now
        elif existing_outcome:
            # A rotating or temporarily empty news pool must not erase a
            # previously matched result.
            outcome = existing_outcome
            match_status = "matched"
            matched_at = event.get("outcome_matched_at") or now
        elif _has_actual_result(event):
            outcome = []
            match_status = "result_available"
            matched_at = None
        else:
            outcome = []
            match_status = "no_match"
            matched_at = None

        set_doc = {
            "outcome_news": outcome,
            "outcome_match_status": match_status,
            "outcome_last_attempt_at": now,
            "outcome_attempt_count": attempt_count,
            "status": "happened",
        }
        if matched_at is not None:
            set_doc["outcome_matched_at"] = matched_at
        col.update_one({"identity_key": event["identity_key"]}, {"$set": set_doc})
        updated += 1
    return updated
