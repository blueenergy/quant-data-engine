"""Attach related headlines to upcoming and recently happened market events."""

from __future__ import annotations

import logging
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from pymongo.collection import Collection

from quant_data_engine.market_events.news_store import (
    domestic_published_at,
    parse_published_at,
    search_news_articles,
    to_utc,
    upsert_news_articles,
)
from quant_data_engine.market_events.repository import TERMINAL_STATUSES
from quant_data_engine.market_events.text_entities import rank_news_by_entities

logger = logging.getLogger(__name__)

ENTITY_MODE_ENV = "RELATED_NEWS_ENTITY_MODE"
_ENTITY_MODES = {"off", "shadow", "enforce"}


def _resolve_entity_mode(explicit: Optional[str] = None) -> str:
    mode = (explicit or os.getenv(ENTITY_MODE_ENV, "off")).strip().lower()
    return mode if mode in _ENTITY_MODES else "off"

_REGION_PREFIXES = (
    "美国",
    "中国",
    "欧元区",
    "日本",
    "英国",
    "韩国",
    "澳大利亚",
)
_STOPWORD_TOKENS = {
    "万人",
    "亿元",
    "亿美元",
    "百分点",
    "小时",
    "数据",
    "报告",
    # Generic event words: they appear in almost every conference/competition
    # headline and carry no entity meaning.  Without this, an event title like
    # "IEDM 2026 举行" matches any other "2026 ... 举行" news item.
    "举行",
    "召开",
    "举办",
    "大会",
    "会议",
    "活动",
    "决赛",
    "论坛",
    "峰会",
    "开幕",
    "闭幕",
}
# Date/time fragments carry no event meaning but appear in nearly every news
# blurb ("财联社12月11日讯"), so they must never become matching keywords.
_DATE_FRAGMENT_RE = re.compile(
    r"^(?:20\d{2}年)?(?:\d{1,2}月)?(?:\d{1,2}日)?$"
    r"|^(?:20\d{2})$"
    r"|^(?:20\d{2}年)?\d{1,2}月$"
    r"|^\d{1,2}日$"
    r"|^周[一二三四五六日天]$"
    r"|^(?:上午|下午|晚间|早间|盘中|盘后)\d{1,2}[：:]\d{2}$"
)


def _is_date_fragment(text: str) -> bool:
    return bool(_DATE_FRAGMENT_RE.match((text or "").strip()))
_METRIC_ALIASES: Dict[str, List[str]] = {
    "CPI": ["cpi", "消费者物价", "居民消费价格", "通胀"],
    "CPI_YOY": ["cpi", "消费者物价", "同比", "年率", "通胀"],
    "CPI_MOM": ["cpi", "消费者物价", "环比", "月率", "通胀"],
    "CORE_CPI": ["核心cpi", "core cpi", "核心通胀"],
    "PPI": ["ppi", "生产者物价", "工业生产者出厂价格"],
    "PPI_YOY": ["ppi", "生产者物价", "同比", "年率"],
    "PPI_MOM": ["ppi", "生产者物价", "环比", "月率"],
    "CORE_PPI": ["核心ppi", "core ppi"],
    "GDP": ["gdp", "国内生产总值", "经济增速"],
    "GDP_YOY": ["gdp", "国内生产总值", "同比", "年率"],
    "GDP_QOQ": ["gdp", "国内生产总值", "环比"],
    "NFP": ["非农", "nonfarm", "非农就业", "就业人口"],
    "PMI": ["pmi", "采购经理"],
    "PMI_MFG": ["制造业pmi", "manufacturing pmi"],
    "PMI_SVC": ["服务业pmi", "非制造业pmi", "services pmi"],
    "FOMC": ["fomc", "美联储", "议息", "联邦基金利率", "fed"],
    "LPR": ["lpr", "贷款市场报价利率"],
    "MLF": ["mlf", "中期借贷便利"],
    "TSF": ["社融", "社会融资"],
    "TRADE": ["进出口", "贸易顺差", "外贸"],
    "UNEMPLOYMENT": ["失业率", "unemployment"],
    "UNEMPLOYMENT_U6": ["u6", "u6失业率", "u6 unemployment"],
    "LABOR_PARTICIPATION": ["劳动参与率", "参与率", "participation"],
    "AVG_WEEKLY_HOURS": ["平均每周工时", "每周工时", "weekly hours"],
    "IMPORT_EXPORT_PRICES": ["进出口物价", "进出口价格", "import export prices"],
    "RETAIL_SALES": ["零售销售", "retail sales"],
}
_WEAK_ALIASES = {"同比", "年率", "环比", "月率"}


def _keywords_from_title(title: str) -> List[str]:
    title = title or ""
    parts = re.split(r"[\s,，、:：/()（）]+", title)
    out = []
    for p in parts:
        p = p.strip()
        if len(p) < 2 or p.lower() in _STOPWORD_TOKENS or _is_date_fragment(p):
            continue
        out.append(p.lower())
        stripped = p
        for prefix in _REGION_PREFIXES:
            if stripped.startswith(prefix):
                stripped = stripped[len(prefix):]
                break
        stripped = re.sub(r"^(?:20\d{2}年)?\d{1,2}月", "", stripped)
        if (
            len(stripped) >= 2
            and stripped.lower() != p.lower()
            and not _is_date_fragment(stripped)
        ):
            out.append(stripped.lower())
    return out[:6]


def _match_score(text: str, keywords: List[Tuple[str, int]]) -> Tuple[int, int]:
    t = (text or "").lower()
    score = 0
    strong_hits = 0
    for keyword, weight in keywords:
        if keyword and keyword in t:
            score += weight
            if weight >= 3:
                strong_hits += 1
    return score, strong_hits


def _is_specific_keyword(keyword: str) -> bool:
    """Require an entity/number token, not a generic 2-char Chinese noun.

    ``工艺``/``会议``/``举行`` alone are too broad: an IEDM event with the
    keyword ``工艺`` otherwise matches any "工艺装备" company news.  Latin
    letters, digits, or a Chinese token of >=3 chars carry enough specificity
    for this heuristic.
    """
    keyword = (keyword or "").strip().lower()
    if not keyword:
        return False
    if re.search(r"[a-z0-9]", keyword):
        return True
    return len(keyword) >= 3


def _specific_hit_count(text: str, keywords: List[Tuple[str, int]]) -> int:
    t = (text or "").lower()
    return sum(
        1
        for keyword, _ in keywords
        if keyword and _is_specific_keyword(keyword) and keyword in t
    )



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


def _match_outcome(
    pool: List[Dict[str, Any]],
    event: Dict[str, Any],
    limit: int,
    *,
    mode: str = "off",
) -> List[Dict[str, Any]]:
    """Pick the news that covers one happened event.

    Entity matching first (it understands that 「12月8日–9日：美联储FOMC议息
    会议」 and 「The Fed is likely to raise rates on Dec. 9」 are the same
    event), falling back to the keyword matcher when the event carries no
    entity the dictionary knows. Both the write and the revalidation go
    through here, so a result cannot be written by one matcher and dropped by
    the other.

    Only "enforce" uses the entity matcher: in "shadow" the calendar must
    keep showing the keyword result, and in "off" there is no entity matcher
    at all.
    """
    if mode == "enforce":
        entity_related = rank_news_by_entities(pool, event, limit)
        if entity_related:
            return entity_related
    return _rank_news(pool, _event_keywords(event), limit)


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


def _weighted_keywords(*groups: List[Tuple[str, int]]) -> List[Tuple[str, int]]:
    """Keep the strongest weight for duplicate keywords."""
    out: Dict[str, int] = {}
    for group in groups:
        for keyword, weight in group:
            keyword = (keyword or "").strip().lower()
            if keyword:
                out[keyword] = max(out.get(keyword, 0), weight)
    return list(out.items())


def _event_keywords(event: Dict[str, Any]) -> List[Tuple[str, int]]:
    title_keywords = [
        (keyword, 2)
        for keyword in _keywords_from_title(event.get("title") or "")
    ]
    groups = [title_keywords]
    metric_code = str(event.get("metric_code") or "").upper()
    if metric_code:
        groups.append([(metric_code.lower(), 4)])
        groups.append(
            [
                (alias, 1 if alias in _WEAK_ALIASES else 3)
                for alias in _METRIC_ALIASES.get(metric_code, [])
            ]
        )
    title_lower = str(event.get("title") or "").lower()
    if "u6" in title_lower:
        groups.append([("u6", 4)])
    if "核心" in title_lower and "cpi" in title_lower:
        groups.append([("核心cpi", 4)])
    if event.get("symbol"):
        groups.append([(str(event["symbol"]).split(".")[0].lower(), 4)])
    return _weighted_keywords(*groups)


def _rank_news(
    pool: List[Dict[str, Any]],
    keywords: List[Tuple[str, int]],
    limit: int,
) -> List[Dict[str, Any]]:
    scored = []
    for item in pool:
        if not item.get("title"):
            continue
        # Relevance is decided by the headline. Summaries open with boilerplate
        # ("财联社12月11日讯") and would otherwise make every daily brief match
        # every event of that date.
        scores = [_match_score(item.get("title", ""), keywords)]
        titles = [item.get("title", "")]
        if item.get("title_zh"):
            scores.append(_match_score(item["title_zh"], keywords))
            titles.append(item["title_zh"])
        if item.get("title_original"):
            scores.append(_match_score(item["title_original"], keywords))
            titles.append(item["title_original"])
        score = sum(value for value, _ in scores)
        strong_hits = sum(value for _, value in scores)
        specific_hits = sum(_specific_hit_count(title, keywords) for title in titles)
        if item.get("summary") and score > 0:
            # Only reinforces a headline that already matched.
            s_score, s_strong = _match_score(item["summary"], keywords)
            score += s_score // 2
            strong_hits += s_strong
        if score > 0 and specific_hits > 0 and (strong_hits > 0 or score >= 2):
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
    entity_mode: Optional[str] = None,
) -> int:
    """
    Populate:
    - related_news for upcoming scheduled events (pre-event context)
    - outcome_news for recently happened events (post-event coverage)
    Does not overwrite the other field.

    ``entity_mode``: off (default) | shadow | enforce.  Shadow computes the
    entity-based list into ``related_news_shadow`` without changing
    ``related_news``; enforce writes the entity-based list.
    """
    mode = _resolve_entity_mode(entity_mode)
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
    shadow_updated = 0

    if pool:
        upcoming = col.find(
            {
                "status": {"$in": ["scheduled", "happened"]},
                "event_time": {"$gte": now, "$lte": future_horizon},
                "importance": {"$gte": 3},
            }
        )
        for event in upcoming:
            keyword_related = _rank_news(pool, _event_keywords(event), limit_per_event)
            if mode == "off":
                entity_related = keyword_related
            else:
                entity_related = rank_news_by_entities(pool, event, limit_per_event)
                if entity_related is None:
                    # No entity signal: keep the keyword matcher's result.
                    entity_related = keyword_related
            related = entity_related if mode == "enforce" else keyword_related

            if related != (event.get("related_news") or []):
                col.update_one(
                    {"identity_key": event["identity_key"]},
                    {"$set": {"related_news": related}},
                )
                updated += 1

            if mode == "shadow":
                current_shadow = event.get("related_news_shadow") or []
                if entity_related != current_shadow:
                    col.update_one(
                        {"identity_key": event["identity_key"]},
                        {
                            "$set": {
                                "related_news_shadow": entity_related,
                                "related_news_shadow_at": now,
                            }
                        },
                    )
                    shadow_updated += 1
                if entity_related != keyword_related:
                    logger.info(
                        "[related-news-shadow] identity=%s old=%d new=%d added=%s removed=%s",
                        event.get("identity_key"),
                        len(keyword_related),
                        len(entity_related),
                        [str(x.get("title") or "")[:60] for x in entity_related if x not in keyword_related],
                        [str(x.get("title") or "")[:60] for x in keyword_related if x not in entity_related],
                    )
            elif mode == "enforce" and (
                "related_news_shadow" in event or "related_news_shadow_at" in event
            ):
                col.update_one(
                    {"identity_key": event["identity_key"]},
                    {"$unset": {"related_news_shadow": "", "related_news_shadow_at": ""}},
                )

    if mode != "off":
        logger.info("related-news entity mode=%s shadow_updated=%d", mode, shadow_updated)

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
            candidates = pool
        else:
            event_time = to_utc(event["event_time"])
            window_start = event_time - timedelta(minutes=15)
            window_end = min(event_time + timedelta(hours=post_window_hours), now)
            candidates = [
                _stored_news_item(item)
                for item in store_items
                if window_start <= to_utc(item["published_at"]) <= window_end
            ]
        fresh_outcome = _match_outcome(candidates, event, limit_per_event, mode=mode)
        attempt_count = int(event.get("outcome_attempt_count") or 0) + 1

        if fresh_outcome:
            outcome = fresh_outcome
            match_status = "matched"
            matched_at = now
        elif existing_outcome:
            # Preserve old results only if they still pass the current
            # matching rules. This prevents legacy false positives such as
            # "亿美元" matching an unrelated headline from surviving forever.
            # The same matcher that produced them must validate them, or
            # entity-matched results would be dropped on the next cycle.
            validated_existing = _match_outcome(
                existing_outcome, event, limit_per_event, mode=mode
            )
            if validated_existing:
                outcome = validated_existing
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
        elif _has_actual_result(event):
            outcome = []
            match_status = "result_available"
            matched_at = None
        else:
            outcome = []
            match_status = "no_match"
            matched_at = None

        if mode == "shadow":
            # Shadow shows what the entity matcher would attach, without
            # changing what the calendar shows.
            entity_outcome = _match_outcome(
                candidates, event, limit_per_event, mode="enforce"
            )
            if entity_outcome != (event.get("outcome_news_shadow") or []):
                col.update_one(
                    {"identity_key": event["identity_key"]},
                    {
                        "$set": {
                            "outcome_news_shadow": entity_outcome,
                            "outcome_news_shadow_at": now,
                        }
                    },
                )
                shadow_updated += 1

        set_doc = {
            "outcome_news": outcome,
            "outcome_match_status": match_status,
            "outcome_last_attempt_at": now,
            "outcome_attempt_count": attempt_count,
        }
        # A retired row (cancelled by the orphan sweep or curated by hand) keeps
        # its terminal status — "the event time passed" does not resurrect it.
        if str(event.get("status") or "") not in TERMINAL_STATUSES:
            set_doc["status"] = "happened"
        if matched_at is not None:
            set_doc["outcome_matched_at"] = matched_at
        col.update_one({"identity_key": event["identity_key"]}, {"$set": set_doc})
        updated += 1
    return updated
