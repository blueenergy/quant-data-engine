"""Append-only news article store for post-event matching."""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone, tzinfo
from email.utils import parsedate_to_datetime
from typing import Any, Dict, Iterable, List, Optional
from zoneinfo import ZoneInfo

from pymongo import ASCENDING
from pymongo.collection import Collection
from pymongo.mongo_client import MongoClient

COLLECTION_NAME = "news_articles"
DEFAULT_RETENTION_DAYS = 30


def get_news_collection(client: MongoClient, db_name: str) -> Collection:
    """Return the append-only article collection and ensure its indexes."""
    col = client[db_name][COLLECTION_NAME]
    col.create_index([("fingerprint", ASCENDING)], unique=True)
    col.create_index(
        [("published_at", ASCENDING)],
        expireAfterSeconds=DEFAULT_RETENTION_DAYS * 24 * 60 * 60,
    )
    col.create_index([("source", ASCENDING), ("published_at", ASCENDING)])
    return col


def parse_published_at(value: Any, *, assume_tz: tzinfo = timezone.utc) -> Optional[datetime]:
    """Parse RSS / Tushare publication timestamps into aware UTC datetimes."""
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        text = str(value).strip()
        if not text:
            return None
        try:
            dt = parsedate_to_datetime(text)
        except (TypeError, ValueError, OverflowError):
            dt = None
        if dt is None:
            try:
                dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
            except ValueError:
                for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
                    try:
                        dt = datetime.strptime(text[:19], fmt)
                        break
                    except ValueError:
                        continue
        if dt is None:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=assume_tz)
    return dt.astimezone(timezone.utc)


def _fingerprint(item: Dict[str, Any], published_at: datetime) -> str:
    source = str(item.get("source") or "")
    url = str(item.get("url") or "")
    title = str(
        item.get("title_original")
        or item.get("title")
        or item.get("title_zh")
        or ""
    )
    raw = "|".join([source, url, title, published_at.isoformat()])
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()


def _normalize_item(item: Dict[str, Any], *, assume_tz: tzinfo) -> Optional[Dict[str, Any]]:
    title = str(
        item.get("title_original")
        or item.get("title")
        or item.get("title_zh")
        or ""
    ).strip()
    if not title:
        return None
    published_at = parse_published_at(
        item.get("published_at") or item.get("published_dt") or item.get("published") or item.get("datetime"),
        assume_tz=assume_tz,
    )
    if published_at is None:
        return None
    title_zh = str(item.get("title_zh") or "").strip()
    summary = str(item.get("summary") or "").strip()
    return {
        "fingerprint": _fingerprint(item, published_at),
        "title": title,
        "title_zh": title_zh,
        "summary": summary[:500],
        "source": str(item.get("source") or ""),
        "url": str(item.get("url") or ""),
        "published_at": published_at,
        "published": str(item.get("published") or ""),
        "fetched_at": datetime.now(timezone.utc),
    }


def upsert_news_articles(
    col: Collection,
    items: Iterable[Dict[str, Any]],
    *,
    assume_tz: tzinfo = timezone.utc,
) -> int:
    """Insert new articles only; repeated RSS snapshots must not rewrite rows."""
    inserted = 0
    seen = set()
    for item in items:
        doc = _normalize_item(item, assume_tz=assume_tz)
        if doc is None:
            continue
        if doc["fingerprint"] in seen:
            continue
        seen.add(doc["fingerprint"])
        result = col.update_one(
            {"fingerprint": doc["fingerprint"]},
            {"$setOnInsert": doc},
            upsert=True,
        )
        if result.upserted_id is not None:
            inserted += 1
    return inserted


def search_news_articles(
    col: Collection,
    *,
    start: datetime,
    end: datetime,
    limit: int = 5000,
) -> List[Dict[str, Any]]:
    """Return articles in a published_at window, oldest first."""
    cursor = (
        col.find({"published_at": {"$gte": start, "$lte": end}})
        .sort("published_at", 1)
        .limit(limit)
    )
    return list(cursor)


def to_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def domestic_published_at(value: Any) -> Optional[datetime]:
    """Tushare major_news pub_time is Beijing wall time."""
    return parse_published_at(value, assume_tz=ZoneInfo("Asia/Shanghai"))
