"""Tests for the append-only news article store."""

from datetime import datetime, timedelta, timezone

import mongomock

from quant_data_engine.market_events.news_store import (
    domestic_published_at,
    get_news_collection,
    parse_published_at,
    search_news_articles,
    upsert_news_articles,
)
from quant_data_engine.tasks.run_international_news_sync import save_to_db


def test_parse_published_at_handles_rss_and_iso():
    assert parse_published_at("Mon, 08 Dec 2026 03:30:00 GMT").isoformat() == "2026-12-08T03:30:00+00:00"
    assert parse_published_at("2026-12-08T11:30:00+08:00").isoformat() == "2026-12-08T03:30:00+00:00"
    assert domestic_published_at("2026-12-08 11:30:00").isoformat() == "2026-12-08T03:30:00+00:00"


def test_upsert_news_articles_deduplicates_and_searches_window():
    client = mongomock.MongoClient()
    col = get_news_collection(client, "quant_data")
    published = datetime(2026, 12, 8, 3, 30, tzinfo=timezone.utc)
    item = {
        "title": "Fed holds rates",
        "title_zh": "美联储维持利率不变",
        "source": "CNBC",
        "url": "https://example.com/fed",
        "published_at": published,
    }

    assert upsert_news_articles(col, [item, item]) == 1
    assert upsert_news_articles(col, [item]) == 0

    found = search_news_articles(
        col,
        start=published - timedelta(minutes=5),
        end=published + timedelta(minutes=5),
    )
    assert len(found) == 1
    assert found[0]["title_zh"] == "美联储维持利率不变"


def test_save_to_db_appends_articles_from_latest_snapshot():
    client = mongomock.MongoClient()
    published = datetime(2026, 12, 8, 3, 30, tzinfo=timezone.utc)
    categories = {
        "央行/利率": [
            {
                "title": "Fed holds rates",
                "title_zh": "美联储维持利率不变",
                "source": "CNBC",
                "url": "https://example.com/fed",
                "published": "2026-12-08 03:30",
                "published_at": published,
            }
        ]
    }

    save_to_db(client, "quant_data", categories)

    assert client["quant_data"]["international_news_cache"].count_documents({}) == 1
    assert client["quant_data"]["news_articles"].count_documents({}) == 1
