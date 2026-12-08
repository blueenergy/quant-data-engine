"""Tests for the read-only market event outcome audit."""

from datetime import datetime, timedelta, timezone

import mongomock

from quant_data_engine.tasks.market_event_outcome_audit import build_audit_report


def test_build_audit_report_counts_news_and_outcomes():
    now = datetime(2026, 12, 8, 9, 0, tzinfo=timezone.utc)
    db = mongomock.MongoClient()["quant_data"]
    db.news_articles.insert_many(
        [
            {
                "source": "CNBC",
                "title": "Fed holds rates",
                "published_at": now - timedelta(hours=1),
            },
            {
                "source": "BBC",
                "title": "Older headline",
                "published_at": now - timedelta(hours=25),
            },
        ]
    )
    db.market_events.insert_many(
        [
            {
                "identity_key": "no-match",
                "title": "美国CPI",
                "event_time": now - timedelta(hours=6),
                "status": "happened",
                "category": "macro_data",
                "importance": 4,
                "outcome_match_status": "no_match",
                "outcome_attempt_count": 2,
                "outcome_news": [],
            },
            {
                "identity_key": "matched",
                "title": "FOMC",
                "event_time": now - timedelta(hours=3),
                "status": "happened",
                "category": "central_bank",
                "importance": 4,
                "outcome_match_status": "matched",
                "outcome_news": [{"title": "美联储维持利率不变"}],
            },
            {
                "identity_key": "result",
                "title": "美国失业率",
                "event_time": now - timedelta(hours=2),
                "status": "happened",
                "category": "macro_data",
                "importance": 3,
                "outcome_match_status": "result_available",
                "outcome_news": [],
            },
            {
                "identity_key": "upcoming",
                "title": "未来事件",
                "event_time": now + timedelta(hours=2),
                "status": "scheduled",
                "category": "macro_data",
                "importance": 3,
            },
        ]
    )

    report = build_audit_report(db, days=1, event_window_days=3, sample_limit=5, now=now)

    assert report["news_articles"]["total"] == 2
    assert report["news_articles"]["recent"] == 1
    assert report["news_articles"]["by_source"]["CNBC"]["recent"] == 1
    assert report["market_events"]["total"] == 4
    assert report["market_events"]["by_status"]["happened"] == 3
    assert report["market_events"]["by_outcome_status"]["matched"] == 1
    assert report["market_events"]["by_outcome_status"]["no_match"] == 1
    assert report["market_events"]["by_outcome_status"]["result_available"] == 1
    assert report["market_events"]["by_outcome_status"]["untouched"] == 1
    assert report["market_events"]["no_match_samples"][0]["identity_key"] == "no-match"
    assert report["market_events"]["matched_samples"][0]["identity_key"] == "matched"
