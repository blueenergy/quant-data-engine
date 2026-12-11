"""Tests for idempotent upserts of the new Tushare-compatible collections."""

from __future__ import annotations

from datetime import datetime, timezone

import mongomock

from quant_data_engine.sentiment.schema import normalize_title
from quant_data_engine.tasks.run_cninfo_announcement_sync import upsert_announcements
from quant_data_engine.tasks.run_irm_qa_sync import upsert_irm_qa


def _irm_row(source: str, source_id: str) -> dict:
    return {
        "dedup_key": "same-content",
        "source": source,
        "source_id": source_id,
        "ts_code": "002594.SZ",
        "name": "比亚迪",
        "trade_date": "20261211",
        "q": "问",
        "a": "答",
        "pub_time": "2026-12-11 21:46:32",
        "industry": "制造业",
        "published_at": datetime(2026, 12, 11, 13, 46, 32, tzinfo=timezone.utc),
    }


def test_upsert_irm_qa_merges_sources_by_content_hash():
    coll = mongomock.MongoClient()["quant_data"]["irm_qa"]
    upsert_irm_qa(coll, [_irm_row("irm_cninfo", "a")])
    upsert_irm_qa(coll, [_irm_row("irm_sse", "b")])

    doc = coll.find_one({"dedup_key": "same-content"})
    assert doc is not None
    assert set(doc["sources"]) == {"irm_cninfo", "irm_sse"}
    assert doc["source_ids"] == {"irm_cninfo": "a", "irm_sse": "b"}
    assert doc["q"] == "问" and doc["a"] == "答"
    assert coll.count_documents({}) == 1


def _ann_row(source: str, source_id: str) -> dict:
    return {
        "dedup_key": "same-ann",
        "source": source,
        "source_id": source_id,
        "ann_date": "20261211",
        "ts_code": "601121.SH",
        "name": "宝地矿业",
        "title": "公告标题",
        "url": "http://static.cninfo.com.cn/x.PDF",
        "rec_time": None,
    }


def test_upsert_announcements_merges_sources_by_content_hash():
    coll = mongomock.MongoClient()["quant_data"]["announcements"]
    upsert_announcements(coll, [_ann_row("eastmoney_notice", "AN1")])
    upsert_announcements(coll, [_ann_row("cninfo", "1225670902")])

    doc = coll.find_one({"dedup_key": "same-ann"})
    assert doc is not None
    assert set(doc["sources"]) == {"eastmoney_notice", "cninfo"}
    assert doc["source_ids"] == {"eastmoney_notice": "AN1", "cninfo": "1225670902"}
    assert coll.count_documents({}) == 1


def test_normalize_title_strips_company_prefix_and_punctuation():
    assert normalize_title("宏英智能:关于董事会换届选举的公告", "宏英智能") == "关于董事会换届选举的公告"
    assert normalize_title("关于独立董事任期届满辞职的公告", "金埔园林") == "关于独立董事任期届满辞职的公告"
    assert normalize_title("  公司：关于 2026 年中期分红（预案）的公告 ", "公司") == "关于2026年中期分红预案的公告"
