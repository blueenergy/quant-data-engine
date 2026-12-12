"""Tests for market_events calendar health counters."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import mongomock

from quant_data_engine.market_events.health import build_health_counters, expected_v2_key


def _event(**over):
    now = datetime.now(timezone.utc)
    doc = {
        "identity_key": "v2:wallstreetcn:1",
        "title": "某事件",
        "event_time": now + timedelta(days=1),
        "status": "scheduled",
        "region": "CN",
        "category": "macro_data",
        "sources": [{"name": "wallstreetcn"}],
        "source_row_ids": {"wallstreetcn": ["1"]},
        "outcome_match_status": "matched",
    }
    doc.update(over)
    return doc


def test_clean_calendar_reports_ok():
    db = mongomock.MongoClient()["quant_data"]
    db.market_events.insert_one(_event())
    health = build_health_counters(db)
    assert health["ok"] is True
    assert health["scheduled_but_past"] == 0
    assert health["unreachable_keys"] == 0
    assert health["duplicate_title_groups"] == 0
    assert health["outcome_untouched"] == 0


def test_scheduled_but_past_is_counted():
    db = mongomock.MongoClient()["quant_data"]
    db.market_events.insert_one(
        _event(
            identity_key="v2:wallstreetcn:2",
            source_row_ids={"wallstreetcn": ["2"]},
            event_time=datetime.now(timezone.utc) - timedelta(hours=3),
            status="scheduled",
        )
    )
    health = build_health_counters(db)
    assert health["scheduled_but_past"] == 1
    assert health["ok"] is False
    assert health["samples"]["scheduled_but_past"][0]["status"] == "scheduled"


def test_unreachable_key_is_counted():
    """A row whose key no longer matches the v2 formula shows as unreachable."""
    db = mongomock.MongoClient()["quant_data"]
    db.market_events.insert_one(
        _event(
            identity_key="c2f517cfb35eeb9946b3d0d276d69ac43a909f7b",  # legacy hash
            source_row_ids={"wallstreetcn": ["16058"]},
        )
    )
    health = build_health_counters(db)
    assert health["unreachable_keys"] == 1
    assert health["samples"]["unreachable_keys"][0]["identity_key"].startswith("c2f5")


def test_duplicate_title_groups_and_untouched_outcomes():
    db = mongomock.MongoClient()["quant_data"]
    now = datetime.now(timezone.utc)
    same = dict(
        title="12月制造业PMI初值",
        event_time=now + timedelta(days=2),
        region="EU",
    )
    db.market_events.insert_many(
        [
            _event(identity_key="v2:wallstreetcn:3", source_row_ids={"wallstreetcn": ["3"]},
                   outcome_match_status="matched", **same),
            _event(identity_key="v2:wallstreetcn:4", source_row_ids={"wallstreetcn": ["4"]},
                   outcome_match_status=None, **same),
            # A happened event that was never evaluated counts as untouched.
            _event(identity_key="v2:wallstreetcn:5", source_row_ids={"wallstreetcn": ["5"]},
                   status="happened", event_time=now - timedelta(hours=2),
                   outcome_match_status=None),
        ]
    )
    health = build_health_counters(db)
    assert health["duplicate_title_groups"] == 1
    assert health["outcome_untouched"] == 1


def test_upcoming_scheduled_without_outcome_is_not_untouched():
    """Future events have no outcome yet by definition."""
    db = mongomock.MongoClient()["quant_data"]
    db.market_events.insert_one(_event(identity_key="v2:wallstreetcn:6",
                                       source_row_ids={"wallstreetcn": ["6"]},
                                       outcome_match_status=None))
    health = build_health_counters(db)
    assert health["outcome_untouched"] == 0


def test_cancelled_rows_are_excluded_from_health():
    db = mongomock.MongoClient()["quant_data"]
    now = datetime.now(timezone.utc)
    db.market_events.insert_one(
        _event(
            identity_key="c2f517cfb35eeb9946b3d0d276d69ac43a909f7b",
            status="cancelled",
            event_time=now - timedelta(days=1),
            source_row_ids={"wallstreetcn": ["15940"]},
        )
    )
    health = build_health_counters(db)
    assert health["scheduled_but_past"] == 0
    assert health["unreachable_keys"] == 0
    assert health["outcome_untouched"] == 0
    assert health["ok"] is True


def test_expected_v2_key_for_macro_and_corporate():
    now = datetime.now(timezone.utc)
    macro = _event(
        identity_key="legacy",
        title="美国11月CPI同比",
        event_time=now + timedelta(days=1),
        sources=[{"name": "baidu"}],
        source_row_ids={},
        region="US",
    )
    key = expected_v2_key(macro)
    assert key is not None and len(key) == 40

    corp = _event(
        identity_key="legacy",
        title="领先股份(603991.SH) 限售解禁",
        event_time=now + timedelta(days=2),
        sources=[{"name": "em_restricted"}],
        source_row_ids={},
        symbol="603991.SH",
        event_subtype="restricted_release",
        category="corporate",
    )
    key_corp = expected_v2_key(corp)
    assert key_corp is not None and len(key_corp) == 40


def test_normalize_region_maps_chinese_country_names():
    """Chinese country names made the region filter useless for those rows."""
    from quant_data_engine.market_events.identity import normalize_region

    assert normalize_region("西班牙") == "ES"
    assert normalize_region("加拿大") == "CA"
    assert normalize_region("新西兰") == "NZ"
    assert normalize_region("沙特阿拉伯") == "SA"
    assert normalize_region("以色列") == "IL"
    assert normalize_region("瑞士") == "CH"
    assert normalize_region("中国香港") == "HK"
    assert normalize_region("美国") == "US"
    assert normalize_region("US") == "US"


def test_extract_ref_period_uses_the_shanghai_year():
    """An event in the first hours of 1 January belongs to that year."""
    from datetime import datetime, timezone
    from quant_data_engine.market_events.identity import extract_ref_period

    # 2026-12-31 18:00 UTC == 2027-01-01 02:00 CST — the UTC year is wrong.
    event_time = datetime(2026, 12, 31, 18, 0, tzinfo=timezone.utc)
    assert extract_ref_period("12月CPI同比", event_time) == "2027-12"


def test_cleanup_keeps_a_tombstone():
    from datetime import datetime, timedelta, timezone
    from quant_data_engine.market_events.repository import cleanup_old_events

    class _Col:
        def __init__(self, docs):
            self.store = {d["identity_key"]: dict(d) for d in docs}

        def find(self, query):
            cutoff = query["event_time"]["$lt"]
            return [d for d in self.store.values() if d["event_time"] < cutoff]

        def delete_many(self, query):
            cutoff = query["event_time"]["$lt"]
            victims = [k for k, d in self.store.items() if d["event_time"] < cutoff]
            for k in victims:
                self.store.pop(k)
            return type("R", (), {"deleted_count": len(victims)})()

    class _Tomb:
        def __init__(self):
            self.rows = {}

        def update_one(self, filt, update, upsert=False):
            self.rows[filt["identity_key"]] = update["$set"]

    now = datetime.now(timezone.utc)
    old = {
        "identity_key": "old-1",
        "title": "旧事件",
        "event_time": now - timedelta(days=20),
        "status": "happened",
    }
    col = _Col([old])
    tomb = _Tomb()
    n = cleanup_old_events(col, 14, now, tombstone_col=tomb)
    assert n == 1
    assert "old-1" not in col.store
    assert tomb.rows["old-1"]["title"] == "旧事件"
    assert tomb.rows["old-1"]["tombstone_reason"] == "retention>14d"
