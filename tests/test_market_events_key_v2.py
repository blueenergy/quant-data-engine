"""Tests for the v2 identity key and legacy migration (2026-12-11 refactor).

The pre-v2 key was derived from the title, so upstream retitles created a new
key and orphaned the old row. v2 keys on the upstream native row id when the
source exposes one.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from quant_data_engine.market_events.identity import (
    build_identity_key,
    build_legacy_identity_key,
    normalize_title,
)
from quant_data_engine.market_events.normalizer import merge_documents
from quant_data_engine.market_events.repository import upsert_events


class _FakeCol:
    def __init__(self, docs: Optional[List[Dict[str, Any]]] = None):
        self.store: Dict[str, Dict[str, Any]] = {}
        for doc in docs or []:
            self.store[doc["identity_key"]] = dict(doc)

    def find_one(self, query):
        if isinstance(query.get("identity_key"), str):
            return self.store.get(query["identity_key"])
        rows = self.find(query)
        return rows[0] if rows else None

    def find(self, query):
        return [doc for doc in self.store.values() if self._match(doc, query)]

    @staticmethod
    def _match(doc: Dict[str, Any], query: Dict[str, Any]) -> bool:
        for field, cond in query.items():
            if field.startswith("source_row_ids."):
                source = field.split(".", 1)[1]
                ids = [str(x) for x in (doc.get("source_row_ids") or {}).get(source, [])]
                if str(cond) not in ids:
                    return False
                continue
            value = doc.get(field)
            if isinstance(cond, dict) and "$ne" in cond:
                if value == cond["$ne"]:
                    return False
            elif value != cond:
                return False
        return True

    def insert_one(self, doc):
        self.store[doc["identity_key"]] = dict(doc)

    def update_one(self, filt, update):
        doc = self.store.get(filt["identity_key"])
        if doc is None:
            return
        for field, value in (update.get("$set") or {}).items():
            doc[field] = value
            if field == "identity_key":
                # A real Mongo index moves with the field; drop the old entry.
                if filt["identity_key"] != value:
                    self.store.pop(filt["identity_key"], None)
                self.store[value] = doc
        for field in (update.get("$unset") or {}):
            doc.pop(field, None)

    def delete_one(self, filt):
        self.store.pop(filt["identity_key"], None)


def _raw_doc(**over) -> Dict[str, Any]:
    now = datetime.now(timezone.utc)
    doc = {
        "_id": f"id-{over.get('identity_key', 'x')}",
        "identity_key": "v2:wallstreetcn:15976",
        "legacy_identity_key": "legacy-hash",
        "title": "中央经济工作会议在北京举行",
        "event_time": now + timedelta(days=1),
        "region": "CN",
        "category": "macro_data",
        "event_subtype": None,
        "symbol": None,
        "symbol_name": None,
        "metric_code": None,
        "ref_period": "2026-12",
        "importance": 4,
        "status": "scheduled",
        "metrics": {},
        "sources": [{"name": "wallstreetcn", "raw_title": "中央经济工作会议在北京举行"}],
        "source_row_ids": {"wallstreetcn": ["15976"]},
        "updated_at": now,
        "fetched_at": now,
    }
    doc.update(over)
    return doc


def test_key_stable_across_upstream_retitle_and_retime():
    """The row id survives upstream edits; the title does not."""
    k1 = build_identity_key(
        kind="macro", region="US", title="关于特朗普罢免美联储理事库克的听证会将举行",
        event_date="2026-12-14", source_name="wallstreetcn", source_row_id="15643",
    )
    k2 = build_identity_key(
        kind="macro", region="US", title="白宫就罢免美联储理事库克举行听证会",
        event_date="2026-12-14", source_name="wallstreetcn", source_row_id="15643",
    )
    assert k1 == k2
    assert k1 == "v2:wallstreetcn:15643"


def test_key_falls_back_to_content_hash_without_row_id():
    k = build_identity_key(kind="macro", region="CN", title="11月零售销售环比", event_date="2026-12-16")
    assert k.startswith("v2:") is False  # sha1 hex, not a prefixed id key
    assert len(k) == 40


def test_legacy_key_differs_from_v2_key():
    kwargs = dict(kind="macro", region="CN", title="中央经济工作会议", event_date="2026-12-15")
    assert build_identity_key(**kwargs) != build_legacy_identity_key(**kwargs)


def test_legacy_key_is_title_derived_by_design():
    """Sanity check the legacy formula so migration tests are meaningful."""
    legacy = build_legacy_identity_key(
        kind="macro", region="CN", title="中央经济工作会议（预计12月中旬召开）",
        event_date="2026-12-15",
    )
    assert legacy == build_legacy_identity_key(
        kind="macro", region="CN", title="中央经济工作会议（预计12月中旬召开）",
        event_date="2026-12-15",
    )
    # Same event, retitled upstream -> different legacy key (the bug).
    assert legacy != build_legacy_identity_key(
        kind="macro", region="CN", title="中央经济工作会议在北京举行",
        event_date="2026-12-09",
    )


def test_upsert_migrates_legacy_row_in_place():
    """A v2 row lands; the old row is still under its title-derived key."""
    old = {
        "_id": "old",
        "identity_key": "legacy-hash",
        "title": "中央经济工作会议（预计12月中旬召开）",
        "event_time": datetime.now(timezone.utc) + timedelta(days=4),
        "status": "scheduled",
        "importance": 4,
        "sources": [{"name": "wallstreetcn"}],
        "metrics": {},
        "outcome_news": [{"title": "新华社通稿"}],
    }
    col = _FakeCol([old])
    n = upsert_events(col, [_raw_doc()])
    assert n == 1
    assert "legacy-hash" not in col.store
    migrated = col.store["v2:wallstreetcn:15976"]
    assert migrated["title"] == "中央经济工作会议在北京举行"
    assert migrated["source_row_ids"] == {"wallstreetcn": ["15976"]}
    # Outcome data survives the migration.
    assert migrated["outcome_news"] == [{"title": "新华社通稿"}]


def test_upsert_merges_on_key_collision_instead_of_duplicating():
    """Both the legacy row and a v2 row exist: fold old into new, drop old."""
    now = datetime.now(timezone.utc)
    target = {
        "_id": "new",
        "identity_key": "v2:wallstreetcn:15976",
        "title": "中央经济工作会议在北京举行",
        "event_time": now + timedelta(days=1),
        "status": "scheduled",
        "importance": 4,
        "sources": [{"name": "wallstreetcn"}],
        "metrics": {"actual": "1"},
        "source_row_ids": {"wallstreetcn": ["15976"]},
    }
    old = {
        "_id": "old",
        "identity_key": "legacy-hash",
        "title": "中央经济工作会议（预计12月中旬召开）",
        "event_time": now + timedelta(days=4),
        "status": "happened",
        "importance": 4,
        "sources": [{"name": "baidu"}],
        "metrics": {"forecast": "0"},
        "outcome_news": [{"title": "通稿"}],
    }
    col = _FakeCol([target, old])
    upsert_events(col, [_raw_doc()])
    assert "legacy-hash" not in col.store
    merged = col.store["v2:wallstreetcn:15976"]
    assert {s["name"] for s in merged["sources"]} == {"wallstreetcn", "baidu"}
    assert merged["metrics"] == {"actual": "1", "forecast": "0"}
    assert merged["outcome_news"] == [{"title": "通稿"}]


def test_merge_documents_keeps_losing_row_as_variant():
    """Two series colliding on one key must not silently overwrite each other."""
    now = datetime.now(timezone.utc)
    one_year = {
        "identity_key": "k",
        "title": "12月一年期贷款市场报价利率(LPR)",
        "event_time": now,
        "importance": 3,
        "metric_code": "LPR_1Y",
        "ref_period": "2026-12",
        "region": "CN",
        "metrics": {"actual": "3.10"},
        "sources": [{"name": "wallstreetcn"}],
    }
    five_year = {
        "identity_key": "k",
        "title": "12月五年期贷款市场报价利率(LPR)",
        "event_time": now,
        "importance": 3,
        "metric_code": "LPR_5Y",
        "ref_period": "2026-12",
        "region": "CN",
        "metrics": {"actual": "3.60"},
        "sources": [{"name": "wallstreetcn"}],
    }
    merged = merge_documents([one_year, five_year])
    assert len(merged) == 1
    doc = merged[0]
    assert "variants" in doc
    assert len(doc["variants"]) == 1
    titles = {doc["title"], doc["variants"][0]["title"]}
    assert titles == {
        "12月一年期贷款市场报价利率(LPR)",
        "12月五年期贷款市场报价利率(LPR)",
    }
    # The losing row's values survive in the variant.
    assert doc["variants"][0]["metrics"]["actual"] in {"3.10", "3.60"}


def test_merge_documents_promotes_higher_importance_row_to_primary():
    now = datetime.now(timezone.utc)
    low = {
        "identity_key": "k",
        "title": "低重要性",
        "event_time": now,
        "importance": 2,
        "metrics": {},
        "sources": [{"name": "wallstreetcn"}],
    }
    high = {
        "identity_key": "k",
        "title": "高重要性",
        "event_time": now,
        "importance": 4,
        "metrics": {},
        "sources": [{"name": "baidu"}],
    }
    merged = merge_documents([low, high])
    doc = merged[0]
    assert doc["title"] == "高重要性"
    assert doc["importance"] == 4
    assert doc["variants"][0]["title"] == "低重要性"


def test_upsert_folds_stray_duplicate_sharing_the_same_row_id():
    """Upstream retitled row 16058; the old title-derived row must be folded in."""
    now = datetime.now(timezone.utc)
    stray = {
        "_id": "old",
        "identity_key": "c2f517cfb35eeb9946b3d0d276d69ac43a909f7b",
        "title": "习近平将赴美国出席二十国集团领导人峰会",
        "event_time": now + timedelta(days=1),
        "status": "scheduled",
        "importance": 4,
        "sources": [{"name": "wallstreetcn"}],
        "metrics": {},
        "source_row_ids": {"wallstreetcn": ["16058"]},
        "related_news": [{"title": "旧关联"}],
    }
    col = _FakeCol([stray])
    incoming = _raw_doc(identity_key="v2:wallstreetcn:16058",
                        title="中方将赴美国出席二十国集团领导人峰会",
                        legacy_identity_key="different-legacy-hash",
                        source_row_ids={"wallstreetcn": ["16058"]})
    upsert_events(col, [incoming])
    assert len(col.store) == 1
    merged = col.store["v2:wallstreetcn:16058"]
    assert merged["title"] == "中方将赴美国出席二十国集团领导人峰会"
    assert merged["related_news"] == [{"title": "旧关联"}]


def test_legacy_multi_id_collapse_is_not_adopted():
    """A row carrying several upstream ids stands for several events.

    The one-year and five-year LPR were once collapsed onto one document
    (source_row_ids = [1600163, 1600162]). A later sync for the five-year row
    must not adopt that document and re-collapse them.
    """
    now = datetime.now(timezone.utc)
    collapsed = {
        "_id": "collapsed",
        "identity_key": "v2:wallstreetcn:1600162",
        "title": "12月一年期贷款市场报价利率(LPR)",
        "event_time": now + timedelta(days=9),
        "status": "scheduled",
        "importance": 3,
        "sources": [{"name": "wallstreetcn"}],
        "metrics": {},
        "source_row_ids": {"wallstreetcn": ["1600163", "1600162"]},
    }
    col = _FakeCol([collapsed])
    five_year = _raw_doc(
        identity_key="v2:wallstreetcn:1600163",
        title="12月五年期贷款市场报价利率(LPR)",
        legacy_identity_key="five-year-legacy",
        source_row_ids={"wallstreetcn": ["1600163"]},
    )
    upsert_events(col, [five_year])
    # The collapsed row is left alone; the five-year row is inserted separately.
    assert col.store["v2:wallstreetcn:1600162"]["source_row_ids"] == {
        "wallstreetcn": ["1600163", "1600162"]
    }
    assert col.store["v2:wallstreetcn:1600163"]["title"] == "12月五年期贷款市场报价利率(LPR)"


def test_multi_id_target_is_not_used_to_hunt_strays():
    """The legacy LPR collapse must not swallow the rebuilt five-year row.

    It carries ids [1600163, 1600162]; looking up 1600163 as a stray would fold
    the freshly inserted five-year row back into it.
    """
    now = datetime.now(timezone.utc)
    collapsed = {
        "_id": "collapsed",
        "identity_key": "v2:wallstreetcn:1600162",
        "title": "12月一年期贷款市场报价利率(LPR)",
        "event_time": now + timedelta(days=9),
        "status": "scheduled",
        "importance": 3,
        "sources": [{"name": "wallstreetcn"}],
        "metrics": {},
        "source_row_ids": {"wallstreetcn": ["1600163", "1600162"]},
    }
    five_year = _raw_doc(
        identity_key="v2:wallstreetcn:1600163",
        title="12月五年期贷款市场报价利率(LPR)",
        legacy_identity_key="five-year-legacy",
        source_row_ids={"wallstreetcn": ["1600163"]},
    )
    col = _FakeCol([collapsed])
    upsert_events(col, [five_year])
    # Insert the five-year row first, then replay the year-one upsert (which
    # would previously scan its extra id and merge the five-year row away).
    upsert_events(col, [
        _raw_doc(identity_key="v2:wallstreetcn:1600162",
                 title="12月一年期贷款市场报价利率(LPR)",
                 legacy_identity_key="year-one-legacy",
                 source_row_ids={"wallstreetcn": ["1600162"]})
    ])
    assert "v2:wallstreetcn:1600163" in col.store
    assert col.store["v2:wallstreetcn:1600163"]["title"] == "12月五年期贷款市场报价利率(LPR)"
