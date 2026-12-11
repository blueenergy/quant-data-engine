"""Tests for the market-events orphan sweep.

Regression cover for the 2026-12-11 incident: an upstream calendar row
「中央经济工作会议（预计12月中旬召开）」 was re-dated upstream to 2026-12-09,
so the old identity_key became an orphan that kept rendering as a ★4
「未开始」 event until retention deleted it weeks later.

The sweep must key on the upstream native row id, not on the title: upstream
rewrites titles and times in place (「关于特朗普罢免美联储理事库克的听证会将
举行」 -> 「白宫就罢免美联储理事库克举行听证会」, 12:02 -> 21:00), so a
title- or identity_key-based test would cancel live events.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from quant_data_engine.market_events.repository import (
    ORPHAN_SWEEP_MARKER,
    sweep_orphan_events,
    upsert_events,
)


class _FakeCol:
    """Minimal collection stub: equality on status, range on event_time."""

    def __init__(self, docs: Optional[List[Dict[str, Any]]] = None):
        self.store: Dict[str, Dict[str, Any]] = {}
        for doc in docs or []:
            self.store[doc["identity_key"]] = dict(doc)

    def find_one(self, query):
        return self.store.get(query.get("identity_key"))

    def insert_one(self, doc):
        self.store[doc["identity_key"]] = dict(doc)

    def find(self, query):
        out = []
        for doc in self.store.values():
            if not self._match(doc, query):
                continue
            out.append(doc)
        return out

    def update_one(self, filt, update):
        key = filt["identity_key"]
        doc = self.store.get(key)
        if doc is None:
            return
        for field, value in (update.get("$set") or {}).items():
            doc[field] = value
        for field in (update.get("$unset") or {}):
            doc.pop(field, None)

    @staticmethod
    def _match(doc: Dict[str, Any], query: Dict[str, Any]) -> bool:
        for field, cond in query.items():
            value = doc.get(field)
            if isinstance(cond, dict) and ("$gte" in cond or "$lte" in cond or "$lt" in cond):
                if value is None:
                    return False
                if "$gte" in cond and value < cond["$gte"]:
                    return False
                if "$lte" in cond and value > cond["$lte"]:
                    return False
                if "$lt" in cond and value >= cond["$lt"]:
                    return False
            elif value != cond:
                return False
        return True


def _doc(key: str, *, title: str, days: int, status: str = "scheduled",
         source: str = "wallstreetcn", row_id: Optional[str] = "15851", **extra) -> Dict[str, Any]:
    now = datetime.now(timezone.utc)
    doc = {
        "identity_key": key,
        "title": title,
        "event_time": now + timedelta(days=days),
        "status": status,
        "importance": 4,
        "region": "CN",
        "category": "macro_data",
        "sources": [{"name": source}],
        "metrics": {},
    }
    if row_id:
        doc["source_row_ids"] = {source: [row_id]}
    doc.update(extra)
    return doc


def _sweep(col, *, live_ids=("15851",), min_cycles=2, window=None):
    now = datetime.now(timezone.utc)
    kw: Dict[str, Any] = {
        "row_ids_by_source": {"wallstreetcn": set(live_ids)},
        "sweep_sources": {"wallstreetcn", "baidu"},
        "min_absent_cycles": min_cycles,
        "now": now,
    }
    if window:
        kw["window_start"], kw["window_end"] = window
    return sweep_orphan_events(col, **kw)


def test_absent_row_is_cancelled_after_threshold_cycles():
    col = _FakeCol([_doc("k1", title="中央经济工作会议（预计12月中旬召开）", days=4, row_id="15940")])

    # Cycle 1: only counted, not cancelled yet.
    stats = _sweep(col, live_ids=(), min_cycles=2)
    assert stats["checked"] == 1
    assert stats["marked"] == 0
    assert col.store["k1"]["status"] == "scheduled"
    assert col.store["k1"]["orphan_absent_cycles"] == 1

    # Cycle 2: still absent -> cancelled with audit trail.
    stats = _sweep(col, live_ids=(), min_cycles=2)
    assert stats["marked"] == 1
    assert col.store["k1"]["status"] == "cancelled"
    assert col.store["k1"]["superseded_by"] == ORPHAN_SWEEP_MARKER
    assert "orphan_sweep" in col.store["k1"]["superseded_reason"]


def test_row_still_present_upstream_is_kept():
    col = _FakeCol([_doc("k1", title="关于特朗普罢免美联储理事库克的听证会将举行", days=3, row_id="15643")])
    stats = _sweep(col, live_ids=("15643", "15851"), min_cycles=2)
    assert stats["checked"] == 0
    assert stats["marked"] == 0
    assert col.store["k1"]["status"] == "scheduled"


def test_retitled_and_retimed_row_is_not_mistaken_for_an_orphan():
    """Upstream rewrote the title and the time but kept the row id."""
    col = _FakeCol([_doc("k1", title="白宫就罢免美联储理事库克举行听证会", days=3, row_id="15643")])
    stats = _sweep(col, live_ids=("15643",), min_cycles=2)
    assert stats["marked"] == 0
    assert col.store["k1"]["status"] == "scheduled"


def test_row_seen_upstream_resets_the_counter():
    col = _FakeCol([_doc("k1", title="中央经济工作会议（预计12月中旬召开）", days=4, row_id="15940")])
    _sweep(col, live_ids=(), min_cycles=2)
    assert col.store["k1"]["orphan_absent_cycles"] == 1

    stats = _sweep(col, live_ids=("15940",), min_cycles=2)
    assert stats["reset"] == 1
    assert col.store["k1"]["orphan_absent_cycles"] == 0
    assert col.store["k1"]["status"] == "scheduled"


def test_rows_without_native_ids_are_never_swept():
    """No id -> we cannot prove the row is gone, so it must not be touched."""
    col = _FakeCol([_doc("k1", title="某场会议", days=4, row_id=None)])
    stats = _sweep(col, live_ids=(), min_cycles=2)
    assert stats["skipped_no_ids"] == 1
    assert stats["marked"] == 0
    assert col.store["k1"]["status"] == "scheduled"
    assert "orphan_absent_cycles" not in col.store["k1"]


def test_rows_from_other_sources_are_never_swept():
    col = _FakeCol(
        [
            _doc("seed-1", title="2027年全国两会窗口", days=30, source="seed"),
            _doc("cn-1", title="限售解禁", days=3, source="em_restricted"),
        ]
    )
    stats = _sweep(col, live_ids=(), min_cycles=2)
    assert stats["skipped_source"] == 2
    assert stats["marked"] == 0
    assert col.store["seed-1"]["status"] == "scheduled"
    assert col.store["cn-1"]["status"] == "scheduled"


def test_happened_rows_are_not_swept():
    col = _FakeCol([_doc("k1", title="已发生的事件", days=-2, status="happened")])
    stats = _sweep(col, live_ids=(), min_cycles=2)
    assert stats["marked"] == 0
    assert col.store["k1"]["status"] == "happened"


def test_upsert_keeps_manually_cancelled_row_cancelled():
    col = _FakeCol(
        [
            {
                "identity_key": "k1",
                "title": "中央经济工作会议（预计12月中旬召开）",
                "status": "cancelled",
                "superseded_by": "seed|cn_central_economic_work_conf_2026",
                "sources": [{"name": "wallstreetcn"}],
                "metrics": {},
            }
        ]
    )
    upsert_events(col, [_incoming_doc()])
    assert col.store["k1"]["status"] == "cancelled"


def test_upsert_revives_row_cancelled_by_the_sweep():
    col = _FakeCol(
        [
            {
                "identity_key": "k1",
                "title": "中央经济工作会议（预计12月中旬召开）",
                "status": "cancelled",
                "superseded_by": ORPHAN_SWEEP_MARKER,
                "superseded_at": datetime.now(timezone.utc),
                "superseded_reason": "orphan_sweep: ...",
                "orphan_absent_cycles": 2,
                "sources": [{"name": "wallstreetcn"}],
                "metrics": {},
            }
        ]
    )
    upsert_events(col, [_incoming_doc()])
    doc = col.store["k1"]
    assert doc["status"] == "scheduled"
    assert doc["orphan_absent_cycles"] == 0
    assert "superseded_at" not in doc
    assert "superseded_by" not in doc


def test_upsert_records_upstream_native_row_ids():
    col = _FakeCol()
    upsert_events(col, [_incoming_doc()])
    assert col.store["k1"]["source_row_ids"] == {"wallstreetcn": ["15940"]}


def test_upsert_keeps_existing_row_ids_when_merging():
    col = _FakeCol()
    upsert_events(col, [_incoming_doc()])
    incoming = _incoming_doc()
    incoming["source_row_ids"] = {"wallstreetcn": ["15941"]}
    upsert_events(col, [incoming])
    assert col.store["k1"]["source_row_ids"] == {"wallstreetcn": ["15940", "15941"]}


def _incoming_doc() -> Dict[str, Any]:
    now = datetime.now(timezone.utc)
    return {
        "identity_key": "k1",
        "title": "中央经济工作会议（预计12月中旬召开）",
        "event_time": now + timedelta(days=4),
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
        "sources": [{"name": "wallstreetcn"}],
        "source_row_ids": {"wallstreetcn": ["15940"]},
        "updated_at": now,
        "fetched_at": now,
    }
