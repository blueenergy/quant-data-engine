"""MongoDB persistence for market_events collection."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set

from pymongo import ASCENDING, MongoClient
from pymongo.collection import Collection

from quant_data_engine.market_events.normalizer import merge_source_row_ids

logger = logging.getLogger(__name__)

COLLECTION_NAME = "market_events"
TOMBSTONE_COLLECTION_NAME = "market_events_tombstones"

# Statuses that a later sync cycle must not silently roll back to "scheduled".
# "cancelled" also covers rows retired by the orphan sweep.
TERMINAL_STATUSES = {"cancelled", "superseded"}
# Marks rows cancelled by the orphan sweep (as opposed to a manual curation).
# Sweep-cancelled rows may be revived if the upstream row comes back.
ORPHAN_SWEEP_MARKER = "orphan_sweep"


def get_collection(client: MongoClient, db_name: str) -> Collection:
    col = client[db_name][COLLECTION_NAME]
    col.create_index([("identity_key", ASCENDING)], unique=True)
    col.create_index([("event_time", ASCENDING)])
    col.create_index([("importance", ASCENDING), ("event_time", ASCENDING)])
    col.create_index([("symbol", ASCENDING), ("event_time", ASCENDING)])
    return col


def get_tombstone_collection(client: MongoClient, db_name: str) -> Collection:
    """Where retired events are kept for later explanation."""
    col = client[db_name][TOMBSTONE_COLLECTION_NAME]
    col.create_index([("identity_key", ASCENDING)], unique=True)
    col.create_index([("tombstoned_at", ASCENDING)])
    return col


def _merge_sources(existing: List[Dict[str, Any]], incoming: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    out = list(existing or [])
    seen = {s.get("name") for s in out}
    for src in incoming or []:
        name = src.get("name")
        if name and name not in seen:
            out.append(src)
            seen.add(name)
    return out


def _merge_metrics(existing: Optional[Dict[str, Any]], incoming: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Field-wise merge: keep existing non-null values when incoming is null/empty."""
    out = dict(existing or {})
    for key, value in (incoming or {}).items():
        if value is None or value == "":
            continue
        out[key] = value
    return out


def _build_update(
    existing: Dict[str, Any], doc: Dict[str, Any]
) -> Dict[str, Any]:
    """The $set/$unset pair applied to an existing document."""
    update = {
        "title": doc.get("title"),
        "event_time": doc.get("event_time"),
        "region": doc.get("region"),
        "category": doc.get("category"),
        "event_subtype": doc.get("event_subtype"),
        "symbol": doc.get("symbol"),
        "symbol_name": doc.get("symbol_name"),
        "metric_code": doc.get("metric_code"),
        "ref_period": doc.get("ref_period"),
        "importance": doc.get("importance"),
        "status": doc.get("status"),
        "is_placeholder": doc.get("is_placeholder"),
        "time_is_default": doc.get("time_is_default"),
        "metrics": _merge_metrics(existing.get("metrics"), doc.get("metrics")),
        "sources": _merge_sources(existing.get("sources"), doc.get("sources")),
        "source_row_ids": merge_source_row_ids(
            existing.get("source_row_ids"), doc.get("source_row_ids")
        ),
        "updated_at": doc.get("updated_at"),
        "fetched_at": doc.get("fetched_at"),
    }
    if existing.get("llm_brief") is not None:
        update.pop("llm_brief", None)
    if existing.get("llm_brief_post") is not None:
        update.pop("llm_brief_post", None)
    if existing.get("related_news"):
        update.pop("related_news", None)
    if existing.get("outcome_news"):
        update.pop("outcome_news", None)
    # A row retired by the orphan sweep (or curated by hand) must not be
    # resurrected as "scheduled" just because the upstream feed still
    # lists it. Sweep-cancelled rows are revived when the row comes back.
    existing_status = str(existing.get("status") or "")
    unset_fields: Dict[str, Any] = {}
    if existing_status in TERMINAL_STATUSES:
        update.pop("status", None)
        if existing.get("superseded_by") == ORPHAN_SWEEP_MARKER:
            update["status"] = doc.get("status")
            update["orphan_absent_cycles"] = 0
            unset_fields = {
                "superseded_at": "",
                "superseded_reason": "",
                "superseded_by": "",
            }
    op: Dict[str, Any] = {"$set": update}
    if unset_fields:
        op["$unset"] = unset_fields
    return op


def _merge_legacy_into(col: Collection, target: Dict[str, Any], legacy: Dict[str, Any]) -> None:
    """Fold a pre-v2 row into its v2 counterpart, then delete the legacy row."""
    update: Dict[str, Any] = {
        "metrics": _merge_metrics(target.get("metrics"), legacy.get("metrics")),
        "sources": _merge_sources(target.get("sources"), legacy.get("sources")),
        "source_row_ids": merge_source_row_ids(
            target.get("source_row_ids"), legacy.get("source_row_ids")
        ),
    }
    for field in ("related_news", "outcome_news", "llm_brief", "llm_brief_post"):
        if target.get(field) in (None, [], {}) and legacy.get(field) not in (None, [], {}):
            update[field] = legacy[field]
    for field in ("outcome_match_status", "outcome_matched_at", "orphan_absent_cycles"):
        if target.get(field) is None and legacy.get(field) is not None:
            update[field] = legacy[field]
    col.update_one({"identity_key": target["identity_key"]}, {"$set": update})
    col.delete_one({"identity_key": legacy["identity_key"]})


def _find_by_row_id(col: Collection, doc: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Find a document that holds exactly this upstream id.

    A document carrying several ids is a legacy collapse of several upstream
    rows (the one-year and five-year LPR once shared a key). Adopting it for a
    single incoming row would re-collapse them, so such documents are skipped.
    """
    for source, ids in (doc.get("source_row_ids") or {}).items():
        for row_id in ids:
            found = col.find_one({f"source_row_ids.{source}": str(row_id)})
            if found is None:
                continue
            found_ids = [str(x) for x in (found.get("source_row_ids") or {}).get(source, [])]
            if len(found_ids) > 1:
                continue
            return found
    return None


def _merge_duplicate_row_ids(col: Collection, target: Dict[str, Any]) -> int:
    """Fold any other document sharing this row's upstream ids into it.

    Upstream may retitle a row without changing its id. The new title then lands
    on a fresh v2 key while the old row keeps the same source_row_ids under its
    old key; the sweep sees the id still upstream and leaves both alone. Merge
    the strays into the surviving row.
    """
    # Re-read so the id list reflects this cycle's $set.
    target = col.find_one({"identity_key": target["identity_key"]}) or target
    # A target holding several ids is a legacy collapse (one-year + five-year
    # LPR). Its extra ids belong to other events, so using them to hunt strays
    # would swallow those events' rows. Leave the collapse for a human/health
    # counter to surface instead of making it worse.
    for ids in (target.get("source_row_ids") or {}).values():
        if len([str(x) for x in (ids or [])]) > 1:
            return 0
    merged = 0
    for source, ids in (target.get("source_row_ids") or {}).items():
        for row_id in ids:
            strays = list(
                col.find(
                    {
                        f"source_row_ids.{source}": str(row_id),
                        "identity_key": {"$ne": target["identity_key"]},
                    }
                )
            )
            for stray in strays:
                # Never absorb a legacy multi-id collapse: it stands for other
                # upstream events as well (see _find_by_row_id).
                stray_ids = [str(x) for x in (stray.get("source_row_ids") or {}).get(source, [])]
                if len(stray_ids) > 1:
                    continue
                _merge_legacy_into(col, target, stray)
                merged += 1
    return merged


def upsert_events(col: Collection, docs: List[Dict[str, Any]]) -> int:
    changed = 0
    for doc in docs:
        key = doc["identity_key"]
        existing = col.find_one({"identity_key": key})

        # A row written under the pre-v2 formula may still sit under its old
        # key. Adopt it in place (or fold it into the v2 row when both exist)
        # instead of leaving a duplicate behind until retention deletes it.
        legacy_key = doc.get("legacy_identity_key")
        legacy = None
        if legacy_key and legacy_key != key:
            legacy = col.find_one({"identity_key": legacy_key})
        if legacy is not None:
            if existing is None:
                col.update_one({"identity_key": legacy_key}, {"$set": {"identity_key": key}})
                existing = col.find_one({"identity_key": key})
            elif str(existing.get("_id")) != str(legacy.get("_id")):
                _merge_legacy_into(col, existing, legacy)

        # The upstream id is the authoritative identity: a title rewrite leaves
        # the old row under its title-derived key while the new one lands here.
        if existing is None:
            by_id = _find_by_row_id(col, doc)
            if by_id is not None and by_id.get("identity_key") != key:
                col.update_one(
                    {"identity_key": by_id["identity_key"]},
                    {"$set": {"identity_key": key}},
                )
                existing = col.find_one({"identity_key": key})

        if existing:
            op = _build_update(existing, doc)
            op["$set"]["identity_key"] = key
            col.update_one({"identity_key": key}, op)
            _merge_duplicate_row_ids(col, existing)
        else:
            col.insert_one(doc)
        changed += 1
    return changed


def mark_past_events_happened(col: Collection, now: Optional[datetime] = None) -> int:
    """Flip overdue scheduled events to happened even if not re-fetched this cycle."""
    now = now or datetime.now(timezone.utc)
    result = col.update_many(
        {"status": "scheduled", "event_time": {"$lt": now}},
        {"$set": {"status": "happened", "updated_at": now}},
    )
    return int(result.modified_count or 0)


def cleanup_old_events(
    col: Collection,
    retention_days: int,
    now: Optional[datetime] = None,
    tombstone_col: Optional[Collection] = None,
) -> int:
    """Retire events past the retention window.

    A hard delete left no trace: an event that a strategy referenced could not
    be explained afterwards ("this row was there yesterday"). Copy the row into
    a tombstone collection first, then drop it from the live collection.
    """
    now = now or datetime.now(timezone.utc)
    cutoff = now - timedelta(days=retention_days)
    stale = list(col.find({"event_time": {"$lt": cutoff}}))
    if not stale:
        return 0
    if tombstone_col is not None:
        for doc in stale:
            record = dict(doc)
            record["tombstoned_at"] = now
            record["tombstone_reason"] = f"retention>{retention_days}d"
            record.pop("_id", None)
            tombstone_col.update_one(
                {"identity_key": doc.get("identity_key")}, {"$set": record}, upsert=True
            )
    result = col.delete_many({"event_time": {"$lt": cutoff}})
    return int(result.deleted_count or 0)


def _stored_row_ids(doc: Dict[str, Any], source: str) -> List[str]:
    """Native upstream row ids stored for one source."""
    stored = doc.get("source_row_ids") or {}
    return [str(x) for x in (stored.get(source) or []) if str(x)]


def sweep_orphan_events(
    col: Collection,
    *,
    row_ids_by_source: Optional[Dict[str, Set[str]]] = None,
    sweep_sources: Optional[Set[str]] = None,
    min_absent_cycles: int = 2,
    window_start: Optional[datetime] = None,
    window_end: Optional[datetime] = None,
    now: Optional[datetime] = None,
) -> Dict[str, int]:
    """Cancel rows that vanished from the upstream calendar feed.

    Upstream macro calendars retitle and re-time rows in place (the
    「关于特朗普罢免美联储理事库克的听证会将举行」 row is now
    「白宫就罢免美联储理事库克举行听证会」, 21:00 instead of 12:02), and a
    forecast placeholder may be replaced by the confirmed event on another date.
    Neither the title nor our derived identity_key survives that, so the orphan
    test uses the upstream native row id, which stays with the row.

    A row is judged an orphan only when
      1. it is still "scheduled" (past/happened rows are pruned upstream
         routinely and must not be touched),
      2. every calendar source it came from exposes native row ids, and none
         of those ids is present upstream any more (rows without ids — e.g.
         legacy documents, or sources without a stable id — are skipped: we
         cannot tell "upstream dropped it" from "we could not look"),
      3. it has been absent for `min_absent_cycles` consecutive cycles.

    Rows are cancelled rather than deleted so the calendar keeps an audit trail.
    """
    now = now or datetime.now(timezone.utc)
    live_ids = {k: {str(x) for x in (v or set())} for k, v in (row_ids_by_source or {}).items()}
    sources = set(sweep_sources or ())
    stats = {
        "checked": 0,
        "marked": 0,
        "skipped_source": 0,
        "skipped_no_ids": 0,
        "reset": 0,
    }
    if not sources or not live_ids:
        return stats

    query: Dict[str, Any] = {"status": "scheduled"}
    window: Dict[str, Any] = {}
    if window_start is not None:
        window["$gte"] = window_start
    if window_end is not None:
        window["$lte"] = window_end
    query["event_time"] = window or {"$gte": now}

    for doc in col.find(query):
        if not doc.get("event_time"):
            continue
        src_names = {
            str(s.get("name") or "")
            for s in (doc.get("sources") or [])
            if s.get("name")
        }
        if not src_names or not src_names.issubset(sources):
            stats["skipped_source"] += 1
            continue

        src_names = {s for s in src_names if s in live_ids}
        if not src_names:
            stats["skipped_no_ids"] += 1
            continue
        # Every calendar source must expose ids for this row; otherwise we
        # cannot prove the row is gone.
        doc_ids = {s: _stored_row_ids(doc, s) for s in src_names}
        if not all(doc_ids[s] for s in src_names):
            stats["skipped_no_ids"] += 1
            continue

        key = doc.get("identity_key")
        still_there = any(
            any(row_id in live_ids.get(source, set()) for row_id in doc_ids[source])
            for source in src_names
        )
        if still_there:
            if doc.get("orphan_absent_cycles"):
                col.update_one(
                    {"identity_key": key},
                    {"$set": {"orphan_absent_cycles": 0, "updated_at": now}},
                )
                stats["reset"] += 1
            continue

        absent = int(doc.get("orphan_absent_cycles") or 0) + 1
        stats["checked"] += 1
        if absent < max(1, int(min_absent_cycles)):
            col.update_one(
                {"identity_key": key},
                {"$set": {"orphan_absent_cycles": absent, "updated_at": now}},
            )
            continue

        col.update_one(
            {"identity_key": key},
            {
                "$set": {
                    "status": "cancelled",
                    "orphan_absent_cycles": absent,
                    "superseded_at": now,
                    "superseded_reason": (
                        f"orphan_sweep: 上游日历源连续 {absent} 轮未再返回该行"
                        "（改期/撤稿/换标题），上游原生行 id 已从日历中消失"
                    ),
                    "superseded_by": ORPHAN_SWEEP_MARKER,
                    "updated_at": now,
                }
            },
        )
        stats["marked"] += 1
    return stats
