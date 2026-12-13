"""Persistence for the daily HK whole-market valuation snapshot."""
from __future__ import annotations

import logging
from typing import Any, Dict, Optional, Sequence

from pymongo import MongoClient, UpdateOne

logger = logging.getLogger(__name__)

HK_VALUATION_COLLECTION = "hk_daily_basic"


class HkValuationRepository:
    def __init__(
        self,
        mongo_uri: str,
        db_name: str,
        collection_name: str = HK_VALUATION_COLLECTION,
        *,
        ensure_indexes: bool = True,
    ):
        self.client = MongoClient(mongo_uri)
        self.db = self.client[db_name]
        self.collection = self.db[collection_name]
        if ensure_indexes:
            self._ensure_indexes()

    def _ensure_indexes(self) -> None:
        specs = [
            ("hk_daily_basic_trade_code", [("trade_date", 1), ("ts_code", 1)], {"unique": True}),
            ("hk_daily_basic_trade_pe", [("trade_date", 1), ("pe_ttm", 1)], {}),
            ("hk_daily_basic_trade_pb", [("trade_date", 1), ("pb", 1)], {}),
            ("hk_daily_basic_trade_mv", [("trade_date", 1), ("total_mv", -1)], {}),
        ]
        for name, keys, opts in specs:
            try:
                self.collection.create_index(keys, background=True, name=name, **opts)
            except Exception as exc:
                logger.warning(
                    "HK valuation index %s failed keys=%s opts=%s: %s",
                    name,
                    keys,
                    opts,
                    exc,
                )

    def upsert_rows(self, rows: Sequence[Dict[str, Any]]) -> int:
        """Upsert one snapshot.  Duplicate ``ts_code`` rows are collapsed (last wins)."""
        if not rows:
            return 0
        deduped: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            ts_code = str(row.get("ts_code") or "").strip()
            trade_date = str(row.get("trade_date") or "").strip()
            if not ts_code or not trade_date:
                continue
            deduped[ts_code] = row
        if not deduped:
            return 0
        ops = [
            UpdateOne(
                {"trade_date": row["trade_date"], "ts_code": row["ts_code"]},
                {"$set": row},
                upsert=True,
            )
            for row in deduped.values()
        ]
        result = self.collection.bulk_write(ops, ordered=False)
        return int((result.upserted_count or 0) + (result.modified_count or 0))

    def latest_trade_date(self) -> Optional[str]:
        doc = self.collection.find_one({}, {"trade_date": 1}, sort=[("trade_date", -1)])
        return str(doc["trade_date"]) if doc and doc.get("trade_date") else None

    def count_for_date(self, trade_date: str) -> int:
        return int(self.collection.count_documents({"trade_date": str(trade_date)}))

    def snapshot_summary(self, trade_date: str) -> Dict[str, int]:
        query = {"trade_date": str(trade_date)}
        return {
            "documents": int(self.collection.count_documents(query)),
            "pe_positive": int(self.collection.count_documents({**query, "pe_ttm": {"$gt": 0}})),
            "pe_non_positive": int(
                self.collection.count_documents({**query, "pe_ttm": {"$lte": 0}})
            ),
            "pe_missing": int(self.collection.count_documents({**query, "pe_ttm": None})),
        }


__all__ = ["HkValuationRepository", "HK_VALUATION_COLLECTION"]
