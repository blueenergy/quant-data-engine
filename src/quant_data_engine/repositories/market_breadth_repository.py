"""Persistence for intraday market breadth snapshots.

``market_breadth_daily`` lives in the data database (EOD, built from
``volume_price``); intraday snapshots live in the realtime database next to the
other minute-level market state collections.
"""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Any, Dict, Optional

from pymongo import ASCENDING, DESCENDING, MongoClient

logger = logging.getLogger(__name__)


class MarketBreadthIntradayRepository:
    COLLECTION = "market_breadth_intraday"

    def __init__(
        self,
        mongo_uri: str,
        data_db: str,
        realtime_db: str,
        *,
        ensure_indexes: bool = True,
    ):
        self.client = MongoClient(mongo_uri)
        self.data_db = self.client[data_db]
        self.realtime_db = self.client[realtime_db]
        self.coll = self.realtime_db[self.COLLECTION]
        if ensure_indexes:
            self._ensure_indexes()

    def _ensure_indexes(self) -> None:
        try:
            self.coll.create_index(
                [("trade_date", ASCENDING), ("snapshot_time", ASCENDING)],
                unique=True,
                name="market_breadth_intraday_date_time_uidx",
                background=True,
            )
            self.coll.create_index(
                [("trade_date", DESCENDING), ("snapshot_time", DESCENDING)],
                name="market_breadth_intraday_date_time_desc_idx",
                background=True,
            )
        except Exception as exc:  # pragma: no cover - index races are non-fatal
            logger.warning("MarketBreadthIntradayRepository index creation warning: %s", exc)

    def upsert_snapshot(self, doc: Dict[str, Any]) -> bool:
        payload = dict(doc)
        payload["updated_at"] = datetime.utcnow()
        self.coll.update_one(
            {"trade_date": payload["trade_date"], "snapshot_time": payload["snapshot_time"]},
            {"$set": payload},
            upsert=True,
        )
        return True

    def has_snapshot(self, trade_date: str, snapshot_time: str) -> bool:
        return (
            self.coll.find_one(
                {"trade_date": trade_date, "snapshot_time": snapshot_time}, {"_id": 1}
            )
            is not None
        )

    def latest_snapshot(self, trade_date: Optional[str] = None) -> Optional[Dict[str, Any]]:
        query = {"trade_date": trade_date} if trade_date else {}
        return self.coll.find_one(query, {"_id": 0}, sort=[("snapshot_time", DESCENDING)])
