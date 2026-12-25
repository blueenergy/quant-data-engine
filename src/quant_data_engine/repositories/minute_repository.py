"""Repository for storing minute-level data in MongoDB."""
from __future__ import annotations

import logging
from typing import Mapping, Sequence

from pymongo import MongoClient, UpdateOne
import pandas as pd

logger = logging.getLogger(__name__)

class MinuteRepository:
    INDEX_KEY = [('symbol', 1), ('trade_date', -1)]
    INDEX_NAME = 'symbol_1_trade_date_-1'

    def __init__(self, mongo_uri: str, mongo_db: str, collection: str = 'minute_bars', sync_uri: str = None):
        self.client = MongoClient(mongo_uri)
        self.db = self.client[mongo_db]
        self.collection = self.db[collection]
        self._ensure_index(self.collection)

        self.sync_collection = None
        if sync_uri:
            try:
                self.sync_client = MongoClient(sync_uri)
                self.sync_db = self.sync_client[mongo_db]
                self.sync_collection = self.sync_db[collection]
                self._ensure_index(self.sync_collection)
                print(f"  [MinuteRepository] Secondary Sync DB connected ({sync_uri})")
            except Exception as e:
                print(f"  [MinuteRepository] Failed to connect to Sync DB: {e}")

    @staticmethod
    def _ensure_index(collection) -> None:
        """Ensure the ``(symbol, trade_date)`` upsert key is indexed.

        Every write in this repository is an ``UpdateOne`` keyed on this pair.
        Without the index each upsert scans the whole collection, turning a
        30k-row backfill into an O(n^2) job (observed: 35+ minutes for one
        symbol on an unindexed scratch collection; seconds after the index was
        added).  The production ``minute_bars`` collection already has this
        index, so the call is a no-op there.  A failure is logged but does not
        block writes -- the write still works, only slower.
        """
        try:
            collection.create_index(
                [('symbol', 1), ('trade_date', -1)],
                name='symbol_1_trade_date_-1',
            )
        except Exception:
            logger.warning(
                "failed to ensure (symbol, trade_date) index on %s",
                getattr(collection, 'full_name', collection),
                exc_info=True,
            )

    def upsert_minute_bars(self, code: str, df: pd.DataFrame):
        """Upsert minute bars for a given code."""
        # 统一处理 DataFrame 字段
        df = df.copy()
        
        # Handle different time column names from different sources
        time_col = None
        for col in df.columns:
            if col.lower() in ['datetime', 'time', 'timestamp']:
                time_col = col
                break
        
        if time_col is None:
            # Try to use index if it's datetime
            if isinstance(df.index, pd.DatetimeIndex):
                df = df.reset_index()
                time_col = df.columns[0]
        
        if time_col and time_col != 'datetime':
            df.rename(columns={time_col: 'datetime'}, inplace=True)
        
        if 'datetime' not in df.columns:
            raise ValueError(f"No datetime column found. Available columns: {df.columns.tolist()}")
        
        # Convert time column
        if df['datetime'].dtype in ['float64', 'int64', 'float', 'int']:
            # Detect if it's millisecond or second timestamp
            # Timestamps < 100000000000 (100 billion) are likely seconds
            # Timestamps >= 100000000000 are likely milliseconds
            is_ms = (df['datetime'] >= 100000000000).any()
            
            if is_ms:
                # Convert from milliseconds to Beijing time (UTC+8)
                df['datetime'] = pd.to_datetime(df['datetime'], unit='ms') + pd.Timedelta(hours=8)
            else:
                # Convert from seconds to Beijing time (UTC+8)
                df['datetime'] = pd.to_datetime(df['datetime'], unit='s') + pd.Timedelta(hours=8)
        else:
            df['datetime'] = pd.to_datetime(df['datetime'])
        
        df['trade_date'] = df['datetime'].dt.strftime('%Y%m%d%H%M')
        df['symbol'] = code
        if 'vol' in df.columns:
            df.rename(columns={'vol': 'volume'}, inplace=True)
        # 只保留需要的字段
        keep_cols = ['symbol', 'trade_date', 'open', 'high', 'low', 'close', 'volume', 'amount']
        df = df[[col for col in keep_cols if col in df.columns]]
        records = df.to_dict('records')
        print(f"  [Repository] First record sample: {records[0] if records else 'empty'}")
        ops = [
            UpdateOne(
                {"symbol": record["symbol"], "trade_date": record["trade_date"]},
                {"$set": record},
                upsert=True
            )
            for record in records
        ]
        
        # Check before write
        count_before = self.collection.count_documents({'symbol': code})
        
        # Execute bulk write and verify
        if ops:
            try:
                # Primary DB write
                result = self.collection.bulk_write(ops)
                written = result.inserted_count + result.modified_count
                print(f"  [Repository] Wrote {written} records to database")
                print(f"  [Repository] Details - Inserted: {result.inserted_count}, Upserted: {result.upserted_count}, Modified: {result.modified_count}")
                
                # Secondary Sync DB write (mirroring)
                if self.sync_collection is not None:
                    try:
                        sync_result = self.sync_collection.bulk_write(ops)
                        sync_written = sync_result.inserted_count + sync_result.modified_count
                        print(f"  [Mirror] Wrote {sync_written} records to Mirror DB")
                    except Exception as e:
                        print(f"  [Mirror] ERROR in bulk_write to Mirror DB: {e}")
                        
            except Exception as e:
                print(f"  [Repository] ERROR in bulk_write: {e}")
        else:
            print(f"  [Repository] No records to write")
        
        # Check after write
        count_after = self.collection.count_documents({'symbol': code})
        print(f"  [Repository] Records before: {count_before}, after: {count_after}")

    def upsert_bar_records(self, records: Sequence[Mapping]) -> int:
        """Upsert already-keyed 1m rows ``{symbol, trade_date, OHLCV}``.

        ``trade_date`` must already be ``YYYYMMDDHHMM``. Last record wins when the
        same ``(symbol, trade_date)`` appears more than once in ``records``.
        """
        by_key: dict[tuple[str, str], dict] = {}
        for raw in records:
            symbol = str(raw.get("symbol") or "").strip()
            trade_date = str(raw.get("trade_date") or "").strip()
            if not symbol or not trade_date:
                continue
            record = {
                "symbol": symbol,
                "trade_date": trade_date,
                "open": raw.get("open"),
                "high": raw.get("high"),
                "low": raw.get("low"),
                "close": raw.get("close"),
                "volume": raw.get("volume"),
            }
            # Omit ``amount`` when the source did not provide it: ``$set`` with
            # None would wipe an amount already stored by another path.
            amount = raw.get("amount")
            if amount is not None:
                record["amount"] = amount
            # Pipeline provenance (e.g. ``..._shm`` after the shared-memory
            # cutover). Only stamped when the producer supplies it, so writers
            # that do not tag bars keep their stored docs untouched.
            source_mode = raw.get("source_mode")
            if source_mode:
                record["source_mode"] = source_mode
            by_key[(symbol, trade_date)] = record
        if not by_key:
            return 0
        ops = [
            UpdateOne(
                {"symbol": record["symbol"], "trade_date": record["trade_date"]},
                {"$set": record},
                upsert=True,
            )
            for record in by_key.values()
        ]
        result = self.collection.bulk_write(ops)
        written = int(result.inserted_count + result.modified_count + result.upserted_count)
        if self.sync_collection is not None:
            try:
                self.sync_collection.bulk_write(ops)
            except Exception:
                logger.exception("minute_bars mirror bulk_write failed")
        logger.info("minute_bars upserted %d records", written)
        return written
