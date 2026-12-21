from __future__ import annotations

from datetime import datetime
from typing import Any

import pandas as pd

from quant_data_engine.tasks.run_market_breadth_intraday import run_once
from quant_data_engine.tools.risk_scanner.breadth_realtime import compute_realtime_breadth


def _trade_cal(start: str, end: str) -> pd.DataFrame:
    dates = pd.date_range(start, end, freq="B")
    return pd.DataFrame({"cal_date": [d.strftime("%Y%m%d") for d in dates], "is_open": 1})


def test_realtime_breadth_uses_eod_normal_universe() -> None:
    trade_date = "20261221"
    trade_cal = _trade_cal("2025-01-01", "2026-12-21")
    stock_info = [
        {"symbol": "000001.SZ", "ts_code": "000001.SZ", "name": "正常A", "list_date": "20200101", "list_status": "L", "delist_date": None},
        {"symbol": "000002.SZ", "ts_code": "000002.SZ", "name": "正常B", "list_date": "20200101", "list_status": "L", "delist_date": None},
        {"symbol": "000003.SZ", "ts_code": "000003.SZ", "name": "正常C", "list_date": "20200101", "list_status": "L", "delist_date": None},
        {"symbol": "000004.SZ", "ts_code": "000004.SZ", "name": "ST某某", "list_date": "20200101", "list_status": "L", "delist_date": None},
        {"symbol": "000005.SZ", "ts_code": "000005.SZ", "name": "退市B", "list_date": "20200101", "list_status": "D", "delist_date": None},
        {"symbol": "000006.SZ", "ts_code": "000006.SZ", "name": "退市C", "list_date": "20200101", "list_status": "L", "delist_date": "20260101"},
        {"symbol": "000007.SZ", "ts_code": "000007.SZ", "name": "新股D", "list_date": "20261101", "list_status": "L", "delist_date": None},
        {"symbol": "000008.SZ", "ts_code": "000008.SZ", "name": "正常H", "list_date": "20200101", "list_status": "L", "delist_date": None},
    ]
    rows = [
        {"symbol": "000001.SZ", "trade_date": trade_date, "pct_chg": 1.0, "close": 10.0, "pre_close": 9.9},
        {"symbol": "000002.SZ", "trade_date": trade_date, "pct_chg": -1.0, "close": 9.0, "pre_close": 9.1},
        {"symbol": "000003.SZ", "trade_date": trade_date, "pct_chg": 0.0, "close": 10.0, "pre_close": 10.0},
        {"symbol": "000004.SZ", "trade_date": trade_date, "pct_chg": 5.0, "close": 10.0, "pre_close": 9.5},
        {"symbol": "000005.SZ", "trade_date": trade_date, "pct_chg": 2.0, "close": 10.0, "pre_close": 9.8},
        {"symbol": "000006.SZ", "trade_date": trade_date, "pct_chg": 2.0, "close": 10.0, "pre_close": 9.8},
        {"symbol": "000007.SZ", "trade_date": trade_date, "pct_chg": 2.0, "close": 10.0, "pre_close": 9.8},
        {"symbol": "000008.SZ", "trade_date": trade_date, "pct_chg": None, "close": 9.0, "pre_close": 10.0},
    ]

    warnings: list[str] = []
    result = compute_realtime_breadth(
        rows,
        stock_info,
        trade_date,
        trade_cal,
        exclude_ipo_trading_days=250,
        warnings=warnings,
    )

    assert result == {
        "total_raw": 8,
        "total_normal": 4,
        "advances": 1,
        "declines": 2,
        "unchanged": 1,
    }
    assert any("剔除上市未满250个交易日" in w for w in warnings)


class _Cursor:
    def __init__(self, docs):
        self._docs = list(docs)

    def sort(self, key, direction=1):
        field = key[0] if isinstance(key, tuple) else key
        self._docs.sort(key=lambda d: str(d.get(field) or ""), reverse=direction < 0)
        return self

    def limit(self, n):
        self._docs = self._docs[:n]
        return self

    def __iter__(self):
        return iter(self._docs)


class _Collection:
    def __init__(self, docs, head=None):
        self._docs = list(docs)
        self._head = head

    def find_one(self, query=None, projection=None, sort=None):
        if self._head is not None and query == {}:
            return dict(self._head)
        for doc in self._docs:
            if all(doc.get(k) == v for k, v in (query or {}).items()):
                return dict(doc)
        return None

    def find(self, query=None, projection=None):
        query = query or {}
        matched = []
        for doc in self._docs:
            ok = True
            for key, value in query.items():
                if isinstance(value, dict):
                    if "$gte" in value and str(doc.get(key) or "") < str(value["$gte"]):
                        ok = False
                    if "$lte" in value and str(doc.get(key) or "") > str(value["$lte"]):
                        ok = False
                    if "$in" in value and doc.get(key) not in value["$in"]:
                        ok = False
                elif doc.get(key) != value:
                    ok = False
            if ok:
                matched.append(doc)
        return _Cursor(matched)


class _DB:
    def __init__(self, mapping):
        self._mapping = mapping

    def __getitem__(self, name):
        return self._mapping[name]


class _Repo:
    def __init__(self, *, head, rows, snapshots=None, min_universe_rows=True):
        self.realtime_db = _DB(
            {"volume_price_realtime_latest": _Collection(rows, head=head)}
        )
        stock_info = [
            {
                "symbol": f"00000{i}.SZ",
                "ts_code": f"00000{i}.SZ",
                "name": f"股票{i}",
                "list_date": "20200101",
                "list_status": "L",
                "delist_date": None,
            }
            for i in range(1, 6)
        ]
        calendar_dates = [
            {"trade_date": d.strftime("%Y%m%d"), "is_open": "1"}
            for d in pd.date_range(end="2026-12-21", periods=300, freq="B")
        ]
        self.data_db = _DB(
            {
                "stock_info": _Collection(stock_info),
                "trade_calendar": _Collection(calendar_dates),
                "index_prices": _Collection([]),
            }
        )
        self.snapshots = dict(snapshots or {})
        self.upserted: list[dict[str, Any]] = []

    def has_snapshot(self, trade_date, snapshot_time):
        return (trade_date, snapshot_time) in self.snapshots

    def upsert_snapshot(self, doc):
        self.upserted.append(doc)
        self.snapshots[(doc["trade_date"], doc["snapshot_time"])] = doc
        return True


def _rows(n=5, trade_date="20261221"):
    return [
        {
            "symbol": f"00000{i}.SZ",
            "trade_date": trade_date,
            "snapshot_time": "202612211000",
            "asset_type": "stock",
            "pct_chg": 1.0 if i % 2 else -1.0,
            "close": 10.0,
            "pre_close": 9.9,
        }
        for i in range(1, n + 1)
    ]


def test_run_once_writes_snapshot_with_today_in_calendar() -> None:
    repo = _Repo(
        head={"trade_date": "20261221", "snapshot_time": "202612211000"},
        rows=_rows(),
    )
    result = run_once(
        repo,
        min_stocks=2,
        now=datetime(2026, 12, 21, 10, 0),
    )

    assert result["status"] == "written"
    assert result["total_normal"] == 5
    assert len(repo.upserted) == 1
    doc = repo.upserted[0]
    assert doc["caliber"] == "market_breadth_daily_normal_universe"
    assert doc["trade_date"] == "20261221"
    assert doc["snapshot_time"] == "202612211000"


def test_run_once_skips_duplicate_snapshot() -> None:
    repo = _Repo(
        head={"trade_date": "20261221", "snapshot_time": "202612211000"},
        rows=_rows(),
        snapshots={("20261221", "202612211000"): {}},
    )
    result = run_once(repo, min_stocks=2, now=datetime(2026, 12, 21, 10, 0))
    assert result["status"] == "duplicate"
    assert repo.upserted == []


def test_run_once_skips_outside_session_and_low_coverage() -> None:
    repo = _Repo(
        head={"trade_date": "20261221", "snapshot_time": "202612211000"},
        rows=_rows(2),
    )
    assert run_once(repo, min_stocks=2, now=datetime(2026, 12, 21, 9, 0))["status"] == "outside_session"
    assert run_once(repo, min_stocks=10, now=datetime(2026, 12, 21, 10, 0))["status"] == "low_coverage"
    assert repo.upserted == []


def test_run_once_dry_run_does_not_write() -> None:
    repo = _Repo(
        head={"trade_date": "20261221", "snapshot_time": "202612211000"},
        rows=_rows(),
    )
    result = run_once(
        repo,
        dry_run=True,
        min_stocks=2,
        now=datetime(2026, 12, 21, 10, 0),
    )
    assert result["status"] == "computed_dry_run"
    assert repo.upserted == []
