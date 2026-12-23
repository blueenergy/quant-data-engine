"""Unit tests for the intraday Eastmoney concept sync task."""
from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List

from quant_data_engine.tasks import run_concept_intraday_sync as sync


class _Resp:
    def __init__(self, payload: Dict[str, Any]):
        self._payload = payload

    def raise_for_status(self) -> None:
        return None

    def json(self) -> Dict[str, Any]:
        return self._payload


class _Session:
    def __init__(self, payloads: List[Dict[str, Any]]):
        self.payloads = list(payloads)
        self.calls: List[Dict[str, Any]] = []

    def get(self, url: str, params=None, headers=None, timeout=None):  # noqa: ANN001
        self.calls.append({"url": url, "params": dict(params or {})})
        return _Resp(self.payloads.pop(0))


class _Collection:
    def __init__(self) -> None:
        self.docs: List[Dict[str, Any]] = []

    def create_index(self, *args, **kwargs) -> None:  # noqa: ANN002, ANN003
        return None

    def update_one(self, key, update, upsert=False):  # noqa: ANN001
        for doc in self.docs:
            if all(doc.get(k) == v for k, v in key.items()):
                doc.update(update.get("$set", {}))
                return
        doc = dict(key)
        doc.update(update.get("$set", {}))
        self.docs.append(doc)

    def _matches(self, doc: Dict[str, Any], query: Dict[str, Any]) -> bool:
        for k, v in query.items():
            if isinstance(v, dict) and "$ne" in v:
                if doc.get(k) == v["$ne"]:
                    return False
            elif doc.get(k) != v:
                return False
        return True

    def find(self, query, projection=None):  # noqa: ANN001
        return [d for d in self.docs if self._matches(d, query)]

    def distinct(self, field, query=None):  # noqa: ANN001
        return list({d.get(field) for d in self.docs if self._matches(d, query or {})})


class _DB:
    def __init__(self) -> None:
        self.collections: Dict[str, _Collection] = {}

    def __getitem__(self, name: str) -> _Collection:
        return self.collections.setdefault(name, _Collection())


def _board_rows(start: int, count: int) -> List[Dict[str, Any]]:
    return [
        {
            "f12": f"BK{1000 + i}",
            "f14": f"概念{i}",
            "f3": 1.23,
            "f62": 123456789,
            "f104": 5,
            "f105": 2,
            "f128": "领涨股",
            "f140": "000001",
            "f136": 9.99,
        }
        for i in range(start, start + count)
    ]


def test_parse_board_row_normalizes_numbers():
    row = sync.parse_board_row(
        {
            "f12": "BK1093",
            "f14": "汽车一体化压铸",
            "f3": "2.5",
            "f62": 123000000,
            "f104": "8",
            "f105": "1",
            "f128": "广东鸿图",
            "f140": "002101",
            "f136": 10.0,
        }
    )
    assert row == {
        "code": "BK1093",
        "name": "汽车一体化压铸",
        "pct_change": 2.5,
        "net_amount": 1.23,
        "up_num": 8,
        "down_num": 1,
        "leader_name": "广东鸿图",
        "leader_code": "002101",
        "leader_pct": 10.0,
    }


def test_parse_board_row_skips_missing_identity():
    assert sync.parse_board_row({"f12": "", "f14": "x"}) is None
    assert sync.parse_board_row({"f12": "BK1", "f14": ""}) is None


def test_fetch_board_list_paginates_until_total():
    sess = _Session(
        [
            {"data": {"total": 105, "diff": _board_rows(0, 100)}},
            {"data": {"total": 105, "diff": _board_rows(100, 5)}},
        ]
    )
    rows = sync.fetch_board_list(sync.CONCEPT_FS, session=sess, sleep_s=0)
    assert len(rows) == 105
    assert sess.calls[1]["params"]["pn"] == "2"
    assert sess.calls[1]["params"]["fs"] == sync.CONCEPT_FS


def test_fetch_board_list_returns_none_on_partial_failure():
    sess = _Session([{"data": {"total": 105, "diff": _board_rows(0, 100)}}])
    assert sync.fetch_board_list(sync.CONCEPT_FS, session=sess, sleep_s=0) is None


def test_parse_stock_board_rows_filters_to_concepts_and_dedups():
    rows = [
        {"f12": "BK1093", "f14": "汽车一体化压铸"},
        {"f12": "BK0800", "f14": "深圳板块"},  # region, not a concept
        {"f12": "BK1093", "f14": "汽车一体化压铸"},
        {"f12": "BK0854", "f14": "华为概念"},
    ]
    assert sync.parse_stock_board_rows(rows, {"BK1093", "BK0854"}) == [
        {"code": "BK1093", "name": "汽车一体化压铸"},
        {"code": "BK0854", "name": "华为概念"},
    ]


def test_sync_once_keeps_previous_boards_when_fetch_fails():
    db = _DB()
    db["concept_board_intraday"].docs.append({"date": "20261224", "boards": [{"code": "old"}]})
    sess = _Session([{"data": None}])
    stats = sync.sync_once(db, "20261224", session=sess, request_sleep_s=0)
    assert stats["board_error"] is True
    assert db["concept_board_intraday"].docs[0]["boards"] == [{"code": "old"}]


def test_sync_once_fetches_only_new_limit_up_symbols():
    db = _DB()
    db["daily_limit_up"].docs = [
        {"date": "20261224", "symbol": "002101.SZ", "name": "广东鸿图", "status": "limit_up"},
        {"date": "20261224", "symbol": "603335.SH", "name": "迪生力", "status": "limit_up"},
        {"date": "20261224", "symbol": "002197.SZ", "name": "证通电子", "status": "broken"},
    ]
    db["concept_stock_map"].docs = [
        {"date": "20261224", "symbol": "002101.SZ", "concepts": [{"code": "BK1093", "name": "汽车一体化压铸"}]}
    ]
    sess = _Session(
        [
            {"data": {"total": 1, "diff": _board_rows(0, 1)}},
            {"data": {"total": 1, "diff": _board_rows(0, 1)}},
            {"data": {"diff": [{"f12": "BK1000", "f14": "概念0"}]}},
        ]
    )
    stats = sync.sync_once(db, "20261224", session=sess, request_sleep_s=0)
    assert stats["new_symbols"] == 1
    assert stats["pending_symbols"] == 1
    # Two board-list requests, then one stock request for the uncached symbol.
    assert len(sess.calls) == 3
    assert sess.calls[2]["params"]["secid"] == "1.603335"
    assert db["concept_stock_map"].docs[-1]["concepts"] == [{"code": "BK1000", "name": "概念0"}]
