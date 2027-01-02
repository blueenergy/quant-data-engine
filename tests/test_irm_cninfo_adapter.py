"""Tests for the Shenzhen IRM JSON adapter."""

from __future__ import annotations

from datetime import datetime

from quant_data_engine.sentiment.adapters import irm_cninfo
from quant_data_engine.sentiment.schema import BJ_TZ


def _ms(value: str) -> int:
    return int(datetime.fromisoformat(value).replace(tzinfo=BJ_TZ).timestamp() * 1000)


class _Resp:
    def __init__(self, payload, *, status_code=200, headers=None, body=b""):
        self._payload = payload
        self.status_code = status_code
        self.headers = headers or {"Content-Type": "application/json;charset=UTF-8"}
        self.content = body

    def json(self):
        if self._payload is None:
            raise ValueError("Expecting value: line 1 column 1 (char 0)")
        return self._payload

    def raise_for_status(self):
        return None


class _Session:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def request(self, method, url, timeout=None, **kwargs):
        self.calls.append({"method": method, "url": url, **kwargs})
        return self.responses.pop(0)


def _row(**overrides):
    row = {
        "indexId": "2424415289419214848",
        "stockCode": "002594",
        "companyShortName": "比亚迪",
        "mainContent": "请问公司的<b>产能</b>进展？",
        "attachedContent": "您好，产能按计划推进。",
        "pubDate": str(_ms("2026-12-11T09:00:00")),
        "attachedPubDate": str(_ms("2026-12-11T21:46:32")),
        "updateDate": str(_ms("2026-12-11T21:46:32")),
        "authorName": "投资者_123",
        "pubClient": "网站",
        "trade": ["制造业"],
        "qaStatus": 11,
    }
    row.update(overrides)
    return row


def test_normalize_row_maps_tushare_core_fields():
    doc = irm_cninfo.normalize_row(_row())
    assert doc is not None
    assert doc["ts_code"] == "002594.SZ"
    assert doc["name"] == "比亚迪"
    assert doc["trade_date"] == "20261211"  # SZ: question publish date
    assert doc["answer_date"] == "20261211"
    assert doc["q"] == "请问公司的 产能 进展？"
    assert doc["a"] == "您好，产能按计划推进。"
    assert doc["pub_time"] == "2026-12-11 21:46:32"
    assert doc["industry"] == "制造业"
    assert doc["source"] == "irm_cninfo"
    assert doc["source_id"] == "2424415289419214848"
    assert doc["author_name"] == "投资者_123"
    assert doc["dedup_key"]


def test_normalize_row_skips_unanswered():
    assert irm_cninfo.normalize_row(_row(attachedContent="")) is None
    assert irm_cninfo.normalize_row(_row(mainContent="")) is None


def test_fetch_stops_when_page_is_older_than_cursor():
    page1 = _row(
        indexId="1",
        updateDate=str(_ms("2026-12-11T21:00:00")),
        pubDate=str(_ms("2026-12-11T09:00:00")),
    )
    page2 = _row(
        indexId="2",
        mainContent="第二问",
        attachedContent="第二答",
        updateDate=str(_ms("2026-12-09T21:00:00")),
        pubDate=str(_ms("2026-12-09T09:00:00")),
        attachedPubDate=str(_ms("2026-12-09T21:00:00")),
    )
    session = _Session(
        [
            _Resp({"results": [page1], "totalPage": 10}),
            _Resp({"results": [page2], "totalPage": 10}),
        ]
    )
    cursor = datetime(2026, 12, 10, tzinfo=BJ_TZ)
    docs = irm_cninfo.fetch_recent_qa(
        session=session,
        max_pages=5,
        stop_before=cursor,
    )
    assert [d["source_id"] for d in docs] == ["1", "2"]
    assert len(session.calls) == 2  # page 2 is fetched, then the walk stops


def test_fetch_deduplicates_and_honors_max_pages():
    row = _row(indexId="1")
    session = _Session([_Resp({"results": [row, row], "totalPage": 99})])
    docs = irm_cninfo.fetch_recent_qa(session=session, max_pages=1)
    assert len(docs) == 1
    assert len(session.calls) == 1


def test_fetch_retries_page_with_empty_body(monkeypatch):
    """A 200 with an empty body is a transient; retry the same page."""
    monkeypatch.setattr(irm_cninfo.time, "sleep", lambda _s: None)
    row = _row(indexId="1")
    session = _Session(
        [
            _Resp(None, body=b"", headers={"Content-Type": "text/html"}),
            _Resp({"results": [row], "totalPage": 1}),
        ]
    )
    docs = irm_cninfo.fetch_recent_qa(session=session, max_pages=5)
    assert [d["source_id"] for d in docs] == ["1"]
    assert len(session.calls) == 2


def test_fetch_keeps_collected_rows_when_later_page_is_unreadable(monkeypatch):
    """Losing page 2 must not throw away page 1; the next run fills the gap."""
    monkeypatch.setattr(irm_cninfo.time, "sleep", lambda _s: None)
    page1 = _row(indexId="1")
    session = _Session(
        [
            _Resp({"results": [page1], "totalPage": 10}),
            _Resp(None, body=b"<html>busy</html>", headers={"Content-Type": "text/html"}),
            _Resp(None, body=b"<html>busy</html>", headers={"Content-Type": "text/html"}),
        ]
    )
    docs = irm_cninfo.fetch_recent_qa(session=session, max_pages=5)
    assert [d["source_id"] for d in docs] == ["1"]
    assert len(session.calls) == 3  # page 1, then two attempts on page 2


def test_fetch_raises_when_first_page_is_unreadable(monkeypatch):
    monkeypatch.setattr(irm_cninfo.time, "sleep", lambda _s: None)
    session = _Session([_Resp(None, body=b""), _Resp(None, body=b"")])
    try:
        irm_cninfo.fetch_recent_qa(session=session, max_pages=5)
    except RuntimeError as exc:
        assert "page 1" in str(exc)
    else:  # pragma: no cover - the call must fail
        raise AssertionError("expected RuntimeError")
