"""Tests for the CNINFO announcement adapter."""

from __future__ import annotations

from datetime import datetime

from quant_data_engine.sentiment.adapters import cninfo_announcement
from quant_data_engine.sentiment.schema import BJ_TZ


def _ms(value: str) -> int:
    return int(datetime.fromisoformat(value).replace(tzinfo=BJ_TZ).timestamp() * 1000)


class _Resp:
    def __init__(self, payload):
        self._payload = payload

    def json(self):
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
        "secCode": "601121",
        "secName": "<em>宝地矿业</em>",
        "announcementTitle": "<em>新疆宝地矿业股份有限公司</em>关于使用闲置募集资金进行现金管理的公告",
        "announcementId": "1225670902",
        "announcementTime": _ms("2026-11-14T00:00:00"),
        "adjunctUrl": "finalpage/2026-11-14/1225670902.PDF",
        "orgId": "9900030900",
        "announcementType": "01010903||010113||012913",
        "columnId": "250401||251302",
        "pageColumn": "SHZB",
    }
    row.update(overrides)
    return row


def test_normalize_row_maps_anns_d_core_fields():
    doc = cninfo_announcement.normalize_row(_row(), column="sse")
    assert doc is not None
    assert doc["ann_date"] == "20261114"
    assert doc["ts_code"] == "601121.SH"
    assert doc["name"] == "宝地矿业"
    assert doc["title"] == "新疆宝地矿业股份有限公司关于使用闲置募集资金进行现金管理的公告"
    assert doc["url"] == "http://static.cninfo.com.cn/finalpage/2026-11-14/1225670902.PDF"
    assert doc["rec_time"] is None
    assert doc["source"] == "cninfo"
    assert doc["source_id"] == "1225670902"
    assert doc["detail_url"].startswith("http://www.cninfo.com.cn/new/disclosure/detail?")
    assert doc["dedup_key"]


def test_normalize_row_skips_missing_id_or_title():
    assert cninfo_announcement.normalize_row(_row(announcementId="")) is None
    assert cninfo_announcement.normalize_row(_row(announcementTitle="")) is None


def test_fetch_paginates_per_column():
    session = _Session(
        [
            _Resp({"totalAnnouncement": 2, "announcements": [_row()]}),
            _Resp(
                {
                    "totalAnnouncement": 2,
                    "announcements": [
                        _row(
                            announcementId="1225670903",
                            announcementTitle="另一份公告",
                        )
                    ],
                }
            ),
        ]
    )
    docs = cninfo_announcement.fetch_announcements(
        start_date="20261114",
        columns=["sse"],
        page_size=1,
        session=session,
        max_pages=5,
    )
    assert len(docs) == 2
    assert len(session.calls) == 2


def test_fetch_walks_both_columns():
    session = _Session(
        [
            _Resp({"totalAnnouncement": 1, "announcements": [_row()]}),
            _Resp(
                {
                    "totalAnnouncement": 1,
                    "announcements": [
                        _row(
                            secCode="002594",
                            secName="<em>比亚迪</em>",
                            announcementId="1225701660",
                        )
                    ],
                }
            ),
        ]
    )
    docs = cninfo_announcement.fetch_announcements(
        start_date="20261202",
        columns=["sse", "szse"],
        session=session,
    )
    assert {doc["ts_code"] for doc in docs} == {"601121.SH", "002594.SZ"}
    assert len(session.calls) == 2
