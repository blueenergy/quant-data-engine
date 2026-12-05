"""Unit tests for macro fear composite and corporate announcement tagging."""

from __future__ import annotations

from quant_data_engine.tasks.run_corporate_announcement_sync import (
    STAGE_RANKS,
    _announcement_id,
    _apply_marks,
    _is_company_notice,
    build_alert,
    classify,
    classify_stage,
    event_group_key,
    to_ts_code,
)
from quant_data_engine.tasks.run_macro_fear_index import (
    _mood_from_greed,
    compute_for_date,
    percentile_rank,
)


class _Cursor:
    def __init__(self, rows):
        self.rows = rows

    def sort(self, key, direction):
        self.rows = sorted(self.rows, key=lambda r: r.get(key), reverse=direction < 0)
        return self

    def limit(self, n):
        self.rows = self.rows[:n]
        return self

    def __iter__(self):
        return iter(self.rows)


class _SeriesCollection:
    def __init__(self, series):
        self.series = series

    def find(self, query, projection=None):
        symbol = query["symbol"]
        end = (query.get("date") or {}).get("$lte")
        rows = [
            {"date": date, "close": close}
            for date, close in self.series.get(symbol, [])
            if end is None or date <= end
        ]
        return _Cursor(rows)


def _series(values, end_day=20):
    return [(f"202601{day:02d}", value) for day, value in zip(range(1, len(values) + 1), values)]


def test_percentile_rank_basic():
    assert percentile_rank([1, 2, 3, 4, 5], 5) == 100.0
    assert percentile_rank([1, 2, 3, 4, 5], 3) == 60.0
    assert percentile_rank([], 1) is None


def test_mood_bands():
    assert _mood_from_greed(10) == "极度恐惧"
    assert _mood_from_greed(30) == "恐惧"
    assert _mood_from_greed(40) == "恐惧"
    assert _mood_from_greed(50) == "中性"
    assert _mood_from_greed(52) == "中性"
    assert _mood_from_greed(55) == "中性"
    assert _mood_from_greed(60) == "贪婪"
    assert _mood_from_greed(70) == "贪婪"
    assert _mood_from_greed(90) == "极度贪婪"


def test_compute_for_date_all_components_extreme_fear():
    col = _SeriesCollection(
        {
            "^VIX": _series([10, 11, 12, 13, 14, 15, 16, 17, 18, 19]),
            "^OVX": _series([20, 21, 22, 23, 24, 25, 26, 27, 28, 29]),
            "^GVZ": _series([30, 31, 32, 33, 34, 35, 36, 37, 38, 39]),
            "^TNX": _series([1, 1.1, 1.2, 1.3, 1.4, 1.5, 1.6, 1.7, 1.8, 1.9]),
        }
    )
    doc = compute_for_date(col, "20260110", window=10)
    assert doc is not None
    assert doc["fear_score"] == 100.0
    assert doc["greed_score"] == 0.0
    assert doc["mood"] == "极度恐惧"
    assert set(doc["components"]) == {"^VIX", "^OVX", "^GVZ", "^TNX"}
    assert abs(sum(c["weight"] for c in doc["components"].values()) - 1.0) < 1e-6


def test_compute_for_date_renormalizes_missing_component():
    col = _SeriesCollection(
        {
            "^VIX": _series([10, 11, 12, 13, 14, 15, 16, 17, 18, 19]),
            "^TNX": _series([1, 1.1, 1.2, 1.3, 1.4, 1.5, 1.6, 1.7, 1.8, 1.9]),
        }
    )
    doc = compute_for_date(col, "20260110", window=10)
    assert doc is not None
    assert set(doc["components"]) == {"^VIX", "^TNX"}
    assert abs(sum(c["weight"] for c in doc["components"].values()) - 1.0) < 1e-6


def test_compute_for_date_requires_vix_on_as_of_date():
    col = _SeriesCollection(
        {
            "^VIX": [("20260101", 10), ("20260102", 11)],
            "^OVX": _series([20, 21, 22, 23, 24, 25, 26, 27, 28, 29]),
        }
    )
    assert compute_for_date(col, "20260110", window=10) is None


def test_to_ts_code_suffixes():
    assert to_ts_code("600114") == "600114.SH"
    assert to_ts_code("000001") == "000001.SZ"
    assert to_ts_code("300750") == "300750.SZ"
    assert to_ts_code("920247") == "920247.BJ"
    assert to_ts_code("600114.SH") == "600114.SH"


def test_classify_event_types():
    assert classify("关于筹划重大资产重组的提示性公告")["event_type"] == "restructuring"
    assert classify("关于股份回购进展的公告")["event_type"] == "buyback"
    assert classify("关于持股5%以上股东减持股份的公告")["event_type"] == "decrease"
    assert classify("2026年度业绩预增公告")["event_type"] == "earnings_forecast"
    assert classify("2026年度业绩预增公告")["direction"] == "利好"
    assert classify("2026年度业绩预亏公告")["direction"] == "利空"
    assert classify("关于收到行政处罚决定书的公告")["event_type"] == "penalty"
    assert classify("关于限售股上市流通的公告")["event_type"] == "unlock"
    assert classify("关于召开股东大会的通知")["event_type"] == "other"


def test_announcement_id_extraction():
    url = "https://data.eastmoney.com/notices/detail/600114/AN202612031832344530.html"
    assert _announcement_id(url, "title", "20261203") == "AN202612031832344530"
    fallback = _announcement_id("", "title", "20261203")
    assert fallback.startswith("H")
    assert _announcement_id("", "title", "20261203") == fallback


class _AlertCursor:
    def __init__(self, rows):
        self.rows = rows

    def sort(self, *_args, **_kwargs):
        return self

    def limit(self, n):
        self.rows = self.rows[:n]
        return self

    def __iter__(self):
        return iter(self.rows)


class _AlertCollection:
    def __init__(self, docs):
        self.docs = docs
        self.updates = []

    @staticmethod
    def _match(doc, query):
        if "ann_date" in query and isinstance(query["ann_date"], dict):
            gte = query["ann_date"].get("$gte")
            lte = query["ann_date"].get("$lte")
            if gte and doc.get("ann_date", "") < gte:
                return False
            if lte and doc.get("ann_date", "") > lte:
                return False
        if "importance" in query and doc.get("importance", 0) < (query["importance"] or {}).get("$gte", 0):
            return False
        if "direction" in query and doc.get("direction") not in (query["direction"] or {}).get("$in", []):
            return False
        if "ts_code" in query and doc.get("ts_code") not in (query["ts_code"] or {}).get("$in", []):
            return False
        if "alerted_at" in query and (query["alerted_at"] or {}).get("$exists") is False:
            if "alerted_at" in doc:
                return False
        if "event_group_key" in query and doc.get("event_group_key") != query["event_group_key"]:
            return False
        if "alerted_stage_rank" in query:
            exists = (query["alerted_stage_rank"] or {}).get("$exists")
            if exists is True and "alerted_stage_rank" not in doc:
                return False
            if exists is False and "alerted_stage_rank" in doc:
                return False
        if "_id" in query:
            if isinstance(query["_id"], dict):
                if doc.get("_id") not in (query["_id"] or {}).get("$in", []):
                    return False
            elif doc.get("_id") != query["_id"]:
                return False
        return True

    def find(self, query):
        return _AlertCursor([d for d in self.docs if self._match(d, query)])

    def find_one(self, query, sort=None):
        rows = [d for d in self.docs if self._match(d, query)]
        if sort:
            field, direction = sort[0]
            rows.sort(key=lambda d: d.get(field) or 0, reverse=direction < 0)
        return rows[0] if rows else None

    def update_many(self, filt, update):
        self.updates.append((filt, update))
        for doc in self.docs:
            if self._match(doc, filt):
                doc.update(update["$set"])


def _alert_doc(_id, ts_code, importance, group, *, stage="预案", event_type="penalty", ann_date="20261204"):
    return {
        "_id": _id,
        "ts_code": ts_code,
        "symbol": ts_code.split(".")[0],
        "name": ts_code.split(".")[0],
        "event_type": event_type,
        "event_label": "处罚/立案",
        "direction": "利空",
        "importance": importance,
        "stage_rank": STAGE_RANKS[stage],
        "event_stage": stage,
        "event_group_key": group,
        "ann_date": ann_date,
        "url": f"https://example.com/{_id}",
    }


def test_stage_and_event_group_key():
    assert classify_stage("关于终止重大资产重组的公告") == "终止"
    assert classify_stage("关于股份回购进展的公告") == "进展"
    assert classify_stage("关于股份回购完成的公告") == "完成"
    assert classify_stage("关于股份回购预案的公告") == "预案"
    assert event_group_key("600114.SH", "restructuring", "重组", "20261204") == "600114.SH|restructuring|2026"
    assert event_group_key("600114.SH", "earnings_forecast", "2026年度业绩预告", "20261204") == "600114.SH|earnings_forecast|2026FY"
    assert event_group_key("600114.SH", "buyback", "回购", "20261204") == "600114.SH|buyback|2026H2"


def test_company_notice_filter():
    assert _is_company_notice("600114", "东睦股份")
    assert _is_company_notice("920247", "华密新材")
    assert not _is_company_notice("", "")
    assert not _is_company_notice("000000", "交易所公告")
    assert not _is_company_notice("026225", "华普微电子")
    assert not _is_company_notice("600114", "东睦股份", "招股说明书(上会稿)")


def test_alert_thresholds_and_watchlist_suppression():
    coll = _AlertCollection(
        [
            _alert_doc("h1", "600114.SH", 3, "g1"),
            _alert_doc("w1", "600031.SH", 3, "g2"),
            _alert_doc("w2", "600406.SH", 4, "g3"),
        ]
    )
    tracked = {"600114.SH": "持仓", "600031.SH": "自选", "600406.SH": "自选"}
    lines, specs, stats = build_alert(coll, tracked, since_date="20261204")

    assert "600114" in "\n".join(lines)
    assert "600406" in "\n".join(lines)
    assert "600031" not in "\n".join(lines)
    assert stats["suppressed_watchlist"] == 1
    assert stats["selected_events"] == 2
    assert len(specs) >= 2


def test_alert_stage_progression_and_dedup():
    coll = _AlertCollection([_alert_doc("a1", "600114.SH", 4, "g1", stage="预案")])
    tracked = {"600114.SH": "持仓"}

    lines, specs, _ = build_alert(coll, tracked, since_date="20261204")
    assert lines
    _apply_marks(coll, specs)

    coll.docs.append(_alert_doc("a2", "600114.SH", 4, "g1", stage="进展"))
    lines2, specs2, _ = build_alert(coll, tracked, since_date="20261204")
    assert lines2
    _apply_marks(coll, specs2)

    coll.docs.append(_alert_doc("a3", "600114.SH", 4, "g1", stage="进展"))
    lines3, _, stats3 = build_alert(coll, tracked, since_date="20261204")
    assert lines3 == []
    assert stats3["suppressed_stage"] == 1


def test_alert_per_symbol_cap():
    coll = _AlertCollection(
        [
            _alert_doc("g1", "600114.SH", 4, "600114.SH|penalty|2026"),
            _alert_doc("g2", "600114.SH", 4, "600114.SH|restructuring|2026"),
            _alert_doc("g3", "600114.SH", 4, "600114.SH|delisting|2026"),
            _alert_doc("g4", "600114.SH", 4, "600114.SH|litigation|2026"),
        ]
    )
    tracked = {"600114.SH": "持仓"}
    lines, _, stats = build_alert(coll, tracked, since_date="20261204")
    assert stats["selected_events"] == 3
    assert stats["deferred_cap"] == 1
    assert len([line for line in lines if line.startswith("- ")]) == 3


def test_fetch_announcements_treats_akshare_keyerror_as_empty(monkeypatch):
    """Holiday payloads make akshare index missing columns; that is not a failure."""
    import sys
    import types

    from quant_data_engine.tasks import run_corporate_announcement_sync as mod

    fake = types.ModuleType("akshare")

    def boom(**kwargs):
        raise KeyError("代码")

    fake.stock_notice_report = boom
    monkeypatch.setitem(sys.modules, "akshare", fake)
    assert mod.fetch_announcements("20261003") == []
