"""Unit tests for macro fear composite and corporate announcement tagging."""

from __future__ import annotations

from quant_data_engine.tasks.run_corporate_announcement_sync import (
    _announcement_id,
    classify,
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
    assert _mood_from_greed(50) == "中性"
    assert _mood_from_greed(60) == "贪婪"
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
