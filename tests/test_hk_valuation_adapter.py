"""Unit tests for the Eastmoney HK valuation adapter."""
from __future__ import annotations

import requests

from quant_data_engine.adapters.eastmoney_hk_valuation_adapter import (
    EastmoneyHKValuationAdapter,
    EastmoneyHKValuationError,
    normalize_hk_valuation_row,
)
from quant_data_engine.tasks.run_hk_valuation_sync import _normalize_rows


def _row(code: str = "00700", **overrides):
    base = {
        "f12": code,
        "f14": "腾讯控股",
        "f2": 347.2,
        "f3": -0.63,
        "f9": 12.2,
        "f115": 12.0,
        "f20": 3_200_000_000_000,
        "f21": 3_200_000_000_000,
        "f23": 3.5,
    }
    base.update(overrides)
    return base


class _Resp:
    def __init__(self, payload, status_code=200):
        self._payload = payload
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"status={self.status_code}")

    def json(self):
        return self._payload


class _Session:
    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        item = self._responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_normalize_ttm_row_keeps_five_digit_hk_code():
    item = normalize_hk_valuation_row(_row(), trade_date="20261211")

    assert item is not None
    assert item["ts_code"] == "00700.HK"
    assert item["pe_ttm"] == 12.0
    assert item["pe_ttm_source"] == "ttm"
    assert item["pe_ttm_valid"] is True
    assert item["total_mv"] == 3_200_000_000_000
    assert item["currency"] == "HKD"


def test_normalize_skips_rmb_counter_and_blank_price():
    assert normalize_hk_valuation_row(_row("89988"), trade_date="20261211") is None
    assert normalize_hk_valuation_row(_row("00700", f2="-"), trade_date="20261211") is None


def test_normalize_falls_back_to_dynamic_pe_and_marks_loss():
    item = normalize_hk_valuation_row(
        _row("00005", f115="-", f9=8.0), trade_date="20261211"
    )
    assert item is not None
    assert item["pe_ttm"] == 8.0
    assert item["pe_ttm_source"] == "dynamic_fallback"

    loss = normalize_hk_valuation_row(
        _row("00006", f115="-3", f9=None), trade_date="20261211"
    )
    assert loss is not None
    assert loss["pe_ttm"] == -3.0
    assert loss["pe_ttm_valid"] is False


def test_normalize_rows_filters_unlisted_and_dedupes():
    from datetime import datetime

    raw = [_row("00700"), _row("00700"), _row("00005"), _row("09988")]
    rows, stats = _normalize_rows(
        raw,
        trade_date="20261211",
        listed_codes={"00700.HK", "00005.HK"},
        fetched_at=datetime(2026, 12, 11),
    )

    assert len(rows) == 2
    assert stats["duplicates"] == 1
    assert stats["skipped_not_listed"] == 1
    assert {row["ts_code"] for row in rows} == {"00700.HK", "00005.HK"}


def test_fetch_all_stops_on_short_page():
    page1 = [_row(f"{i:05d}") for i in range(100)]
    page2 = [_row(f"{i:05d}") for i in range(100, 200)]
    page3 = [_row(f"{i:05d}") for i in range(200, 250)]
    session = _Session(
        [
            _Resp({"data": {"total": 250, "diff": page1}}),
            _Resp({"data": {"total": 250, "diff": page2}}),
            _Resp({"data": {"total": 250, "diff": page3}}),
        ]
    )
    adapter = EastmoneyHKValuationAdapter(
        session=session, min_interval_sec=0, max_retries=0, sleep_fn=lambda _: None
    )

    rows = adapter.fetch_all(page_size=100)

    assert len(rows) == 250
    assert len(session.calls) == 3
    assert session.calls[0][1]["params"]["pn"] == "1"
    assert session.calls[2][1]["params"]["pn"] == "3"


def test_fetch_page_retries_transient_error():
    session = _Session(
        [
            requests.ConnectionError("boom"),
            _Resp({"data": {"total": 1, "diff": [_row()]}}),
        ]
    )
    sleeps = []
    adapter = EastmoneyHKValuationAdapter(
        session=session,
        min_interval_sec=0,
        max_retries=2,
        sleep_fn=sleeps.append,
    )

    result = adapter.fetch_page()

    assert len(result["rows"]) == 1
    assert len(session.calls) == 2
    assert sleeps  # backoff was applied


def test_fetch_page_fails_loudly_on_rate_limit_payload():
    session = _Session([_Resp({"rc": 102, "data": None}) for _ in range(2)])
    adapter = EastmoneyHKValuationAdapter(
        session=session,
        min_interval_sec=0,
        max_retries=1,
        sleep_fn=lambda _: None,
    )

    try:
        adapter.fetch_page()
    except EastmoneyHKValuationError:
        pass
    else:  # pragma: no cover
        raise AssertionError("expected EastmoneyHKValuationError")
    assert len(session.calls) == 2
