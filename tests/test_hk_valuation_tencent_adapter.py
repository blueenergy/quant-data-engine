"""Unit tests for the Tencent HK batch valuation adapter."""
from __future__ import annotations

import requests

from quant_data_engine.adapters.tencent_hk_valuation_adapter import (
    TencentHKValuationAdapter,
    normalize_tencent_hk_row,
    quote_trade_date,
)


def _fields(code="00700", **overrides):
    values = [""] * 81
    values[1] = "腾讯控股"
    values[2] = code
    values[3] = "347.200"
    values[32] = "-0.63"
    values[39] = "12.68"
    values[43] = "2.40"
    values[44] = "31562.4179"
    values[45] = "31562.4179"
    values[80] = "HKD"
    for index, value in overrides.items():
        values[int(index)] = value
    return values


class _Resp:
    status_code = 200

    def __init__(self, text: str):
        self.content = text.encode("gbk")

    def raise_for_status(self):
        return None


class _Session:
    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append(url)
        item = self._responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_normalize_tencent_row_maps_pe_and_market_cap():
    item = normalize_tencent_hk_row("00700", _fields(), trade_date="20261211")

    assert item is not None
    assert item["ts_code"] == "00700.HK"
    assert item["pe_ttm"] == 12.68
    # PB is deliberately null: Tencent's PB fields disagree with Eastmoney.
    assert item["pb"] is None
    assert item["circ_mv"] == 31562.4179 * 1e8
    assert item["total_mv"] == 31562.4179 * 1e8
    assert item["source"] == "tencent_qt_hk"
    assert item["currency"] == "HKD"


def test_normalize_tencent_row_uses_field45_as_total_cap():
    item = normalize_tencent_hk_row(
        "01336", _fields("01336", **{"44": "358.2148", "45": "1080.6109"}),
        trade_date="20261211",
    )

    assert item is not None
    assert item["circ_mv"] == 358.2148 * 1e8
    assert item["total_mv"] == 1080.6109 * 1e8


def test_quote_trade_date_reads_field30():
    fields = _fields()
    fields[30] = "2026/12/14 16:08:08"
    assert quote_trade_date(fields) == "20261214"
    fields[30] = "-"
    assert quote_trade_date(fields) is None
    assert quote_trade_date([]) is None


def test_normalize_tencent_row_skips_blank_price_and_short_payload():
    assert normalize_tencent_hk_row("00700", _fields(**{"3": "-"}), trade_date="20261211") is None
    assert normalize_tencent_hk_row("00700", [""] * 20, trade_date="20261211") is None


def test_fetch_batch_parses_multiple_lines():
    lines = []
    for code in ("00700", "00005"):
        lines.append(f'v_hk{code}="' + "~".join(_fields(code)) + '";')
    session = _Session([_Resp("\n".join(lines))])
    adapter = TencentHKValuationAdapter(
        session=session, min_interval_sec=0, max_retries=0, sleep_fn=lambda _: None
    )

    records = adapter.fetch_batch(["00700.HK", "00005.HK"])

    assert len(records) == 2
    assert records[0]["code"] == "00700"
    assert len(records[0]["fields"]) == 81
    assert "q=hk00700,hk00005" in session.calls[0]


def test_fetch_all_batches_and_retries_transient_error():
    session = _Session(
        [
            requests.ConnectionError("boom"),
            _Resp('v_hk00700="' + "~".join(_fields("00700")) + '";'),
            _Resp('v_hk00005="' + "~".join(_fields("00005")) + '";'),
        ]
    )
    sleeps = []
    adapter = TencentHKValuationAdapter(
        session=session,
        min_interval_sec=0,
        max_retries=2,
        sleep_fn=sleeps.append,
    )

    records = adapter.fetch_all(["00700", "00005"], batch_size=1)

    assert len(records) == 2
    assert len(session.calls) == 3
    assert sleeps
