"""Tests for the futures new-product listing calendar adapter."""

from __future__ import annotations

from datetime import date, datetime, timezone

from quant_data_engine.market_events.adapters.futures_listing import (
    detect_new_products,
    fetch_futures_listings,
)
from quant_data_engine.market_events.filters import MarketEventsFilterConfig
from quant_data_engine.market_events.normalizer import build_document


def _row(ts_code, name, list_date, exchange):
    return {
        "ts_code": ts_code,
        "name": name,
        "list_date": list_date,
        "exchange": exchange,
    }


ROWS = [
    # New product: lithium hydroxide first lists 2026-11-26
    _row("LI2706.GFE", "粤氢氧化锂2706", "20261126", "GFEX"),
    _row("LI2707.GFE", "粤氢氧化锂2707", "20261126", "GFEX"),
    _row("LI2712.GFE", "粤氢氧化锂2712", "20261215", "GFEX"),
    # Existing product rolling monthly contracts must not emit
    _row("LC2401.GFE", "碳酸锂2401", "20230721", "GFEX"),
    _row("LC2712.GFE", "粤碳酸锂2712", "20261215", "GFEX"),
    # Product launching outside the lookahead window
    _row("ZZ2701.GFE", "测试品种2701", "20270201", "GFEX"),
]


def test_detects_new_product_once_regardless_of_contract_count():
    events = detect_new_products(
        ROWS, today=date(2026, 11, 20), lookahead_days=14
    )
    assert len(events) == 1
    ev = events[0]
    assert ev["title"] == "广期所氢氧化锂期货上市"
    assert ev["category"] == "commodity"
    assert ev["event_subtype"] == "futures_listing"
    assert ev["importance"] == 4
    assert ev["metrics"]["product_root"] == "LI"
    assert ev["metrics"]["contract_count"] == 3
    assert ev["metrics"]["first_contract"] == "LI2706.GFE"
    # Scheduled 09:00 Shanghai on listing date (01:00 UTC)
    local = ev["event_time"].astimezone(__import__("zoneinfo").ZoneInfo("Asia/Shanghai"))
    assert local.strftime("%Y-%m-%d %H:%M") == "2026-11-26 09:00"


def test_existing_product_rolling_contract_does_not_emit():
    events = detect_new_products(
        ROWS, today=date(2026, 12, 10), lookahead_days=14
    )
    assert events == []


def test_listing_out_of_window_does_not_emit():
    events = detect_new_products(
        ROWS, today=date(2026, 12, 20), lookahead_days=14
    )
    assert events == []


def test_fetch_listings_accepts_injected_rows_and_skips_missing_data():
    now = datetime(2026, 11, 20, tzinfo=timezone.utc)
    assert fetch_futures_listings(rows=ROWS, now=now, lookahead_days=14)
    assert fetch_futures_listings(rows=[], now=now, lookahead_days=14) == []


def test_event_builds_document_with_commodity_identity():
    events = detect_new_products(
        ROWS, today=date(2026, 11, 20), lookahead_days=14
    )
    cfg = MarketEventsFilterConfig(min_importance=3)
    doc = build_document(events[0], cfg)
    assert doc is not None
    assert doc["category"] == "commodity"
    assert doc["region"] == "CN"
    assert doc["source_row_ids"]["tushare_fut_basic"] == ["GFEX:LI:first_listing"]
