"""Unit tests for the Phase 1 global-quote tick history."""

from datetime import datetime, timezone

from quant_data_engine.tasks.run_global_market_sync import (
    DEFAULT_TICK_SYMBOLS,
    TICK_HISTORY_COLLECTION,
    build_tick_doc,
    tick_watchlist,
)


def test_tick_watchlist_defaults(monkeypatch):
    monkeypatch.delenv("GLOBAL_QUOTE_TICK_SYMBOLS", raising=False)
    assert tick_watchlist() == list(DEFAULT_TICK_SYMBOLS)


def test_tick_watchlist_env_override(monkeypatch):
    monkeypatch.setenv("GLOBAL_QUOTE_TICK_SYMBOLS", "NQ=F, ES=F")
    assert tick_watchlist() == ["NQ=F", "ES=F"]


def test_default_watchlist_covers_cross_market_symbols():
    assert TICK_HISTORY_COLLECTION == "global_market_quote_ticks"
    assert {"NQ=F", "ES=F", "^VIX"} <= set(DEFAULT_TICK_SYMBOLS)


def test_build_tick_doc_copies_only_compact_fields():
    now = datetime(2026, 12, 4, 3, 0, tzinfo=timezone.utc)
    doc = build_tick_doc(
        "NQ=F",
        {
            "price": 27055.5,
            "change_pct": -2.17,
            "prev_close": 27656.5,
            "timestamp": "2026-12-04T14:47:00",
            "forming": {"open": 27676.5},
            "_meta": {"ignored": True},
        },
        now,
    )
    assert doc["symbol"] == "NQ=F"
    assert doc["ts"] == now
    assert doc["price"] == 27055.5
    assert doc["change_pct"] == -2.17
    assert doc["prev_close"] == 27656.5
    assert doc["quote_time"] == "2026-12-04T14:47:00"
    assert "forming" not in doc
    assert "_meta" not in doc
