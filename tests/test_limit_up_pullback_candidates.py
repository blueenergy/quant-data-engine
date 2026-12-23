"""Tests for the first-board pullback / re-limit scanner (603196 case)."""
import mongomock

from quant_data_engine.tasks.run_limit_up_pullback_candidates import (
    DEFAULT_PARAMS,
    backtest_pullback_events,
    market_breadth,
    scan_pullback_candidates,
    summarize_events,
)


DATES = ["20261215", "20261216", "20261217", "20261218", "20261221", "20261222", "20261223"]


def _bar(symbol, date, open_, high, low, close, pct, volume, amount=100000.0, pre_close=None):
    return {
        "symbol": symbol,
        "trade_date": date,
        "open": open_,
        "high": high,
        "low": low,
        "close": close,
        "pre_close": pre_close if pre_close is not None else close,
        "pct_chg": pct,
        "volume": volume,
        "amount": amount,
    }


def _db(overrides=None):
    overrides = overrides or {}
    db = mongomock.MongoClient().quant_data
    for d in DATES:
        db.trade_calendar.insert_one(
            {"trade_date": d, "exchange": "SSE", "is_open": "1"}
        )
    # Main subject 603196
    rows = [
        _bar("603196.SH", "20261215", 13.8, 14.1, 13.7, 13.99, 0.5, 500),
        _bar("603196.SH", "20261216", 13.99, 15.39, 13.96, 15.39, 10.01, 1000),
        _bar("603196.SH", "20261217", 15.91, 15.91, 14.81, 14.96, -2.79, 1500),
        _bar("603196.SH", "20261218", 15.11, 15.42, 14.70, 14.82, -0.94, 900),
        _bar("603196.SH", "20261221", 14.73, 14.98, 14.41, 14.90, 0.54, 700),
        _bar("603196.SH", "20261222", 14.81, 16.39, 14.62, 16.39, 10.0, 1100, 175517.6),
        _bar("603196.SH", "20261223", 16.15, 18.03, 15.90, 17.14, 4.58, 1500, pre_close=16.39),
    ]
    if overrides:
        rows = overrides.get("rows", rows)
    db.volume_price.insert_many(rows)
    # Weak market noise (decliners)
    for sym in ("000001.SZ", "000002.SZ", "000003.SZ", "000004.SZ"):
        for d in DATES:
            db.volume_price.insert_one(
                _bar(sym, d, 10, 10.1, 9.8, 9.9, -1.5, 500)
            )
    # Sector peer that broke the limit-up on 12-22
    db.daily_limit_up.insert_many([
        {"date": "20261216", "symbol": "603196.SH", "name": "璞源材料", "status": "limit_up",
         "streak": 1, "seal_amount": 29_325_645, "turnover_ratio": 0.0345,
         "primary_sector": "电池"},
        {"date": "20261222", "symbol": "603196.SH", "name": "璞源材料", "status": "limit_up",
         "streak": 1, "seal_amount": 3_946_712, "turnover_ratio": 0.0475,
         "primary_sector": "电池"},
        {"date": "20261222", "symbol": "603906.SH", "name": "龙蟠科技", "status": "broken",
         "streak": 1, "seal_amount": 0, "turnover_ratio": 0.10,
         "primary_sector": "电池"},
    ])
    return db


def test_market_breadth_weak():
    bars = {
        "A": {"pct_chg": 10.0},
        "B": {"pct_chg": -1.5},
        "C": {"pct_chg": -1.0},
        "D": {"pct_chg": -1.2},
        "E": {"pct_chg": -0.8},
    }
    b = market_breadth(bars)
    assert b["up_ratio"] == 20.0
    assert b["median_pct"] == -1.0


def test_scan_detects_603196_pullback_reversal():
    payload = scan_pullback_candidates(_db(), "20261222")
    assert payload["success"] is True
    assert payload["count"] == 1
    c = payload["candidates"][0]
    assert c["symbol"] == "603196.SH"
    assert c["first_board_date"] == "20261216"
    assert c["gap_days"] == 4
    assert c["pullback_days"] == 3
    assert c["sector_solo"] is True
    assert c["sector_sealed_count"] == 1
    assert c["weak_market"] is True
    assert c["relimit_turnover"] == 0.0475
    # scan is as-of 12-22 close; T+1 fields are only filled when bars exist
    assert c["next_high_ret_pct"] is None


def test_scan_rejects_broken_first_board_body():
    db = _db()
    # 12-21 low breaks below first-board open 13.99 by more than 2%
    db.volume_price.update_one(
        {"symbol": "603196.SH", "trade_date": "20261221"},
        {"$set": {"low": 13.5}},
    )
    payload = scan_pullback_candidates(db, "20261222")
    assert payload["count"] == 0


def test_scan_rejects_relimit_below_first_board_high():
    db = _db()
    db.volume_price.update_one(
        {"symbol": "603196.SH", "trade_date": "20261222"},
        {"$set": {"close": 15.3, "high": 15.3, "pct_chg": 2.7}},
    )
    payload = scan_pullback_candidates(db, "20261222")
    assert payload["count"] == 0


def test_scan_rejects_high_turnover():
    db = _db()
    db.daily_limit_up.update_one(
        {"date": "20261222", "symbol": "603196.SH"},
        {"$set": {"turnover_ratio": 0.15}},
    )
    payload = scan_pullback_candidates(db, "20261222")
    assert payload["count"] == 0


def test_backtest_returns_summary_and_event():
    db = _db()
    payload = backtest_pullback_events(db, end_date="20261223", days=7)
    assert payload["success"] is True
    assert payload["summary"]["total"] == 1
    ev = payload["events"][0]
    assert ev["trade_date"] == "20261222"
    assert ev["next_high_ret_pct"] == 10.01
    assert ev["next_close_ret_pct"] == 4.58
    assert ev["next_broken_board"] is True
    assert payload["summary"]["all"]["next_close_ret_mean_pct"] == 4.58
