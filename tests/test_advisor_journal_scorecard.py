"""Tests for advisor message journal and scorecard."""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

import mongomock

from quant_data_engine.advisor.journal import (
    build_journal_record,
    extract_symbols,
    normalize_a_share_code,
    write_journal_record,
)
from quant_data_engine.advisor.scorecard import (
    backfill_advisor_returns,
    compute_message_returns,
    resolve_base_date,
    summarize_scorecard,
)

# Local dev venv does not install data-access-lib; make the source importable.
_LIB_SRC = Path(__file__).resolve().parents[2] / "data-access-lib" / "src"
if _LIB_SRC.exists() and str(_LIB_SRC) not in sys.path:
    sys.path.insert(0, str(_LIB_SRC))


def _db():
    db = mongomock.MongoClient().quant_data
    dates = ["20261218", "20261221", "20261222", "20261223", "20261224", "20261225"]
    for d in dates:
        db.trade_calendar.insert_one(
            {"exchange": "SSE", "is_open": "1", "trade_date": d}
        )
    # 5 trading days after 12-21: 12-22(t1), 12-23, 12-24, 12-25, 12-28(t5)
    db.trade_calendar.insert_one(
        {"exchange": "SSE", "is_open": "1", "trade_date": "20261228"}
    )
    closes = {
        "20261221": 14.90,
        "20261222": 16.39,
        "20261223": 17.14,
        "20261224": 16.50,
        "20261225": 16.80,
        "20261228": 18.00,
    }
    for d, close in closes.items():
        db.volume_price.insert_one(
            {"symbol": "603196.SH", "trade_date": d, "close": close, "pct_chg": 0.0, "amount": 1.0}
        )
    return db


def test_extract_symbols_and_normalize():
    text = "关注 603196 璞源材料，以及 sh600519 和 300118，日期 20261223 不算"
    assert extract_symbols(text) == ["603196.SH", "600519.SH", "300118.SZ"]
    assert normalize_a_share_code("603196") == "603196.SH"
    assert normalize_a_share_code("300118") == "300118.SZ"
    assert normalize_a_share_code("920001") == "920001.BJ"
    assert normalize_a_share_code("202612") is None


def test_build_journal_record_dedupes_same_day():
    r1 = build_journal_record(
        raw_text="推荐 603196",
        answer="可信度中",
        received_at="2026-12-22T02:00:00Z",
        analyzed_at=datetime(2026, 12, 22, 2, 1, tzinfo=timezone.utc),
        evidence={"status": "ok"},
        evidence_status="ok",
    )
    r2 = build_journal_record(
        raw_text="推荐 603196",
        answer="可信度中（重跑）",
        received_at="2026-12-22T06:00:00Z",
    )
    assert r1["_id"] == r2["_id"]
    assert r1["symbols"] == ["603196.SH"]
    assert r1["scorecard_status"] == "pending"


def test_write_journal_record_registers_experiment():
    client = mongomock.MongoClient()
    record = build_journal_record(raw_text="推荐 603196", answer="ok")
    result = write_journal_record(client, record)
    assert result["collection"] == "quant_experiment.exp_advisor_messages"
    assert client.quant_experiment.exp_advisor_messages.count_documents({}) == 1
    reg = client.finance.experiment_registry.find_one({"_id": "exp_advisor_messages"})
    assert reg is not None
    assert reg["owner"]["repo"] == "quant-data-engine"
    assert reg["promotion_target"] == "finance.advisor_messages"


def test_base_date_uses_prior_close_for_intraday_message():
    db = _db()
    doc = {"received_at": "2026-12-22T10:00:00+08:00"}
    assert resolve_base_date(db, doc) == "20261221"
    after_close = {"received_at": "2026-12-22T16:00:00+08:00"}
    assert resolve_base_date(db, after_close) == "20261222"


def test_compute_message_returns_and_summary():
    db = _db()
    doc = {
        "symbols": ["603196.SH"],
        "received_at": "2026-12-22T10:00:00+08:00",
        "analyzed_at": "2026-12-22T02:10:00Z",
    }
    res = compute_message_returns(db, doc, as_of="20261228")
    assert res["base_date"] == "20261221"
    assert res["horizons"] == {"t1": "20261222", "t5": "20261228"}
    assert res["by_symbol"]["603196.SH"]["t1"] == 10.0
    assert res["by_symbol"]["603196.SH"]["t5"] == 20.81
    assert res["by_symbol"]["603196.SH"]["t20"] is None
    assert res["status"] == "partial"
    summary = summarize_scorecard([{"returns": res, "scorecard_status": "partial"}])
    assert summary["messages"] == 1
    assert summary["horizons"]["t1"]["mean_pct"] == 10.0
    assert summary["horizons"]["t20"]["n"] == 0


def test_backfill_dry_run_does_not_write_and_write_updates():
    client = mongomock.MongoClient()
    src = _db()
    for coll in ("trade_calendar", "volume_price"):
        client.quant_data[coll].insert_many(list(src[coll].find({})))
    record = build_journal_record(
        raw_text="推荐 603196",
        answer="ok",
        received_at="2026-12-22T10:00:00+08:00",
    )
    client.quant_experiment.exp_advisor_messages.insert_one(record)
    dry = backfill_advisor_returns(
        client.quant_experiment, client.quant_data, as_of="20261228"
    )
    assert dry["updated"] == 0
    stored = client.quant_experiment.exp_advisor_messages.find_one({"_id": record["_id"]})
    assert stored["scorecard_status"] == "pending"
    written = backfill_advisor_returns(
        client.quant_experiment, client.quant_data, as_of="20261228", write=True
    )
    assert written["updated"] == 1
    stored = client.quant_experiment.exp_advisor_messages.find_one({"_id": record["_id"]})
    assert stored["scorecard_status"] == "partial"
    assert stored["returns"]["by_symbol"]["603196.SH"]["t1"] == 10.0
