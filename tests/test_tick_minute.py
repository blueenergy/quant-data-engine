"""Tests for watchlist tick → 1m aggregation and minute-bars sink."""
from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from quant_data_engine.bridges.miniqmt.config import BridgeConfig
from quant_data_engine.bridges.miniqmt.constants import (
    SOURCE_MODE_BIGQMT_FULL_MARKET_SHM,
    SOURCE_MODE_BIGQMT_WATCHLIST_MINUTE,
    SOURCE_MODE_BIGQMT_WATCHLIST_MINUTE_KLINE,
    SOURCE_MODE_BIGQMT_WATCHLIST_MINUTE_KLINE_SHM,
    TASK_TYPE_WATCHLIST_MINUTE,
)
from quant_data_engine.bridges.miniqmt.factory import (
    create_sinks,
    daily_k_source_mode,
    minute_source_mode,
)
from quant_data_engine.bridges.miniqmt.kline_bars import (
    _frame_rows,
    market_data_to_minute_records,
)
from quant_data_engine.bridges.miniqmt.tick_minute import MinuteBarsSink, TickMinuteAggregator

CN_TZ = ZoneInfo("Asia/Shanghai")


def _ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def _tick(price: float, volume: int, dt: datetime, amount: float | None = None) -> dict:
    tick = {"lastPrice": price, "volume": volume, "time": _ms(dt)}
    if amount is not None:
        tick["amount"] = amount
    return tick


class _Repo:
    def __init__(self):
        self.batches = []

    def upsert_bar_records(self, records):
        self.batches.append(list(records))
        return len(records)


def test_aggregator_labels_bar_at_close_of_minute_and_deltas_volume():
    agg = TickMinuteAggregator()
    t0 = datetime(2026, 9, 7, 10, 30, 15, tzinfo=CN_TZ)
    t1 = datetime(2026, 9, 7, 10, 30, 40, tzinfo=CN_TZ)
    t2 = datetime(2026, 9, 7, 10, 31, 0, 1000, tzinfo=CN_TZ)
    symbols = ["000001.SZ"]

    closed = agg.ingest({"000001.SZ": _tick(10.0, 1000, t0, 10000)}, t0, symbols)
    assert closed == []
    forming = agg.snapshot_open()
    assert forming[0]["trade_date"] == "202609071031"
    assert forming[0]["volume"] == 0
    assert forming[0]["amount"] == 0

    agg.ingest({"000001.SZ": _tick(10.5, 1100, t1, 12000)}, t1, symbols)
    forming = agg.snapshot_open()
    assert forming[0]["high"] == 10.5
    assert forming[0]["volume"] == 100
    assert forming[0]["amount"] == 2000

    closed = agg.ingest({"000001.SZ": _tick(10.6, 1200, t2, 14000)}, t2, symbols)
    assert len(closed) == 1
    bar = closed[0]
    assert bar["symbol"] == "000001.SZ"
    assert bar["trade_date"] == "202609071031"
    assert bar["open"] == 10.0
    assert bar["high"] == 10.5
    assert bar["low"] == 10.0
    assert bar["close"] == 10.5
    assert bar["volume"] == 100
    assert bar["amount"] == 2000


def test_aggregator_omits_amount_when_tick_has_none():
    """A feed without amount must not write 0 over stored turnover."""
    agg = TickMinuteAggregator()
    t0 = datetime(2026, 9, 7, 10, 30, 15, tzinfo=CN_TZ)
    agg.ingest({"000001.SZ": _tick(10.0, 1000, t0)}, t0, ["000001.SZ"])
    forming = agg.snapshot_open()
    assert "amount" not in forming[0]


def test_minute_sink_writes_forming_then_closed_on_minute_roll():
    repo = _Repo()
    sink = MinuteBarsSink(
        repo=repo,
        write_interval=5.0,
        universe_type="watchlist_plan_strategy",
        record_runs=False,
    )
    t0 = datetime(2026, 9, 7, 10, 30, 20, tzinfo=CN_TZ)
    t1 = datetime(2026, 9, 7, 10, 31, 0, 1000, tzinfo=CN_TZ)
    ticks0 = {"000001.SZ": _tick(10.0, 100, t0)}
    first = sink.process(ticks=ticks0, symbols=["000001.SZ"], now=t0)
    assert first is not None
    assert first.daily_changed == 1
    assert repo.batches[0][0]["trade_date"] == "202609071031"

    skipped = sink.process(ticks=ticks0, symbols=["000001.SZ"], now=t0)
    assert skipped is None

    ticks1 = {"000001.SZ": _tick(10.2, 150, t1)}
    rolled = sink.process(ticks=ticks1, symbols=["000001.SZ"], now=t1, force=True)
    assert rolled is not None
    trade_dates = {row["trade_date"] for row in repo.batches[-1]}
    assert "202609071031" in trade_dates


def test_create_sinks_builds_minute_bars_for_bigqmt_targeted():
    cfg = BridgeConfig.from_mapping(
        {
            "sinks": ["minute-bars"],
            "tick_source": "bigqmt_rpc",
            "quote_account_id": "62129066",
        }
    )
    universe = SimpleNamespace(universe_type="watchlist_plan_strategy")
    sinks = create_sinks(
        cfg,
        stock_repo=None,
        minute_repo=_Repo(),
        settings=None,
        universe=universe,
    )
    assert len(sinks) == 1
    assert isinstance(sinks[0], MinuteBarsSink)
    assert minute_source_mode(cfg) == SOURCE_MODE_BIGQMT_WATCHLIST_MINUTE
    assert sinks[0].task_type == TASK_TYPE_WATCHLIST_MINUTE


def test_frame_rows_list_of_lists_with_columns():
    payload = {
        "__bigqmt_type__": "DataFrame",
        "columns": ["stime", "close"],
        "records": [[1788849660000, 11.1], [1788849720000, 11.15]],
    }
    rows = _frame_rows(payload)
    assert rows[0]["close"] == 11.1
    records = market_data_to_minute_records({"000001.SZ": payload}, ["000001.SZ"])
    assert records[0]["trade_date"] == "202609081441"
    assert records[0]["close"] == 11.1


def test_frame_rows_zips_columnar_records_dict():
    """Quote RPC serializes pandas as dict-of-arrays inside records, not row list."""
    payload = {
        "__bigqmt_type__": "DataFrame",
        "columns": ["stime", "open", "high", "low", "close", "volume"],
        "records": {
            "time": [1788849660000, 1788849720000],
            "stime": ["20260908144100", "20260908144200"],
            "open": [11.0, 11.1],
            "high": [11.2, 11.3],
            "low": [10.9, 11.0],
            "close": [11.1, 11.15],
            "volume": [100, 110],
            "amount": [111000.0, 122650.0],
        },
    }
    rows = _frame_rows(payload)
    assert len(rows) == 2
    assert rows[0]["stime"] == "20260908144100"
    records = market_data_to_minute_records({"000001.SZ": payload}, ["000001.SZ"])
    assert [row["trade_date"] for row in records] == ["202609081441", "202609081442"]
    assert records[-1]["close"] == 11.15
    assert records[-1]["amount"] == 122650.0


def test_frame_rows_does_not_treat_column_names_as_bars():
    payload = {
        "__bigqmt_type__": "DataFrame",
        "columns": ["stime", "open", "high", "low", "close", "volume"],
        "records": {},
    }
    assert _frame_rows(payload) == []
    payload.pop("records")
    assert _frame_rows(payload) == []


def test_market_data_to_minute_records_uses_native_qmt_timestamp():
    frames = {
        "000001.SZ": {
            "__bigqmt_type__": "DataFrame",
            "columns": ["stime", "open", "high", "low", "close", "volume"],
            "records": [
                {
                    "stime": "20260908103000",
                    "open": 10.0,
                    "high": 10.5,
                    "low": 9.9,
                    "close": 10.2,
                    "volume": 1234,
                    "amount": 1258680.0,
                }
            ],
        }
    }
    records = market_data_to_minute_records(frames, ["000001.SZ"])
    assert records == [
        {
            "symbol": "000001.SZ",
            "trade_date": "202609081030",
            "open": 10.0,
            "high": 10.5,
            "low": 9.9,
            "close": 10.2,
            "volume": 1234.0,
            "amount": 1258680.0,
        }
    ]


def test_market_data_to_minute_records_keeps_etf_third_decimal():
    """ETF 的 3 位小数不得被压到 0.01 网格（QMT 原生实测 0.547/0.548/0.549）。"""
    payload = {
        "__bigqmt_type__": "DataFrame",
        "columns": ["stime", "open", "high", "low", "close", "volume"],
        "records": [
            {
                "stime": "20260918103000",
                "open": 0.548,
                "high": 0.549,
                "low": 0.547,
                "close": 0.548,
                "volume": 1346,
            }
        ],
    }
    etf = market_data_to_minute_records({"159766.SZ": payload}, ["159766.SZ"])
    assert etf[0]["open"] == 0.548
    assert etf[0]["high"] == 0.549
    assert etf[0]["low"] == 0.547
    assert etf[0]["close"] == 0.548
    # 同一根 bar 换成股票，仍按 0.01 取整
    stock = market_data_to_minute_records({"600428.SH": payload}, ["600428.SH"])
    assert stock[0]["close"] == 0.55
    assert stock[0]["low"] == 0.55


def test_aggregator_keeps_etf_third_decimal():
    agg = TickMinuteAggregator()
    t0 = datetime(2026, 9, 18, 10, 30, 15, tzinfo=CN_TZ)
    t1 = datetime(2026, 9, 18, 10, 30, 40, tzinfo=CN_TZ)
    t2 = datetime(2026, 9, 18, 10, 31, 0, tzinfo=CN_TZ)
    symbols = ["159766.SZ"]

    agg.ingest({"159766.SZ": _tick(0.547, 1000, t0)}, t0, symbols)
    agg.ingest({"159766.SZ": _tick(0.549, 1100, t1)}, t1, symbols)
    closed = agg.ingest({"159766.SZ": _tick(0.548, 1200, t2)}, t2, symbols)

    assert len(closed) == 1
    bar = closed[0]
    assert bar["trade_date"] == "202609181031"
    assert bar["open"] == 0.547
    assert bar["high"] == 0.549
    assert bar["low"] == 0.547
    assert bar["close"] == 0.549


def test_minute_sink_upserts_qmt_1m_frames():
    repo = _Repo()
    sink = MinuteBarsSink(
        repo=repo,
        write_interval=5.0,
        universe_type="watchlist_plan_strategy",
        record_runs=False,
    )
    frames = {
        "000001.SZ": {
            "records": [
                {
                    "stime": "2026-09-08 09:30:00",
                    "open": 10.1,
                    "high": 10.2,
                    "low": 10.0,
                    "close": 10.15,
                    "volume": 100,
                }
            ]
        }
    }
    result = sink.process(bars=frames, symbols=["000001.SZ"], now=datetime(2026, 9, 8, 10, 0, tzinfo=CN_TZ))
    assert result is not None
    assert repo.batches[0][0]["trade_date"] == "202609080930"


def test_create_sinks_path_b_source_mode():
    cfg = BridgeConfig.from_mapping(
        {
            "sinks": ["minute-bars"],
            "tick_source": "bigqmt_rpc",
            "minute_bar_source": "qmt_1m",
            "quote_account_id": "62129066",
        }
    )
    assert minute_source_mode(cfg) == SOURCE_MODE_BIGQMT_WATCHLIST_MINUTE_KLINE
    assert cfg.kline_count == 241


def test_shm_transport_gets_its_own_source_mode_tag():
    """Switch-day marker: rows written over the shared-memory gateway carry ``..._shm``."""
    minute_cfg = BridgeConfig.from_mapping(
        {
            "sinks": ["minute-bars"],
            "tick_source": "bigqmt_rpc",
            "minute_bar_source": "qmt_1m",
            "quote_rpc_transport": "shm",
            "quote_rpc_shm_tag": "QMTQ_GS_",
        }
    )
    assert minute_source_mode(minute_cfg) == SOURCE_MODE_BIGQMT_WATCHLIST_MINUTE_KLINE_SHM

    daily_cfg = BridgeConfig.from_mapping(
        {
            "sinks": ["realtime-daily-k"],
            "tick_source": "bigqmt_rpc",
            "quote_rpc_transport": "shm",
            "quote_rpc_shm_tag": "QMTQ_GS_",
            "universe": {"mode": "full_market", "auto": True, "symbols": []},
        }
    )
    assert (
        daily_k_source_mode(daily_cfg, full_market=True)
        == SOURCE_MODE_BIGQMT_FULL_MARKET_SHM
    )


def test_minute_sink_stamps_source_mode_on_tick_and_qmt_1m_bars():
    repo = _Repo()
    sink = MinuteBarsSink(
        repo=repo,
        write_interval=5.0,
        universe_type="watchlist_plan_strategy",
        source_mode=SOURCE_MODE_BIGQMT_WATCHLIST_MINUTE_KLINE_SHM,
        record_runs=False,
    )
    t0 = datetime(2026, 9, 7, 10, 30, 20, tzinfo=CN_TZ)
    tick_result = sink.process(
        ticks={"000001.SZ": _tick(10.0, 100, t0)}, symbols=["000001.SZ"], now=t0
    )
    assert tick_result is not None
    assert {r["source_mode"] for r in repo.batches[-1]} == {
        SOURCE_MODE_BIGQMT_WATCHLIST_MINUTE_KLINE_SHM
    }

    frames = {
        "000001.SZ": {
            "records": [
                {
                    "stime": "2026-09-08 09:30:00",
                    "open": 10.1,
                    "high": 10.2,
                    "low": 10.0,
                    "close": 10.15,
                    "volume": 100,
                }
            ]
        }
    }
    frame_result = sink.process(
        bars=frames, symbols=["000001.SZ"], now=datetime(2026, 9, 8, 10, 0, tzinfo=CN_TZ)
    )
    assert frame_result is not None
    assert repo.batches[-1][0]["source_mode"] == SOURCE_MODE_BIGQMT_WATCHLIST_MINUTE_KLINE_SHM


def test_minute_repository_persists_source_mode_only_when_supplied():
    from quant_data_engine.repositories.minute_repository import MinuteRepository

    class _Result:
        inserted_count = 1
        modified_count = 1
        upserted_count = 1

    class _Coll:
        full_name = "quant_data.minute_bars_scratch"

        def __init__(self):
            self.ops = []

        def bulk_write(self, ops):
            self.ops.extend(ops)
            return _Result()

    repo = object.__new__(MinuteRepository)
    repo.collection = _Coll()
    repo.sync_collection = None
    rows = [
        {
            "symbol": "000001.SZ",
            "trade_date": "202609251031",
            "open": 10.0,
            "high": 10.1,
            "low": 9.9,
            "close": 10.05,
            "volume": 100.0,
            "source_mode": SOURCE_MODE_BIGQMT_WATCHLIST_MINUTE_KLINE_SHM,
        },
        {
            "symbol": "000002.SZ",
            "trade_date": "202609251031",
            "open": 20.0,
            "high": 20.1,
            "low": 19.9,
            "close": 20.05,
            "volume": 200.0,
        },
    ]
    assert repo.upsert_bar_records(rows)
    assert len(repo.collection.ops) == 2
    by_symbol = {op._filter["symbol"]: op._doc["$set"] for op in repo.collection.ops}
    assert (
        by_symbol["000001.SZ"]["source_mode"]
        == SOURCE_MODE_BIGQMT_WATCHLIST_MINUTE_KLINE_SHM
    )
    assert "source_mode" not in by_symbol["000002.SZ"]


def test_minute_repository_ensures_upsert_index():
    from quant_data_engine.repositories.minute_repository import MinuteRepository

    class _Coll:
        full_name = "quant_data.minute_bars_scratch"

        def __init__(self):
            self.calls = []

        def create_index(self, key, name=None):
            self.calls.append((key, name))
            return name

    collection = _Coll()
    MinuteRepository._ensure_index(collection)
    assert collection.calls == [
        ([("symbol", 1), ("trade_date", -1)], "symbol_1_trade_date_-1")
    ]


def test_minute_repository_index_failure_is_non_fatal():
    from quant_data_engine.repositories.minute_repository import MinuteRepository

    class _Coll:
        full_name = "quant_data.readonly"

        def create_index(self, *args, **kwargs):
            raise PermissionError("read-only collection")

    # A failed index build must not stop the caller from writing (just slower).
    MinuteRepository._ensure_index(_Coll())
