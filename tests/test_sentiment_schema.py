"""Tests for shared sentiment normalization helpers."""

from __future__ import annotations

from datetime import datetime

from quant_data_engine.sentiment.schema import (
    BJ_TZ,
    clean_text,
    make_dedup_key,
    parse_sse_time,
    to_bj_datetime,
    to_trade_date,
    to_ts_code,
)


def test_to_ts_code_by_prefix():
    assert to_ts_code("600765") == "600765.SH"
    assert to_ts_code("688120") == "688120.SH"
    assert to_ts_code("002594") == "002594.SZ"
    assert to_ts_code("300760") == "300760.SZ"
    assert to_ts_code("920001") == "920001.BJ"
    assert to_ts_code("002594.SZ") == "002594.SZ"


def test_to_trade_date_from_epoch_ms():
    # 2026-12-11 21:46:32 Asia/Shanghai
    stamp = int(datetime(2026, 12, 11, 21, 46, 32, tzinfo=BJ_TZ).timestamp() * 1000)
    assert to_trade_date(stamp) == "20261211"
    assert to_trade_date("2026-12-11") == "20261211"
    assert to_trade_date("20261211") == "20261211"


def test_to_bj_datetime_accepts_strings_and_ms():
    stamp = int(datetime(2026, 12, 11, 21, 46, 32, tzinfo=BJ_TZ).timestamp() * 1000)
    dt = to_bj_datetime(stamp)
    assert dt is not None and dt.year == 2026 and dt.hour == 21
    dt = to_bj_datetime("2026年12月11日 21:46")
    assert dt is not None and dt.tzinfo is not None and dt.minute == 46


def test_parse_sse_relative_times():
    now = datetime(2026, 12, 11, 15, 0, tzinfo=BJ_TZ)
    dt, precision = parse_sse_time("42分钟前 来自 网站", now_bj=now)
    assert precision == "relative"
    assert dt == datetime(2026, 12, 11, 14, 18, tzinfo=BJ_TZ)

    dt, precision = parse_sse_time("昨天 17:07 来自 微信", now_bj=now)
    assert precision == "relative"
    assert dt == datetime(2026, 12, 10, 17, 7, tzinfo=BJ_TZ)

    dt, precision = parse_sse_time("2026年11月20日 14:08", now_bj=now)
    assert precision == "minute"
    assert dt == datetime(2026, 11, 20, 14, 8, tzinfo=BJ_TZ)


def test_clean_text_and_dedup_key_stability():
    assert clean_text("<em>宝地矿业</em>&nbsp;公告") == "宝地矿业 公告"
    assert clean_text("a<br>b") == "a\nb"
    assert make_dedup_key("600765.SH", "问", "答") == make_dedup_key("600765.SH", "问", "答")
    assert make_dedup_key("600765.SH", "问", "答") != make_dedup_key("600765.SH", "问", "答2")
