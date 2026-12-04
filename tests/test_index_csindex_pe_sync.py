from quant_data_engine.tasks.run_index_csindex_pe_sync import (
    normalize_index_code,
    parse_payload,
    query_code,
    _resolve_indices,
)


def test_normalize_index_code_accepts_query_and_ts_code():
    assert normalize_index_code("932000") == "932000.CSI"
    assert normalize_index_code("932000.CSI") == "932000.CSI"
    assert normalize_index_code("000300") == "000300.SH"
    assert normalize_index_code("399006") == "399006.SZ"


def test_query_code_strips_exchange_suffix():
    assert query_code("932000.CSI") == "932000"
    assert query_code("000300.SH") == "000300"


def test_parse_payload_maps_peg_to_pe_and_filters_dates():
    payload = {
        "code": "200",
        "msg": "Success",
        "success": True,
        "data": [
            {"tradeDate": "20261203", "indexName": "中证2000", "peg": 35.4},
            {"tradeDate": "2026-12-02", "indexName": "中证2000", "peg": "35.33"},
            {"tradeDate": "20261201", "indexName": "中证2000", "peg": None},
            {"tradeDate": "bad", "indexName": "中证2000", "peg": 1.0},
        ],
    }
    rows = parse_payload(payload)
    assert rows == [{"trade_date": "20261203", "pe": 35.4}, {"trade_date": "20261202", "pe": 35.33}]


def test_parse_payload_respects_start_end():
    payload = {
        "success": True,
        "data": [
            {"tradeDate": "20261201", "peg": 1.0},
            {"tradeDate": "20261202", "peg": 2.0},
            {"tradeDate": "20261203", "peg": 3.0},
        ],
    }
    rows = parse_payload(payload, start="20261202", end="20261203")
    assert rows == [{"trade_date": "20261202", "pe": 2.0}, {"trade_date": "20261203", "pe": 3.0}]


def test_resolve_indices_deduplicates_and_maps():
    resolved = _resolve_indices(["932000", "932000.CSI", "000300"])
    assert resolved == {"932000.CSI": "932000", "000300.SH": "000300"}
