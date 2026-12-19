from datetime import date

import pandas as pd

from quant_data_engine.tasks.run_dividend_sync import (
    _filter_recent_report_years,
    _load_stock_codes,
    _recent_calendar_dates,
)


def test_filter_recent_report_years_keeps_latest_years():
    df = pd.DataFrame(
        {
            "ts_code": ["600132.SH"] * 4,
            "end_date": ["20251231", "20241231", "20231231", "20221231"],
            "cash_div_tax": [3.0, 2.5, 2.0, 1.5],
        }
    )

    filtered = _filter_recent_report_years(df, 2)

    assert filtered["end_date"].tolist() == ["20251231", "20241231"]


def test_filter_recent_report_years_all_years_passthrough():
    df = pd.DataFrame({"end_date": ["20251231"]})

    filtered = _filter_recent_report_years(df, None)

    assert filtered is df


def test_recent_calendar_dates_includes_today_and_previous_days():
    assert _recent_calendar_dates(3, date(2026, 12, 19)) == [
        "20261219",
        "20261218",
        "20261217",
    ]


def test_load_stock_codes_all_includes_delisted_statuses():
    class FakeAdapter:
        def fetch_stock_basic(self, list_status="L"):
            rows = {
                "L": ["600519.SH"],
                "D": ["000001.SZ"],
                "P": [],
            }[list_status]
            return pd.DataFrame({"ts_code": rows})

    codes = _load_stock_codes(FakeAdapter(), codes=None, all_stocks=True, test=False)

    assert codes == ["600519.SH", "000001.SZ"]
