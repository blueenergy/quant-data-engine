"""Tests for placeholder detection and synthetic-time marking."""

from __future__ import annotations

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from quant_data_engine.market_events.normalizer import (
    has_synthetic_time,
    is_placeholder_title,
)


def test_placeholder_detection_only_matches_parenthetical_forecasts():
    """A parenthetical forecast is a placeholder; a plain statement is not."""
    placeholders = [
        "中共中央政治局会议（预计12月上旬召开）",
        "中美经贸磋商（暂定）",
        "某会议（待定）",
        "G20峰会（预计于12月15日举行）",
    ]
    for title in placeholders:
        assert is_placeholder_title(title) is True, title

    not_placeholders = [
        "英伟达财务团队预计将于周三提交季度财报文件（Form 10-Q）",
        "美国芯片法案送交美国总统的实操期限12月22日，逾期或自动失效",
        "光合组织AI创新大会举行，海光或发布新一代国产高端GPU深算四号（DCU-4G）",
        "11月制造业PMI初值",
        "12月制造业PMI初值",
    ]
    for title in not_placeholders:
        assert is_placeholder_title(title) is False, title


def test_synthetic_time_marks_source_defaults():
    sh = ZoneInfo("Asia/Shanghai")
    # 12:02 CST == 04:02 UTC — the Wall Street CN default stamp
    ws_default = datetime(2026, 12, 15, 4, 2, tzinfo=timezone.utc)
    assert has_synthetic_time(ws_default) is True
    # 00:00 CST == 16:00 UTC (previous day) — the Baidu default stamp
    baidu_default = datetime(2026, 12, 15, 16, 0, tzinfo=timezone.utc)
    assert has_synthetic_time(baidu_default) is True
    # A real release time
    real = datetime(2026, 12, 15, 13, 30, tzinfo=timezone.utc)  # 21:30 CST
    assert has_synthetic_time(real) is False


def test_synthetic_time_handles_naive_datetimes_as_utc():
    naive = datetime(2026, 12, 15, 4, 2)
    assert has_synthetic_time(naive) is True
