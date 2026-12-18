from quant_data_engine.tasks.run_irm_qa_digest import (
    build_message,
    build_missing_summary_alert,
    summary_missing_for_evening,
)

DOCS = [
    {
        "ts_code": "000725.SZ", "name": "京东方A", "qa_count": 2,
        "in_holdings": True, "in_watchlist": False, "qa_top": False,
        "concerns": ["回购注销力度", "玻璃基载板良率"],
        "management_tone": ["公司口径：以公告为准"],
    },
    {
        "ts_code": "300722.SZ", "name": "新余国科", "qa_count": 2,
        "in_holdings": False, "in_watchlist": True, "qa_top": False,
        "concerns": ["竞争格局"],
        "management_tone": ["公司口径：持续关注"],
    },
    {
        "ts_code": "000731.SZ", "name": "四川美丰", "qa_count": 40,
        "in_holdings": False, "in_watchlist": False, "qa_top": True,
        "concerns": ["尿素存货", "硝酸铵毛利率"],
        "management_tone": ["公司口径：关注年报"],
    },
]


def test_digest_puts_personal_first_and_keeps_feishu_keyword():
    message = build_message(DOCS, "20261211", "evening", limit=6)
    assert "公司公告" in message  # Feishu custom-bot keyword
    assert "持仓 / 自选" in message
    assert "市场问答 Top" in message
    assert message.index("京东方A") < message.index("四川美丰")
    assert "公司口径" in message
    assert "不构成投资建议" in message


def test_digest_dry_message_has_no_empty_sections():
    message = build_message([DOCS[2]], "20261211", "morning", limit=6)
    assert "持仓 / 自选" not in message
    assert "市场问答 Top" in message
    assert "四川美丰" in message


def test_missing_summary_alert_only_on_evening_trading_days():
    assert summary_missing_for_evening(
        "20261217", "20261218", slot="evening", is_trading_day=True
    ) is True
    assert summary_missing_for_evening(
        "20261218", "20261218", slot="evening", is_trading_day=True
    ) is False
    assert summary_missing_for_evening(
        "20261217", "20261218", slot="evening", is_trading_day=False
    ) is False
    assert summary_missing_for_evening(
        "20261217", "20261218", slot="morning", is_trading_day=True
    ) is False


def test_missing_summary_alert_keeps_feishu_keyword():
    alert = build_missing_summary_alert("20261217", "20261218")
    assert "公告" in alert  # Feishu custom-bot keyword
    assert "20261218" in alert
    assert "20261217" in alert
