"""Tests for sentiment collector failure alerts."""

from __future__ import annotations

from quant_data_engine.sentiment import alerts


def test_build_failure_message_contains_context():
    message = alerts.build_failure_message(
        job="irm_qa_sync",
        date="20261211",
        failures=["cninfo: timeout"],
        counts={"cninfo": 0, "sse": 12},
        rows=12,
    )
    assert "irm_qa_sync" in message
    assert "20261211" in message
    assert "rows=12" in message
    assert "cninfo: timeout" in message
    assert "公告" in message  # Feishu keyword


def test_send_failure_alert_uses_feishu_when_available(monkeypatch):
    called = []
    monkeypatch.setattr(alerts, "send_feishu_webhook", lambda msg: called.append("feishu") or None)
    monkeypatch.setattr(alerts, "send_dingtalk", lambda msg: called.append("dingtalk") or None)
    assert alerts.send_failure_alert("x") is None
    assert called == ["feishu"]


def test_send_failure_alert_falls_back_to_dingtalk(monkeypatch):
    called = []
    monkeypatch.setattr(
        alerts, "send_feishu_webhook", lambda msg: called.append("feishu") or "feishu-down"
    )
    monkeypatch.setattr(
        alerts, "send_dingtalk", lambda msg: called.append("dingtalk") or None
    )
    assert alerts.send_failure_alert("x") is None
    assert called == ["feishu", "dingtalk"]
