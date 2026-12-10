"""Feishu webhook notifier tests (fake urlopen, no network)."""
import base64
import hashlib
import hmac
import json

import pytest

from quant_data_engine.tools.market_turnover import notify

URL = "https://open.feishu.cn/open-apis/bot/v2/hook/test-hook"
TEXT = "公司公告事件 20261210\n- ..."


class _Response:
    def __init__(self, body: bytes):
        self._body = body

    def read(self) -> bytes:
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _capture(monkeypatch, body: bytes) -> dict:
    captured: dict = {}

    def fake_urlopen(request, timeout=None):
        captured["url"] = request.full_url
        captured["body"] = json.loads(request.data.decode("utf-8"))
        return _Response(body)

    monkeypatch.setattr(notify.urllib.request, "urlopen", fake_urlopen)
    return captured


@pytest.fixture(autouse=True)
def _feishu_env(monkeypatch):
    monkeypatch.setenv("FEISHU_ANNOUNCEMENT_WEBHOOK_URL", URL)
    monkeypatch.delenv("FEISHU_ANNOUNCEMENT_WEBHOOK_SECRET", raising=False)


def test_posts_feishu_text(monkeypatch):
    captured = _capture(monkeypatch, b'{"code":0,"msg":"success"}')

    assert notify.send_feishu_webhook(TEXT) is None
    assert captured["url"] == URL
    assert captured["body"] == {"msg_type": "text", "content": {"text": TEXT}}


def test_signs_when_secret_is_set(monkeypatch):
    monkeypatch.setenv("FEISHU_ANNOUNCEMENT_WEBHOOK_SECRET", "SECabc")
    captured = _capture(monkeypatch, b'{"code":0,"msg":"success"}')

    assert notify.send_feishu_webhook(TEXT) is None
    body = captured["body"]
    timestamp = body["timestamp"]
    expected = base64.b64encode(
        hmac.new(f"{timestamp}\nSECabc".encode("utf-8"), digestmod=hashlib.sha256).digest()
    ).decode("utf-8")
    assert body["sign"] == expected


def test_rejection_is_reported(monkeypatch):
    _capture(monkeypatch, b'{"code":19021,"msg":"key words not found"}')

    result = notify.send_feishu_webhook(TEXT)

    assert result is not None
    assert "19021" in result


def test_missing_url_is_disabled(monkeypatch):
    monkeypatch.delenv("FEISHU_ANNOUNCEMENT_WEBHOOK_URL", raising=False)

    result = notify.send_feishu_webhook(TEXT)

    assert result is not None
    assert "未配置" in result
