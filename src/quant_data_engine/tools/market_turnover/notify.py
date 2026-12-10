"""DingTalk / Feishu notifiers for the turnover and announcement alerts.

Mirrors ``notify_dingtalk.sh`` on the host — the container has no copy of that
script, so the signing is reimplemented here. Credentials come from
``DINGTALK_WEBHOOK_URL`` / ``DINGTALK_WEBHOOK_SECRET`` for DingTalk and
``FEISHU_ANNOUNCEMENT_WEBHOOK_URL`` / ``FEISHU_ANNOUNCEMENT_WEBHOOK_SECRET``
for the Feishu custom bot (local-only env file).
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
import time
import urllib.parse
import urllib.request
from typing import Optional

logger = logging.getLogger(__name__)


def _sign(secret: str, timestamp: str) -> str:
    digest = hmac.new(secret.encode("utf-8"), f"{timestamp}\n{secret}".encode("utf-8"), hashlib.sha256).digest()
    return urllib.parse.quote_plus(base64.b64encode(digest))


def send_dingtalk(content: str, *, timeout: float = 10.0) -> Optional[str]:
    """POST a text message. Returns ``None`` on success, otherwise an error string."""
    url = os.getenv("DINGTALK_WEBHOOK_URL", "").strip()
    secret = os.getenv("DINGTALK_WEBHOOK_SECRET", "").strip()
    if not url or url.startswith("<"):
        return "DINGTALK_WEBHOOK_URL 未配置"
    if secret:
        timestamp = str(int(time.time() * 1000))
        separator = "&" if "?" in url else "?"
        url = f"{url}{separator}timestamp={timestamp}&sign={_sign(secret, timestamp)}"

    payload = json.dumps({"msgtype": "text", "text": {"content": content}}, ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(
        url, data=payload, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            body = response.read().decode("utf-8", "replace")
    except Exception as exc:  # network errors must never break the aggregator
        return f"发送失败: {exc}"
    try:
        if json.loads(body).get("errcode") == 0:
            return None
    except json.JSONDecodeError:
        pass
    return f"被拒绝: {body[:200]}"


def _feishu_sign(secret: str, timestamp: str) -> str:
    """Feishu custom-bot signature: base64(HMAC-SHA256(key=timestamp\\nsecret))."""
    string_to_sign = f"{timestamp}\n{secret}"
    digest = hmac.new(string_to_sign.encode("utf-8"), digestmod=hashlib.sha256).digest()
    return base64.b64encode(digest).decode("utf-8")


def send_feishu_webhook(content: str, *, timeout: float = 10.0) -> Optional[str]:
    """POST a text message to the Feishu custom-bot webhook.

    Returns ``None`` on success, otherwise an error string. The custom bot may
    require a keyword (for example ``公告``) in ``content``; the caller is
    responsible for including it.
    """
    url = os.getenv("FEISHU_ANNOUNCEMENT_WEBHOOK_URL", "").strip()
    secret = os.getenv("FEISHU_ANNOUNCEMENT_WEBHOOK_SECRET", "").strip()
    if not url or url.startswith("<"):
        return "FEISHU_ANNOUNCEMENT_WEBHOOK_URL 未配置"

    payload: dict = {"msg_type": "text", "content": {"text": content}}
    if secret:
        timestamp = str(int(time.time()))
        payload["timestamp"] = timestamp
        payload["sign"] = _feishu_sign(secret, timestamp)

    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            body = response.read().decode("utf-8", "replace")
    except Exception as exc:  # network errors must never break the aggregator
        return f"发送失败: {exc}"
    try:
        result = json.loads(body)
    except json.JSONDecodeError:
        return f"被拒绝: {body[:200]}"
    if result.get("code") == 0 or result.get("StatusCode") == 0:
        return None
    return f"被拒绝: {body[:200]}"
