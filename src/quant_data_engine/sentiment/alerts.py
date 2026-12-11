"""Failure notifications for the sentiment/announcement collectors.

The collectors record ``job_status=failed`` on exceptions but cron failures are
otherwise silent.  Reuse the existing Feishu/DingTalk helpers so an outage
surfaces in the same channel as the announcement alerts.  The message includes
``公告`` because the local Feishu custom bot is keyword-filtered.
"""

from __future__ import annotations

import logging
from typing import Dict, Optional, Sequence

from quant_data_engine.tools.market_turnover.notify import send_dingtalk, send_feishu_webhook

logger = logging.getLogger(__name__)


def build_failure_message(
    *,
    job: str,
    date: str,
    failures: Sequence[str],
    counts: Dict[str, int],
    rows: int,
) -> str:
    """Build a compact failure message for the ops channels."""
    lines = [
        f"【数据采集失败】公告/舆情任务 {job} {date}",
        f"rows={rows}",
        f"counts={counts}",
    ]
    if failures:
        lines.append("errors=" + "; ".join(str(item) for item in failures)[:600])
    return "\n".join(lines)


def send_failure_alert(message: str) -> Optional[str]:
    """Send via Feishu first, fall back to DingTalk. Returns an error string or None."""
    status = send_feishu_webhook(message)
    if status:
        logger.warning("Feishu failure alert not sent: %s; falling back to DingTalk", status)
        status = send_dingtalk(message)
    if status:
        logger.warning("DingTalk failure alert not sent: %s", status)
    return status


__all__ = ["build_failure_message", "send_failure_alert"]
