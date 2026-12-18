"""Morning/evening IM digest for per-stock IRM Q&A summaries.

Reads ``quant_analyzer.irm_qa_analysis`` (written by the daily
``irm_qa_summary`` task) and sends a compact Feishu/DingTalk message:

* holdings/watchlist first (``in_holdings`` / ``in_watchlist``);
* then market Q&A Top20 names;
* concerns + company tone, capped per stock.

Feishu is tried first (the custom bot may require the keyword ``公告``; the
title includes it), DingTalk is the fallback.  Deduplicated per
``(slot, trade_date)`` via ``finance.job_status``; use ``--force`` to resend.

Usage::

    python -m quant_data_engine.tasks.run_irm_qa_digest --slot morning
    python -m quant_data_engine.tasks.run_irm_qa_digest --slot evening
    python -m quant_data_engine.tasks.run_irm_qa_digest --slot evening --dry-run
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime
from typing import Any, Dict, List

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from pymongo import MongoClient

from quant_data_engine.config.settings import get_settings
from quant_data_engine.tools.market_turnover.notify import send_dingtalk, send_feishu_webhook
from quant_data_engine.utils.ingestion_job import record_ingestion_run

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

ANALYZER_DB = os.getenv("ANALYZER_DB_NAME", "quant_analyzer")
COLLECTION = "irm_qa_analysis"
SLOT_LABELS = {"morning": "早间摘要", "evening": "晚间摘要"}


def _ts_code(doc: Dict[str, Any]) -> str:
    return str(doc.get("ts_code") or "").strip()


def _clip(value: Any, limit: int) -> str:
    text = str(value or "").strip().replace("\n", " ")
    return text if len(text) <= limit else text[:limit] + "…"


def _fmt_stock(doc: Dict[str, Any]) -> List[str]:
    name = str(doc.get("name") or "").strip()
    code = _ts_code(doc)
    count = int(doc.get("qa_count") or 0)
    concerns = [str(x).strip() for x in (doc.get("concerns") or []) if str(x).strip()][:2]
    tone = [str(x).strip() for x in (doc.get("management_tone") or []) if str(x).strip()][:1]
    lines = [f"· {name}({code}) Q&A {count}"]
    if concerns:
        lines.append(f"  关切：{'；'.join(_clip(x, 60) for x in concerns)}")
    if tone:
        tone_text = tone[0]
        for prefix in ("公司口径：", "公司口径:", "公司口径： "):
            if tone_text.startswith(prefix):
                tone_text = tone_text[len(prefix):]
                break
        lines.append(f"  公司口径：{_clip(tone_text, 90)}")
    return lines


def build_message(docs: List[Dict[str, Any]], date: str, slot: str, limit: int = 6) -> str:
    personal = [
        d for d in docs
        if d.get("in_holdings") or d.get("in_watchlist")
    ]
    market = [
        d for d in docs
        if d.get("qa_top") and not (d.get("in_holdings") or d.get("in_watchlist"))
    ]
    personal.sort(key=lambda d: int(d.get("qa_count") or 0), reverse=True)
    market.sort(key=lambda d: int(d.get("qa_count") or 0), reverse=True)

    selected: List[Dict[str, Any]] = []
    selected.extend(personal[:4])
    selected.extend(market[:3])
    if len(selected) < limit:
        seen = {_ts_code(d) for d in selected}
        for doc in sorted(docs, key=lambda d: int(d.get("qa_count") or 0), reverse=True):
            code = _ts_code(doc)
            if code and code not in seen:
                selected.append(doc)
                seen.add(code)
            if len(selected) >= limit:
                break
    selected = selected[:limit]

    label = SLOT_LABELS.get(slot, "摘要")
    lines = [f"公司公告·投资者问答{label} {date}", ""]
    if personal:
        lines.append("持仓 / 自选：")
        for doc in selected:
            if doc in personal:
                lines.extend(_fmt_stock(doc))
        lines.append("")
    if market:
        lines.append("市场问答 Top：")
        for doc in selected:
            if doc in market:
                lines.extend(_fmt_stock(doc))
        lines.append("")
    if not personal and not market:
        lines.append("今日暂无持仓/自选或市场问答摘要。")
    others = [d for d in selected if d not in personal and d not in market]
    if others:
        lines.append("其他关注：")
        for doc in others:
            lines.extend(_fmt_stock(doc))
        lines.append("")
    lines.append("说明：问答来自互动易/上证e互动；公司口径仅代表公司回复，不构成投资建议。")
    return "\n".join(lines).strip()


def resolve_date(col, requested: str = "") -> str:
    if requested:
        return requested.strip()
    row = col.find_one({}, {"trade_date": 1}, sort=[("trade_date", -1)])
    return str((row or {}).get("trade_date") or "")


def already_sent(settings, slot: str, date: str) -> bool:
    client = MongoClient(settings.mongo_uri)
    try:
        row = client[settings.mongo_db]["job_status"].find_one(
            {"job_type": f"irm_qa_digest_{slot}", "date": date},
            {"status": 1},
            sort=[("updated_at", -1)],
        )
        return bool(row and row.get("status") == "complete")
    finally:
        client.close()


def _is_trading_day(data_db, now: datetime) -> bool:
    """SSE open-day check backed by ``quant_data.trade_calendar``.

    Mirrors ``bridges/bigqmt/calendar.py`` without importing the heavy bridge
    package from this task.
    """
    if now.weekday() >= 5:
        return False
    doc = data_db["trade_calendar"].find_one(
        {"trade_date": now.strftime("%Y%m%d")}, {"_id": 1, "is_open": 1}
    )
    if doc is None:
        return False
    return str(doc.get("is_open", 1)).strip().lower() in {"1", "true", "yes", "y", "open"}


def summary_missing_for_evening(
    latest_date: str, today: str, *, slot: str, is_trading_day: bool
) -> bool:
    """Evening digest expects today's summary; flag when only an older one exists."""
    if slot != "evening":
        return False
    if not is_trading_day:
        return False
    return bool(latest_date) and latest_date < today


def build_missing_summary_alert(latest_date: str, today: str) -> str:
    return (
        f"⚠️ 公司公告·投资者问答晚间摘要未生成（{today}）\n"
        f"今日 {today} 没有新的 irm_qa_analysis 摘要，最新仍为 {latest_date}。\n"
        "请检查 irm_qa_summary 任务（LLM 解析失败 / 额度不足 / 未入队）。"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--slot", choices=["morning", "evening"], default="evening")
    parser.add_argument("--date", default="", help="Trade date YYYYMMDD (default: latest summary)")
    parser.add_argument("--limit", type=int, default=6)
    parser.add_argument("--force", action="store_true", help="Send even if already sent")
    parser.add_argument("--dry-run", action="store_true", help="Print message, do not send")
    args = parser.parse_args()

    settings = get_settings()
    client = MongoClient(settings.mongo_uri)
    col = client[ANALYZER_DB][COLLECTION]
    date = resolve_date(col, args.date)
    if not date:
        logger.info("irm_qa_digest: no analysis data")
        client.close()
        return

    now = datetime.now()
    today = now.strftime("%Y%m%d")
    if not args.date and summary_missing_for_evening(
        date, today, slot=args.slot,
        is_trading_day=_is_trading_day(client[settings.data_db], now),
    ):
        alert = build_missing_summary_alert(date, today)
        logger.warning("irm_qa_digest %s %s: no summary for today (latest %s)", args.slot, today, date)
        if args.dry_run:
            print(alert)
            client.close()
            return
        status = send_feishu_webhook(alert)
        if status:
            logger.warning("Feishu missing-summary alert not sent: %s; falling back to DingTalk", status)
            status = send_dingtalk(alert)
        if status:
            logger.warning("DingTalk missing-summary alert not sent: %s", status)
        try:
            record_ingestion_run(
                settings,
                f"irm_qa_digest_{args.slot}",
                today,
                status="failed",
                error=f"missing irm_qa_analysis for {today} (latest {date})",
                records_changed=0,
                slot=args.slot,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("record_ingestion_run failed: %s", exc)

    if not args.force and already_sent(settings, args.slot, date):
        logger.info("irm_qa_digest %s %s already sent; use --force to resend", args.slot, date)
        client.close()
        return

    docs = list(col.find({"trade_date": date}, {"_id": 0}))
    if not docs:
        logger.info("irm_qa_digest %s %s: no summaries", args.slot, date)
        client.close()
        return

    message = build_message(docs, date, args.slot, limit=max(1, args.limit))
    if args.dry_run:
        print(message)
        client.close()
        return

    status = send_feishu_webhook(message)
    if status:
        logger.warning("Feishu digest not sent: %s; falling back to DingTalk", status)
        status = send_dingtalk(message)
    ok = status is None
    if status:
        logger.warning("DingTalk digest not sent: %s", status)

    try:
        record_ingestion_run(
            settings,
            f"irm_qa_digest_{args.slot}",
            date,
            status="complete" if ok else "failed",
            error=status,
            records_changed=len(docs),
            slot=args.slot,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("record_ingestion_run failed: %s", exc)
    logger.info("irm_qa_digest %s %s sent=%s stocks=%d", args.slot, date, ok, len(docs))
    client.close()


if __name__ == "__main__":
    main()
