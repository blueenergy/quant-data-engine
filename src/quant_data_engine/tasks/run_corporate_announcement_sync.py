"""All-market corporate announcement sync + event tagging.

Source: East Money notice list via ``akshare.stock_notice_report`` (the same
interface the lecture uses), ~1,700 announcements per trading day (~17 pages,
a few seconds).  Announcements are normalized, keyword-tagged into a small
event taxonomy, upserted into ``quant_data.corporate_announcements`` and
optionally matched against live positions / watchlists for a DingTalk digest.

This is **Layer 1** (deterministic keyword tagging).  An LLM extraction pass
for high-importance events is intentionally out of scope here; the existing
``portfolio_risk_llm`` already reads announcements for held names.

Usage::

    python -m quant_data_engine.tasks.run_corporate_announcement_sync
    python -m quant_data_engine.tasks.run_corporate_announcement_sync --days 2
    python -m quant_data_engine.tasks.run_corporate_announcement_sync --date 20261203 --dry-run
    python -m quant_data_engine.tasks.run_corporate_announcement_sync --no-alert
"""

from __future__ import annotations

import argparse
import hashlib
import html
import logging
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from pymongo import MongoClient, UpdateOne

from quant_data_engine.config.settings import get_settings
from quant_data_engine.sentiment.schema import normalize_title
from quant_data_engine.tools.market_turnover.notify import send_dingtalk, send_feishu_webhook
from quant_data_engine.utils.ingestion_job import record_ingestion_run

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

JOB = "corporate_announcement_sync"
COLLECTION = "corporate_announcements"
SOURCE = "eastmoney_notice"
SH_TZ = ZoneInfo("Asia/Shanghai")

# Ordered rules: first match wins.  ``earnings_forecast`` direction is decided
# separately from title keywords.
EVENT_RULES: List[Tuple[str, str, str, int, List[str]]] = [
    # (event_type, label, default_direction, importance, keywords)
    ("restructuring", "资产重组", "利好", 4,
     ["资产重组", "并购重组", "借壳", "资产注入", "资产置换",
      "购买资产", "重大资产购买", "重大资产出售"]),
    ("penalty", "处罚/立案", "利空", 4,
     ["处罚", "立案", "违规", "警示函", "监管函", "纪律处分", "行政处罚"]),
    ("delisting", "退市风险", "利空", 4,
     ["退市", "终止上市", "面值退市"]),
    ("earnings_forecast", "业绩预告", "中性", 4,
     ["业绩预告", "业绩快报", "预增", "预减", "预盈", "预亏", "扭亏", "首亏", "续亏", "略增", "略减"]),
    ("buyback", "回购", "利好", 3, ["回购"]),
    ("increase", "增持", "利好", 3, ["增持"]),
    ("decrease", "减持", "利空", 3, ["减持"]),
    ("contract", "中标/合同", "利好", 3,
     ["中标", "重大合同", "签订合同", "订单"]),
    ("unlock", "解禁", "利空", 3,
     ["解禁", "解除限售", "限售股上市流通"]),
    ("litigation", "诉讼/仲裁", "利空", 2, ["诉讼", "仲裁"]),
    ("equity_incentive", "股权激励", "利好", 2,
     ["股权激励", "限制性股票", "股票期权"]),
    ("dividend", "分红", "利好", 2, ["分红", "利润分配", "派息"]),
]

EVENT_LABELS = {r[0]: r[1] for r in EVENT_RULES}
EVENT_LABELS["other"] = "其他"

# Event lifecycle: one group can contain many announcement documents.  The
# stage lets alerts fire only on meaningful progression, not on every filing.
EVENT_STAGE_RULES: List[Tuple[str, Tuple[str, ...]]] = [
    ("终止", ("终止", "失败", "中止", "取消")),
    ("完成", ("完成", "实施完毕", "结果", "过户", "注销", "解除限售", "上市流通")),
    ("进展", ("进展", "反馈", "问询", "受理", "审核", "过会", "获批", "实施", "回复", "首次回购", "修正", "更正")),
    ("预案", ("预案", "筹划", "拟", "计划", "方案", "提示性", "董事会审议", "申报", "预告", "预增", "预减", "预亏", "预盈", "扭亏")),
]
STAGE_RANKS = {"其他": 0, "预案": 1, "进展": 2, "完成": 3, "终止": 4}

EVENT_GROUP_BUCKETS = {
    "restructuring": "year",
    "buyback": "half",
    "increase": "half",
    "decrease": "half",
    "earnings_forecast": "report",
    "penalty": "year",
    "delisting": "year",
    "litigation": "year",
    "unlock": "year",
    "contract": "quarter",
    "equity_incentive": "year",
    "dividend": "year",
}

ALERT_MIN_IMPORTANCE = 3
ALERT_HOLDINGS_MIN_IMPORTANCE = 3
ALERT_WATCHLIST_MIN_IMPORTANCE = 4
ALERT_MAX_PER_SYMBOL = 3
ALERT_QUERY_LIMIT = 500

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_ANNOUNCEMENT_ID_RE = re.compile(r"AN\d{12,}")


def _clean_text(value: Any) -> str:
    text = html.unescape(str(value or ""))
    return _HTML_TAG_RE.sub(" ", text).strip()


def _num(value: Any) -> Optional[float]:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if out == out else None


def to_ts_code(code: Any) -> str:
    """6-digit A-share code -> ts_code suffix."""
    s = "".join(ch for ch in str(code or "") if ch.isdigit()).zfill(6)[-6:]
    if s.startswith("6"):
        return f"{s}.SH"
    if s.startswith(("0", "3")):
        return f"{s}.SZ"
    if s.startswith(("4", "8", "9")):
        return f"{s}.BJ"
    return s


def to_symbol(ts_code: str) -> str:
    return ts_code.split(".")[0]


def _announcement_id(url: str, title: str, ann_date: str) -> str:
    m = _ANNOUNCEMENT_ID_RE.search(url or "")
    if m:
        return m.group(0)
    blob = f"{ann_date}|{title}|{url}".encode("utf-8")
    return "H" + hashlib.sha1(blob).hexdigest()[:20]


def classify(title: str, ann_type: str = "") -> Dict[str, Any]:
    """Keyword event tagging. Returns event_type/label/direction/importance/etc."""
    text = f"{title} {ann_type}"
    for event_type, label, default_direction, importance, keywords in EVENT_RULES:
        matched = [kw for kw in keywords if kw in text]
        if not matched:
            continue

        direction = default_direction
        uncertainty = "low"
        if event_type == "earnings_forecast":
            neg = [kw for kw in ("预减", "预亏", "首亏", "续亏", "略减", "下降", "亏损", "减少") if kw in text]
            pos = [kw for kw in ("预增", "预盈", "扭亏", "略增", "增长", "大增", "盈利") if kw in text]
            if neg:
                direction = "利空"
            elif pos:
                direction = "利好"
        elif event_type == "restructuring":
            uncertainty = "high"
        elif event_type in {"penalty", "delisting"}:
            uncertainty = "high"

        return {
            "event_type": event_type,
            "event_label": label,
            "direction": direction,
            "importance": importance,
            "matched_keywords": matched[:6],
            "uncertainty": uncertainty,
        }

    return {
        "event_type": "other",
        "event_label": EVENT_LABELS["other"],
        "direction": "中性",
        "importance": 1,
        "matched_keywords": [],
        "uncertainty": "low",
    }


def classify_stage(title: str) -> str:
    """Map a title to a coarse event stage."""
    text = str(title or "")
    for stage, keywords in EVENT_STAGE_RULES:
        if any(kw in text for kw in keywords):
            return stage
    return "其他"


def _report_period_key(title: str, ann_date: str) -> str:
    year_match = re.search(r"(20\d{2})", title or "")
    year = year_match.group(1) if year_match else (ann_date or "")[:4]
    period_match = re.search(
        r"(年度|半年度|第一季度|一季度|第三季度|三季度|前三季度)",
        title or "",
    )
    if period_match:
        token = period_match.group(1)
        if token in ("年度",):
            return f"{year}FY"
        if token in ("半年度",):
            return f"{year}H1"
        if token in ("第一季度", "一季度"):
            return f"{year}Q1"
        if token in ("第三季度", "三季度", "前三季度"):
            return f"{year}Q3"
    m = re.match(r"(\d{4})(\d{2})(\d{2})", str(ann_date or ""))
    if m:
        month = int(m.group(2))
        return f"{m.group(1)}Q{(month - 1) // 3 + 1}"
    return str(year or "unknown")


def event_group_key(ts_code: str, event_type: str, title: str, ann_date: str) -> str:
    """Deterministic event bucket so re-runs and backfills agree."""
    bucket = EVENT_GROUP_BUCKETS.get(event_type, "year")
    if bucket == "report":
        part = _report_period_key(title, ann_date)
    else:
        m = re.match(r"(\d{4})(\d{2})(\d{2})", str(ann_date or ""))
        if not m:
            part = "unknown"
        elif bucket == "quarter":
            part = f"{m.group(1)}Q{(int(m.group(2)) - 1) // 3 + 1}"
        elif bucket == "half":
            part = f"{m.group(1)}H{1 if int(m.group(2)) <= 6 else 2}"
        else:
            part = m.group(1)
    return f"{ts_code}|{event_type}|{part}"


VALID_CODE_PREFIXES = (
    "000", "001", "002", "003",
    "300", "301",
    "600", "601", "603", "605", "688", "689",
    "4", "8", "9",
)
IPO_TITLE_MARKERS = ("招股说明书", "上市审核委员会", "发行保荐书", "上市保荐书")


def _is_company_notice(code: Any, name: Any, title: str = "", ann_type: str = "") -> bool:
    """Exclude exchange/regulator meeting notices and IPO review documents."""
    digits = "".join(ch for ch in str(code or "") if ch.isdigit())
    if len(digits) != 6 or digits == "000000":
        return False
    if not str(name or "").strip():
        return False
    if not any(digits.startswith(prefix) for prefix in VALID_CODE_PREFIXES):
        return False
    text = f"{title} {ann_type}"
    if any(marker in text for marker in IPO_TITLE_MARKERS):
        return False
    return True


def fetch_announcements(date_yyyymmdd: str) -> List[Dict[str, Any]]:
    """Fetch all-market announcements for one date via akshare."""
    import akshare as ak

    try:
        df = ak.stock_notice_report(symbol="全部", date=date_yyyymmdd)
    except KeyError:
        # akshare indexes its expected columns on a truly empty payload
        # (holidays), raising KeyError instead of returning an empty frame.
        logger.info("no announcements for %s (empty payload)", date_yyyymmdd)
        return []
    if df is None or getattr(df, "empty", True):
        return []

    rows: List[Dict[str, Any]] = []
    for _, row in df.iterrows():
        title = _clean_text(row.get("公告标题"))
        if not title:
            continue
        code = row.get("代码")
        name = _clean_text(row.get("名称"))
        ann_type = _clean_text(row.get("公告类型"))
        if not _is_company_notice(code, name, title, ann_type):
            continue
        ann_date_raw = str(row.get("公告日期") or date_yyyymmdd)
        digits = "".join(ch for ch in ann_date_raw if ch.isdigit())[:8]
        ann_date = digits if len(digits) == 8 else date_yyyymmdd
        ts_code = to_ts_code(code)
        url = str(row.get("网址") or "").strip()
        ann_id = _announcement_id(url, title, ann_date)
        tag = classify(title, _clean_text(row.get("公告类型")))
        stage = classify_stage(title)
        rows.append(
            {
                "_id": ann_id,
                "announcement_id": ann_id,
                "ts_code": ts_code,
                "symbol": to_symbol(ts_code),
                "name": name,
                "title": title,
                "title_norm": normalize_title(title, name),
                "announcement_type": _clean_text(row.get("公告类型")),
                "ann_date": ann_date,
                "url": url,
                "source": SOURCE,
                **tag,
                "event_stage": stage,
                "stage_rank": STAGE_RANKS.get(stage, 0),
                "event_group_key": event_group_key(ts_code, tag["event_type"], title, ann_date),
                "fetched_at": datetime.now(timezone.utc),
                "updated_at": datetime.now(timezone.utc),
            }
        )
    return rows


def upsert_announcements(coll, rows: List[Dict[str, Any]]) -> int:
    if not rows:
        return 0
    # East Money occasionally returns the same announcement twice (different
    # sections); a single bulk_write cannot carry two ops with the same _id.
    deduped = {r["_id"]: r for r in rows}
    rows = list(deduped.values())
    ops = [
        UpdateOne(
            {"_id": r["_id"]},
            {
                "$set": {k: v for k, v in r.items() if k not in ("_id", "fetched_at")},
                "$setOnInsert": {"fetched_at": r["fetched_at"]},
            },
            upsert=True,
        )
        for r in rows
    ]
    result = coll.bulk_write(ops, ordered=False)
    return int(result.upserted_count + result.modified_count)


def load_tracked_symbols(client) -> Dict[str, str]:
    """Map ts_code -> '持仓'/'自选'.  Holdings win over watchlist.

    Mirrors the sources used by ``.agent-autoloop/scripts/positions_reader.py``
    (live QMT positions + user watchlists + latest live equity book).  The
    data-engine image does not mount that helper, so read the collections
    directly; keep this list in sync if the unified reader changes.
    """
    tracked: Dict[str, str] = {}
    try:
        for doc in client["finance"]["trader_positions"].find({}, {"symbol": 1, "qty": 1}):
            sym = to_ts_code(doc.get("symbol"))
            if sym and (_num(doc.get("qty")) or 0) > 0:
                tracked[sym] = "持仓"
    except Exception as exc:
        logger.warning("read finance.trader_positions failed: %s", exc)

    try:
        for doc in client["finance"]["user_watchlists"].find({}, {"symbols": 1}):
            for sym in doc.get("symbols") or []:
                sym = to_ts_code(sym)
                if sym and sym not in tracked:
                    tracked[sym] = "自选"
    except Exception as exc:
        logger.warning("read finance.user_watchlists failed: %s", exc)

    try:
        latest = client["quant_trading"]["portfolio_live_equity"].find_one(sort=[("date", -1)])
        for pos in (latest or {}).get("positions") or []:
            sym = to_ts_code(pos.get("symbol"))
            if sym and sym not in tracked:
                tracked[sym] = "持仓"
    except Exception as exc:
        logger.warning("read quant_trading.portfolio_live_equity failed: %s", exc)
    return tracked


def _group_filter(group_key: Optional[str], ids: List[str]) -> Dict[str, Any]:
    if group_key:
        return {"event_group_key": group_key}
    return {"_id": {"$in": ids}}


def _last_alerted_rank(coll, group_key: Optional[str], ids: List[str]) -> Optional[int]:
    query = (
        {"event_group_key": group_key, "alerted_stage_rank": {"$exists": True}}
        if group_key
        else {"_id": {"$in": ids}, "alerted_stage_rank": {"$exists": True}}
    )
    doc = coll.find_one(query, sort=[("alerted_stage_rank", -1)])
    if not doc:
        return None
    try:
        return int(doc.get("alerted_stage_rank") or 0)
    except (TypeError, ValueError):
        return None


def _apply_marks(coll, mark_specs: List[Dict[str, Any]]) -> None:
    now = datetime.now(timezone.utc)
    for spec in mark_specs:
        coll.update_many(
            spec["filter"],
            {
                "$set": {
                    "alerted_at": now,
                    "alerted_stage": spec["stage"],
                    "alerted_stage_rank": spec["rank"],
                }
            },
        )


def build_alert(
    coll,
    tracked: Dict[str, str],
    *,
    since_date: str,
    min_importance: int = ALERT_MIN_IMPORTANCE,
    limit: int = 25,
) -> Tuple[List[str], List[Dict[str, Any]], Dict[str, int]]:
    """Build a digest grouped by event, with stages and per-kind thresholds.

    Returns ``(lines, mark_specs, stats)``.  ``mark_specs`` are applied only
    after a successful send, so a failed DingTalk call can retry next run.
    """
    query = {
        "ann_date": {"$gte": since_date},
        "importance": {"$gte": min_importance},
        "direction": {"$in": ["利好", "利空"]},
        "ts_code": {"$in": list(tracked.keys())},
        "alerted_at": {"$exists": False},
    }
    docs = list(
        coll.find(query)
        .sort([("importance", -1), ("ann_date", -1)])
        .limit(ALERT_QUERY_LIMIT)
    )
    stats = {
        "docs": len(docs),
        "selected_events": 0,
        "suppressed_watchlist": 0,
        "suppressed_stage": 0,
        "deferred_cap": 0,
        "deferred_limit": 0,
    }
    mark_specs: List[Dict[str, Any]] = []

    groups: Dict[str, Dict[str, Any]] = {}
    for doc in docs:
        kind = tracked.get(doc["ts_code"])
        importance = int(doc.get("importance") or 0)
        if kind == "自选" and importance < ALERT_WATCHLIST_MIN_IMPORTANCE:
            stats["suppressed_watchlist"] += 1
            mark_specs.append(
                {
                    "filter": _group_filter(doc.get("event_group_key"), [doc["_id"]]) if doc.get("event_group_key") else {"_id": doc["_id"]},
                    "stage": doc.get("event_stage") or "其他",
                    "rank": int(doc.get("stage_rank") or 0),
                }
            )
            continue
        key = doc.get("event_group_key") or str(doc["_id"])
        group = groups.setdefault(
            key,
            {"group_key": doc.get("event_group_key"), "ids": [], "docs": [], "kind": kind},
        )
        group["ids"].append(doc["_id"])
        group["docs"].append(doc)

    selected_groups: List[Dict[str, Any]] = []
    for group in groups.values():
        group["docs"].sort(
            key=lambda d: (
                int(d.get("stage_rank") or 0),
                int(d.get("importance") or 0),
                str(d.get("ann_date") or ""),
            ),
            reverse=True,
        )
        best = group["docs"][0]
        rank = int(best.get("stage_rank") or 0)
        last_rank = _last_alerted_rank(coll, group["group_key"], group["ids"])
        if last_rank is not None and rank <= last_rank:
            stats["suppressed_stage"] += len(group["docs"])
            mark_specs.append(
                {
                    "filter": _group_filter(group["group_key"], group["ids"]),
                    "stage": best.get("event_stage") or "其他",
                    "rank": rank,
                }
            )
            continue
        selected_groups.append({**group, "best": best, "rank": rank})

    # Per-symbol cap keeps one filing-heavy company from flooding the digest.
    per_symbol: Dict[str, int] = {}
    capped: List[Dict[str, Any]] = []
    selected_groups.sort(
        key=lambda g: (
            int(g["best"].get("importance") or 0),
            g["rank"],
            str(g["best"].get("ann_date") or ""),
        ),
        reverse=True,
    )
    for group in selected_groups:
        symbol = str(group["best"].get("ts_code") or "")
        if per_symbol.get(symbol, 0) >= ALERT_MAX_PER_SYMBOL:
            stats["deferred_cap"] += 1
            continue
        per_symbol[symbol] = per_symbol.get(symbol, 0) + 1
        capped.append(group)

    selected = capped[:limit]
    stats["deferred_limit"] = max(0, len(capped) - limit)
    stats["selected_events"] = len(selected)
    for group in selected:
        mark_specs.append(
            {
                "filter": _group_filter(group["group_key"], group["ids"]),
                "stage": group["best"].get("event_stage") or "其他",
                "rank": group["rank"],
            }
        )

    lines: List[str] = []
    for kind in ("持仓", "自选"):
        kind_groups = [g for g in selected if g["kind"] == kind]
        if not kind_groups:
            continue
        lines.append(f"【{kind}】")
        for group in kind_groups:
            best = group["best"]
            stage = best.get("event_stage") or "其他"
            mark = "★" * int(best.get("importance") or 1)
            lines.append(
                f"- {best.get('direction')} | {mark} {best.get('event_label')}·{stage} | "
                f"{best.get('name')}({best.get('symbol')}) {best.get('title')}"
            )
            if best.get("url"):
                lines.append(f"  {best['url']}")
            if len(group["docs"]) > 1:
                lines.append(
                    f"  （同事件共 {len(group['docs'])} 条公告，最新 {best.get('ann_date')}）"
                )

    return lines, mark_specs, stats


def run_alerts(client, coll, dates: List[str], *, min_importance: int, limit: int) -> Dict[str, Any]:
    tracked = load_tracked_symbols(client)
    if not tracked:
        return {"tracked": 0, "sent": 0, "reason": "no tracked symbols"}

    since = min(dates)
    lines, mark_specs, stats = build_alert(
        coll,
        tracked,
        since_date=since,
        min_importance=min_importance,
        limit=limit,
    )
    stats["tracked"] = len(tracked)

    if not lines:
        # Suppressed docs (watchlist below threshold / same stage) still need
        # alerted_at so they do not re-enter the query forever.
        _apply_marks(coll, mark_specs)
        return {**stats, "sent": 0}

    title = f"公司公告事件 {dates[-1]}"
    message = title + "\n" + "\n".join(lines)
    status = send_feishu_webhook(message)
    if status:
        logger.warning("Feishu announcement alert not sent: %s; falling back to DingTalk", status)
        status = send_dingtalk(message)
    if status:
        logger.warning("DingTalk alert not sent: %s", status)
        return {**stats, "sent": 0, "reason": status}

    _apply_marks(coll, mark_specs)
    return {**stats, "sent": stats["selected_events"]}


def resolve_dates(args) -> List[str]:
    today = datetime.now(SH_TZ)
    if args.date:
        return [args.date]
    days = max(1, int(args.days))
    out: List[str] = []
    for i in range(days):
        d = today - timedelta(days=i)
        out.append(d.strftime("%Y%m%d"))
    return sorted(set(out))


def main() -> int:
    p = argparse.ArgumentParser(description="All-market corporate announcement sync + event tags")
    p.add_argument("--date", help="Single date YYYYMMDD (default: today, Asia/Shanghai)")
    p.add_argument("--days", type=int, default=1, help="Backfill N calendar days incl. today (default 1)")
    p.add_argument("--dry-run", action="store_true", help="Fetch/classify but do not write or alert")
    p.add_argument("--no-alert", action="store_true", help="Skip alert")
    p.add_argument("--alert-min-importance", type=int, default=3, help="Alert min importance (default 3)")
    p.add_argument("--alert-limit", type=int, default=25, help="Max announcements per digest")
    args = p.parse_args()

    dates = resolve_dates(args)
    logger.info("corporate announcement sync dates=%s", dates)

    settings = get_settings()
    client = MongoClient(settings.mongo_uri)
    data_db = client[settings.data_db]
    coll = data_db[COLLECTION]
    if not args.dry_run:
        coll.create_index("ann_date")
        coll.create_index("ts_code")
        coll.create_index([("ts_code", 1), ("ann_date", -1)])
        coll.create_index([("event_type", 1), ("ann_date", -1)])
        coll.create_index("importance")
        coll.create_index("alerted_at")
        coll.create_index([("event_group_key", 1), ("alerted_stage_rank", -1)])

    total_rows = 0
    total_written = 0
    failures: List[str] = []
    for date in dates:
        try:
            rows = fetch_announcements(date)
        except Exception as exc:
            logger.error("fetch %s failed: %s", date, exc, exc_info=True)
            failures.append(f"{date}: {exc}")
            continue
        total_rows += len(rows)
        if args.dry_run:
            counts: Dict[str, int] = {}
            for r in rows:
                if r["event_type"] != "other":
                    counts[r["event_type"]] = counts.get(r["event_type"], 0) + 1
            logger.info("[dry-run] %s rows=%d events=%s", date, len(rows), counts)
        else:
            total_written += upsert_announcements(coll, rows)
        logger.info("%s announcements=%d", date, len(rows))

    alert_stats: Dict[str, Any] = {}
    if not args.dry_run and not args.no_alert and not failures:
        try:
            alert_stats = run_alerts(
                client, coll, dates,
                min_importance=args.alert_min_importance,
                limit=args.alert_limit,
            )
        except Exception as exc:
            logger.warning("alert pass failed: %s", exc, exc_info=True)
            alert_stats = {"error": str(exc)}

    logger.info("corporate announcement sync: rows=%d written=%d failures=%d alerts=%s",
                total_rows, total_written, len(failures), alert_stats)

    if not args.dry_run:
        status = "failed" if failures else "complete"
        try:
            record_ingestion_run(
                settings, JOB, dates[-1],
                status=status,
                error="; ".join(failures)[:500] or None,
                records_changed=total_written,
                alert_stats=alert_stats,
            )
        except Exception as exc:
            logger.warning("record_ingestion_run failed: %s", exc)
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
