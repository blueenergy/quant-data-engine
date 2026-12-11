#!/usr/bin/env python3
"""Sentiment data demo: collect public aggregate/text data and build a report.

Scope (v0):
  * Eastmoney 千股千评 via akshare ``stock_comment_em`` — all-market daily
    snapshot with attention index / institutional participation / rank.
  * Eastmoney individual stock news via akshare ``stock_news_em`` — title +
    content for the top-N attention stocks.
  * Optional Tushare ``major_news`` — market-wide headlines (40 calls/day).
  * Optional per-stock comment detail history (focus/desire/score/inst).

No forum (股吧/淘股吧) crawling in this demo.  The script only reads public
APIs and writes three new collections in ``quant_data``:
``stock_comment_daily``, ``stock_comment_detail_daily``, ``sentiment_docs_raw``.

Usage::

    python tools/sentiment_demo.py collect --detail-top 10 --news-top 20
    python tools/sentiment_demo.py report
    python tools/sentiment_demo.py run --detail-top 10 --news-top 20

Inside the data-engine container::

    docker cp tools/sentiment_demo.py quant-data-engine:/app/tools/sentiment_demo.py
    docker exec quant-data-engine python3 /app/tools/sentiment_demo.py run

This is a demo, not a trading signal.  Report output goes to
``/app/logs/sentiment_demo`` when running in the container (mounted to the
host), otherwise ``reports/sentiment_demo``.
"""

from __future__ import annotations

import argparse
import hashlib
import logging
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple
from zoneinfo import ZoneInfo

# Make ``quant_data_engine`` importable both in-repo and inside the container.
_HERE = Path(__file__).resolve()
for _p in (_HERE.parent.parent / "src", Path("/app/src")):
    if _p.exists():
        sys.path.insert(0, str(_p))

import pandas as pd
from pymongo import MongoClient, UpdateOne

from quant_data_engine.config.settings import get_settings
from quant_data_engine.utils.ingestion_job import record_ingestion_run

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("sentiment_demo")

SH_TZ = ZoneInfo("Asia/Shanghai")
UTC = timezone.utc

COMMENT_COLLECTION = "stock_comment_daily"
DETAIL_COLLECTION = "stock_comment_detail_daily"
DOCS_COLLECTION = "sentiment_docs_raw"

COMMENT_COLUMNS = {
    "序号": "seq",
    "代码": "code",
    "名称": "name",
    "最新价": "close",
    "涨跌幅": "pct_chg",
    "换手率": "turnover_rate",
    "市盈率": "pe",
    "主力成本": "main_cost",
    "机构参与度": "inst_participation",
    "综合得分": "composite_score",
    "上升": "rank_change_raw",
    "目前排名": "rank",
    "关注指数": "attention_index",
}

KEYWORDS = [
    "涨停", "跌停", "央行", "降息", "降准", "政策", "并购", "重组",
    "回购", "减持", "增持", "业绩", "关税", "美联储", "AI", "算力",
    "机器人", "新能源", "医药", "白酒", "半导体", "军工", "地产",
]


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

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


def to_trade_date(value: Any) -> str:
    """Normalize date-ish value to ``YYYYMMDD``."""
    if value is None:
        return ""
    if isinstance(value, (datetime, pd.Timestamp)):
        return value.strftime("%Y%m%d")
    s = str(value).strip()
    m = re.search(r"(20\d{2})[-/]?(\d{2})[-/]?(\d{2})", s)
    if m:
        return "".join(m.groups())
    return s[:8] if re.fullmatch(r"\d{8}", s) else ""


def safe_float(value: Any) -> Optional[float]:
    try:
        if value is None:
            return None
        if isinstance(value, float) and value != value:  # NaN
            return None
        if pd.isna(value):
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def safe_int(value: Any) -> Optional[int]:
    f = safe_float(value)
    return None if f is None else int(f)


def now_utc() -> datetime:
    return datetime.now(UTC)


def sha1_text(text: str) -> str:
    return hashlib.sha1(text.encode("utf-8")).hexdigest()


def doc_id(source: str, title: str, published_at: str, url: str = "") -> str:
    return sha1_text(f"{source}|{url}|{title}|{published_at}")


def parse_pub_time(value: Any) -> Tuple[str, Optional[datetime]]:
    """Return (Beijing wall time string, UTC datetime)."""
    raw = str(value or "").strip()
    if not raw:
        return "", None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            dt = datetime.strptime(raw[:19], fmt).replace(tzinfo=SH_TZ)
            return dt.strftime("%Y-%m-%d %H:%M:%S"), dt.astimezone(UTC)
        except ValueError:
            continue
    return raw, None


def bulk_upsert(coll, docs: List[Dict[str, Any]], key_fields: Iterable[str]) -> int:
    if not docs:
        return 0
    keys = list(key_fields)
    # De-duplicate within the batch: Mongo rejects two upserts with the same key
    # in one unordered bulk write.
    unique: Dict[Tuple[Any, ...], Dict[str, Any]] = {}
    for d in docs:
        if all(k in d for k in keys):
            unique[tuple(d[k] for k in keys)] = d
    if not unique:
        return 0
    ops = [
        UpdateOne({k: d[k] for k in keys}, {"$set": d}, upsert=True)
        for d in unique.values()
    ]
    result = coll.bulk_write(ops, ordered=False)
    return int(result.upserted_count + result.modified_count)


def ensure_indexes(db) -> None:
    comment = db[COMMENT_COLLECTION]
    comment.create_index([("ts_code", 1), ("trade_date", 1)], unique=True)
    comment.create_index([("trade_date", 1), ("attention_index", -1)])
    comment.create_index([("trade_date", 1), ("inst_participation", 1)])

    detail = db[DETAIL_COLLECTION]
    detail.create_index([("ts_code", 1), ("trade_date", 1)], unique=True)
    detail.create_index([("trade_date", 1)])

    docs = db[DOCS_COLLECTION]
    docs.create_index("doc_id", unique=True)
    docs.create_index([("ts_code", 1), ("trade_date", 1)])
    docs.create_index([("trade_date", 1), ("published_at", -1)])
    docs.create_index([("source", 1), ("trade_date", 1)])


def resolve_out_dir(explicit: str = "") -> Path:
    if explicit:
        return Path(explicit)
    container_logs = Path("/app/logs")
    if container_logs.exists():
        return container_logs / "sentiment_demo"
    return Path("reports/sentiment_demo")


# ---------------------------------------------------------------------------
# collectors
# ---------------------------------------------------------------------------

def collect_stock_comment(db, dry_run: bool = False) -> Dict[str, Any]:
    """Fetch Eastmoney 千股千评 and upsert into ``stock_comment_daily``."""
    import akshare as ak

    logger.info("fetching Eastmoney stock_comment_em ...")
    df = ak.stock_comment_em()
    if df is None or df.empty:
        raise RuntimeError("stock_comment_em returned empty data")

    trade_date = to_trade_date(df["交易日"].iloc[0])
    fetched_at = now_utc()
    docs: List[Dict[str, Any]] = []
    skipped = 0
    for _, row in df.iterrows():
        code = "".join(ch for ch in str(row.get("代码") or "") if ch.isdigit()).zfill(6)[-6:]
        if not code:
            skipped += 1
            continue
        doc = {
            "ts_code": to_ts_code(code),
            "code": code,
            "trade_date": trade_date,
            "source": "eastmoney_stock_comment",
            "fetched_at": fetched_at,
        }
        for cn, en in COMMENT_COLUMNS.items():
            if cn == "代码":
                continue
            if cn == "名称":
                doc["name"] = str(row.get("名称") or "").strip()
                continue
            value = row.get(cn)
            if en in ("seq", "rank", "rank_change_raw", "attention_index"):
                doc[en] = safe_int(value) if en != "attention_index" else safe_float(value)
            else:
                doc[en] = safe_float(value)
        docs.append(doc)

    # Top attention codes are used for detail/news fetching (also in dry-run).
    top_df = df.copy()
    top_df["_attn"] = pd.to_numeric(top_df.get("关注指数"), errors="coerce")
    top_df = top_df.sort_values("_attn", ascending=False).head(50)
    top_codes = [
        "".join(ch for ch in str(c) if ch.isdigit()).zfill(6)[-6:]
        for c in top_df.get("代码", [])
    ]

    logger.info("stock_comment rows=%d trade_date=%s skipped=%d", len(docs), trade_date, skipped)
    if dry_run:
        logger.info("[dry-run] not writing %d docs", len(docs))
        return {"trade_date": trade_date, "rows": len(docs), "written": 0,
                "top_codes": top_codes}

    written = bulk_upsert(db[COMMENT_COLLECTION], docs, ("ts_code", "trade_date"))
    logger.info("stock_comment written=%d trade_date=%s", written, trade_date)
    return {"trade_date": trade_date, "rows": len(docs), "written": written,
            "top_codes": top_codes}


def _top_attention_symbols(db, trade_date: str, limit: int) -> List[str]:
    """Kept for ad-hoc use; normal collection uses the fetched frame directly."""
    if limit <= 0:
        return []
    cur = (
        db[COMMENT_COLLECTION]
        .find({"trade_date": trade_date}, {"code": 1, "_id": 0})
        .sort("attention_index", -1)
        .limit(limit)
    )
    return [str(d.get("code") or "").zfill(6) for d in cur if d.get("code")]


DETAIL_METRICS = {
    "focus": ("stock_comment_detail_scrd_focus_em", "交易日", "用户关注指数"),
    "score": ("stock_comment_detail_zhpj_lspf_em", "交易日", "评分"),
    "inst_participation": ("stock_comment_detail_zlkp_jgcyd_em", "交易日", "机构参与度"),
}


def collect_comment_details(db, symbols: List[str], dry_run: bool = False) -> Dict[str, Any]:
    """Fetch per-stock comment detail history (focus/score/inst + desire)."""
    import akshare as ak

    merged: Dict[Tuple[str, str], Dict[str, Any]] = {}
    errors: List[str] = []
    fetched_at = now_utc()

    for code in symbols:
        if not code:
            continue
        ts_code = to_ts_code(code)
        # focus / score / inst
        for metric, (fn_name, date_col, value_col) in DETAIL_METRICS.items():
            try:
                fn = getattr(ak, fn_name)
                df = fn(symbol=code)
                if df is None or df.empty:
                    continue
                for _, row in df.iterrows():
                    td = to_trade_date(row.get(date_col))
                    if not td:
                        continue
                    key = (ts_code, td)
                    merged.setdefault(key, {
                        "ts_code": ts_code,
                        "code": code,
                        "trade_date": td,
                        "source": "eastmoney_comment_detail",
                        "fetched_at": fetched_at,
                    })
                    merged[key][metric] = safe_float(row.get(value_col))
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{code}/{metric}: {exc}")
                logger.debug("detail %s %s failed: %s", code, metric, exc)
            time.sleep(0.15)

        # desire has multiple columns
        try:
            df = ak.stock_comment_detail_scrd_desire_em(symbol=code)
            if df is not None and not df.empty:
                for _, row in df.iterrows():
                    td = to_trade_date(row.get("交易日期"))
                    if not td:
                        continue
                    key = (ts_code, td)
                    merged.setdefault(key, {
                        "ts_code": ts_code,
                        "code": code,
                        "trade_date": td,
                        "source": "eastmoney_comment_detail",
                        "fetched_at": fetched_at,
                    })
                    merged[key]["desire"] = safe_float(row.get("参与意愿"))
                    merged[key]["desire_ma5"] = safe_float(row.get("5日平均参与意愿"))
                    merged[key]["desire_delta"] = safe_float(row.get("参与意愿变化"))
            time.sleep(0.15)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{code}/desire: {exc}")
            logger.debug("detail %s desire failed: %s", code, exc)

    docs = list(merged.values())
    logger.info("comment detail symbols=%d docs=%d errors=%d", len(symbols), len(docs), len(errors))
    if dry_run:
        return {"symbols": len(symbols), "rows": len(docs), "written": 0, "errors": errors}
    written = bulk_upsert(db[DETAIL_COLLECTION], docs, ("ts_code", "trade_date"))
    logger.info("comment detail written=%d", written)
    return {"symbols": len(symbols), "rows": len(docs), "written": written, "errors": errors}


def collect_stock_news(db, symbols: List[str], dry_run: bool = False) -> Dict[str, Any]:
    """Fetch Eastmoney individual stock news for the given symbols."""
    import akshare as ak

    docs: List[Dict[str, Any]] = []
    errors: List[str] = []
    fetched_at = now_utc()

    for code in symbols:
        if not code:
            continue
        try:
            df = ak.stock_news_em(symbol=code)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{code}: {exc}")
            logger.warning("stock_news_em %s failed: %s", code, exc)
            time.sleep(0.3)
            continue
        if df is None or df.empty:
            continue
        ts_code = to_ts_code(code)
        for _, row in df.iterrows():
            title = str(row.get("新闻标题") or "").strip()
            if not title:
                continue
            pub_bj, pub_utc = parse_pub_time(row.get("发布时间"))
            url = str(row.get("新闻链接") or "").strip()
            content = str(row.get("新闻内容") or "").strip()
            docs.append({
                "doc_id": doc_id("eastmoney_stock_news", title, pub_bj, url),
                "source": "eastmoney_stock_news",
                "ts_code": ts_code,
                "code": code,
                "title": title,
                "content": content[:8000],
                "url": url,
                "pub_time_bj": pub_bj,
                "published_at": pub_utc,
                "trade_date": to_trade_date(pub_bj),
                "news_keyword": str(row.get("关键词") or "").strip(),
                "news_source": str(row.get("文章来源") or "").strip(),
                "fetched_at": fetched_at,
            })
        time.sleep(0.3)

    logger.info("stock news symbols=%d docs=%d errors=%d", len(symbols), len(docs), len(errors))
    if dry_run:
        return {"symbols": len(symbols), "rows": len(docs), "written": 0, "errors": errors}
    written = bulk_upsert(db[DOCS_COLLECTION], docs, ("doc_id",))
    logger.info("stock news written=%d", written)
    return {"symbols": len(symbols), "rows": len(docs), "written": written, "errors": errors}


def collect_major_news(db, days: int = 3, dry_run: bool = False) -> Dict[str, Any]:
    """Fetch Tushare market-wide headlines (best effort; 40 calls/day limit)."""
    token = os.getenv("TUSHARE_TOKEN")
    if not token:
        logger.warning("TUSHARE_TOKEN not set; skip major_news")
        return {"rows": 0, "written": 0, "error": "no token"}

    try:
        import tushare as ts
        pro = ts.pro_api(token)
        end = datetime.now(SH_TZ)
        start = end - timedelta(days=max(1, days))
        df = pro.major_news(
            start_date=start.strftime("%Y-%m-%d %H:%M:%S"),
            end_date=end.strftime("%Y-%m-%d %H:%M:%S"),
            fields="title,content,pub_time,src",
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("major_news failed (rate limit or permission): %s", exc)
        return {"rows": 0, "written": 0, "error": str(exc)}

    if df is None or df.empty:
        return {"rows": 0, "written": 0, "error": "empty"}

    fetched_at = now_utc()
    docs: List[Dict[str, Any]] = []
    for _, row in df.iterrows():
        title = str(row.get("title") or "").strip()
        if not title:
            continue
        pub_bj, pub_utc = parse_pub_time(row.get("pub_time"))
        content = str(row.get("content") or "").strip()
        docs.append({
            "doc_id": doc_id("tushare_major_news", title, pub_bj),
            "source": "tushare_major_news",
            "ts_code": None,
            "code": None,
            "title": title,
            "content": content[:8000],
            "url": "",
            "pub_time_bj": pub_bj,
            "published_at": pub_utc,
            "trade_date": to_trade_date(pub_bj),
            "news_source": str(row.get("src") or "").strip(),
            "fetched_at": fetched_at,
        })

    logger.info("major_news rows=%d", len(docs))
    if dry_run:
        return {"rows": len(docs), "written": 0, "error": None}
    written = bulk_upsert(db[DOCS_COLLECTION], docs, ("doc_id",))
    logger.info("major_news written=%d", written)
    return {"rows": len(docs), "written": written, "error": None}


# ---------------------------------------------------------------------------
# report
# ---------------------------------------------------------------------------

def _latest_trade_date(db) -> str:
    row = db[COMMENT_COLLECTION].find_one(
        {}, {"trade_date": 1, "_id": 0}, sort=[("trade_date", -1)]
    )
    return str((row or {}).get("trade_date") or "")


def _news_for_date(db, trade_date: str, limit: int = 30) -> List[Dict[str, Any]]:
    cur = (
        db[DOCS_COLLECTION]
        .find({"trade_date": trade_date}, {"_id": 0})
        .sort("published_at", -1)
        .limit(limit)
    )
    return list(cur)


def _keyword_counts(docs: List[Dict[str, Any]]) -> Dict[str, int]:
    counts: Dict[str, int] = {}
    for doc in docs:
        text = f"{doc.get('title','')} {doc.get('content','')}"
        for kw in KEYWORDS:
            if kw.lower() in text.lower():
                counts[kw] = counts.get(kw, 0) + 1
    return dict(sorted(counts.items(), key=lambda kv: kv[1], reverse=True))


def _fmt_num(value: Any, digits: int = 2) -> str:
    if value is None:
        return "-"
    try:
        f = float(value)
    except (TypeError, ValueError):
        return str(value)
    if f != f:
        return "-"
    return f"{f:.{digits}f}"


def build_report(db, trade_date: str = "", top_n: int = 20, out_dir: Optional[Path] = None) -> Path:
    trade_date = trade_date or _latest_trade_date(db)
    if not trade_date:
        raise RuntimeError("no stock_comment_daily rows; run collect first")

    docs = list(db[COMMENT_COLLECTION].find({"trade_date": trade_date}, {"_id": 0}))
    if not docs:
        raise RuntimeError(f"no stock_comment_daily rows for {trade_date}")

    df = pd.DataFrame(docs)
    for col in ("pct_chg", "attention_index", "inst_participation", "turnover_rate",
                "composite_score", "rank", "rank_change_raw", "close", "pe"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    total = len(df)
    up = int((df["pct_chg"] > 0).sum()) if "pct_chg" in df else 0
    down = int((df["pct_chg"] < 0).sum()) if "pct_chg" in df else 0
    flat = total - up - down
    median_chg = df["pct_chg"].median() if "pct_chg" in df else None

    attention_p80 = df["attention_index"].quantile(0.8) if "attention_index" in df else None
    inst_p20 = df["inst_participation"].quantile(0.2) if "inst_participation" in df else None

    top = df.sort_values("attention_index", ascending=False).head(top_n)

    divergence = pd.DataFrame()
    if attention_p80 is not None and inst_p20 is not None:
        divergence = df[
            (df["attention_index"] >= attention_p80)
            & (df["inst_participation"] <= inst_p20)
        ].sort_values("attention_index", ascending=False).head(10)

    news = _news_for_date(db, trade_date, limit=40)
    kw = _keyword_counts(news)

    out_dir = out_dir or resolve_out_dir()
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"sentiment_demo_{trade_date}.md"

    lines: List[str] = []
    lines.append(f"# 舆情数据 Demo — {trade_date}")
    lines.append("")
    lines.append("> 本报告只做数据采集与描述性统计，**不构成交易信号**。")
    lines.append("> 数据源：东财千股千评（聚合）、东财个股新闻、Tushare major_news（可选）。")
    lines.append("> 未采集股吧/淘股吧正文；历史只能从采集日开始积累。")
    lines.append("")

    lines.append("## 1. 千股千评概览")
    lines.append("")
    lines.append(f"- 覆盖股票：**{total:,}** 只")
    lines.append(f"- 上涨 / 下跌 / 平：**{up:,} / {down:,} / {flat:,}**")
    lines.append(f"- 涨跌幅中位数：**{_fmt_num(median_chg)}%**")
    if attention_p80 is not None:
        lines.append(f"- 关注指数 80 分位：**{_fmt_num(attention_p80)}**")
    if inst_p20 is not None:
        lines.append(f"- 机构参与度 20 分位：**{_fmt_num(inst_p20)}**")
    lines.append("")

    lines.append(f"## 2. 关注度 Top {len(top)}")
    lines.append("")
    lines.append("| 代码 | 名称 | 关注指数 | 机构参与度 | 涨跌幅 | 综合得分 | 排名 | 上升(原始) |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|")
    for _, row in top.iterrows():
        lines.append(
            f"| {row.get('ts_code','')} | {row.get('name','')} "
            f"| {_fmt_num(row.get('attention_index'))} "
            f"| {_fmt_num(row.get('inst_participation'))} "
            f"| {_fmt_num(row.get('pct_chg'))}% "
            f"| {_fmt_num(row.get('composite_score'))} "
            f"| {_fmt_num(row.get('rank'), 0)} "
            f"| {_fmt_num(row.get('rank_change_raw'), 0)} |"
        )
    lines.append("")

    lines.append("## 3. 高关注 / 低机构参与（观察名单）")
    lines.append("")
    lines.append("> 关注指数 ≥ 当日 80 分位，且机构参与度 ≤ 当日 20 分位。")
    lines.append("> 只描述「人气高、机构参与低」的组合，不代表看空或看多。")
    lines.append("")
    if divergence.empty:
        lines.append("- 无符合条件样本。")
    else:
        lines.append("| 代码 | 名称 | 关注指数 | 机构参与度 | 涨跌幅 | 换手率 |")
        lines.append("|---|---|---:|---:|---:|---:|")
        for _, row in divergence.iterrows():
            lines.append(
                f"| {row.get('ts_code','')} | {row.get('name','')} "
                f"| {_fmt_num(row.get('attention_index'))} "
                f"| {_fmt_num(row.get('inst_participation'))} "
                f"| {_fmt_num(row.get('pct_chg'))}% "
                f"| {_fmt_num(row.get('turnover_rate'))}% |"
            )
    lines.append("")

    lines.append("## 4. 新闻文本")
    lines.append("")
    lines.append(f"- 当日入库新闻：**{len(news)}** 条")
    if kw:
        lines.append("- 关键词命中：" + "、".join(f"{k} {v}" for k, v in list(kw.items())[:15]))
    lines.append("")
    if news:
        lines.append("| 时间 | 来源 | 标题 |")
        lines.append("|---|---|---|")
        for doc in news[:20]:
            title = str(doc.get("title") or "").replace("|", "｜")[:80]
            line = f"| {doc.get('pub_time_bj','')} | {doc.get('news_source') or doc.get('source','')} | {title} |"
            lines.append(line)
    else:
        lines.append("- 当日无新闻（可能未采集或源端限流）。")
    lines.append("")

    lines.append("## 5. 说明与边界")
    lines.append("")
    lines.append("- 千股千评是东财基于用户行为的**聚合指标**，不是原始帖子；它不能替代文本观点。")
    lines.append("- `上升` 字段语义未在源端文档化，本报告只原样展示，不做解释。")
    lines.append("- 新闻文本来自东财/Tushare 的公开或授权接口；未绕过任何验证。")
    lines.append("- 下一步：接入 LLM 观点抽取（stance / thesis / target / horizon），再验证增量。")
    lines.append("")

    path.write_text("\n".join(lines), encoding="utf-8")
    logger.info("report written: %s", path)
    return path


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def cmd_collect(args) -> None:
    settings = get_settings()
    client = MongoClient(settings.mongo_uri)
    db = client[settings.data_db]
    if not args.dry_run:
        ensure_indexes(db)

    result: Dict[str, Any] = {}
    trade_date = args.date or datetime.now(SH_TZ).strftime("%Y%m%d")
    try:
        comment_result = collect_stock_comment(db, dry_run=args.dry_run)
        result["comment"] = comment_result
        trade_date = comment_result.get("trade_date") or trade_date
        top_codes = comment_result.get("top_codes") or []

        detail_symbols = args.detail_symbols or top_codes[: args.detail_top]
        news_symbols = args.news_symbols or top_codes[: args.news_top]

        if detail_symbols:
            result["detail"] = collect_comment_details(db, detail_symbols, dry_run=args.dry_run)
        if news_symbols:
            result["news"] = collect_stock_news(db, news_symbols, dry_run=args.dry_run)
        if args.major_news:
            result["major_news"] = collect_major_news(db, days=args.major_news_days, dry_run=args.dry_run)
        if not args.dry_run:
            record_ingestion_run(
                settings,
                "sentiment_demo_collect",
                trade_date,
                status="complete",
                records_changed=sum(
                    int(v.get("written", 0)) for v in result.values()
                    if isinstance(v, dict)
                ),
                summary=result,
            )
    except Exception as exc:  # noqa: BLE001
        logger.error("collect failed: %s", exc, exc_info=True)
        if not args.dry_run:
            try:
                record_ingestion_run(
                    settings,
                    "sentiment_demo_collect",
                    trade_date,
                    status="failed",
                    error=str(exc),
                    summary=result,
                )
            except Exception:  # noqa: BLE001
                pass
        raise
    finally:
        client.close()

    logger.info("collect summary: %s", result)


def cmd_report(args) -> None:
    settings = get_settings()
    client = MongoClient(settings.mongo_uri)
    db = client[settings.data_db]
    try:
        path = build_report(
            db,
            trade_date=args.date,
            top_n=args.top,
            out_dir=resolve_out_dir(args.out_dir),
        )
    finally:
        client.close()
    print(path)


def cmd_run(args) -> None:
    cmd_collect(args)
    settings = get_settings()
    client = MongoClient(settings.mongo_uri)
    db = client[settings.data_db]
    try:
        path = build_report(
            db,
            trade_date=args.date,
            top_n=args.top,
            out_dir=resolve_out_dir(args.out_dir),
        )
    finally:
        client.close()
    print(path)


def add_collect_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--date", default="", help="Target trade date YYYYMMDD (default: source latest)")
    p.add_argument("--detail-top", type=int, default=10, help="Top-N attention stocks for detail history")
    p.add_argument("--detail-symbols", default="", help="Comma-separated 6-digit codes for detail history")
    p.add_argument("--news-top", type=int, default=20, help="Top-N attention stocks for news fetch")
    p.add_argument("--news-symbols", default="", help="Comma-separated 6-digit codes for news fetch")
    p.add_argument("--major-news", action="store_true", help="Also fetch Tushare major_news")
    p.add_argument("--major-news-days", type=int, default=3, help="major_news lookback days")
    p.add_argument("--dry-run", action="store_true", help="Fetch but do not write")


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Sentiment data demo collector/reporter")
    sub = parser.add_subparsers(dest="cmd", required=True)

    c = sub.add_parser("collect", help="Fetch and store sentiment data")
    add_collect_args(c)
    c.set_defaults(func=cmd_collect)

    r = sub.add_parser("report", help="Build a Markdown report from stored data")
    r.add_argument("--date", default="", help="Trade date YYYYMMDD (default: latest)")
    r.add_argument("--top", type=int, default=20, help="Top-N attention rows in report")
    r.add_argument("--out-dir", default="", help="Output directory")
    r.set_defaults(func=cmd_report)

    run = sub.add_parser("run", help="Collect then report")
    add_collect_args(run)
    run.add_argument("--top", type=int, default=20)
    run.add_argument("--out-dir", default="")
    run.set_defaults(func=cmd_run)

    args = parser.parse_args(argv)
    for attr in ("detail_symbols", "news_symbols"):
        raw = getattr(args, attr, "")
        setattr(args, attr, [s.strip() for s in raw.split(",") if s.strip()] if raw else [])
    args.func(args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
