"""Shanghai Stock Exchange e-interaction (上证e互动) adapter.

The public ``ajax/feeds.do?type=11`` endpoint returns HTML fragments with the
latest answered Q&A.  Unlike Shenzhen IRM this is not JSON, and fresh answer
times are relative (``42分钟前`` / ``昨天 17:07``), so the exact answer timestamp
is not available.  We convert relative times against the fetch time and mark
``a_time_precision=relative``.

Core fields mirror Tushare ``irm_qa_sh``:
``ts_code, name, trade_date, q, a, pub_time`` (no industry).
"""

from __future__ import annotations

import logging
import re
from datetime import datetime
from typing import Any, Dict, List, Optional
from urllib.parse import urlencode

import requests

from quant_data_engine.sentiment.http import RateLimiter, make_session, request_with_retry
from quant_data_engine.sentiment.schema import (
    BJ_TZ,
    UTC,
    clean_text,
    format_bj_time,
    make_dedup_key,
    parse_sse_time,
    to_trade_date,
    to_ts_code,
)

logger = logging.getLogger(__name__)

SOURCE = "irm_sse"
FEED_URL = "https://sns.sseinfo.com/ajax/feeds.do"
DETAIL_URL = "https://sns.sseinfo.com/qadetail.do?weiboId={weibo_id}"
DEFAULT_PAGE_SIZE = 10
DEFAULT_MAX_PAGES = 120

_ITEM_RE = re.compile(r'<div class="m_feed_item"[^>]*id="item-(\d+)"[^>]*>', re.S)
_TXT_RE = re.compile(r'<div class="m_feed_txt"[^>]*>(.*?)</div>', re.S)
_FROM_RE = re.compile(r'<div class="m_feed_from"[^>]*>(.*?)</div>', re.S)
_COMPANY_RE = re.compile(
    r"<a\s+href=['\"]user\.do\?uid=(\d+)['\"][^>]*>\s*:([^<()]*?)\((\d{6})\)\s*</a>",
    re.S,
)
_INVESTOR_RE = re.compile(r'<a\s+rel="face"[^>]*title="([^"]+)"', re.S)
_INVESTOR_FALLBACK_RE = re.compile(r"<p>\s*(投资者_[^<]+?)\s*</p>", re.S)
_ANS_AUTHOR_RE = re.compile(r'<a\s+class="ansface"[^>]*title="([^"]+)"', re.S)
_CLIENT_RE = re.compile(r"来自\s*([^\s<|]+)")
_QUESTION_PREFIX_RE = re.compile(r"^:[^()]*?\(\d{6}\)")


def _session() -> requests.Session:
    return make_session(
        {
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Referer": "https://sns.sseinfo.com/qa.do",
        }
    )


def _first_text(block: str) -> str:
    match = _TXT_RE.search(block or "")
    return clean_text(match.group(1)) if match else ""


def _first_from(block: str) -> str:
    match = _FROM_RE.search(block or "")
    return clean_text(match.group(1)) if match else ""


def _answer_part(block: str) -> str:
    marker = '<div class="m_feed_detail m_qa">'
    if marker not in block:
        return ""
    return marker + block.split(marker, 1)[1]


def parse_feed_item(
    item_id: str,
    block: str,
    *,
    now_bj: Optional[datetime] = None,
) -> Optional[Dict[str, Any]]:
    """Parse one ``m_feed_item`` HTML block into a normalized record."""
    answer_block = _answer_part(block)
    q = _first_text(block)
    a = _first_text(answer_block)
    if not q or not a:
        return None

    company = _COMPANY_RE.search(block)
    if not company:
        return None
    org_id, name, code = company.groups()
    ts_code = to_ts_code(code, default_exchange="SH")
    if not ts_code or "." not in ts_code:
        return None

    q = _QUESTION_PREFIX_RE.sub("", q).strip()
    name = clean_text(name)

    q_raw = _first_from(block)
    a_raw = _first_from(answer_block)
    q_dt, q_precision = parse_sse_time(q_raw, now_bj=now_bj)
    a_dt, a_precision = parse_sse_time(a_raw, now_bj=now_bj)

    # Tushare irm_qa_sh: trade_date is the reply date; fall back to question date.
    answer_date = to_trade_date(a_dt or q_dt)
    published_at = (a_dt or q_dt).astimezone(UTC) if (a_dt or q_dt) else None

    investor = _INVESTOR_RE.search(block)
    investor_name = clean_text(investor.group(1)) if investor else ""
    if not investor_name:
        fallback = _INVESTOR_FALLBACK_RE.search(block)
        investor_name = clean_text(fallback.group(1)) if fallback else ""

    ans_author = _ANS_AUTHOR_RE.search(answer_block)
    pub_client = ""
    client_match = _CLIENT_RE.search(a_raw)
    if client_match:
        pub_client = clean_text(client_match.group(1))

    return {
        "source": SOURCE,
        "source_id": item_id,
        "ts_code": ts_code,
        "name": name,
        "trade_date": answer_date,
        "answer_date": answer_date,
        "q": q,
        "a": a,
        "pub_time": format_bj_time(a_dt),
        "industry": "",
        # Extras not present in Tushare.
        "q_time": format_bj_time(q_dt),
        "a_time": format_bj_time(a_dt),
        "a_time_precision": a_precision,
        "author_name": investor_name,
        "pub_client": pub_client,
        "url": DETAIL_URL.format(weibo_id=item_id),
        "published_at": published_at,
        "source_meta": {
            "org_id": org_id,
            "answer_author": clean_text(ans_author.group(1)) if ans_author else "",
            "q_time_raw": q_raw,
            "a_time_raw": a_raw,
            "q_time_precision": q_precision,
        },
        "dedup_key": make_dedup_key(ts_code, q, a),
    }


def parse_feed(html_text: str, *, now_bj: Optional[datetime] = None) -> List[Dict[str, Any]]:
    """Parse an ``ajax/feeds.do?type=11`` HTML payload."""
    html_text = html_text or ""
    matches = list(_ITEM_RE.finditer(html_text))
    docs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for index, match in enumerate(matches):
        end = matches[index + 1].start() if index + 1 < len(matches) else len(html_text)
        block = html_text[match.end() : end]
        doc = parse_feed_item(match.group(1), block, now_bj=now_bj)
        if doc is None:
            continue
        key = doc["dedup_key"]
        if key in seen:
            continue
        seen.add(key)
        docs.append(doc)
    return docs


def _all_published_older(docs: List[Dict[str, Any]], stop_before: Optional[datetime]) -> bool:
    if stop_before is None:
        return False
    stamps = [doc["published_at"] for doc in docs if doc.get("published_at")]
    if not stamps:
        return False
    return max(stamps) < stop_before.astimezone(UTC)


def fetch_recent_qa(
    *,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = DEFAULT_MAX_PAGES,
    stop_before: Optional[datetime] = None,
    session: Optional[requests.Session] = None,
    rate_limiter: Optional[RateLimiter] = None,
    timeout: float = 30.0,
) -> List[Dict[str, Any]]:
    """Fetch the latest answered Q&A, paging backwards until the cursor."""
    client = session or _session()
    now_bj = datetime.now(BJ_TZ)
    rows: List[Dict[str, Any]] = []
    seen: set[str] = set()

    for page in range(1, max_pages + 1):
        if rate_limiter:
            rate_limiter.wait()
        # ``lastid=-1`` + ``show=1`` is what the qa.do page itself sends.
        params = {"page": page, "type": 11, "pageSize": page_size, "lastid": -1, "show": 1}
        resp = request_with_retry(
            client,
            "GET",
            f"{FEED_URL}?{urlencode(params)}",
            timeout=timeout,
        )
        docs = parse_feed(resp.text, now_bj=now_bj)
        if not docs:
            break

        for doc in docs:
            key = doc["dedup_key"]
            if key in seen:
                continue
            seen.add(key)
            rows.append(doc)

        if _all_published_older(docs, stop_before):
            break

    logger.info("irm_sse fetched answered_qas=%d pages<=%d", len(rows), max_pages)
    return rows


__all__ = ["SOURCE", "fetch_recent_qa", "parse_feed", "parse_feed_item"]
