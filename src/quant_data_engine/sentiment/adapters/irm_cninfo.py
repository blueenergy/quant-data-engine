"""Shenzhen Stock Exchange IRM (互动易) adapter.

The public search index at ``irm.cninfo.com.cn/newircs/index/search`` returns
answered Q&A in JSON.  ``searchTypes=11`` selects answered items only; the
anonymous endpoint exposes a recent window (roughly the last 100 days) and
ignores explicit historical date filters, so this adapter is built for
incremental collection from today onward.

Core fields mirror Tushare ``irm_qa_sz``:
``ts_code, name, trade_date, q, a, pub_time, industry``.
"""

from __future__ import annotations

import logging
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence, Tuple

import requests

from quant_data_engine.sentiment.http import RateLimiter, make_session, request_with_retry
from quant_data_engine.sentiment.schema import (
    BJ_TZ,
    UTC,
    clean_text,
    format_bj_time,
    make_dedup_key,
    to_bj_datetime,
    to_trade_date,
    to_ts_code,
)

logger = logging.getLogger(__name__)

SOURCE = "irm_cninfo"
SEARCH_URL = "https://irm.cninfo.com.cn/newircs/index/search"
DETAIL_URL = "https://irm.cninfo.com.cn/ircs/question/questionDetail?questionId={question_id}"
DEFAULT_PAGE_SIZE = 500
DEFAULT_MAX_PAGES = 20

_PUB_CLIENT_MAP = {"2": "APP", "4": "网站", "5": "公众号"}


def _session() -> requests.Session:
    return make_session(
        {
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
            "Origin": "https://irm.cninfo.com.cn",
            "Referer": "https://irm.cninfo.com.cn/",
            "X-Requested-With": "XMLHttpRequest",
        }
    )


def normalize_row(row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Convert one search-index row to the Tushare-compatible record."""
    q = clean_text(row.get("mainContent"))
    a = clean_text(row.get("attachedContent"))
    source_id = str(row.get("indexId") or "").strip()
    if not q or not a or not source_id:
        return None

    code = row.get("stockCode")
    ts_code = to_ts_code(code, default_exchange="SZ")
    if not ts_code or "." not in ts_code:
        return None

    q_dt = to_bj_datetime(row.get("pubDate"))
    a_dt = to_bj_datetime(row.get("attachedPubDate"))

    trade_date = to_trade_date(q_dt or a_dt)  # Tushare irm_qa_sz: trade_date = publish date
    industry = ""
    trade = row.get("trade")
    if isinstance(trade, Sequence) and not isinstance(trade, (str, bytes)) and trade:
        industry = clean_text(trade[0])
    elif isinstance(trade, str):
        industry = clean_text(trade)

    published_at = (a_dt or q_dt).astimezone(UTC) if (a_dt or q_dt) else None
    pub_client_raw = clean_text(row.get("pubClient"))
    return {
        "source": SOURCE,
        "source_id": source_id,
        "ts_code": ts_code,
        "name": clean_text(row.get("companyShortName")),
        "trade_date": trade_date,
        "answer_date": to_trade_date(a_dt),  # extra: partition by answer date if needed
        "q": q,
        "a": a,
        "pub_time": format_bj_time(a_dt),
        "industry": industry,
        # Extras not present in Tushare, kept for dedup/quality analysis.
        "q_time": format_bj_time(q_dt),
        "a_time": format_bj_time(a_dt),
        "a_time_precision": "millisecond" if a_dt else "unknown",
        "author_name": clean_text(row.get("authorName")),
        "pub_client": _PUB_CLIENT_MAP.get(pub_client_raw, pub_client_raw),
        "url": DETAIL_URL.format(question_id=source_id),
        "published_at": published_at,
        "source_meta": {
            "content_type": row.get("contentType"),
            "board_type": row.get("boardType"),
            "qa_status": row.get("qaStatus"),
            "author_id": row.get("author"),
            "attached_id": row.get("attachedId"),
            "attached_author": row.get("attachedAuthor"),
            "praise_count": row.get("praiseCount"),
            "trade": trade,
            "org_id": row.get("orgId"),
            "pub_client_raw": pub_client_raw,
        },
        "dedup_key": make_dedup_key(ts_code, q, a),
    }


def _all_updates_older(rows: Sequence[Dict[str, Any]], stop_before: Optional[datetime]) -> bool:
    if stop_before is None:
        return False
    stamps: List[datetime] = []
    for row in rows:
        dt = to_bj_datetime(row.get("updateDate"))
        if dt:
            stamps.append(dt)
    if not stamps:
        return False
    return max(stamps) < stop_before.astimezone(BJ_TZ)


def _fetch_page(
    client: requests.Session,
    page: int,
    *,
    page_size: int,
    timeout: float,
    attempts: int = 2,
) -> Optional[Dict[str, Any]]:
    """POST one search page and decode its JSON, retrying non-JSON bodies.

    ``request_with_retry`` only covers transport errors and non-2xx statuses;
    cninfo also answers ``200`` with an empty or HTML body when it throttles or
    a gateway hiccups.  That is a per-page transient, so retry it here instead
    of letting one bad body kill the whole source.

    Returns the decoded payload, or ``None`` when every attempt was unreadable.
    """
    last_note = "no attempt made"
    for attempt in range(1, attempts + 1):
        resp = request_with_retry(
            client,
            "POST",
            SEARCH_URL,
            params={"_t": str(int(time.time() * 1000))},
            data={
                "pageNo": page,
                "pageSize": page_size,
                "searchTypes": "11",  # 11 = answered Q&A only
                "highLight": "false",
            },
            timeout=timeout,
        )
        body = getattr(resp, "content", b"") or b""
        try:
            payload = resp.json()
        except ValueError:  # includes json.JSONDecodeError
            payload = None
        if isinstance(payload, dict):
            return payload
        headers = getattr(resp, "headers", None) or {}
        last_note = "status=%s content_type=%s bytes=%d head=%r" % (
            getattr(resp, "status_code", "?"),
            headers.get("Content-Type", ""),
            len(body),
            body[:200],
        )
        logger.warning(
            "irm_cninfo page=%d attempt=%d/%d non-JSON body: %s",
            page,
            attempt,
            attempts,
            last_note,
        )
        if attempt < attempts:
            time.sleep(float(attempt))

    logger.error("irm_cninfo page=%d unreadable after %d attempts: %s", page, attempts, last_note)
    return None


def fetch_recent_qa(
    *,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = DEFAULT_MAX_PAGES,
    stop_before: Optional[datetime] = None,
    session: Optional[requests.Session] = None,
    rate_limiter: Optional[RateLimiter] = None,
    timeout: float = 30.0,
) -> List[Dict[str, Any]]:
    """Fetch answered Q&A, newest first, until ``stop_before`` or page cap.

    ``stop_before`` is an Asia/Shanghai datetime.  Pagination is by
    ``updateDate`` (the index update timestamp); older pages are older, so a
    page whose newest update is already before the cursor ends the walk.

    A page that stays unreadable after retries ends the walk and keeps the rows
    already collected: the upsert is idempotent, so a partial batch is still
    written and the next scheduled run fills the gap.  Only page 1 failing is
    fatal, because then there is nothing to keep.
    """
    client = session or _session()
    rows: List[Dict[str, Any]] = []
    seen: set[str] = set()

    for page in range(1, max_pages + 1):
        if rate_limiter:
            rate_limiter.wait()
        payload = _fetch_page(client, page, page_size=page_size, timeout=timeout)
        if payload is None:
            if page == 1:
                raise RuntimeError("irm_cninfo page 1 returned a non-JSON body after retries")
            logger.warning(
                "irm_cninfo page=%d unreadable; stopping with %d rows collected so far",
                page,
                len(rows),
            )
            break
        page_rows = payload.get("results") or []
        if not page_rows:
            break

        for raw in page_rows:
            doc = normalize_row(raw)
            if doc is None:
                continue
            key = doc["dedup_key"]
            if key in seen:
                continue
            seen.add(key)
            rows.append(doc)

        if _all_updates_older(page_rows, stop_before):
            break
        total_page = int(payload.get("totalPage") or 0)
        if total_page and page >= total_page:
            break

    logger.info("irm_cninfo fetched answered_qas=%d pages<=%d", len(rows), max_pages)
    return rows


__all__ = ["SOURCE", "fetch_recent_qa", "normalize_row"]
