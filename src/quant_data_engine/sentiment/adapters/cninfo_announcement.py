"""CNINFO (巨潮资讯网) announcement adapter.

The public ``new/hisAnnouncement/query`` endpoint returns JSON and a PDF path
for both Shanghai and Shenzhen disclosure.  It covers history back to 1999, so
this adapter can be used for today's incremental sync and for historical
backfills.

Core fields mirror Tushare ``anns_d``:
``ann_date, ts_code, name, title, url, rec_time``.  CNINFO only exposes the
announcement date, not an exact publish time, so ``rec_time`` is null and the
exact source timestamp is kept in ``source_meta``.
"""

from __future__ import annotations

import logging
import math
import re
from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence

import requests

from quant_data_engine.sentiment.http import RateLimiter, make_session, request_with_retry
from quant_data_engine.sentiment.schema import (
    BJ_TZ,
    clean_text,
    make_dedup_key,
    normalize_title,
    to_bj_datetime,
    to_trade_date,
    to_ts_code,
)

logger = logging.getLogger(__name__)

SOURCE = "cninfo"
QUERY_URL = "http://www.cninfo.com.cn/new/hisAnnouncement/query"
STATIC_BASE = "http://static.cninfo.com.cn/"
DETAIL_BASE = "http://www.cninfo.com.cn/new/disclosure/detail"
DEFAULT_PAGE_SIZE = 30  # server-side cap; pageSize=100 still returns 30
DEFAULT_MAX_PAGES = 100
# CNINFO ignores ``column`` when ``searchkey`` is empty: one full-market stream
# already contains both SSE and SZSE rows (verified 2026-12-11).  Keep a single
# column value to avoid fetching the same 1,200+ daily rows twice.
DEFAULT_COLUMNS = ("szse",)

_EM_TAG_RE = re.compile(r"</?em>", re.I)


def _session() -> requests.Session:
    return make_session(
        {
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
            "Origin": "http://www.cninfo.com.cn",
            "Referer": "http://www.cninfo.com.cn/new/commonUrl/pageOfSearch?url=disclosure/list/search",
            "X-Requested-With": "XMLHttpRequest",
        }
    )


def _strip_em(value: Any) -> str:
    return clean_text(_EM_TAG_RE.sub("", str(value or "")))


def _normalize_date(value: str) -> str:
    """``YYYYMMDD`` or ``YYYY-MM-DD`` -> ``YYYY-MM-DD``."""
    raw = str(value or "").strip()
    if re.fullmatch(r"\d{8}", raw):
        return f"{raw[:4]}-{raw[4:6]}-{raw[6:]}"
    return raw


def _detail_url(sec_code: str, announcement_id: str, org_id: str, ann_date: str) -> str:
    if not announcement_id:
        return ""
    query = (
        f"stockCode={sec_code}&announcementId={announcement_id}"
        f"&orgId={org_id}&announcementTime={ann_date}"
    )
    return f"{DETAIL_BASE}?{query}"


def normalize_row(row: Dict[str, Any], column: str = "") -> Optional[Dict[str, Any]]:
    """Convert one CNINFO announcement row to the Tushare-compatible record."""
    sec_code = str(row.get("secCode") or "").strip()
    title = _strip_em(row.get("announcementTitle"))
    if not sec_code or not title:
        return None

    announcement_id = str(row.get("announcementId") or "").strip()
    if not announcement_id:
        return None

    ts_code = to_ts_code(sec_code, default_exchange="SH" if column == "sse" else "SZ")
    if not ts_code or "." not in ts_code:
        return None

    ann_dt = to_bj_datetime(row.get("announcementTime"))
    ann_date = to_trade_date(ann_dt or row.get("announcementTime"))
    if not ann_date:
        return None

    adjunct_url = str(row.get("adjunctUrl") or "").strip()
    pdf_url = f"{STATIC_BASE}{adjunct_url}" if adjunct_url else ""
    org_id = str(row.get("orgId") or "").strip()
    name = _strip_em(row.get("secName"))

    return {
        "source": SOURCE,
        "source_id": announcement_id,
        "ann_date": ann_date,
        "ts_code": ts_code,
        "name": name,
        "title": title,
        "title_norm": normalize_title(title, name),
        "url": pdf_url,
        # CNINFO gives a date, not a publish timestamp; keep null for Tushare parity.
        "rec_time": None,
        "symbol": ts_code.split(".")[0],
        "detail_url": _detail_url(sec_code, announcement_id, org_id, ann_date),
        "announcement_type_code": str(row.get("announcementType") or ""),
        "source_meta": {
            "announcement_id": announcement_id,
            "org_id": org_id,
            "column_id": row.get("columnId"),
            "page_column": row.get("pageColumn"),
            "adjunct_size": row.get("adjunctSize"),
            "adjunct_type": row.get("adjunctType"),
            "announcement_time": row.get("announcementTime"),
            "column": column,
        },
        "dedup_key": make_dedup_key(ts_code, ann_date, title),
    }


def fetch_announcements(
    *,
    start_date: str,
    end_date: Optional[str] = None,
    columns: Sequence[str] = DEFAULT_COLUMNS,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = DEFAULT_MAX_PAGES,
    session: Optional[requests.Session] = None,
    rate_limiter: Optional[RateLimiter] = None,
    timeout: float = 30.0,
) -> List[Dict[str, Any]]:
    """Fetch full-market announcements for a date or date range.

    For an empty ``searchkey`` CNINFO returns all exchanges regardless of
    ``column``; the default single column is therefore enough for the daily
    sync.  ``columns`` is kept for per-stock/backfill callers that set a
    ``searchkey`` in the future.  CNINFO caps ``page_size`` at 30; full-market
    daily volume is about 1.2k announcements, i.e. roughly 42 pages.
    """
    client = session or _session()
    start = _normalize_date(start_date)
    end = _normalize_date(end_date or start_date)
    # CNINFO silently caps at 30/page; compute pagination with the effective size.
    effective_page_size = max(1, min(int(page_size), DEFAULT_PAGE_SIZE))
    rows: List[Dict[str, Any]] = []
    seen: set[str] = set()

    for column in columns:
        column = str(column or "").strip().lower()
        if column not in {"sse", "szse"}:
            logger.warning("cninfo skipping unsupported column=%s", column)
            continue

        page = 1
        while page <= max_pages:
            if rate_limiter:
                rate_limiter.wait()
            resp = request_with_retry(
                client,
                "POST",
                QUERY_URL,
                data={
                    "pageNum": page,
                    "pageSize": effective_page_size,
                    "column": column,
                    "tabName": "fulltext",
                    "plate": "",
                    "stock": "",
                    "searchkey": "",
                    "secid": "",
                    "category": "",
                    "trade": "",
                    "seDate": f"{start}~{end}",
                    "sortName": "",
                    "sortType": "",
                    "isHLtitle": "true",
                },
                timeout=timeout,
            )
            payload = resp.json() or {}
            announcements = payload.get("announcements") or []
            if not announcements:
                break

            for raw in announcements:
                doc = normalize_row(raw, column)
                if doc is None:
                    continue
                key = doc["dedup_key"]
                if key in seen:
                    continue
                seen.add(key)
                rows.append(doc)

            total = int(payload.get("totalAnnouncement") or 0)
            total_pages = int(math.ceil(total / effective_page_size)) if total else 0
            if total_pages and page >= total_pages:
                break
            page += 1

        if page > max_pages:
            logger.warning(
                "cninfo column=%s hit max_pages=%d for %s~%s; result may be truncated",
                column,
                max_pages,
                start,
                end,
            )

    logger.info("cninfo announcements=%d window=%s~%s columns=%s", len(rows), start, end, columns)
    return rows


__all__ = ["DEFAULT_COLUMNS", "SOURCE", "fetch_announcements", "normalize_row"]
