"""Eastmoney HK whole-market valuation snapshot adapter.

The endpoint is the public ``push2`` quote list used by the Eastmoney HK
screener.  It is *not* an official API and rate-limits aggressively: the
adapter therefore serialises requests (default 4s interval) and backs off on
429/empty payload/connection resets.  Do not run this concurrently with other
Eastmoney quote jobs.

The snapshot gives, per listed HK stock:

* ``f12`` code, ``f14`` name, ``f2`` last price, ``f3`` pct change
* ``f9`` dynamic PE, ``f115`` PE TTM, ``f23`` PB
* ``f20`` total market cap, ``f21`` float market cap

All monetary fields are HKD for the HKD counter.  RMB counters (codes starting
with ``8``, e.g. ``89988`` Alibaba-WR) are duplicates and are skipped.
"""
from __future__ import annotations

import logging
import random
import time
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

import requests

logger = logging.getLogger(__name__)

HK_VALUATION_BASE_URL = "https://72.push2.eastmoney.com/api/qt/clist/get"
HK_VALUATION_FIELDS = "f2,f3,f9,f12,f14,f20,f21,f23,f115"
# Eastmoney's HK list is split by security type: t:1 = funds/ETFs, t:2 = bonds,
# t:3 = main-board stocks, t:4 = GEM stocks.  Only t:3+t:4 are equities; using
# all four types pulls ~4,765 rows where nearly 2,000 are non-stocks.
HK_VALUATION_FS = "m:128 t:3,m:128 t:4"
DEFAULT_PAGE_SIZE = 100
DEFAULT_MIN_INTERVAL_SEC = 4.0
DEFAULT_MAX_RETRIES = 4


class EastmoneyHKValuationError(RuntimeError):
    """Raised when the HK snapshot cannot be fetched after retries."""


def _to_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip().replace(",", "")
        if text in {"", "-", "--", "null", "None", "nan"}:
            return None
        try:
            value = float(text)
        except ValueError:
            return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number:  # NaN
        return None
    return number


def _to_int(value: Any) -> Optional[int]:
    number = _to_float(value)
    if number is None:
        return None
    try:
        return int(number)
    except (TypeError, ValueError, OverflowError):
        return None


def normalize_hk_valuation_row(
    row: Dict[str, Any],
    *,
    trade_date: str,
    fetched_at: Optional[datetime] = None,
) -> Optional[Dict[str, Any]]:
    """Normalize one Eastmoney row; return ``None`` for non-stock/duplicate rows.

    RMB counters (``8xxxx``) are excluded because they mirror an HKD counter
    (``00700`` vs ``80700``) and would double-count the same company.
    """
    code = str(row.get("f12") or "").strip()
    if not code.isdigit() or len(code) > 5:
        return None
    if code.startswith("8"):
        return None
    ts_code = f"{code.zfill(5)}.HK"
    close = _to_float(row.get("f2"))
    if close is None:
        # A suspended/blank quote is not useful for a PE screen.
        return None

    pe_dynamic = _to_float(row.get("f9"))
    pe_ttm = _to_float(row.get("f115"))
    if pe_ttm is None:
        pe_ttm = pe_dynamic
        pe_source = "dynamic_fallback" if pe_dynamic is not None else "missing"
    else:
        pe_source = "ttm"

    return {
        "trade_date": trade_date,
        "ts_code": ts_code,
        "symbol": ts_code,
        "raw_code": code,
        "name": str(row.get("f14") or "").strip(),
        "market": "HK",
        "currency": "HKD",
        "close": close,
        "pct_chg": _to_float(row.get("f3")),
        "pe": pe_dynamic,
        "pe_ttm": pe_ttm,
        "pe_ttm_source": pe_source,
        "pe_ttm_valid": bool(pe_ttm is not None and pe_ttm > 0),
        "pb": _to_float(row.get("f23")),
        "total_mv": _to_float(row.get("f20")),
        "circ_mv": _to_float(row.get("f21")),
        "total_mv_currency": "HKD",
        "source": "eastmoney_push2_hk",
        "fetched_at": fetched_at or datetime.utcnow(),
    }


class EastmoneyHKValuationAdapter:
    """Serialised, retrying client for the Eastmoney HK quote list."""

    def __init__(
        self,
        *,
        min_interval_sec: float = DEFAULT_MIN_INTERVAL_SEC,
        max_retries: int = DEFAULT_MAX_RETRIES,
        timeout_sec: float = 20.0,
        session: Optional[requests.Session] = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.min_interval_sec = max(float(min_interval_sec), 0.0)
        self.max_retries = max(int(max_retries), 0)
        self.timeout_sec = max(float(timeout_sec), 1.0)
        self._session = session or requests.Session()
        self._sleep = sleep_fn
        self._last_request_at = 0.0

    def _wait_for_slot(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_request_at
        if elapsed < self.min_interval_sec:
            self._sleep(self.min_interval_sec - elapsed)
        self._last_request_at = time.monotonic()

    def _backoff(self, attempt: int) -> float:
        base = min(20.0 * (2 ** attempt), 120.0)
        return base + random.uniform(0.0, 3.0)

    def fetch_page(self, page: int = 1, page_size: int = DEFAULT_PAGE_SIZE) -> Dict[str, Any]:
        """Fetch one page.  Raises ``EastmoneyHKValuationError`` after retries."""
        params = {
            "pn": str(max(int(page), 1)),
            "pz": str(max(int(page_size), 1)),
            "po": "1",
            "np": "1",
            "ut": "bd1d9ddb04089700cf9c27f6f7426281",
            "fltt": "2",
            "invt": "2",
            "fid": "f12",
            "fs": HK_VALUATION_FS,
            "fields": HK_VALUATION_FIELDS,
        }
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0 Safari/537.36"
            ),
            "Referer": "https://quote.eastmoney.com/center/gridlist.html#hk_stocks",
            "Accept": "application/json, text/plain, */*",
        }
        last_error: Optional[Exception] = None
        for attempt in range(self.max_retries + 1):
            self._wait_for_slot()
            try:
                response = self._session.get(
                    HK_VALUATION_BASE_URL,
                    params=params,
                    headers=headers,
                    timeout=self.timeout_sec,
                )
                if response.status_code == 429:
                    raise EastmoneyHKValuationError("eastmoney returned HTTP 429")
                response.raise_for_status()
                payload = response.json()
                data = payload.get("data")
                if data is None:
                    raise EastmoneyHKValuationError(
                        f"eastmoney returned no data (rc={payload.get('rc')!r})"
                    )
                diff = data.get("diff") or []
                if isinstance(diff, dict):
                    diff = list(diff.values())
                return {"rows": list(diff), "total": _to_int(data.get("total"))}
            except (requests.RequestException, ValueError, EastmoneyHKValuationError) as exc:
                last_error = exc
                if attempt >= self.max_retries:
                    break
                delay = self._backoff(attempt)
                logger.warning(
                    "HK valuation page=%s attempt=%s failed: %s; sleeping %.1fs",
                    page,
                    attempt + 1,
                    exc,
                    delay,
                )
                self._sleep(delay)
        raise EastmoneyHKValuationError(
            f"HK valuation page={page} failed after {self.max_retries + 1} attempts: {last_error}"
        )

    def fetch_all(
        self,
        *,
        page_size: int = DEFAULT_PAGE_SIZE,
        max_pages: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """Fetch all pages until an empty/short page or ``total`` is reached."""
        rows: List[Dict[str, Any]] = []
        total: Optional[int] = None
        page = 1
        while True:
            if max_pages is not None and page > max_pages:
                break
            result = self.fetch_page(page=page, page_size=page_size)
            batch = result.get("rows") or []
            if result.get("total") is not None:
                total = result["total"]
            if not batch:
                break
            rows.extend(batch)
            if len(batch) < page_size:
                break
            if total is not None and len(rows) >= total:
                break
            page += 1
        logger.info("Fetched %s HK valuation rows (total reported=%s)", len(rows), total)
        return rows


__all__ = [
    "EastmoneyHKValuationAdapter",
    "EastmoneyHKValuationError",
    "normalize_hk_valuation_row",
]
