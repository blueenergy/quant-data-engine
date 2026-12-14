"""Tencent HK batch quote adapter for the daily valuation snapshot.

Tencent's ``qt.gtimg.cn`` endpoint accepts many HK codes in one query and
returns a ``~``-separated quote string per code.  Verified against Eastmoney
single-stock quotes on 2026-12-14:

* field 1  = name
* field 3  = last price
* field 32 = pct change
* field 39 = PE TTM
* field 44 = 港股市值（H 股股本 × 价格），单位亿 HKD  → circ_mv
* field 45 = 总市值（总股本 × 价格），单位亿 HKD      → total_mv
* field 75 = currency (when present)

PB is *not* reliable here: Tencent's candidate fields (43/72) disagree with
Eastmoney on most A+H names (e.g. 中国铁建 EM 0.16 vs Tencent 4.15/0.345), so
``pb`` is left ``None``; fill it from Tushare HK financials or Eastmoney later.

This source is used first because Eastmoney's ``push2`` list blocks the host
after only a handful of pages, even at multi-second spacing.  Eastmoney remains
available via ``--source eastmoney`` for comparison and for PB.
"""
from __future__ import annotations

import logging
import random
import re
import time
from datetime import datetime
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence

import requests

logger = logging.getLogger(__name__)

TENCENT_HK_QUOTE_URL = "https://qt.gtimg.cn/q="
DEFAULT_BATCH_SIZE = 100
DEFAULT_MIN_INTERVAL_SEC = 0.5
DEFAULT_MAX_RETRIES = 2
_LINE_RE = re.compile(r'v_hk([0-9]{5})="([^"]*)"')
_QUOTE_TIME_RE = re.compile(r"^(\d{4})[/-](\d{2})[/-](\d{2})")


class TencentHKValuationError(RuntimeError):
    """Raised when a Tencent HK batch cannot be fetched after retries."""


def quote_trade_date(fields: Sequence[str]) -> Optional[str]:
    """Return the session date carried by field 30 (``YYYY/MM/DD HH:MM:SS``)."""
    if len(fields) <= 30:
        return None
    match = _QUOTE_TIME_RE.match(str(fields[30] or "").strip())
    if not match:
        return None
    return f"{match.group(1)}{match.group(2)}{match.group(3)}"


def _to_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    text = str(value).strip().replace(",", "")
    if text in {"", "-", "--", "null", "None", "nan"}:
        return None
    try:
        number = float(text)
    except ValueError:
        return None
    if number != number:  # NaN
        return None
    return number


def _raw_code(code: Any) -> str:
    return str(code or "").strip().split(".")[0].zfill(5)


def normalize_tencent_hk_row(
    code: str,
    fields: Sequence[str],
    *,
    trade_date: str,
    fetched_at: Optional[datetime] = None,
) -> Optional[Dict[str, Any]]:
    """Map one Tencent ``~``-separated HK quote to the snapshot schema."""
    if len(fields) < 46:
        return None
    close = _to_float(fields[3])
    if close is None:
        return None
    raw_code = _raw_code(code)
    if not raw_code.isdigit() or len(raw_code) != 5:
        return None
    pe = _to_float(fields[39])
    hk_mv_yi = _to_float(fields[44])
    total_mv_yi = _to_float(fields[45]) if len(fields) > 45 else hk_mv_yi
    currency = str(fields[75]).strip() if len(fields) > 75 and fields[75] else "HKD"

    return {
        "trade_date": trade_date,
        "ts_code": f"{raw_code}.HK",
        "symbol": f"{raw_code}.HK",
        "raw_code": raw_code,
        "name": str(fields[1] or "").strip(),
        "market": "HK",
        "currency": currency or "HKD",
        "close": close,
        "pct_chg": _to_float(fields[32]),
        "pe": pe,
        "pe_ttm": pe,
        "pe_ttm_source": "tencent_quote" if pe is not None else "missing",
        "pe_ttm_valid": bool(pe is not None and pe > 0),
        # Tencent's PB fields are inconsistent with Eastmoney for A+H names;
        # leave it null rather than publish a wrong multiple.
        "pb": None,
        "total_mv": total_mv_yi * 1e8 if total_mv_yi is not None else None,
        "circ_mv": hk_mv_yi * 1e8 if hk_mv_yi is not None else None,
        "total_mv_currency": "HKD",
        "source": "tencent_qt_hk",
        "fetched_at": fetched_at or datetime.utcnow(),
    }


class TencentHKValuationAdapter:
    """Batch client for Tencent's HK quote endpoint."""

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
        return min(5.0 * (2 ** attempt), 30.0) + random.uniform(0.0, 1.0)

    def fetch_batch(self, codes: Sequence[str]) -> List[Dict[str, Any]]:
        """Return ``{code, fields}`` records for one batch (max 100 codes)."""
        raw_codes = [_raw_code(code) for code in codes]
        if not raw_codes:
            return []
        query = ",".join(f"hk{code}" for code in raw_codes)
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0 Safari/537.36"
            ),
            "Referer": "https://gu.qq.com/",
        }
        last_error: Optional[Exception] = None
        for attempt in range(self.max_retries + 1):
            self._wait_for_slot()
            try:
                response = self._session.get(
                    TENCENT_HK_QUOTE_URL + query,
                    headers=headers,
                    timeout=self.timeout_sec,
                )
                response.raise_for_status()
                text = response.content.decode("gbk", errors="ignore")
                records = [
                    {"code": code, "fields": fields.split("~")}
                    for code, fields in _LINE_RE.findall(text)
                ]
                return records
            except (requests.RequestException, UnicodeError) as exc:
                last_error = exc
                if attempt >= self.max_retries:
                    break
                delay = self._backoff(attempt)
                logger.warning(
                    "Tencent HK batch attempt=%s failed: %s; sleeping %.1fs",
                    attempt + 1,
                    exc,
                    delay,
                )
                self._sleep(delay)
        raise TencentHKValuationError(
            f"Tencent HK batch failed after {self.max_retries + 1} attempts: {last_error}"
        )

    def fetch_all(
        self,
        codes: Iterable[str],
        *,
        batch_size: int = DEFAULT_BATCH_SIZE,
        max_batches: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        codes_list = [_raw_code(code) for code in codes]
        batch_size = max(1, min(int(batch_size), 100))
        records: List[Dict[str, Any]] = []
        batches = 0
        for start in range(0, len(codes_list), batch_size):
            if max_batches is not None and batches >= max_batches:
                break
            records.extend(self.fetch_batch(codes_list[start:start + batch_size]))
            batches += 1
        logger.info(
            "Fetched %s Tencent HK quotes in %s batches (requested=%s)",
            len(records),
            batches,
            len(codes_list),
        )
        return records


__all__ = [
    "TencentHKValuationAdapter",
    "TencentHKValuationError",
    "normalize_tencent_hk_row",
    "quote_trade_date",
]
