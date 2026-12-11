"""Shared normalization helpers for the sentiment source adapters.

Core field names follow Tushare Pro:

* ``irm_qa_sh`` / ``irm_qa_sz``:
  ``ts_code, name, trade_date, q, a, pub_time, industry``
* ``anns_d``:
  ``ann_date, ts_code, name, title, url, rec_time``

Tushare itself is inconsistent in places: ``trade_date`` means the reply date
for Shanghai IRM but the question publish date for Shenzhen IRM, and the
Shenzhen sample returns a bare 6-digit ``ts_code``.  We mirror those semantics
in the core fields and keep explicit ``q_time`` / ``a_time`` extras so the
ambiguity never leaks into downstream code.
"""

from __future__ import annotations

import hashlib
import html
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Optional, Tuple
from zoneinfo import ZoneInfo

BJ_TZ = ZoneInfo("Asia/Shanghai")
UTC = timezone.utc

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_BR_RE = re.compile(r"<br\s*/?>", re.I)
_WS_RE = re.compile(r"[ \t\r\f\v]+")
_NL_RE = re.compile(r"\n{2,}")


def clean_text(value: Any) -> str:
    """Strip HTML tags, unescape entities, and collapse horizontal whitespace."""
    text = html.unescape(str(value or ""))
    text = _BR_RE.sub("\n", text)
    text = _HTML_TAG_RE.sub(" ", text)
    text = text.replace("\xa0", " ")
    text = _WS_RE.sub(" ", text)
    text = _NL_RE.sub("\n", text)
    return text.strip()


def to_ts_code(code: Any, default_exchange: str = "") -> str:
    """6-digit A-share code -> ``ts_code`` with an exchange suffix."""
    raw = str(code or "").strip().upper()
    if "." in raw:
        base, suffix = raw.split(".", 1)
        if suffix in {"SH", "SZ", "BJ"}:
            return f"{base.zfill(6)}.{suffix}"

    digits = "".join(ch for ch in raw if ch.isdigit())
    if len(digits) != 6:
        return raw

    if digits.startswith("6"):
        return f"{digits}.SH"
    if digits.startswith(("0", "3")):
        return f"{digits}.SZ"
    if digits.startswith(("4", "8", "9")):
        return f"{digits}.BJ"

    suffix = default_exchange.strip().upper()
    return f"{digits}.{suffix}" if suffix in {"SH", "SZ", "BJ"} else digits


def _epoch_to_bj(value: Any) -> Optional[datetime]:
    """Parse epoch seconds/milliseconds into an Asia/Shanghai datetime."""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = int(float(str(value).strip()))
    except (TypeError, ValueError):
        return None
    if number <= 0:
        return None
    # 2026 timestamps: ~1.79e9 seconds, ~1.79e12 milliseconds.
    seconds = number / 1000.0 if number >= 10**11 else float(number)
    try:
        return datetime.fromtimestamp(seconds, tz=BJ_TZ)
    except (OverflowError, OSError, ValueError):
        return None


def to_bj_datetime(value: Any) -> Optional[datetime]:
    """Best-effort conversion of common source timestamps to Asia/Shanghai."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=BJ_TZ)
        return value.astimezone(BJ_TZ)

    raw = str(value).strip()
    if not raw:
        return None
    if re.fullmatch(r"\d{10,13}", raw):
        return _epoch_to_bj(raw)

    for pattern in (
        r"(20\d{2})-(\d{1,2})-(\d{1,2})\s+(\d{1,2}):(\d{2})(?::(\d{2}))?",
        r"(20\d{2})年(\d{1,2})月(\d{1,2})日\s*(\d{1,2}):(\d{2})(?::(\d{2}))?",
        r"(20\d{2})/(\d{1,2})/(\d{1,2})\s+(\d{1,2}):(\d{2})(?::(\d{2}))?",
    ):
        match = re.search(pattern, raw)
        if match:
            year, month, day, hour, minute = (int(x) for x in match.groups()[:5])
            second = int(match.group(6) or 0)
            try:
                return datetime(year, month, day, hour, minute, second, tzinfo=BJ_TZ)
            except ValueError:
                return None

    date_only = re.search(r"(20\d{2})[-/年](\d{1,2})[-/月](\d{1,2})", raw)
    if date_only:
        year, month, day = (int(x) for x in date_only.groups())
        try:
            return datetime(year, month, day, tzinfo=BJ_TZ)
        except ValueError:
            return None
    return None


def to_trade_date(value: Any) -> str:
    """Normalize a date-ish value to ``YYYYMMDD``."""
    if value is None:
        return ""
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=BJ_TZ)
        return dt.astimezone(BJ_TZ).strftime("%Y%m%d")

    raw = str(value).strip()
    if re.fullmatch(r"\d{8}", raw):
        return raw
    if re.fullmatch(r"\d{10,13}", raw):
        dt = _epoch_to_bj(raw)
        return dt.strftime("%Y%m%d") if dt else ""

    match = re.search(r"(20\d{2})[-/年](\d{1,2})[-/月](\d{1,2})", raw)
    if match:
        year, month, day = (int(x) for x in match.groups())
        return f"{year:04d}{month:02d}{day:02d}"
    return ""


def format_bj_time(value: Any) -> str:
    """Format a timestamp as the Tushare-style ``YYYY-MM-DD HH:MM:SS`` string."""
    dt = to_bj_datetime(value)
    return dt.strftime("%Y-%m-%d %H:%M:%S") if dt else ""


def parse_sse_time(
    text: str,
    now_bj: Optional[datetime] = None,
) -> Tuple[Optional[datetime], str]:
    """Parse Shanghai e-interaction feed times.

    The site only gives exact dates for older items; fresh answers are shown as
    ``42分钟前`` / ``昨天 17:07``.  Relative values are converted against the
    fetch time and marked as ``relative`` so downstream knows the precision.
    """
    raw = clean_text(text)
    if not raw:
        return None, "unknown"

    exact = to_bj_datetime(raw)
    if exact:
        if re.search(r"20\d{2}[-/年]\d{1,2}[-/月]\d{1,2}", raw):
            return exact, "minute" if ":" in raw else "date"

    now = now_bj or datetime.now(BJ_TZ)
    if "刚刚" in raw:
        return now.replace(microsecond=0), "relative"

    match = re.search(r"(\d+)\s*分钟前", raw)
    if match:
        return (now - timedelta(minutes=int(match.group(1)))).replace(microsecond=0), "relative"

    match = re.search(r"(\d+)\s*小时前", raw)
    if match:
        return (now - timedelta(hours=int(match.group(1)))).replace(microsecond=0), "relative"

    match = re.search(r"(\d+)\s*天前", raw)
    if match:
        return (now - timedelta(days=int(match.group(1)))).replace(microsecond=0), "relative"

    match = re.search(r"昨天\s*(\d{1,2}):(\d{2})", raw)
    if match:
        day = (now - timedelta(days=1)).date()
        return datetime(day.year, day.month, day.day, int(match.group(1)), int(match.group(2)), tzinfo=BJ_TZ), "relative"

    match = re.search(r"今天\s*(\d{1,2}):(\d{2})", raw)
    if match:
        day = now.date()
        return datetime(day.year, day.month, day.day, int(match.group(1)), int(match.group(2)), tzinfo=BJ_TZ), "relative"

    match = re.search(r"前天\s*(\d{1,2}):(\d{2})", raw)
    if match:
        day = (now - timedelta(days=2)).date()
        return datetime(day.year, day.month, day.day, int(match.group(1)), int(match.group(2)), tzinfo=BJ_TZ), "relative"

    return None, "unknown"


def make_dedup_key(*parts: Any) -> str:
    """Content hash used to merge direct-source and future Tushare rows."""
    blob = "|".join(re.sub(r"\s+", " ", clean_text(p).lower()) for p in parts)
    return hashlib.sha1(blob.encode("utf-8")).hexdigest()


def normalize_title(title: Any, company_name: Any = "") -> str:
    """Normalize an announcement title for cross-source joins.

    Strips an exact leading ``公司名:`` / ``公司名：`` prefix (Eastmoney adds
    one, CNINFO does not), then removes whitespace and punctuation.  The result
    keeps only CJK characters, ASCII letters and digits.
    """
    text = clean_text(title)
    name = clean_text(company_name)
    if name:
        for sep in (":", "："):
            prefix = f"{name}{sep}"
            if text.startswith(prefix):
                text = text[len(prefix):]
                break
    text = re.sub(r"[\s　]+", "", text)
    return re.sub(r"[^一-鿿A-Za-z0-9]", "", text)


def utc_now() -> datetime:
    return datetime.now(UTC)


__all__ = [
    "BJ_TZ",
    "UTC",
    "clean_text",
    "format_bj_time",
    "make_dedup_key",
    "normalize_title",
    "parse_sse_time",
    "to_bj_datetime",
    "to_trade_date",
    "to_ts_code",
    "utc_now",
]
