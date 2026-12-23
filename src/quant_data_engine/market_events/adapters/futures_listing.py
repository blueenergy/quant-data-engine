"""Futures new-product listing adapter (Tushare ``fut_basic``).

Motivated by 603196 (2026-12-16 first board, catalyst "氢氧化锂期货上市"):
``market_events`` only carried macro / A-share disclosure events, so the
event_watch block never mentioned commodity futures product launches even
though Tushare exposes every contract's ``list_date``.

A *new product* is identified by its product root (``LI`` in ``LI2706.GFE``)
and the earliest ``list_date`` across all contracts of that root.  Existing
products list new monthly contracts all the time; only the root's first-ever
listing date is treated as a product launch, so the calendar does not flood
with monthly contract rolls.

The launch is scheduled at 09:00 Asia/Shanghai on the listing date: a sync
running the same morning still sees it as an upcoming event (event_time > now).
"""

from __future__ import annotations

import logging
import os
import re
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional
from zoneinfo import ZoneInfo

from quant_data_engine.market_events.identity import parse_shanghai_datetime

logger = logging.getLogger(__name__)

_SHANGHAI = ZoneInfo("Asia/Shanghai")

_EXCHANGES = ("SHFE", "DCE", "CZCE", "CFFEX", "INE", "GFEX")
_EXCHANGE_LABEL = {
    "SHFE": "上期所",
    "DCE": "大商所",
    "CZCE": "郑商所",
    "CFFEX": "中金所",
    "INE": "上海国际能源交易中心",
    "GFEX": "广期所",
}
# ts_code suffix → exchange code returned by fut_basic's ``exchange`` field
_SUFFIX_TO_EXCHANGE = {
    "SHF": "SHFE",
    "DCE": "DCE",
    "ZCE": "CZCE",
    "CFX": "CFFEX",
    "INE": "INE",
    "GFE": "GFEX",
}
_ROOT_RE = re.compile(r"^([A-Za-z]+)\d+\.")
_TRAILING_DIGITS_RE = re.compile(r"\d+$")
_LEADING_YUE_RE = re.compile(r"^粤")


def _fetch_fut_basic_rows(
    exchanges: Iterable[str] = _EXCHANGES,
    *,
    page_size: int = 2000,
    max_pages: int = 10,
) -> List[Dict[str, Any]]:
    """Fetch all actual contracts (fut_type=1) from Tushare ``fut_basic``.

    Returns an empty list when the token is missing or an exchange fails; a
    failed exchange must not abort the whole market-events sync.
    """
    token = os.getenv("TUSHARE_TOKEN")
    if not token:
        logger.warning("futures_listing: TUSHARE_TOKEN missing, skip")
        return []
    try:
        import tushare as ts  # type: ignore
    except Exception as exc:  # pragma: no cover - dependency present in prod
        logger.warning("futures_listing: tushare import failed: %s", exc)
        return []

    try:
        pro = ts.pro_api(token)
    except Exception as exc:
        logger.warning("futures_listing: pro_api init failed: %s", exc)
        return []

    rows: List[Dict[str, Any]] = []
    for exchange in exchanges:
        offset = 0
        for _ in range(max_pages):
            try:
                df = pro.fut_basic(
                    exchange=exchange,
                    fut_type="1",
                    offset=offset,
                    limit=page_size,
                    fields="ts_code,name,list_date,exchange",
                )
            except Exception as exc:
                logger.warning(
                    "futures_listing: fut_basic failed for %s: %s", exchange, exc
                )
                break
            if df is None or df.empty:
                break
            rows.extend(df.to_dict("records"))
            if len(df) < page_size:
                break
            offset += page_size
    return rows


def _exchange_of(row: Dict[str, Any]) -> str:
    exchange = str(row.get("exchange") or "").strip().upper()
    if exchange in _EXCHANGE_LABEL or exchange in _EXCHANGES:
        return "GFEX" if exchange == "GFE" else exchange
    ts_code = str(row.get("ts_code") or "").upper()
    suffix = ts_code.rsplit(".", 1)[-1] if "." in ts_code else ""
    return _SUFFIX_TO_EXCHANGE.get(suffix, exchange)


def _root_of(row: Dict[str, Any]) -> Optional[str]:
    ts_code = str(row.get("ts_code") or "").strip()
    m = _ROOT_RE.match(ts_code)
    if not m:
        return None
    return m.group(1).upper()


def _product_name(rows: List[Dict[str, Any]], root: str) -> str:
    """Derive a product display name from contract names (e.g. 粤氢氧化锂2706 → 氢氧化锂)."""
    for row in rows:
        name = str(row.get("name") or "").strip()
        if not name:
            continue
        name = _LEADING_YUE_RE.sub("", name)
        name = _TRAILING_DIGITS_RE.sub("", name).strip()
        if name:
            return name
    return root


def _parse_list_date(value: Any) -> Optional[date]:
    text = str(value or "").strip()
    if not text:
        return None
    text = text.replace("-", "")[:8]
    if len(text) != 8 or not text.isdigit():
        return None
    try:
        return datetime.strptime(text, "%Y%m%d").date()
    except ValueError:
        return None


def detect_new_products(
    rows: Iterable[Dict[str, Any]],
    *,
    today: date,
    lookahead_days: int = 14,
) -> List[Dict[str, Any]]:
    """Return raw market-event dicts for products first listed in the window."""
    window_end = today + timedelta(days=lookahead_days)
    grouped: Dict[tuple[str, str], List[Dict[str, Any]]] = {}
    for row in rows or []:
        root = _root_of(row)
        if not root:
            continue
        exchange = _exchange_of(row)
        grouped.setdefault((exchange, root), []).append(row)

    out: List[Dict[str, Any]] = []
    for (exchange, root), contracts in sorted(grouped.items()):
        dated = [
            (_parse_list_date(c.get("list_date")), c)
            for c in contracts
        ]
        dated = [(d, c) for d, c in dated if d is not None]
        if not dated:
            continue
        dated.sort(key=lambda item: (item[0], str(item[1].get("ts_code") or "")))
        first_date, first_contract = dated[0]
        if not (today <= first_date <= window_end):
            continue
        product_name = _product_name([c for _d, c in dated], root)
        label = _EXCHANGE_LABEL.get(exchange, exchange)
        event_time = parse_shanghai_datetime(
            f"{first_date.strftime('%Y-%m-%d')} 09:00:00"
        )
        out.append(
            {
                "identity_kind": "commodity",
                "source_name": "tushare_fut_basic",
                # Stable upstream id so title tweaks do not create duplicates.
                "source_row_id": f"{exchange}:{root}:first_listing",
                "title": f"{label}{product_name}期货上市",
                "event_time": event_time,
                "region": "CN",
                "category": "commodity",
                "event_subtype": "futures_listing",
                "importance": 4,
                "metrics": {
                    "product_root": root,
                    "exchange": exchange,
                    "first_list_date": first_date.strftime("%Y%m%d"),
                    "first_contract": str(first_contract.get("ts_code") or ""),
                    "contract_count": len(contracts),
                },
                "impact_tags": ["commodity", "futures"],
            }
        )
    return out


def fetch_futures_listings(
    *,
    lookahead_days: int = 14,
    now: Optional[datetime] = None,
    rows: Optional[Iterable[Dict[str, Any]]] = None,
) -> List[Dict[str, Any]]:
    """Fetch fut_basic (unless ``rows`` injected) and detect new product listings."""
    moment = now or datetime.now(timezone.utc)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    today = moment.astimezone(_SHANGHAI).date()
    data = list(rows) if rows is not None else _fetch_fut_basic_rows()
    if not data:
        return []
    return detect_new_products(data, today=today, lookahead_days=lookahead_days)
