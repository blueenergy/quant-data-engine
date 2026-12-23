"""Advisor message scorecard: backfill T+1 / T+5 / T+20 returns.

Timing convention
-----------------
* Base date = last close the user could see when the message arrived:
  - on an open day after 15:00 (Shanghai) → that day's close;
  - otherwise → the most recent open day strictly before the message date.
* T+N = N-th open trading day **after** base date, close/base - 1 (in %).
  So a message arriving intraday on 12-22 has base 12-21 and T+1 = 12-22 close.
* Horizons missing from the DB (not yet elapsed) stay ``None``; the scorecard
  is re-run later to fill them.  Nothing is clipped or forward-filled.
"""

from __future__ import annotations

import statistics
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

from quant_data_engine.advisor.journal import COLLECTION_NAME

_SHANGHAI = ZoneInfo("Asia/Shanghai")
HORIZONS = {"t1": 1, "t5": 5, "t20": 20}


def _parse_shanghai(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    dt: Optional[datetime]
    if isinstance(value, datetime):
        dt = value
    else:
        text = str(value).strip()
        if not text:
            return None
        dt = None
        for candidate in (text.replace("Z", "+00:00"), text[:19]):
            try:
                dt = datetime.fromisoformat(candidate)
                break
            except ValueError:
                continue
        if dt is None:
            return None
    if dt.tzinfo is None:
        # Naive timestamps from the autoloop context are local Shanghai time.
        dt = dt.replace(tzinfo=_SHANGHAI)
    return dt.astimezone(_SHANGHAI)


def _normalize_date(value: Optional[str]) -> Optional[str]:
    text = str(value or "").strip()
    if not text:
        return None
    digits = text.replace("-", "")[:8]
    return digits if len(digits) == 8 and digits.isdigit() else None


def _is_open_day(db: Any, date_s: str) -> bool:
    return bool(
        db.trade_calendar.find_one(
            {"exchange": "SSE", "is_open": "1", "trade_date": date_s},
            {"_id": 1},
        )
    )


def resolve_base_date(db: Any, doc: Dict[str, Any]) -> Optional[str]:
    """Resolve the pre-message reference close date (YYYYMMDD)."""
    ts = _parse_shanghai(doc.get("received_at")) or _parse_shanghai(doc.get("analyzed_at"))
    if ts is None:
        return None
    date_s = ts.strftime("%Y%m%d")
    if _is_open_day(db, date_s) and (ts.hour, ts.minute) >= (15, 0):
        return date_s
    row = db.trade_calendar.find_one(
        {"exchange": "SSE", "is_open": "1", "trade_date": {"$lt": date_s}},
        {"trade_date": 1},
        sort=[("trade_date", -1)],
    )
    return str(row["trade_date"]) if row else None


def horizon_dates(
    db: Any, base_date: str, *, as_of: Optional[str] = None
) -> Dict[str, str]:
    """Map t1/t5/t20 to open trading dates after ``base_date`` (bounded by as_of)."""
    query: Dict[str, Any] = {
        "exchange": "SSE",
        "is_open": "1",
        "trade_date": {"$gt": base_date},
    }
    as_of_s = _normalize_date(as_of)
    if as_of_s:
        query["trade_date"]["$lte"] = as_of_s
    cursor = (
        db.trade_calendar.find(query, {"trade_date": 1})
        .sort("trade_date", 1)
        .limit(max(HORIZONS.values()))
    )
    dates = [str(r["trade_date"]) for r in cursor]
    return {
        key: dates[n - 1]
        for key, n in HORIZONS.items()
        if len(dates) >= n
    }


def _closes_for_symbol(
    db: Any, symbol: str, dates: List[str]
) -> Dict[str, float]:
    out: Dict[str, float] = {}
    if not dates:
        return out
    cursor = db.volume_price.find(
        {"symbol": symbol, "trade_date": {"$in": dates}},
        {"trade_date": 1, "close": 1, "_id": 0},
    )
    for row in cursor:
        try:
            out[str(row["trade_date"])] = float(row["close"])
        except (KeyError, TypeError, ValueError):
            continue
    return out


def compute_message_returns(
    db: Any,
    doc: Dict[str, Any],
    *,
    as_of: Optional[str] = None,
) -> Dict[str, Any]:
    """Compute per-symbol and average T+1/T+5/T+20 returns for one message."""
    base_date = resolve_base_date(db, doc)
    if not base_date:
        return {
            "base_date": None,
            "horizons": {},
            "by_symbol": {},
            "avg": {key: None for key in HORIZONS},
            "status": "pending",
        }
    hdates = horizon_dates(db, base_date, as_of=as_of)
    symbols = [s for s in (doc.get("symbols") or []) if s]
    needed_dates = [base_date, *hdates.values()]
    by_symbol: Dict[str, Dict[str, Optional[float]]] = {}
    for symbol in symbols:
        closes = _closes_for_symbol(db, symbol, needed_dates)
        base_close = closes.get(base_date)
        row: Dict[str, Optional[float]] = {}
        for key, hdate in hdates.items():
            close = closes.get(hdate)
            if base_close and base_close > 0 and close is not None:
                row[key] = round((close / base_close - 1.0) * 100.0, 2)
            else:
                row[key] = None
        for key in HORIZONS:
            row.setdefault(key, None)
        if base_close:
            by_symbol[symbol] = row
    avg: Dict[str, Optional[float]] = {}
    for key in HORIZONS:
        vals = [r[key] for r in by_symbol.values() if r.get(key) is not None]
        avg[key] = round(statistics.fmean(vals), 2) if vals else None
    if avg.get("t20") is not None:
        status = "complete"
    elif avg.get("t1") is not None or avg.get("t5") is not None:
        status = "partial"
    else:
        status = "pending"
    return {
        "base_date": base_date,
        "horizons": hdates,
        "by_symbol": by_symbol,
        "avg": avg,
        "status": status,
    }


def _horizon_stats(values: List[float]) -> Dict[str, Any]:
    if not values:
        return {"n": 0, "mean_pct": None, "median_pct": None, "win_rate_pct": None}
    return {
        "n": len(values),
        "mean_pct": round(statistics.fmean(values), 2),
        "median_pct": round(statistics.median(values), 2),
        "win_rate_pct": round(sum(1 for v in values if v > 0) / len(values) * 100.0, 1),
    }


def summarize_scorecard(records: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Aggregate message-level average returns into a compact scorecard."""
    by_horizon: Dict[str, List[float]] = {key: [] for key in HORIZONS}
    status_counts: Dict[str, int] = {}
    for doc in records:
        returns = doc.get("returns") if isinstance(doc.get("returns"), dict) else {}
        avg = returns.get("avg") if isinstance(returns.get("avg"), dict) else {}
        status = str(doc.get("scorecard_status") or returns.get("status") or "pending")
        status_counts[status] = status_counts.get(status, 0) + 1
        for key in HORIZONS:
            value = avg.get(key)
            if value is not None:
                by_horizon[key].append(float(value))
    return {
        "messages": len(records),
        "status_counts": status_counts,
        "horizons": {key: _horizon_stats(vals) for key, vals in by_horizon.items()},
        "note": "message-level average across its symbols; small samples, no transaction costs",
    }


def backfill_advisor_returns(
    exp_db: Any,
    data_db: Any,
    *,
    as_of: Optional[str] = None,
    write: bool = False,
    collection: str = COLLECTION_NAME,
) -> Dict[str, Any]:
    """Recompute scorecard returns for every journal record.

    ``exp_db`` is the experiment DB holding the journal collection; ``data_db``
    is ``quant_data`` (trade_calendar / volume_price).  ``write=False``
    (default) is a dry run: nothing is updated.  When ``write=True`` each record
    gets ``returns``, ``scorecard_status`` and ``scorecard_at`` (UTC).
    """
    records = list(exp_db[collection].find({}))
    computed: List[Dict[str, Any]] = []
    updated = 0
    now = datetime.now(timezone.utc)
    for doc in records:
        result = compute_message_returns(data_db, doc, as_of=as_of)
        item = dict(doc)
        item["returns"] = result
        item["scorecard_status"] = result["status"]
        computed.append(item)
        if write:
            exp_db[collection].update_one(
                {"_id": doc["_id"]},
                {
                    "$set": {
                        "returns": result,
                        "scorecard_status": result["status"],
                        "scorecard_at": now,
                    }
                },
            )
            updated += 1
    return {
        "collection": collection,
        "message_count": len(records),
        "updated": updated,
        "write": bool(write),
        "summary": summarize_scorecard(computed),
    }
