"""Scan and backtest "首板 → 缩量回踩 → 反包二板" candidates.

Motivation (603196 璞源材料, 2026-12-22):
  12-16 first board → 3 days shrinking-volume pullback that held the
  first-board body low → 12-22 re-limit-up above the first-board high,
  on a weak-market day, as the only sealed stock in its sector.

This module is a **research/read-only** tool: it never writes to production
collections.  It computes:

* ``scan_pullback_candidates(db, trade_date, params)`` — candidates whose
  re-limit-up day is ``trade_date``.
* ``backtest_pullback_events(db, end_date, days, params)`` — event study with
  T+1 / T+2 forward returns and grouped base rates (weak market / sector solo /
  turnover / seal ratio).

Data sources (all indexed):
  * ``quant_data.trade_calendar`` for trading days
  * ``quant_data.volume_price`` for OHLCV / pct_chg
  * ``quant_data.daily_limit_up`` for turnover / seal_amount / sector (where available)

Usage::

    python -m quant_data_engine.tasks.run_limit_up_pullback_candidates --trade-date 20261222
    python -m quant_data_engine.tasks.run_limit_up_pullback_candidates --backtest-days 40 --end-date 20261221
"""
from __future__ import annotations

import argparse
import json
import logging
import statistics
from datetime import datetime
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

from pymongo import MongoClient

from quant_data_engine.config.settings import get_settings

logger = logging.getLogger(__name__)

MODEL_VERSION = "limit_up_pullback_v0"
DEFAULT_PARAMS: Dict[str, float] = {
    "min_gap_days": 2,          # at least 1 pullback day between first board and re-limit
    "max_gap_days": 5,          # max trading-day distance first board -> re-limit
    "max_body_break_pct": 0.02,  # pullback low may undercut first-board open by <=2%
    "max_pullback_drop_pct": 0.10,  # min low vs first-board close <= 10%
    "max_pullback_vol_shrink": 0.70,  # last pullback volume / max pullback volume <= 70%
    "max_pullback_last_vol_vs_first": 1.00,  # last pullback vol / first-board vol <= 100%
    "max_relimit_turnover": 0.08,  # re-limit turnover <= 8%
    "weak_up_ratio": 25.0,      # market up ratio below this = weak
    "weak_median_pct": -1.0,    # or median pct_chg <= this
}


def _num(value: Any) -> Optional[float]:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def normalize_date(value: str | None) -> str:
    text = str(value or "").strip().replace("-", "")
    if len(text) != 8 or not text.isdigit():
        raise ValueError("trade date must be YYYYMMDD or YYYY-MM-DD")
    return text


def limit_up_threshold(symbol: str) -> float:
    """Close-based limit-up threshold with a small rounding tolerance.

    ST main-board names (5%) are not handled here — they are rare in this
    setup and are excluded by the 9.8 default rather than mislabelled.
    """
    prefix = str(symbol or "").split(".", 1)[0]
    if prefix.startswith(("688", "689", "300", "301", "302")):
        return 19.8
    if str(symbol or "").upper().endswith(".BJ"):
        return 29.8
    return 9.8


def is_limit_up(bar: Mapping[str, Any]) -> bool:
    pct = _num(bar.get("pct_chg"))
    if pct is None:
        return False
    return pct >= limit_up_threshold(str(bar.get("symbol") or ""))


def load_open_dates(db: Any, end_date: str, count: int) -> List[str]:
    """Return the last ``count`` open SSE trading dates up to ``end_date`` (asc)."""
    cursor = db.trade_calendar.find(
        {"exchange": "SSE", "is_open": "1", "trade_date": {"$lte": end_date}},
        {"trade_date": 1},
    ).sort("trade_date", -1).limit(count)
    dates = [str(doc["trade_date"]) for doc in cursor]
    return sorted(dates)


def latest_open_date(db: Any, requested: Optional[str] = None) -> str:
    query: Dict[str, Any] = {"exchange": "SSE", "is_open": "1"}
    if requested:
        query["trade_date"] = {"$lte": normalize_date(requested)}
    doc = db.trade_calendar.find_one(query, {"trade_date": 1}, sort=[("trade_date", -1)])
    if not doc:
        raise ValueError("trade_calendar has no open dates")
    return str(doc["trade_date"])


def load_bars(db: Any, dates: Sequence[str]) -> Dict[str, Dict[str, Dict[str, Any]]]:
    """Load volume_price bars for ``dates`` keyed date -> symbol -> bar."""
    if not dates:
        return {}
    out: Dict[str, Dict[str, Dict[str, Any]]] = {d: {} for d in dates}
    cursor = db.volume_price.find(
        {"trade_date": {"$in": list(dates)}},
        {
            "symbol": 1,
            "trade_date": 1,
            "open": 1,
            "high": 1,
            "low": 1,
            "close": 1,
            "pre_close": 1,
            "pct_chg": 1,
            "volume": 1,
            "amount": 1,
        },
    )
    for doc in cursor:
        d = str(doc.get("trade_date"))
        s = str(doc.get("symbol"))
        if d in out and s:
            out[d][s] = doc
    return out


def load_limit_up_docs(
    db: Any, dates: Sequence[str], symbols: Optional[Iterable[str]] = None
) -> Dict[str, Dict[str, Dict[str, Any]]]:
    """Load daily_limit_up docs keyed date -> symbol -> doc."""
    out: Dict[str, Dict[str, Dict[str, Any]]] = {d: {} for d in dates}
    query: Dict[str, Any] = {"date": {"$in": list(dates)}}
    if symbols is not None:
        query["symbol"] = {"$in": list(symbols)}
    projection = {
        "date": 1,
        "symbol": 1,
        "name": 1,
        "status": 1,
        "streak": 1,
        "seal_amount": 1,
        "turnover_ratio": 1,
        "limit_up_time": 1,
        "open_count": 1,
        "primary_sector": 1,
        "limit_reason": 1,
    }
    for doc in db.daily_limit_up.find(query, projection):
        d = str(doc.get("date"))
        s = str(doc.get("symbol"))
        if d in out and s:
            out[d][s] = doc
    return out


def market_breadth(bars: Mapping[str, Mapping[str, Any]]) -> Dict[str, Any]:
    advances = declines = unchanged = 0
    pcts: List[float] = []
    for bar in bars.values():
        pct = _num(bar.get("pct_chg"))
        if pct is None:
            continue
        pcts.append(pct)
        if pct > 0:
            advances += 1
        elif pct < 0:
            declines += 1
        else:
            unchanged += 1
    total = advances + declines + unchanged
    if not total:
        return {"total": 0, "advances": 0, "declines": 0, "up_ratio": None,
                "median_pct": None}
    pcts.sort()
    median = pcts[len(pcts) // 2]
    if len(pcts) % 2 == 0:
        median = (pcts[len(pcts) // 2 - 1] + pcts[len(pcts) // 2]) / 2
    return {
        "total": total,
        "advances": advances,
        "declines": declines,
        "unchanged": unchanged,
        "up_ratio": round(advances / max(1, advances + declines) * 100, 1),
        "median_pct": round(median, 2),
    }


def _weak_market(breadth: Mapping[str, Any], params: Mapping[str, float]) -> bool:
    up_ratio = _num(breadth.get("up_ratio"))
    median = _num(breadth.get("median_pct"))
    if up_ratio is not None and up_ratio < params["weak_up_ratio"]:
        return True
    if median is not None and median <= params["weak_median_pct"]:
        return True
    return False


def _sector_solo(
    symbol: str, bar_date_limits: Mapping[str, Mapping[str, Any]]
) -> tuple[Optional[int], Optional[bool]]:
    doc = bar_date_limits.get(symbol)
    if not doc:
        return None, None
    sector = doc.get("primary_sector") or doc.get("industry")
    if not sector:
        return None, None
    sealed = sum(
        1
        for peer in bar_date_limits.values()
        if (peer.get("primary_sector") or peer.get("industry")) == sector
        and peer.get("status", "limit_up") != "broken"
    )
    return sealed, sealed == 1


def _forward_returns(
    symbol: str,
    bars_by_date: Mapping[str, Mapping[str, Mapping[str, Any]]],
    dates: Sequence[str],
    index: int,
) -> Dict[str, Any]:
    bar = bars_by_date[dates[index]].get(symbol)
    close = _num((bar or {}).get("close"))
    out: Dict[str, Any] = {
        "next_open_ret_pct": None,
        "next_high_ret_pct": None,
        "next_close_ret_pct": None,
        "next2_close_ret_pct": None,
        "next_limit_up": None,
        "next_broken_board": None,
    }
    if close is None or close <= 0:
        return out
    threshold = limit_up_threshold(symbol)
    if index + 1 < len(dates):
        n1 = bars_by_date[dates[index + 1]].get(symbol)
        if n1:
            open_p = _num(n1.get("open"))
            high_p = _num(n1.get("high"))
            close_p = _num(n1.get("close"))
            pre = _num(n1.get("pre_close")) or close
            if open_p is not None:
                out["next_open_ret_pct"] = round((open_p / close - 1) * 100, 2)
            if high_p is not None:
                out["next_high_ret_pct"] = round((high_p / close - 1) * 100, 2)
            if close_p is not None:
                out["next_close_ret_pct"] = round((close_p / close - 1) * 100, 2)
            pct = _num(n1.get("pct_chg"))
            out["next_limit_up"] = bool(pct is not None and pct >= threshold)
            if high_p is not None and pre:
                high_pct = (high_p / pre - 1) * 100
                out["next_broken_board"] = bool(
                    high_pct >= threshold - 0.5 and not out["next_limit_up"]
                )
    if index + 2 < len(dates):
        n2 = bars_by_date[dates[index + 2]].get(symbol)
        close_2 = _num((n2 or {}).get("close"))
        if close_2 is not None:
            out["next2_close_ret_pct"] = round((close_2 / close - 1) * 100, 2)
    return out


def detect_events(
    db: Any,
    dates: Sequence[str],
    bars_by_date: Mapping[str, Mapping[str, Mapping[str, Any]]],
    limit_docs: Mapping[str, Mapping[str, Mapping[str, Any]]],
    params: Mapping[str, float],
) -> List[Dict[str, Any]]:
    """Detect pullback-reversal events on every date in ``dates``."""
    events: List[Dict[str, Any]] = []
    if not dates:
        return events
    breadth_by_date = {
        d: market_breadth(bars_by_date.get(d, {})) for d in dates
    }
    limit_docs_by_date: Dict[str, Dict[str, Dict[str, Any]]] = {
        d: dict(limit_docs.get(d, {})) for d in dates
    }

    for j, relimit_date in enumerate(dates):
        if j == 0:
            continue
        bars_today = bars_by_date.get(relimit_date, {})
        if not bars_today:
            continue
        docs_today = limit_docs_by_date.get(relimit_date, {})
        breadth = breadth_by_date[relimit_date]
        weak = _weak_market(breadth, params)

        for symbol, relimit_bar in bars_today.items():
            if not is_limit_up(relimit_bar):
                continue
            # Most recent prior limit-up within [j-max_gap, j-min_gap].
            first_idx: Optional[int] = None
            for back in range(int(params["min_gap_days"]), int(params["max_gap_days"]) + 1):
                i = j - back
                if i < 1:
                    break
                bar = bars_by_date.get(dates[i], {}).get(symbol)
                if bar and is_limit_up(bar):
                    first_idx = i
                    break
            if first_idx is None:
                continue
            # Must be a first board: the day before it was not limit-up.
            prev_bar = bars_by_date.get(dates[first_idx - 1], {}).get(symbol)
            if prev_bar and is_limit_up(prev_bar):
                continue

            first_bar = bars_by_date[dates[first_idx]][symbol]
            pullback_dates = dates[first_idx + 1:j]
            pullback_bars = [
                bars_by_date[d][symbol]
                for d in pullback_dates
                if symbol in bars_by_date.get(d, {})
            ]
            if len(pullback_bars) != len(pullback_dates) or not pullback_bars:
                continue

            first_open = _num(first_bar.get("open"))
            first_close = _num(first_bar.get("close"))
            first_high = _num(first_bar.get("high"))
            first_volume = _num(first_bar.get("volume"))
            relimit_close = _num(relimit_bar.get("close"))
            if None in (first_open, first_close, first_high, first_volume, relimit_close):
                continue

            lows = [_num(b.get("low")) for b in pullback_bars]
            if any(v is None for v in lows):
                continue
            min_low = min(v for v in lows if v is not None)
            pullback_vols = [_num(b.get("volume")) for b in pullback_bars]
            if any(v is None for v in pullback_vols):
                continue
            max_pullback_vol = max(v for v in pullback_vols if v is not None)
            last_pullback_vol = pullback_vols[-1] or 0.0
            if max_pullback_vol <= 0 or first_volume <= 0:
                continue

            # Structural filters
            if min_low < first_open * (1 - params["max_body_break_pct"]):
                continue
            drop_pct = (first_close - min_low) / first_close
            if drop_pct > params["max_pullback_drop_pct"]:
                continue
            if last_pullback_vol / max_pullback_vol > params["max_pullback_vol_shrink"]:
                continue
            if last_pullback_vol / first_volume > params["max_pullback_last_vol_vs_first"]:
                continue
            if relimit_close <= first_high:
                continue

            doc_today = docs_today.get(symbol, {})
            turnover = _num(doc_today.get("turnover_ratio"))
            if turnover is not None and turnover > params["max_relimit_turnover"]:
                continue
            seal_amount = _num(doc_today.get("seal_amount"))
            relimit_amount_k = _num(relimit_bar.get("amount"))
            seal_ratio = (
                seal_amount / (relimit_amount_k * 1000.0)
                if seal_amount is not None and relimit_amount_k
                else None
            )
            sector_sealed, sector_solo = _sector_solo(symbol, docs_today)

            event: Dict[str, Any] = {
                "model_version": MODEL_VERSION,
                "trade_date": relimit_date,
                "symbol": symbol,
                "name": doc_today.get("name") or (doc_today.get("name")),
                "first_board_date": dates[first_idx],
                "gap_days": j - first_idx,
                "pullback_days": len(pullback_bars),
                "first_open": round(first_open, 3),
                "first_close": round(first_close, 3),
                "first_high": round(first_high, 3),
                "relimit_close": round(relimit_close, 3),
                "pullback_min_low": round(min_low, 3),
                "pullback_drop_pct": round(drop_pct * 100, 2),
                "first_volume": first_volume,
                "max_pullback_volume": max_pullback_vol,
                "last_pullback_volume": last_pullback_vol,
                "last_vol_vs_first": round(last_pullback_vol / first_volume, 4),
                "last_vol_vs_peak": round(last_pullback_vol / max_pullback_vol, 4),
                "relimit_turnover": turnover,
                "turnover_missing": turnover is None,
                "seal_amount": seal_amount,
                "seal_ratio": round(seal_ratio, 6) if seal_ratio is not None else None,
                "sector": doc_today.get("primary_sector") or doc_today.get("limit_reason"),
                "sector_sealed_count": sector_sealed,
                "sector_solo": sector_solo,
                "market_up_ratio": breadth.get("up_ratio"),
                "market_median_pct": breadth.get("median_pct"),
                "weak_market": weak,
            }
            event.update(_forward_returns(symbol, bars_by_date, dates, j))
            events.append(event)
    return events


def summarize_events(events: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    """Aggregate forward-return stats (T+1 open/high/close, T+2 close)."""
    def _stats(rows: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
        def _mean(key: str) -> Optional[float]:
            vals = [_num(r.get(key)) for r in rows]
            vals = [v for v in vals if v is not None]
            return round(statistics.mean(vals), 2) if vals else None

        def _median(key: str) -> Optional[float]:
            vals = [_num(r.get(key)) for r in rows]
            vals = [v for v in vals if v is not None]
            return round(statistics.median(vals), 2) if vals else None

        closes = [v for v in (_num(r.get("next_close_ret_pct")) for r in rows) if v is not None]
        limit_n = sum(1 for r in rows if r.get("next_limit_up"))
        break_n = sum(1 for r in rows if r.get("next_broken_board"))
        return {
            "count": len(rows),
            "next_open_ret_mean_pct": _mean("next_open_ret_pct"),
            "next_high_ret_mean_pct": _mean("next_high_ret_pct"),
            "next_high_ret_median_pct": _median("next_high_ret_pct"),
            "next_close_ret_mean_pct": _mean("next_close_ret_pct"),
            "next_close_ret_median_pct": _median("next_close_ret_pct"),
            "next_close_win_rate_pct": round(
                sum(1 for v in closes if v > 0) / len(closes) * 100, 1
            ) if closes else None,
            "next2_close_ret_mean_pct": _mean("next2_close_ret_pct"),
            "next_limit_up_rate_pct": round(limit_n / len(rows) * 100, 1) if rows else None,
            "next_broken_board_rate_pct": round(break_n / len(rows) * 100, 1) if rows else None,
        }

    def _group(predicate) -> Sequence[Mapping[str, Any]]:
        return [e for e in events if predicate(e)]

    def _seal_high(e: Mapping[str, Any]) -> bool:
        ratio = _num(e.get("seal_ratio"))
        return ratio is not None and ratio >= 0.05

    return {
        "model_version": MODEL_VERSION,
        "total": len(events),
        "all": _stats(events),
        "weak_market_true": _stats(_group(lambda e: e.get("weak_market") is True)),
        "weak_market_false": _stats(_group(lambda e: e.get("weak_market") is False)),
        "sector_solo_true": _stats(_group(lambda e: e.get("sector_solo") is True)),
        "sector_solo_false": _stats(_group(lambda e: e.get("sector_solo") is False)),
        "turnover_low": _stats(_group(lambda e: _num(e.get("relimit_turnover")) is not None
                                      and _num(e.get("relimit_turnover")) <= 0.08)),
        "turnover_high": _stats(_group(lambda e: _num(e.get("relimit_turnover")) is not None
                                       and _num(e.get("relimit_turnover")) > 0.08)),
        "seal_ratio_high": _stats(_group(_seal_high)),
        "seal_ratio_low": _stats(_group(lambda e: not _seal_high(e))),
    }


def scan_pullback_candidates(
    db: Any, trade_date: str, params: Mapping[str, float] | None = None
) -> Dict[str, Any]:
    effective = {**DEFAULT_PARAMS, **(params or {})}
    as_of = normalize_date(trade_date)
    window = int(effective["max_gap_days"]) + 2
    dates = load_open_dates(db, as_of, window)
    if not dates or dates[-1] != as_of:
        return {"success": False, "error": f"{as_of} is not an open trade date or no calendar data"}
    bars = load_bars(db, dates)
    docs = load_limit_up_docs(db, dates)
    events = detect_events(db, dates, bars, docs, effective)
    today_events = [e for e in events if e["trade_date"] == as_of]
    return {
        "success": True,
        "trade_date": as_of,
        "model_version": MODEL_VERSION,
        "params": effective,
        "dates": dates,
        "candidates": today_events,
        "count": len(today_events),
        "generated_at": datetime.now().isoformat(),
    }


def backtest_pullback_events(
    db: Any,
    end_date: Optional[str] = None,
    days: int = 40,
    params: Mapping[str, float] | None = None,
) -> Dict[str, Any]:
    effective = {**DEFAULT_PARAMS, **(params or {})}
    last = latest_open_date(db, end_date)
    # +2 trading days are needed for T+2 returns; load only up to `last`.
    dates = load_open_dates(db, last, max(3, int(days)))
    bars = load_bars(db, dates)
    docs = load_limit_up_docs(db, dates)
    events = detect_events(db, dates, bars, docs, effective)
    summary = summarize_events(events)
    return {
        "success": True,
        "end_date": last,
        "days": len(dates),
        "dates": [dates[0], dates[-1]] if dates else [],
        "model_version": MODEL_VERSION,
        "params": effective,
        "summary": summary,
        "events": events,
    }


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trade-date", help="Scan candidates for YYYYMMDD")
    parser.add_argument("--backtest-days", type=int, default=0,
                        help="Run event-study over the last N open days")
    parser.add_argument("--end-date", default=None, help="Backtest end date YYYYMMDD")
    parser.add_argument("--json", action="store_true", help="Print full JSON")
    parser.add_argument("--max-events", type=int, default=50, help="Max events shown")
    args = parser.parse_args(argv)

    settings = get_settings()
    client = MongoClient(settings.mongo_uri)
    db = client[settings.data_db]

    if args.trade_date:
        payload = scan_pullback_candidates(db, args.trade_date)
        if args.json:
            print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
        else:
            print(f"date={payload.get('trade_date')} candidates={payload.get('count', 0)}")
            for c in payload.get("candidates", []):
                print(
                    f"  {c['symbol']} {c.get('name') or ''} first={c['first_board_date']} "
                    f"gap={c['gap_days']}d drop={c['pullback_drop_pct']}% "
                    f"vol_last/first={c['last_vol_vs_first']} turnover={c['relimit_turnover']} "
                    f"seal_ratio={c['seal_ratio']} solo={c['sector_solo']} weak={c['weak_market']} "
                    f"T+1 high={c['next_high_ret_pct']} close={c['next_close_ret_pct']}"
                )
    if args.backtest_days:
        payload = backtest_pullback_events(db, args.end_date, args.backtest_days)
        if args.json:
            print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
        else:
            s = payload["summary"]
            print(f"backtest end={payload['end_date']} days={payload['days']} total={s['total']}")
            print(json.dumps(s, ensure_ascii=False, indent=2))
            for e in payload["events"][-args.max_events:]:
                print(
                    f"  {e['trade_date']} {e['symbol']} {e.get('name') or ''} "
                    f"first={e['first_board_date']} gap={e['gap_days']}d "
                    f"weak={e['weak_market']} solo={e['sector_solo']} "
                    f"to={e['relimit_turnover']} seal_ratio={e['seal_ratio']} "
                    f"next_high={e['next_high_ret_pct']} next_close={e['next_close_ret_pct']}"
                )
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    raise SystemExit(main())
