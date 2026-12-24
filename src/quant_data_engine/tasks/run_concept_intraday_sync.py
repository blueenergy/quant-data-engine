"""Intraday Eastmoney concept board + stock-concept cache sync.

The intraday hot-topic tree needs two live inputs that the limit-up ladder does
not provide:

* concept-board quotes (pct change, net inflow, up/down counts, leader), and
* each limit-up stock's Eastmoney concept-board membership.

Both are read from Eastmoney's public ``push2`` endpoints.  The endpoints are
aggressive about burst traffic (a short burst can close the connection), so
this task runs at a low request rate, caches stock membership once per
``(trade_date, symbol)``, and keeps the last good board snapshot when a fetch
fails.

Collections (``DATA_DB_NAME``, default ``quant_data``):

* ``concept_board_intraday`` - one latest document per trade date:
  ``boards`` (concept boards) and ``industry_boards`` (industry boards used to
  resolve the tree's parent layer; both Eastmoney taxonomies).
* ``concept_stock_map`` - one document per ``(trade_date, symbol)`` with the
  stock's Eastmoney concept codes/names, cached for the day.
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import time
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

import requests
from pymongo import ASCENDING

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from quant_data_engine.config.settings import get_settings

logger = logging.getLogger(__name__)

BOARD_LIST_URL = "https://push2.eastmoney.com/api/qt/clist/get"
STOCK_BOARDS_URL = "https://push2.eastmoney.com/api/qt/slist/get"
PUSH2_UT = "bd1d9ddb04089700cf9c27f6f7426281"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
    ),
    "Referer": "https://quote.eastmoney.com/",
}

BOARD_FIELDS = "f2,f3,f8,f12,f14,f62,f104,f105,f128,f136,f140"
CONCEPT_FS = "m:90+t:3+f:!50"
INDUSTRY_FS = "m:90+t:2+f:!50"
PAGE_SIZE = 100


def _num(value: Any, default: Optional[float] = None) -> Optional[float]:
    if value is None or value == "-" or value == "":
        return default
    try:
        f = float(value)
    except (TypeError, ValueError):
        return default
    if f != f or f in (float("inf"), float("-inf")):
        return default
    return f


def _rows(data: Any) -> List[Dict[str, Any]]:
    rows = (data or {}).get("diff") if isinstance(data, dict) else None
    if isinstance(rows, list):
        return [r for r in rows if isinstance(r, dict)]
    if isinstance(rows, dict):
        return [rows[k] for k in sorted(rows, key=lambda x: int(x) if str(x).isdigit() else 0)]
    return []


def parse_board_row(row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    code = str(row.get("f12") or "").strip()
    name = str(row.get("f14") or "").strip()
    if not code or not name:
        return None
    net_raw = _num(row.get("f62"))
    return {
        "code": code,
        "name": name,
        "pct_change": _num(row.get("f3"), 0.0),
        "net_amount": round(net_raw / 1e8, 4) if net_raw is not None else 0.0,
        "up_num": int(_num(row.get("f104"), 0.0) or 0),
        "down_num": int(_num(row.get("f105"), 0.0) or 0),
        "leader_name": str(row.get("f128") or "").strip(),
        "leader_code": str(row.get("f140") or "").strip(),
        "leader_pct": _num(row.get("f136")),
    }


def fetch_board_list(
    fs: str,
    *,
    session: Optional[requests.Session] = None,
    sleep_s: float = 1.2,
    retry_sleep_s: Optional[float] = None,
    attempts: int = 3,
    max_pages: int = 20,
    timeout: float = 10.0,
) -> Optional[List[Dict[str, Any]]]:
    """Fetch all rows for a push2 board list.

    Eastmoney intermittently closes connections during trading hours when
    requests are too close together; retry each page with a short pause and
    keep the inter-page delay conservative.  Returns ``None`` only after all
    retries for a page fail (so callers keep the previous good snapshot)
    rather than returning a partial list.
    """
    sess = session or requests.Session()
    if retry_sleep_s is None:
        retry_sleep_s = 0.0 if sleep_s <= 0 else 2.5
    out: List[Dict[str, Any]] = []
    seen: Set[str] = set()
    total: Optional[int] = None
    for page in range(1, max_pages + 1):
        params = {
            "pn": str(page),
            "pz": str(PAGE_SIZE),
            "po": "1",
            "np": "1",
            "ut": PUSH2_UT,
            "fltt": "2",
            "invt": "2",
            "fid": "f3",
            "fs": fs,
            "fields": BOARD_FIELDS,
            "_": int(time.time() * 1000),
        }
        data = None
        for attempt in range(1, attempts + 1):
            try:
                resp = sess.get(BOARD_LIST_URL, params=params, headers=HEADERS, timeout=timeout)
                resp.raise_for_status()
                payload = resp.json()
                data = payload.get("data") if isinstance(payload, dict) else None
                break
            except Exception as exc:  # noqa: BLE001
                if attempt >= attempts:
                    logger.warning(
                        "[ConceptSync] board list failed fs=%s page=%d attempt=%d/%d: %s",
                        fs, page, attempt, attempts, exc,
                    )
                    return None
                logger.info(
                    "[ConceptSync] board list retry fs=%s page=%d attempt=%d: %s",
                    fs, page, attempt, exc,
                )
                if retry_sleep_s > 0:
                    time.sleep(retry_sleep_s * attempt)
        rows = _rows(data)
        if page == 1:
            total = int(_num((data or {}).get("total"), 0.0) or 0) or None
        if not rows:
            break
        for raw in rows:
            row = parse_board_row(raw)
            if not row or row["code"] in seen:
                continue
            seen.add(row["code"])
            out.append(row)
        if total is not None and len(out) >= total:
            break
        if total is None and len(rows) < PAGE_SIZE:
            break
        if sleep_s > 0:
            time.sleep(sleep_s)
    if total is not None and len(out) < total:
        logger.warning("[ConceptSync] partial board list fs=%s: %d/%d", fs, len(out), total)
        return None
    return out


def parse_stock_board_rows(
    rows: Iterable[Dict[str, Any]],
    concept_codes: Set[str],
) -> List[Dict[str, str]]:
    out: List[Dict[str, str]] = []
    seen: Set[str] = set()
    for row in rows:
        code = str(row.get("f12") or "").strip()
        if not code or code not in concept_codes or code in seen:
            continue
        seen.add(code)
        out.append({"code": code, "name": str(row.get("f14") or "").strip()})
    return out


def fetch_stock_concepts(
    symbol: str,
    concept_codes: Set[str],
    *,
    session: Optional[requests.Session] = None,
    timeout: float = 10.0,
) -> Optional[List[Dict[str, str]]]:
    """Return the stock's Eastmoney concept boards (filtered to concept codes)."""
    code, _, market = symbol.partition(".")
    secid = f"{'1' if market.upper() == 'SH' else '0'}.{code}"
    params = {
        "spt": "3",
        "fltt": "2",
        "invt": "2",
        "fields": "f12,f14",
        "secid": secid,
        "ut": PUSH2_UT,
        "pi": "0",
        "po": "1",
        "np": "2",
        "_": int(time.time() * 1000),
    }
    sess = session or requests.Session()
    try:
        resp = sess.get(STOCK_BOARDS_URL, params=params, headers=HEADERS, timeout=timeout)
        resp.raise_for_status()
        payload = resp.json()
    except Exception as exc:  # noqa: BLE001
        logger.warning("[ConceptSync] stock boards failed %s: %s", symbol, exc)
        return None
    data = payload.get("data") if isinstance(payload, dict) else None
    return parse_stock_board_rows(_rows(data), concept_codes)


def _ensure_indexes(db: Any) -> None:
    db["concept_board_intraday"].create_index(
        [("date", ASCENDING)], unique=True, name="concept_board_date"
    )
    db["concept_stock_map"].create_index(
        [("date", ASCENDING), ("symbol", ASCENDING)], unique=True, name="concept_stock_date_symbol"
    )


def _is_trading_time(now: Optional[datetime] = None) -> bool:
    now = now or datetime.now()
    if now.weekday() >= 5:
        return False
    minutes = now.hour * 60 + now.minute
    return (9 * 60 + 20) <= minutes <= (15 * 60 + 5)


def sync_once(
    db: Any,
    trade_date: Optional[str] = None,
    *,
    session: Optional[requests.Session] = None,
    max_new_symbols: int = 30,
    request_sleep_s: float = 1.2,
    retry_sleep_s: float = 0.0,
) -> Dict[str, Any]:
    """One sync pass.  Returns counters for logging/tests."""
    date = trade_date or datetime.now().strftime("%Y%m%d")
    _ensure_indexes(db)
    sess = session or requests.Session()

    boards = fetch_board_list(
        CONCEPT_FS,
        session=sess,
        sleep_s=request_sleep_s,
        retry_sleep_s=retry_sleep_s,
    )
    industries = fetch_board_list(
        INDUSTRY_FS,
        session=sess,
        sleep_s=request_sleep_s,
        retry_sleep_s=retry_sleep_s,
    )
    stats: Dict[str, Any] = {
        "date": date,
        "boards": len(boards or []),
        "industries": len(industries or []),
        "new_symbols": 0,
        "fail_symbols": 0,
        "pending_symbols": 0,
    }

    if boards is None or not boards:
        stats["board_error"] = True
        return stats

    now = datetime.now()
    if industries is None:
        prev = db["concept_board_intraday"].find_one(
            {"date": date}, {"_id": 0, "industry_boards": 1}
        )
        industries = (prev or {}).get("industry_boards") or []
        stats["industries"] = len(industries)
        stats["industry_reused"] = bool(industries)
    else:
        stats["industries"] = len(industries)

    snapshot = {
        "date": date,
        "snapshot_at": now,
        "updated_at": now,
        "data_source": "eastmoney.push2",
        "concept_count": len(boards),
        "industry_count": len(industries or []),
        "boards": boards,
        "industry_boards": industries or [],
    }
    db["concept_board_intraday"].update_one({"date": date}, {"$set": snapshot}, upsert=True)

    concept_codes = {b["code"] for b in boards}
    limit_docs = list(
        db["daily_limit_up"].find(
            {"date": date, "status": {"$ne": "broken"}},
            {"_id": 0, "symbol": 1, "name": 1},
        )
    )
    existing = set(db["concept_stock_map"].distinct("symbol", {"date": date}))
    pending = [d for d in limit_docs if d.get("symbol") and d["symbol"] not in existing]
    stats["pending_symbols"] = len(pending)

    for doc in pending[:max_new_symbols]:
        symbol = str(doc["symbol"])
        concepts = fetch_stock_concepts(symbol, concept_codes, session=sess)
        if concepts is None:
            stats["fail_symbols"] += 1
        else:
            stats["new_symbols"] += 1
            db["concept_stock_map"].update_one(
                {"date": date, "symbol": symbol},
                {
                    "$set": {
                        "date": date,
                        "symbol": symbol,
                        "name": doc.get("name") or "",
                        "concepts": concepts,
                        "fetched_at": datetime.now(),
                        "data_source": "eastmoney.push2.slist",
                    }
                },
                upsert=True,
            )
        if request_sleep_s > 0:
            time.sleep(request_sleep_s)

    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync intraday Eastmoney concept boards + stock concepts")
    parser.add_argument("--date", help="Trade date YYYYMMDD (default: today)")
    parser.add_argument("--once", action="store_true", help="Run one pass and exit")
    parser.add_argument("--loop", action="store_true", help="Run continuously during trading hours")
    parser.add_argument("--interval", type=int, default=int(os.getenv("CONCEPT_SYNC_INTERVAL", "60")))
    parser.add_argument("--max-new-symbols", type=int, default=30)
    parser.add_argument(
        "--request-sleep",
        type=float,
        default=float(os.getenv("CONCEPT_REQUEST_SLEEP", "1.2")),
    )
    parser.add_argument(
        "--retry-sleep",
        type=float,
        default=float(os.getenv("CONCEPT_RETRY_SLEEP", "2.5")),
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Allow --once outside trading hours (writes a snapshot labelled today)",
    )
    args = parser.parse_args()

    settings = get_settings()
    from pymongo import MongoClient

    client = MongoClient(settings.mongo_uri)
    db = client[settings.data_db]

    if args.loop and not args.once:
        stop = {"flag": False}

        def _handle(sig: int, _frame: Any) -> None:
            logger.info("Stopping concept intraday sync on signal %s", sig)
            stop["flag"] = True

        signal.signal(signal.SIGINT, _handle)
        signal.signal(signal.SIGTERM, _handle)
        logger.info("Concept intraday sync loop started (interval=%ss)", args.interval)
        failures = 0
        while not stop["flag"]:
            if _is_trading_time():
                try:
                    stats = sync_once(
                        db,
                        args.date,
                        max_new_symbols=args.max_new_symbols,
                        request_sleep_s=args.request_sleep,
                        retry_sleep_s=args.retry_sleep,
                    )
                    logger.info(
                        "[ConceptSync] %s boards=%d ind=%d new=%d fail=%d pending=%d",
                        stats["date"], stats["boards"], stats["industries"],
                        stats["new_symbols"], stats["fail_symbols"], stats["pending_symbols"],
                    )
                    failures = 0 if stats.get("boards") else failures + 1
                except Exception as exc:  # noqa: BLE001
                    failures += 1
                    logger.error("[ConceptSync] pass failed: %s", exc, exc_info=True)
                # Back off after failures so a throttled IP can recover instead
                # of being hammered once per interval.
                delay = (
                    args.interval
                    if failures == 0
                    else min(args.interval * (2 ** min(failures, 3)), 300)
                )
            else:
                delay = max(5, args.interval)
                failures = 0
            time.sleep(delay)
        return

    if not args.force and not _is_trading_time():
        # Outside trading hours Eastmoney returns the previous session's close;
        # writing it under today's date would mislabel stale data as intraday.
        logger.error(
            "Refusing concept snapshot outside trading hours (use --force to override)"
        )
        raise SystemExit(2)

    stats = sync_once(
        db,
        args.date,
        max_new_symbols=args.max_new_symbols,
        request_sleep_s=args.request_sleep,
        retry_sleep_s=args.retry_sleep,
    )
    logger.info("[ConceptSync] done %s", stats)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    main()
