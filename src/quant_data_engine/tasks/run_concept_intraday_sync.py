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
ULIST_URL = "https://push2.eastmoney.com/api/qt/ulist.np/get"
PUSH2_UT = "bd1d9ddb04089700cf9c27f6f7426281"
CATALOG_COLLECTION = "concept_board_catalog"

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
QUOTE_BATCH_SIZE = 50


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


def _get_json(
    session: requests.Session,
    url: str,
    params: Dict[str, Any],
    *,
    timeout: float = 10.0,
    attempts: int = 3,
    retry_sleep_s: float = 0.0,
) -> Optional[Dict[str, Any]]:
    for attempt in range(1, attempts + 1):
        try:
            resp = session.get(url, params=params, headers=HEADERS, timeout=timeout)
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:  # noqa: BLE001
            if attempt >= attempts:
                logger.warning(
                    "[ConceptSync] request failed %s attempt=%d/%d: %s",
                    url.rsplit("/", 1)[-1], attempt, attempts, exc,
                )
                return None
            if retry_sleep_s > 0:
                time.sleep(retry_sleep_s * attempt)
    return None


def _previous_open_day(db: Any, trade_date: str) -> Optional[str]:
    try:
        doc = db["trade_calendar"].find_one(
            {"exchange": "SSE", "is_open": "1", "trade_date": {"$lt": trade_date}},
            {"_id": 0, "trade_date": 1},
            sort=[("trade_date", -1)],
        )
        if doc and doc.get("trade_date"):
            return str(doc["trade_date"])
    except Exception as exc:  # noqa: BLE001
        logger.warning("[ConceptSync] trade_calendar lookup failed: %s", exc)
    return None


def _catalog_rows(df: Any) -> List[Dict[str, Any]]:
    records = df.to_dict("records") if hasattr(df, "to_dict") else list(df or [])
    out = []
    for row in records:
        ts_code = str(row.get("ts_code") or "").strip()
        code = ts_code.split(".")[0]
        name = str(row.get("name") or "").strip()
        if not code or not name:
            continue
        item = {"code": code, "name": name}
        if row.get("level"):
            item["level"] = str(row["level"])
        out.append(item)
    return out


def fetch_tushare_catalog(pro: Any, catalog_date: str) -> Optional[Dict[str, Any]]:
    """Board catalog from Tushare (previous trade day; updated after close)."""
    try:
        concept_df = pro.dc_index(
            trade_date=catalog_date, idx_type="概念板块", fields="ts_code,name"
        )
        industry_df = pro.dc_index(
            trade_date=catalog_date, idx_type="行业板块", fields="ts_code,name,level"
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("[ConceptSync] tushare dc_index failed: %s", exc)
        return None
    concepts = _catalog_rows(concept_df)
    industries = _catalog_rows(industry_df)
    if not concepts:
        logger.warning("[ConceptSync] tushare dc_index empty for %s", catalog_date)
        return None
    return {
        "catalog_date": catalog_date,
        "concepts": concepts,
        "industries": industries,
    }


def load_board_catalog(
    db: Any,
    trade_date: str,
    *,
    pro: Any = None,
    session: Optional[requests.Session] = None,
) -> Optional[Dict[str, Any]]:
    """Return a daily-cached concept/industry catalog for ``trade_date``.

    Tushare's board data is end-of-day only, so intraday we use the previous
    trading day's catalog (new boards arrive with the next trading day).
    """
    try:
        cached = db[CATALOG_COLLECTION].find_one(
            {"catalog_date": {"$lte": trade_date}},
            {"_id": 0},
            sort=[("catalog_date", -1)],
        )
        if cached and cached.get("concepts"):
            return cached
    except Exception as exc:  # noqa: BLE001
        logger.warning("[ConceptSync] catalog cache read failed: %s", exc)

    prev_date = _previous_open_day(db, trade_date)
    if not prev_date:
        logger.warning("[ConceptSync] cannot determine previous open day")
        return None
    if pro is None:
        pro = _build_pro()
    if pro is None:
        return None
    catalog = fetch_tushare_catalog(pro, prev_date)
    if not catalog:
        return None
    try:
        db[CATALOG_COLLECTION].update_one(
            {"catalog_date": catalog["catalog_date"]},
            {"$set": {**catalog, "fetched_at": datetime.now(), "source": "tushare.dc_index"}},
            upsert=True,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("[ConceptSync] catalog cache write failed: %s", exc)
    return catalog


def parse_tushare_member_rows(
    rows: Iterable[Dict[str, Any]],
    concept_codes: Set[str],
    code_to_name: Dict[str, str],
) -> List[Dict[str, str]]:
    out: List[Dict[str, str]] = []
    seen: Set[str] = set()
    for row in rows:
        raw_code = str(row.get("ts_code") or "").strip()
        code = raw_code.split(".")[0]
        if not code or code not in concept_codes or code in seen:
            continue
        seen.add(code)
        out.append({"code": code, "name": code_to_name.get(code, "")})
    return out


def fetch_tushare_stock_concepts(
    pro: Any,
    member_date: str,
    symbol: str,
    concept_codes: Set[str],
    code_to_name: Dict[str, str],
) -> Optional[List[Dict[str, str]]]:
    if pro is None:
        return None
    try:
        df = pro.dc_member(trade_date=member_date, con_code=symbol)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[ConceptSync] dc_member failed %s: %s", symbol, exc)
        return None
    rows = df.to_dict("records") if hasattr(df, "to_dict") else list(df or [])
    return parse_tushare_member_rows(rows, concept_codes, code_to_name)


def fetch_board_quotes(
    codes: Iterable[str],
    *,
    session: Optional[requests.Session] = None,
    batch_size: int = QUOTE_BATCH_SIZE,
    sleep_s: float = 1.2,
    retry_sleep_s: float = 2.5,
    attempts: int = 3,
    timeout: float = 10.0,
) -> Dict[str, Dict[str, Any]]:
    """Batch realtime board quotes via ``ulist.np/get`` (hit concepts only)."""
    sess = session or requests.Session()
    ordered = sorted({str(c) for c in codes if c})
    out: Dict[str, Dict[str, Any]] = {}
    for start in range(0, len(ordered), batch_size):
        batch = ordered[start:start + batch_size]
        params = {
            "fltt": "2",
            "invt": "2",
            "secids": ",".join(f"90.{code}" for code in batch),
            "fields": BOARD_FIELDS,
            "ut": PUSH2_UT,
            "_": int(time.time() * 1000),
        }
        payload = _get_json(
            sess, ULIST_URL, params,
            timeout=timeout, attempts=attempts, retry_sleep_s=retry_sleep_s,
        )
        data = payload.get("data") if isinstance(payload, dict) else None
        for raw in _rows(data):
            row = parse_board_row(raw)
            if row:
                out[row["code"]] = row
        if sleep_s > 0 and start + batch_size < len(ordered):
            time.sleep(sleep_s)
    return out


def _empty_board(code: str, name: str) -> Dict[str, Any]:
    return {
        "code": code,
        "name": name,
        "pct_change": 0.0,
        "net_amount": 0.0,
        "up_num": 0,
        "down_num": 0,
        "leader_name": "",
        "leader_code": "",
        "leader_pct": None,
        "quote_missing": True,
    }


def _build_pro() -> Any:
    token = os.getenv("TUSHARE_TOKEN") or getattr(get_settings(), "tushare_token", None)
    if not token:
        logger.warning("[ConceptSync] no TUSHARE_TOKEN; static catalog unavailable")
        return None
    try:
        import tushare as ts

        return ts.pro_api(token)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[ConceptSync] tushare init failed: %s", exc)
        return None


def _ensure_indexes(db: Any) -> None:
    db["concept_board_intraday"].create_index(
        [("date", ASCENDING)], unique=True, name="concept_board_date"
    )
    db["concept_stock_map"].create_index(
        [("date", ASCENDING), ("symbol", ASCENDING)], unique=True, name="concept_stock_date_symbol"
    )
    db[CATALOG_COLLECTION].create_index(
        [("catalog_date", ASCENDING)], unique=True, name="concept_catalog_date"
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
    member_sleep_s: Optional[float] = None,
    pro: Any = None,
) -> Dict[str, Any]:
    """One sync pass.  Returns counters for logging/tests.

    Static board catalog and stock membership come from Tushare (previous
    trading day); only the hit concepts' realtime quotes go to Eastmoney.
    If the quote request fails the snapshot is still written so the tree can
    degrade to limit-up / attribution signals.
    """
    date = trade_date or datetime.now().strftime("%Y%m%d")
    _ensure_indexes(db)
    sess = session or requests.Session()
    stats: Dict[str, Any] = {
        "date": date,
        "boards": 0,
        "industries": 0,
        "quotes": 0,
        "new_symbols": 0,
        "fail_symbols": 0,
        "pending_symbols": 0,
    }

    catalog = load_board_catalog(db, date, pro=pro, session=sess)
    if not catalog or not catalog.get("concepts"):
        stats["catalog_error"] = True
        return stats
    catalog_date = str(catalog.get("catalog_date") or "")
    catalog_concepts = list(catalog.get("concepts") or [])
    industries = list(catalog.get("industries") or [])
    concept_codes = {b["code"] for b in catalog_concepts}
    code_to_name = {b["code"]: b["name"] for b in catalog_concepts}
    stats["catalog_date"] = catalog_date

    limit_docs = list(
        db["daily_limit_up"].find(
            {"date": date, "status": {"$ne": "broken"}},
            {"_id": 0, "symbol": 1, "name": 1},
        )
    )
    existing = set(db["concept_stock_map"].distinct("symbol", {"date": date}))
    pending = [d for d in limit_docs if d.get("symbol") and d["symbol"] not in existing]
    stats["pending_symbols"] = len(pending)
    if member_sleep_s is None:
        member_sleep_s = 0.0 if request_sleep_s <= 0 else 0.2

    for doc in pending[:max_new_symbols]:
        symbol = str(doc["symbol"])
        concepts = fetch_tushare_stock_concepts(
            pro, catalog_date, symbol, concept_codes, code_to_name
        )
        source = "tushare.dc_member"
        if concepts is None:
            # Tushare unavailable: slist still works on the Eastmoney side.
            concepts = fetch_stock_concepts(symbol, concept_codes, session=sess)
            source = "eastmoney.push2.slist"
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
                        "member_date": catalog_date,
                        "fetched_at": datetime.now(),
                        "data_source": source,
                    }
                },
                upsert=True,
            )
        if member_sleep_s > 0:
            time.sleep(member_sleep_s)

    stock_maps = list(db["concept_stock_map"].find({"date": date}))
    hit_codes: Set[str] = set()
    for item in stock_maps:
        for concept in item.get("concepts") or []:
            code = str(concept.get("code") or "")
            if code in concept_codes:
                hit_codes.add(code)

    prev = db["concept_board_intraday"].find_one(
        {"date": date}, {"_id": 0, "boards": 1, "quotes_updated_at": 1}
    )
    prev_boards = {
        str(b.get("code")): b for b in ((prev or {}).get("boards") or []) if b.get("code")
    }

    quotes = fetch_board_quotes(
        hit_codes,
        session=sess,
        sleep_s=request_sleep_s,
        retry_sleep_s=retry_sleep_s,
    )
    stats["quotes"] = len(quotes)

    boards: List[Dict[str, Any]] = []
    for item in catalog_concepts:
        code = item["code"]
        name = item["name"]
        if code in quotes:
            boards.append({**quotes[code], "name": name})
            continue
        old = prev_boards.get(code) or {}
        if old and not old.get("quote_missing"):
            # Keep the last known quote rather than zeroing the board while
            # one ulist batch is temporarily unavailable.
            boards.append({**old, "code": code, "name": name})
        else:
            boards.append(_empty_board(code, name))

    now = datetime.now()
    quotes_updated_at = now if quotes else (prev or {}).get("quotes_updated_at")
    snapshot = {
        "date": date,
        "snapshot_at": now,
        "updated_at": now,
        "data_source": "tushare.dc_index + eastmoney.ulist",
        "catalog_date": catalog_date,
        "concept_count": len(boards),
        "industry_count": len(industries),
        "quotes_available": bool(quotes),
        "live_quote_count": len(quotes),
        "quote_concept_count": len(hit_codes),
        "quotes_updated_at": quotes_updated_at,
        "boards": boards,
        "industry_boards": industries,
    }
    db["concept_board_intraday"].update_one({"date": date}, {"$set": snapshot}, upsert=True)
    stats["boards"] = len(boards)
    stats["industries"] = len(industries)
    stats["quotes_available"] = bool(quotes)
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
        "--member-sleep",
        type=float,
        default=float(os.getenv("CONCEPT_MEMBER_SLEEP", "0.2")),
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
    pro = _build_pro()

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
                        member_sleep_s=args.member_sleep,
                        pro=pro,
                    )
                    logger.info(
                        "[ConceptSync] %s boards=%d ind=%d quotes=%d new=%d fail=%d pending=%d",
                        stats["date"], stats["boards"], stats["industries"],
                        stats.get("quotes", 0), stats["new_symbols"],
                        stats["fail_symbols"], stats["pending_symbols"],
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
        member_sleep_s=args.member_sleep,
        pro=pro,
    )
    logger.info("[ConceptSync] done %s", stats)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    main()
