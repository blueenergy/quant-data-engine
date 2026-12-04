"""Sync official CSI index valuation (PE) from csindex.com.cn.

Tushare's ``index_dailybasic`` does not cover 中证2000 (932000.CSI) and several
other CSI indices. The official CSI site exposes a daily PE series at::

    https://www.csindex.com.cn/csindex-home/perf/indexCsiDsPe?indexCode=932000

The response field is named ``peg`` by the site, but the series is the official
index PE; it is stored as ``pe`` with ``source=csindex`` so consumers can tell
it apart from Tushare-derived valuations.
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional

import requests

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from quant_data_engine.config.settings import get_settings
from quant_data_engine.repositories.market_regime_repository import MarketRegimeRepository
from quant_data_engine.utils.ingestion_job import record_ingestion_run

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

CSINDEX_PE_URL = "https://www.csindex.com.cn/csindex-home/perf/indexCsiDsPe"

# csindex query code -> quant_data ts_code
INDEX_CODE_MAP: Dict[str, str] = {
    "932000": "932000.CSI",
    "000300": "000300.SH",
    "000905": "000905.SH",
    "000852": "000852.SH",
    "000016": "000016.SH",
    "000688": "000688.SH",
    "399006": "399006.SZ",
    "399001": "399001.SZ",
    "000001": "000001.SH",
}

DEFAULT_INDICES = ["932000", "000300", "000905", "000852", "000016", "000688", "000001"]
_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0 Safari/537.36",
    "Referer": "https://www.csindex.com.cn/",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="同步中证指数官网官方 PE")
    parser.add_argument("--indices", nargs="+", default=DEFAULT_INDICES,
                        help="csindex 代码或 ts_code；默认全部已知指数")
    parser.add_argument("--start", default=None, help="起始日期 YYYYMMDD；默认全量")
    parser.add_argument("--end", default=None, help="结束日期 YYYYMMDD；默认全量")
    parser.add_argument("--dry-run", action="store_true", help="只抓取和打印统计，不写 MongoDB")
    return parser.parse_args()


def normalize_index_code(value: str) -> str:
    """Accept ``932000`` or ``932000.CSI`` and return the quant_data ts_code."""
    raw = str(value or "").strip().upper()
    if not raw:
        raise ValueError("empty index code")
    if raw in INDEX_CODE_MAP:
        return INDEX_CODE_MAP[raw]
    if raw in INDEX_CODE_MAP.values():
        return raw
    if "." in raw:
        # Already a ts_code; keep it but only if the query part is known.
        query = raw.split(".", 1)[0]
        if query in INDEX_CODE_MAP:
            return INDEX_CODE_MAP[query]
        raise ValueError(f"unknown index code: {value}")
    raise ValueError(f"unknown index code: {value}")


def query_code(ts_code: str) -> str:
    """Return the csindex ``indexCode`` (without exchange suffix)."""
    return ts_code.split(".", 1)[0]


def parse_payload(payload: Any, *, start: Optional[str] = None, end: Optional[str] = None) -> List[dict]:
    """Convert a csindex response into {trade_date, pe} rows."""
    if not isinstance(payload, dict):
        return []
    data = payload.get("data")
    if not isinstance(data, list):
        return []
    rows: List[dict] = []
    for raw in data:
        if not isinstance(raw, dict):
            continue
        trade_date = str(raw.get("tradeDate") or "").replace("-", "")
        if len(trade_date) != 8 or not trade_date.isdigit():
            continue
        if start and trade_date < start:
            continue
        if end and trade_date > end:
            continue
        value = raw.get("peg")
        try:
            pe = float(value) if value is not None else None
        except (TypeError, ValueError):
            pe = None
        if pe is None:
            continue
        rows.append({"trade_date": trade_date, "pe": pe})
    # The endpoint returns one row per date; de-duplicate defensively.
    return list({row["trade_date"]: row for row in rows}.values())


def fetch_index_pe(ts_code: str, *, start: Optional[str] = None, end: Optional[str] = None,
                   timeout: int = 30) -> List[dict]:
    params = {"indexCode": query_code(ts_code)}
    resp = requests.get(CSINDEX_PE_URL, params=params, headers=_HEADERS, timeout=timeout)
    resp.raise_for_status()
    payload = resp.json()
    if not payload.get("success"):
        raise RuntimeError(f"csindex error for {ts_code}: {payload.get('msg')}")
    return parse_payload(payload, start=start, end=end)


def _resolve_indices(values: Iterable[str]) -> Dict[str, str]:
    resolved: Dict[str, str] = {}
    for value in values:
        ts_code = normalize_index_code(value)
        resolved[ts_code] = query_code(ts_code)
    return resolved


def run(args: argparse.Namespace) -> dict:
    settings = get_settings()
    repo = MarketRegimeRepository(settings.mongo_uri, settings.data_db)
    start = args.start.replace("-", "") if args.start else None
    end = args.end.replace("-", "") if args.end else None
    indices = _resolve_indices(args.indices)
    fetched = 0
    written = 0

    for ts_code, index_code in indices.items():
        try:
            rows = fetch_index_pe(ts_code, start=start, end=end)
        except Exception as exc:
            logger.warning("skip %s (%s): %s", ts_code, index_code, exc)
            continue
        logger.info("csindex PE %s rows=%d span=%s..%s", ts_code, len(rows),
                    min((r["trade_date"] for r in rows), default="-"),
                    max((r["trade_date"] for r in rows), default="-"))
        fetched += len(rows)
        if args.dry_run:
            continue
        payload = [
            {
                "index_code": ts_code,
                "trade_date": row["trade_date"],
                "pe": row["pe"],
                "source": "csindex",
                "source_field": "peg",
            }
            for row in rows
        ]
        written += repo.upsert_csindex_pe(payload)

    return {"fetched": fetched, "written": written, "start": start, "end": end}


def main() -> None:
    args = parse_args()
    settings = get_settings()
    try:
        summary = run(args)
        logger.info("run_index_csindex_pe_sync complete: %s", summary)
        if not args.dry_run:
            record_ingestion_run(
                settings,
                job_type="index_csindex_pe",
                date_str=summary["end"] or datetime.today().strftime("%Y%m%d"),
                status="complete",
                records_changed=summary["written"],
                start_date=summary["start"],
                end_date=summary["end"],
            )
    except Exception as exc:
        logger.error("run_index_csindex_pe_sync failed: %s", exc)
        if not args.dry_run:
            record_ingestion_run(settings, "index_csindex_pe",
                                 args.end or datetime.today().strftime("%Y%m%d"),
                                 status="failed", error=str(exc))
        raise SystemExit(1)


if __name__ == "__main__":
    main()
