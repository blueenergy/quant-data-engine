"""Daily macro fear/greed composite from ``global_market_daily``.

Inputs (already collected by ``run_global_market_daily_sync``):
  - ``^VIX``  CBOE S&P 500 implied volatility
  - ``^OVX``  CBOE crude-oil ETF implied volatility
  - ``^GVZ``  CBOE gold ETF implied volatility
  - ``^TNX``  US 10-year Treasury yield (CBOE index)

Output: ``quant_data.macro_fear_index_daily``, one document per as-of date::

    {
      "_id": "20261203",
      "date": "20261203",
      "fear_score": 62.4,          # 0 = calm/greed, 100 = extreme fear
      "greed_score": 37.6,         # 100 - fear_score
      "mood": "恐惧",               # CNN-style band on greed_score
      "components": {
        "^VIX": {"value": 18.46, "percentile": 63.0, "weight": 0.4, "contribution": 25.2},
        ...
      },
      "risk_transmission": "OVX 高位但 VIX 未同步，风险仍集中在能源端",
      "updated_at": ISODate,
    }

Design notes:
  - Percentile ranks are trailing 252-observation ranks ending at the as-of
    date.  A high percentile for any component means more fear; for ``^TNX``
    this treats high yields as a tightening headwind (A-share context), not as
    the lecture's fixed 3.8/4.8 bands.
  - Missing components are dropped and remaining weights renormalized; ``^VIX``
    is required because it is the anchor.
  - This is a **context indicator**, not a trading signal.  The dashboard and
    MCP tool must say so.

Usage::

    python -m quant_data_engine.tasks.run_macro_fear_index
    python -m quant_data_engine.tasks.run_macro_fear_index --backfill-days 60
    python -m quant_data_engine.tasks.run_macro_fear_index --date 20261203
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from pymongo import MongoClient

from quant_data_engine.config.settings import get_settings
from quant_data_engine.utils.ingestion_job import record_ingestion_run

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

JOB = "macro_fear_index"
COLLECTION = "macro_fear_index_daily"
SOURCE = "global_market_daily"

# Weights sum to 1.0; missing components are renormalized.
WEIGHTS: Dict[str, float] = {
    "^VIX": 0.40,
    "^OVX": 0.20,
    "^GVZ": 0.20,
    "^TNX": 0.20,
}
REQUIRED_SYMBOL = "^VIX"
DEFAULT_WINDOW = 252


def _num(value: Any) -> Optional[float]:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if out == out else None  # reject NaN


def load_series(coll, symbol: str, end_date: str, window: int) -> List[tuple[str, float]]:
    """Return the last ``window`` (date, close) pairs with date <= end_date."""
    rows = list(
        coll.find(
            {"symbol": symbol, "date": {"$lte": end_date}, "close": {"$ne": None}},
            {"_id": 0, "date": 1, "close": 1},
        )
        .sort("date", -1)
        .limit(window)
    )
    pairs = [(str(r["date"]), _num(r.get("close"))) for r in rows]
    pairs = [(d, v) for d, v in pairs if v is not None]
    pairs.sort(key=lambda x: x[0])
    return pairs


def percentile_rank(values: List[float], value: float) -> Optional[float]:
    """Percent of observations <= value (0-100)."""
    if not values:
        return None
    return sum(1 for v in values if v <= value) / len(values) * 100.0


def _mood_from_greed(greed: float) -> str:
    """CNN-style five-band mapping on the greed score.

    The previous ``<50`` / ``<=50`` pair made "中性" a single point at exactly
    fifty; 45–55 is the intended neutral band.
    """
    if greed < 25:
        return "极度恐惧"
    if greed < 45:
        return "恐惧"
    if greed <= 55:
        return "中性"
    if greed < 75:
        return "贪婪"
    return "极度贪婪"


def compute_for_date(coll, date: str, window: int = DEFAULT_WINDOW) -> Optional[Dict[str, Any]]:
    """Compute one as-of document. Returns None when ^VIX has no data."""
    components: Dict[str, Dict[str, Any]] = {}
    for symbol, weight in WEIGHTS.items():
        pairs = load_series(coll, symbol, date, window)
        if not pairs:
            continue
        # The as-of date must exist for this symbol; otherwise the latest
        # available close would silently be an older value.
        if pairs[-1][0] != date:
            continue
        values = [v for _, v in pairs]
        latest = values[-1]
        pct = percentile_rank(values, latest)
        if pct is None:
            continue
        components[symbol] = {
            "value": round(latest, 4),
            "percentile": round(pct, 2),
            "weight": weight,
        }

    if REQUIRED_SYMBOL not in components:
        return None

    used_weight = sum(c["weight"] for c in components.values())
    if used_weight <= 0:
        return None
    # Renormalize so missing components do not drag the score toward zero.
    for c in components.values():
        c["weight"] = round(c["weight"] / used_weight, 4)
        c["contribution"] = round(c["percentile"] * c["weight"], 2)

    fear = sum(c["contribution"] for c in components.values())
    fear = max(0.0, min(100.0, fear))
    greed = round(100.0 - fear, 2)

    vix_pct = components.get("^VIX", {}).get("percentile")
    ovx_pct = components.get("^OVX", {}).get("percentile")
    if ovx_pct is not None and vix_pct is not None:
        if ovx_pct >= 80 and vix_pct >= 70:
            transmission = "OVX 与 VIX 同步共振向上，风险可能已向广义市场传导"
        elif ovx_pct >= 80:
            transmission = "OVX 高位但 VIX 未同步，风险仍集中在能源端"
        elif vix_pct >= 80:
            transmission = "VIX 高位，广义风险偏好收缩"
        else:
            transmission = "无明显共振"
    else:
        transmission = "OVX 或 VIX 数据缺失，无法判断风险传导"

    return {
        "_id": date,
        "date": date,
        "fear_score": round(fear, 2),
        "greed_score": greed,
        "mood": _mood_from_greed(greed),
        "components": components,
        "risk_transmission": transmission,
        "window": window,
        "source": SOURCE,
        "signal_note": "0=平静/贪婪，100=极度恐慌；仅作环境背景，非买卖信号",
        "updated_at": datetime.now(timezone.utc),
    }


def _vix_dates(coll, limit: int) -> List[str]:
    rows = list(
        coll.find({"symbol": REQUIRED_SYMBOL}, {"_id": 0, "date": 1})
        .sort("date", -1)
        .limit(max(1, limit))
    )
    return sorted({str(r["date"]) for r in rows if r.get("date")})


def main() -> int:
    p = argparse.ArgumentParser(description="Macro fear/greed composite from global_market_daily")
    p.add_argument("--date", help="As-of date YYYYMMDD (default: latest ^VIX date)")
    p.add_argument(
        "--backfill-days",
        type=int,
        default=0,
        help="Also compute the last N ^VIX observations (default 0: latest only)",
    )
    p.add_argument("--window", type=int, default=DEFAULT_WINDOW, help="Trailing observations (default 252)")
    p.add_argument("--dry-run", action="store_true", help="Compute but do not write")
    args = p.parse_args()

    settings = get_settings()
    client = MongoClient(settings.mongo_uri)
    data_db = client[settings.data_db]
    source = data_db[SOURCE]
    out = data_db[COLLECTION]

    if args.date:
        dates = [args.date]
    else:
        dates = _vix_dates(source, max(1, args.backfill_days or 1))
    if not dates:
        logger.error("no ^VIX dates found in %s", SOURCE)
        return 1

    written = 0
    skipped = 0
    for date in dates:
        doc = compute_for_date(source, date, window=args.window)
        if doc is None:
            logger.warning("skip %s: missing ^VIX data", date)
            skipped += 1
            continue
        if args.dry_run:
            logger.info("[dry-run] %s fear=%.2f greed=%.2f mood=%s",
                        date, doc["fear_score"], doc["greed_score"], doc["mood"])
        else:
            out.replace_one({"_id": date}, doc, upsert=True)
        written += 1

    logger.info("macro fear index: written=%d skipped=%d window=%d", written, skipped, args.window)
    if not args.dry_run:
        try:
            record_ingestion_run(settings, JOB, dates[-1], records_changed=written)
        except Exception as exc:  # job_status must not fail the data write
            logger.warning("record_ingestion_run failed: %s", exc)
    return 0 if written else 1


if __name__ == "__main__":
    raise SystemExit(main())
