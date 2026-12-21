"""Intraday A-share breadth using the EOD ``market_breadth_daily`` universe.

The EOD task derives its universe in ``build_normal_universe`` (active listing,
non-ST, non-delisted, listed for at least 250 trading days).  Realtime breadth
must use the exact same filter, otherwise the intraday number and the evening
EOD number are not comparable.  This module deliberately delegates the filter
to that shared function and only adds the intraday move tally.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence

import pandas as pd

from .breadth_signals import build_normal_universe


def _numeric_column(frame: pd.DataFrame, name: str) -> pd.Series:
    if name not in frame.columns:
        return pd.Series(float("nan"), index=frame.index, dtype=float)
    return pd.to_numeric(frame[name], errors="coerce")


def compute_realtime_breadth(
    snapshot_rows: Sequence[Dict[str, Any]],
    stock_info_rows: Sequence[Dict[str, Any]],
    trade_date: str,
    trade_cal: pd.DataFrame,
    *,
    exclude_ipo_trading_days: int = 250,
    warnings: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Compute advances/declines/unchanged for the latest intraday snapshot.

    ``snapshot_rows`` come from ``volume_price_realtime_latest`` for one
    ``(trade_date, snapshot_time)``.  The universe filter is shared with the
    EOD builder; the move classification prefers explicit ``pct_chg`` and
    falls back to ``close`` vs ``pre_close`` just like ``compute_breadth_table``.
    """
    warnings = warnings if warnings is not None else []
    total_raw = int(len(snapshot_rows))
    empty = {
        "total_raw": total_raw,
        "total_normal": 0,
        "advances": 0,
        "declines": 0,
        "unchanged": 0,
    }
    if total_raw == 0:
        warnings.append(f"实时广度: {trade_date} 无实时快照")
        return empty
    if not stock_info_rows:
        warnings.append("实时广度: stock_info 为空，无法按日频口径筛股")
        return empty

    daily = pd.DataFrame(list(snapshot_rows))
    info = pd.DataFrame(list(stock_info_rows))
    universe = build_normal_universe(
        daily,
        info,
        trade_date,
        trade_cal,
        exclude_ipo_trading_days=exclude_ipo_trading_days,
        warnings=warnings,
    )
    total_normal = int(len(universe))
    if total_normal == 0:
        return empty

    pct = _numeric_column(universe, "pct_chg")
    close = _numeric_column(universe, "close")
    pre_close = _numeric_column(universe, "pre_close")
    has_pct = pct.notna()
    advance_mask = (has_pct & (pct > 0)) | (
        ~has_pct & close.notna() & pre_close.notna() & (close > pre_close)
    )
    decline_mask = (has_pct & (pct < 0)) | (
        ~has_pct & close.notna() & pre_close.notna() & (close < pre_close)
    )
    advances = int(advance_mask.sum())
    declines = int(decline_mask.sum())
    return {
        "total_raw": total_raw,
        "total_normal": total_normal,
        "advances": advances,
        "declines": declines,
        "unchanged": total_normal - advances - declines,
    }


__all__ = ["compute_realtime_breadth"]
