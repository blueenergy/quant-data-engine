#!/usr/bin/env python
"""Standalone realtime bridge (miniQMT xtdata or Big QMT ZMQ RPC).

Run on Windows. Supports:
- ``miniqmt``: local xtquant ``get_full_tick`` (legacy)
- ``bigqmt_rpc``: dual QMT instance quote terminal over ZMQ RPC

Not started by quant-data-engine Docker/cron.
"""
from __future__ import annotations

import argparse
from dataclasses import replace
import logging
from pathlib import Path
import sys

from pymongo import MongoClient

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
HERE = Path(__file__).resolve().parent
for _path in (str(SRC), str(HERE)):
    if _path not in sys.path:
        sys.path.insert(0, _path)

if sys.platform == "win32":
    # Windows-native run next to QMT has no pytdx/zmq; skip the package
    # re-export wall in quant_data_engine/__init__.py.
    from _win_light_import import install as _install_light_import

    _install_light_import(SRC)

from quant_data_engine.bridges.bigqmt import (  # noqa: E402
    QUOTE_RPC_TRANSPORTS,
    BigQmtRpcKlineSource,
    BigQmtRpcTickSource,
    create_quote_rpc_client,
    default_zmq_address,
    make_trading_day_checker,
)
from quant_data_engine.bridges.miniqmt import (  # noqa: E402
    BridgeConfig,
    BridgeRunner,
    MiniQMTTickSource,
    SymbolUniverse,
)
from quant_data_engine.bridges.miniqmt.constants import (  # noqa: E402
    MINUTE_BAR_SOURCE_QMT_1M,
    MINUTE_BAR_SOURCE_TICK,
    SINK_MINUTE_BARS,
    SINK_REALTIME_DAILY_K,
    TICK_SOURCE_BIGQMT_RPC,
    TICK_SOURCE_MINIQMT,
)
from quant_data_engine.bridges.miniqmt.factory import create_sinks, daily_k_source_mode  # noqa: E402
from quant_data_engine.config.settings import get_settings  # noqa: E402
from quant_data_engine.repositories.minute_repository import MinuteRepository  # noqa: E402
from quant_data_engine.repositories.stock_repository import StockRepository  # noqa: E402


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run standalone realtime bridge (miniQMT or Big QMT RPC)")
    parser.set_defaults(
        config=None,
        once=False,
        loop=False,
        auto=None,
        ignore_session=None,
        universe_mode=None,
        shadow_mode=False,
        require_listed_from_db=False,
    )
    parser.add_argument("--config", help="Path to JSON config file")
    parser.add_argument("--once", action="store_true", help="Run one snapshot and exit")
    parser.add_argument("--loop", action="store_true", help="Run continuously")
    parser.add_argument(
        "--tick-source",
        choices=[TICK_SOURCE_MINIQMT, TICK_SOURCE_BIGQMT_RPC],
        help="miniqmt=local xtquant; bigqmt_rpc=quote instance ZMQ RPC",
    )
    parser.add_argument(
        "--minute-bar-source",
        choices=[MINUTE_BAR_SOURCE_TICK, MINUTE_BAR_SOURCE_QMT_1M],
        help="tick=path A lastPrice agg; qmt_1m=path B get_market_data_ex 1m",
    )
    parser.add_argument("--kline-count", type=int, help="Path B get_market_data_ex count (default 241)")
    parser.add_argument(
        "--quote-rpc-address",
        help="ZMQ connect address for quote instance, e.g. tcp://127.0.0.1:15626",
    )
    parser.add_argument(
        "--quote-account-id",
        help="Quote terminal account id (used to derive default ZMQ port when address omitted)",
    )
    parser.add_argument(
        "--quote-rpc-transport",
        choices=list(QUOTE_RPC_TRANSPORTS),
        help="zmq=connect to the strategy (default); file=read/write its mailbox "
        "(zero sockets, for a QMT client that enforces the illegal-IP policy)",
    )
    parser.add_argument(
        "--quote-rpc-file-mailbox",
        help="quote_rpc_transport=file: THIS process's mailbox directory, e.g. "
        "/app/bqbox/dayk. Must be a subdirectory of the QMT-side mailbox root and "
        "unique per bridge process.",
    )
    parser.add_argument(
        "--quote-rpc-shm-tag",
        help="quote_rpc_transport=shm: shared-memory gateway tag, e.g. QMTQ_GS_ "
        "(Windows-native process in the QMT logon session only)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Shadow mode for minute-bars: compute the same records but write them "
        "to minute_bars_shadow instead of minute_bars, and skip job-status writes",
    )
    parser.add_argument("--quote-rpc-timeout", type=float, help="Per-batch RPC timeout seconds")
    parser.add_argument(
        "--shadow",
        dest="shadow_mode",
        action="store_true",
        help="Shadow mode: write to bigqmt_shadow_snapshots only, not volume_price",
    )
    parser.add_argument("--mongo-uri", help="Primary MongoDB URI override")
    parser.add_argument(
        "--sync-uri",
        help=(
            "Optional secondary MongoDB URI for mirror writes. Mirrors volume_price and "
            "volume_price_realtime_latest data, and also mirrors this task's job_status/"
            "pipeline_tasks freshness/health to the same cluster (overriding JOB_STATUS_SYNC_URI)."
        ),
    )
    parser.add_argument(
        "--universe",
        dest="universe_mode",
        choices=["targeted", "full_market"],
        help="targeted = watchlist/plan pool; full_market = listed A-shares (Tushare rt_k replacement)",
    )
    parser.add_argument("--symbols", nargs="*", help="Manual symbol override, e.g. 000001.SZ 600000.SH")
    parser.add_argument("--auto", action="store_true", help="Resolve symbols from configured database universe")
    parser.add_argument("--manual", dest="auto", action="store_false", help="Use only --symbols")
    parser.add_argument(
        "--sinks",
        help="Comma-separated sinks: realtime-daily-k, minute-bars (minute-bars requires targeted universe)",
    )
    parser.add_argument("--poll-interval", type=float, help="Tick polling interval seconds")
    parser.add_argument(
        "--daily-k-interval",
        type=float,
        help="Realtime daily-K write interval seconds (full_market default 60; lower later if the host keeps up)",
    )
    parser.add_argument("--poll-batch-size", type=int, help="get_full_tick batch size; 0 = all symbols at once")
    parser.add_argument("--refresh", type=int, help="Universe refresh interval seconds, 0 disables refresh")
    parser.add_argument("--ignore-session", action="store_true", help="Run outside CN stock trading session")
    parser.add_argument("--respect-session", dest="ignore_session", action="store_false")
    parser.add_argument("--include-watchlists", dest="include_watchlists", action="store_true", default=None)
    parser.add_argument("--no-include-watchlists", dest="include_watchlists", action="store_false")
    parser.add_argument(
        "--include-watchlist-strategies",
        dest="include_watchlist_strategies",
        action="store_true",
        default=None,
    )
    parser.add_argument(
        "--no-include-watchlist-strategies",
        dest="include_watchlist_strategies",
        action="store_false",
    )
    parser.add_argument("--include-portfolio-plans", dest="include_portfolio_plans", action="store_true", default=None)
    parser.add_argument("--no-include-portfolio-plans", dest="include_portfolio_plans", action="store_false")
    parser.add_argument("--include-paper-positions", dest="include_paper_positions", action="store_true", default=None)
    parser.add_argument("--no-include-paper-positions", dest="include_paper_positions", action="store_false")
    parser.add_argument("--plan-statuses", help="Comma-separated portfolio plan statuses to include")
    parser.add_argument("--warmup-seconds", type=float, help="Sleep after initial miniQMT subscription")
    parser.add_argument(
        "--require-listed-from-db",
        dest="require_listed_from_db",
        action="store_true",
        help="Fail when stock_info is empty (recommended for bigqmt_rpc full_market)",
    )
    parser.add_argument(
        "--market-insight-trigger-url",
        help="quant-api URL for 火眼金睛; Windows+WSL typically http://127.0.0.1:3001/api/market-insights/generate-internal",
    )
    parser.add_argument(
        "--market-insight-trigger-key",
        help="Shared secret for X-Hermes-Quant-Key (same as quant-api HERMES_QUANT_INTERNAL_KEY)",
    )
    parser.add_argument("--market-insight-trigger-timeout-sec", type=float, help="Market insight HTTP timeout")
    parser.add_argument(
        "--intraday-t0-trigger-url",
        help="quant-api URL for T+0; Windows+WSL typically http://127.0.0.1:3001/api/intraday-t0/signals/generate-all",
    )
    parser.add_argument("--intraday-t0-trigger-key", help="Shared secret for T+0 trigger; defaults to insight key/env")
    parser.add_argument("--intraday-t0-trigger-timeout-sec", type=float, help="T+0 HTTP timeout")
    parser.add_argument("--log-level", default="INFO", help="Python logging level")
    return parser.parse_args()


def load_config(args: argparse.Namespace) -> BridgeConfig:
    config = BridgeConfig.from_json(args.config) if args.config else BridgeConfig()
    return config.merge_cli(args)


def _resolve_quote_rpc_address(config: BridgeConfig) -> str:
    """The ZMQ address, or "" under the file transport (which has no address).

    Whether the empty case is legal is config.validate()'s call, and what a given
    transport needs is the client factory's -- this only derives.
    """
    if config.quote_rpc_address:
        return config.quote_rpc_address
    if config.quote_account_id:
        return default_zmq_address(config.quote_account_id)
    return ""


def _describe_quote_rpc(config: BridgeConfig) -> str:
    transport = config.quote_rpc_transport.strip().lower()
    if transport == "file":
        return "file %s" % (config.quote_rpc_file_mailbox or "(no mailbox)")
    if transport == "shm":
        return "shm %s" % (config.quote_rpc_shm_tag or "(no tag)")
    return "zmq %s" % (_resolve_quote_rpc_address(config) or "(no address)")


def _build_quote_rpc_client(config: BridgeConfig):
    return create_quote_rpc_client(
        transport=config.quote_rpc_transport,
        connect_address=_resolve_quote_rpc_address(config),
        account_id=config.quote_account_id or "",
        file_mailbox=config.quote_rpc_file_mailbox or "",
        shm_tag=config.quote_rpc_shm_tag or "",
    )


def _build_tick_source(config: BridgeConfig, symbols: list[str]):
    if config.tick_source == TICK_SOURCE_BIGQMT_RPC and config.minute_bar_source == MINUTE_BAR_SOURCE_QMT_1M:
        return BigQmtRpcKlineSource(
            symbols,
            rpc_client=_build_quote_rpc_client(config),
            account_id=config.quote_account_id or "",
            poll_batch_size=config.poll_batch_size,
            rpc_timeout_seconds=config.quote_rpc_timeout_sec,
            count=config.kline_count,
        )
    if config.tick_source == TICK_SOURCE_BIGQMT_RPC:
        return BigQmtRpcTickSource(
            symbols,
            rpc_client=_build_quote_rpc_client(config),
            account_id=config.quote_account_id or "",
            poll_batch_size=config.poll_batch_size,
            rpc_timeout_seconds=config.quote_rpc_timeout_sec,
        )
    return MiniQMTTickSource(
        symbols,
        warmup_seconds=config.warmup_seconds,
        poll_batch_size=config.poll_batch_size,
    )


def main() -> None:
    args = parse_args()
    logging.basicConfig(
        level=getattr(logging, str(args.log_level).upper(), logging.INFO),
        format="%(asctime)s [realtime_bridge] %(levelname)s %(message)s",
    )
    config = load_config(args)
    if config.tick_source == TICK_SOURCE_BIGQMT_RPC and config.universe.is_full_market:
        if not config.require_listed_from_db:
            config = replace(config, require_listed_from_db=True)
    settings = config.overlay_settings(get_settings())
    mongo_uri = settings.mongo_uri
    full_market = config.universe.is_full_market
    source_mode = daily_k_source_mode(config, full_market=full_market)
    if full_market:
        settings = replace(settings, realtime_daily_k_source_mode=source_mode)
        logging.info(
            "full-market mode: tick_source=%s poll_interval=%.1fs daily_k_interval=%.1fs "
            "refresh=%ds poll_batch_size=%s shadow=%s",
            config.tick_source,
            config.poll_interval,
            config.daily_k_interval,
            config.refresh,
            config.poll_batch_size or "all",
            config.shadow_mode,
        )
        if config.tick_source == TICK_SOURCE_BIGQMT_RPC:
            logging.info("quote RPC: %s", _describe_quote_rpc(config))
        logging.info(
            "full-market triggers: insight=%s t0=%s",
            settings.market_insight_trigger_url or "(unset)",
            settings.intraday_t0_trigger_url or "(unset)",
        )
    elif SINK_MINUTE_BARS in config.sinks:
        logging.info(
            "watchlist minute-bars: tick_source=%s minute_bar_source=%s poll_interval=%.1fs write_interval=%.1fs "
            "refresh=%ds poll_batch_size=%s sinks=%s",
            config.tick_source,
            config.minute_bar_source,
            config.poll_interval,
            config.daily_k_interval,
            config.refresh,
            config.poll_batch_size or "all",
            ",".join(config.sinks),
        )
        if config.tick_source == TICK_SOURCE_BIGQMT_RPC:
            logging.info("quote RPC: %s", _describe_quote_rpc(config))

    client = MongoClient(mongo_uri)
    try:
        trading_db_name = getattr(settings, "trading_db", "quant_trading")
        data_db = client[settings.data_db]
        universe = SymbolUniverse(
            finance_db=client[settings.mongo_db],
            trading_db=client[trading_db_name],
            data_db=data_db,
            config=config.universe,
            require_listed_from_db=config.require_listed_from_db,
        )
        if SINK_MINUTE_BARS in config.sinks and args.dry_run:
            if set(config.sinks) != {SINK_MINUTE_BARS}:
                raise ValueError("--dry-run is only supported for the minute-bars sink")
            logging.info(
                "dry-run: minute-bars writes go to %s.minute_bars_shadow; "
                "production minute_bars and job status are untouched",
                settings.data_db,
            )
        stock_repo = None
        minute_repo = None
        if SINK_REALTIME_DAILY_K in config.sinks:
            stock_repo = StockRepository(
                mongo_uri,
                settings.data_db,
                realtime_db_name=settings.realtime_db,
                sync_uri=config.sync_uri,
            )
        if SINK_MINUTE_BARS in config.sinks:
            minute_repo = MinuteRepository(
                mongo_uri,
                settings.data_db,
                collection="minute_bars_shadow" if args.dry_run else "minute_bars",
                sync_uri=None if args.dry_run else config.sync_uri,
            )
        source = _build_tick_source(config, [])
        sinks = create_sinks(
            config,
            stock_repo=stock_repo,
            minute_repo=minute_repo,
            settings=None if args.dry_run else settings,
            universe=universe,
            shadow_db=client[settings.realtime_db] if config.shadow_mode else None,
        )
        trading_day_checker = None
        if config.tick_source == TICK_SOURCE_BIGQMT_RPC:
            trading_day_checker = make_trading_day_checker(data_db)
        runner = BridgeRunner(
            config=config,
            universe=universe,
            source=source,
            sinks=sinks,
            trading_day_checker=trading_day_checker,
        )
        runner.run()
    finally:
        client.close()


if __name__ == "__main__":
    main()
