#!/usr/bin/env python
"""Windows-side collector for QMT shared-memory gateway endpoints.

The QMT gateway models (trade: QMTEV|, quote: QMTQ|) print a heartbeat line
into the terminal's ``XtClient_FormulaOutput_<yyyymmdd>.log`` every ~60s.  This
collector reads those logs (never touches the single-slot shared-memory
channel while clients may be running) and upserts one row per shm endpoint
into ``finance.qmt_endpoint_status``:

    gateway_ok / model_ok / map_ok / orders_enabled / last_hb_at /
    hb_age_seconds / enabled / detail

The admin API joins this collection onto ``qmt_clients``, and
``quant-infrastructure/host/trader_reconciler.py`` alerts on rows whose
``gateway_ok`` is not True.  Alert bookkeeping fields (``last_alert_at`` /
``last_alert_reason``) are owned by the reconciler and preserved here.

Endpoints come from ``finance.qmt_clients`` assigned to this host's node
(``transport == "shm"``, ``node_id == local node_id``, with a ``tag_prefix``,
``log_dir`` and ``model_name``).  Rows in ``finance.qmt_endpoint_status`` are
keyed by ``(node_id, tag_prefix)`` so several Windows nodes can share one
central Mongo without overwriting each other's endpoint health.

Node config is ``config.qmt_node.local.json`` next to the repo root or in the
sibling quantTrader checkout (same file used by qmt_shm_supervisor).  The
collector also refreshes ``collector_seen_at`` on ``finance.qmt_nodes``.
HTTPS transport is reserved for the WAN phase and not implemented.

Usage (Windows python, from anywhere):
    python scripts\\qmt_endpoint_monitor.py           # serve forever (60s loop)
    python scripts\\qmt_endpoint_monitor.py --once    # one collection cycle
"""
from __future__ import annotations

import argparse
import ctypes
import glob
import json
import logging
import logging.handlers
import os
import re
import socket
import sys
import time
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
ENV_FILE = os.path.join(HERE, "win_env.local.json")
LOG_DIR = os.path.join(ROOT, "logs")
MUTEX_NAME = "Local\\QuantDataEngineQmtEndpointMonitor"

COLLECT_SECONDS = 60.0
HB_STALE_SECONDS = 150.0   # gateway prints hb every ~60s; >150s => down/hung
HB_SCAN_LINES = 500        # 往回扫多少行找心跳（够覆盖几分钟的交错输出）
READ_CHUNK_BYTES = 256 * 1024
MAX_LOG_FILES = 3          # today + up to 2 previous days

TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})")
# reqid 里带模型文件名：0D:\...\python\交易网关.py_0003008 -> 交易网关.py
MODEL_FILE_RE = re.compile(r"python[\\/]([^\\/]+?\.py)(?:_|$)")
MARKER_BY_TAG = {"QMTQ_": "QMTQ|"}
DEFAULT_MARKER = "QMTEV|"
NODE_CONFIG_FILENAME = "config.qmt_node.local.json"
TRANSPORT_MONGO = "mongo"
TRANSPORT_HTTPS = "https"

log = logging.getLogger("qmt_endpoint_monitor")


def setup_logging() -> None:
    os.makedirs(LOG_DIR, exist_ok=True)
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    handler = logging.handlers.RotatingFileHandler(
        os.path.join(LOG_DIR, "qmt_endpoint_monitor.log"),
        maxBytes=2 * 1024 * 1024, backupCount=3, encoding="utf-8",
    )
    handler.setFormatter(fmt)
    log.addHandler(handler)
    log.propagate = False
    if sys.stdout is not None and getattr(sys.stdout, "isatty", lambda: False)():
        stream = logging.StreamHandler(sys.stdout)
        stream.setFormatter(fmt)
        log.addHandler(stream)


def load_win_env() -> dict:
    if not os.path.exists(ENV_FILE):
        return {}
    try:
        with open(ENV_FILE, "r", encoding="utf-8") as handle:
            data = json.load(handle)
        return data if isinstance(data, dict) else {}
    except Exception as exc:  # noqa: BLE001
        log.warning("win_env read failed: %s", exc)
        return {}


class NodeConfigError(RuntimeError):
    """Local node config is missing or invalid."""


class NodeTransportNotImplemented(NotImplementedError):
    """Reserved WAN transport was selected before it is implemented."""


def _opt_str(value) -> str:
    return str(value or "").strip()


def _normalize_transport(raw) -> str:
    text = _opt_str(raw).lower() or TRANSPORT_MONGO
    if text in ("mongo", "mongodb", "db"):
        return TRANSPORT_MONGO
    if text in ("https", "http", "api"):
        return TRANSPORT_HTTPS
    raise NodeConfigError("unsupported node transport: %s (use mongo or https)" % text)


def load_node_config(repo_root: str = ROOT, env: dict | None = None) -> dict:
    """Load this Windows host's node config (same file as the supervisor)."""
    env = dict(env or {})
    parent = os.path.dirname(os.path.abspath(repo_root))
    candidates = []
    configured = _opt_str(env.get("QMT_NODE_CONFIG"))
    if configured:
        candidates.append(configured)
    candidates.extend(
        [
            os.path.join(repo_root, NODE_CONFIG_FILENAME),
            os.path.join(parent, "quantTrader", NODE_CONFIG_FILENAME),
            os.path.join(parent, NODE_CONFIG_FILENAME),
        ]
    )
    raw = {}
    source = None
    for path in candidates:
        if path and os.path.isfile(path):
            try:
                with open(path, "r", encoding="utf-8") as handle:
                    data = json.load(handle)
            except Exception as exc:  # noqa: BLE001
                raise NodeConfigError("cannot read node config %s: %s" % (path, exc)) from exc
            if not isinstance(data, dict):
                raise NodeConfigError("node config %s must be a JSON object" % path)
            raw = data
            source = path
            break

    node_id = _opt_str(raw.get("node_id") or env.get("QMT_NODE_ID"))
    if not node_id:
        raise NodeConfigError(
            "node_id missing: create %s or set QMT_NODE_ID"
            % os.path.join(repo_root, NODE_CONFIG_FILENAME)
        )
    mongo_uri = _opt_str(
        raw.get("mongo_uri") or env.get("MONGO_URI") or env.get("QUANT_TRADER_MONGO_URI")
    )
    return {
        "node_id": node_id,
        "transport": _normalize_transport(raw.get("transport") or env.get("QMT_NODE_TRANSPORT")),
        "mongo_uri": mongo_uri,
        "mongo_db": _opt_str(raw.get("mongo_db")) or "finance",
        "source": source,
    }


class MongoEndpointBackend:
    """Direct Mongo transport for a LAN Windows node."""

    transport = TRANSPORT_MONGO

    def __init__(self, client, node_id: str, db_name: str = "finance"):
        self._client = client
        self.node_id = node_id
        self._finance = client[db_name]

    def list_endpoints(self) -> list:
        return list(
            self._finance["qmt_clients"].find(
                {
                    "transport": "shm",
                    "tag_prefix": {"$nin": [None, ""]},
                    "node_id": self.node_id,
                }
            )
        )

    def upsert_status(self, status: dict) -> None:
        doc = {**status, "node_id": self.node_id}
        self._finance["qmt_endpoint_status"].update_one(
            {"node_id": self.node_id, "tag_prefix": doc["tag_prefix"]},
            {
                "$set": doc,
                "$setOnInsert": {"created_at": datetime.now(timezone.utc)},
            },
            upsert=True,
        )

    def heartbeat_collector(self, payload: dict) -> None:
        now = datetime.now(timezone.utc)
        self._finance["qmt_nodes"].update_one(
            {"node_id": self.node_id},
            {
                "$set": {**payload, "node_id": self.node_id, "updated_at": now},
                "$setOnInsert": {"created_at": now},
            },
            upsert=True,
        )


class HttpEndpointBackend:
    """Reserved WAN transport (HTTPS API + per-node token). Not implemented."""

    transport = TRANSPORT_HTTPS

    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.node_id = cfg.get("node_id")

    def _reserved(self):
        raise NodeTransportNotImplemented(
            "node transport=https (WAN API) is reserved for a later phase; "
            "use transport=mongo on the LAN for now"
        )

    def list_endpoints(self) -> list:
        self._reserved()

    def upsert_status(self, status: dict) -> None:
        self._reserved()

    def heartbeat_collector(self, payload: dict) -> None:
        self._reserved()


def create_endpoint_backend(cfg: dict, client=None):
    transport = _normalize_transport(cfg.get("transport"))
    if transport == TRANSPORT_HTTPS:
        return HttpEndpointBackend({**cfg, "transport": transport})
    if client is None:
        uri = _opt_str(cfg.get("mongo_uri"))
        if not uri:
            raise NodeConfigError("mongo_uri missing for transport=mongo")
        from pymongo import MongoClient

        client = MongoClient(uri, serverSelectionTimeoutMS=5000, connectTimeoutMS=5000)
    return MongoEndpointBackend(client, cfg["node_id"], cfg.get("mongo_db") or "finance")


def acquire_single_instance(mutex_name: str):
    if sys.platform != "win32":
        return object()
    kernel32 = ctypes.windll.kernel32
    handle = kernel32.CreateMutexW(None, False, mutex_name)
    if not handle:
        raise RuntimeError("CreateMutex failed")
    if kernel32.GetLastError() == 183:  # ERROR_ALREADY_EXISTS
        kernel32.CloseHandle(handle)
        raise RuntimeError("another collector with mutex %s is already running" % mutex_name)
    return handle


def _marker_for(tag_prefix: str, endpoint_kind: str) -> str:
    if endpoint_kind == "quote_gateway" or str(tag_prefix).startswith("QMTQ_"):
        return "QMTQ|"
    for prefix, marker in MARKER_BY_TAG.items():
        if str(tag_prefix).startswith(prefix):
            return marker
    return DEFAULT_MARKER


def _reverse_lines(path: str, chunk_bytes: int = READ_CHUNK_BYTES):
    """Yield complete lines from the end of a file without reading it all."""
    try:
        size = os.path.getsize(path)
    except OSError:
        return
    pos = size
    remainder = b""
    with open(path, "rb") as handle:
        while pos > 0:
            step = min(chunk_bytes, pos)
            pos -= step
            handle.seek(pos)
            data = handle.read(step) + remainder
            lines = data.split(b"\n")
            remainder = lines[0]
            for line in reversed(lines[1:]):
                yield line
    if remainder:
        yield remainder


def _parse_hb_line(line: bytes, marker: str):
    """Return (data, ts, model_file) for a gateway heartbeat line, otherwise None."""
    if marker.encode("ascii") not in line:
        return None
    text = line.decode("utf-8", "replace")
    idx = text.find(marker)
    if idx < 0:
        return None
    payload = text[idx + len(marker):].strip()
    # Output may be followed by trailing log text; JSON is the rest of line.
    try:
        data = json.loads(payload)
    except ValueError:
        try:
            data = json.loads(payload[: payload.rfind("}") + 1])
        except ValueError:
            return None
    if not isinstance(data, dict) or data.get("ev") != "hb":
        return None
    ts = None
    now_text = data.get("now")
    if isinstance(now_text, str):
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"):
            try:
                ts = datetime.strptime(now_text, fmt).timestamp()
                break
            except ValueError:
                continue
    if ts is None:
        match = TS_RE.match(text)
        if match:
            try:
                ts = datetime.strptime(match.group(1), "%Y-%m-%d %H:%M:%S").timestamp()
            except ValueError:
                ts = None
    if ts is None:
        return None
    model_match = MODEL_FILE_RE.search(text)
    model_file = model_match.group(1) if model_match else None
    return data, ts, model_file


def _formula_logs(log_dir: str, now: datetime) -> list:
    paths = []
    for days_back in range(MAX_LOG_FILES):
        day = (now - timedelta(days=days_back)).strftime("%Y%m%d")
        path = os.path.join(log_dir, "XtClient_FormulaOutput_%s.log" % day)
        if os.path.exists(path):
            paths.append(path)
    try:
        candidates = sorted(
            glob.glob(os.path.join(log_dir, "XtClient_FormulaOutput_*.log")),
            reverse=True,
        )
    except OSError:
        candidates = []
    for path in candidates:
        if path not in paths and len(paths) < MAX_LOG_FILES:
            paths.append(path)
    return paths


def find_latest_hb(log_dir: str, model_name: str, marker: str, now: datetime) -> dict:
    """Scan newest FormulaOutput logs for the newest gateway hb line.

    ``model_name`` 是注册表里登记的模型文件名。QMT 编辑器里重命名策略会新建
    条目、日志 reqid 里的文件名随之改变，按 model_name 精确匹配就找不到心跳
    （会把活着的端点误判成下线）。所以这里先按 model_name 精确匹配；匹配不到
    时退回「同 marker 的唯一候选」，并标记 renamed=True（端点活着，只是注册表
    里的名字过期）。同 marker 出现多个候选时（例如财通两个账户共用一个日志
    目录）不做回退，报 ambiguous，避免把别的账户的心跳算到自己头上。
    """
    if not log_dir or not os.path.isdir(log_dir):
        return {"found": False, "reason": "log_missing", "detail": "日志目录不存在：%s" % log_dir}
    paths = _formula_logs(log_dir, now)
    if not paths:
        return {"found": False, "reason": "log_missing", "detail": "日志文件不存在：%s" % log_dir}
    candidates = {}
    scanned = 0
    for path in paths:
        try:
            for line in _reverse_lines(path):
                scanned += 1
                if scanned > HB_SCAN_LINES:
                    break
                parsed = _parse_hb_line(line, marker)
                if parsed is None:
                    continue
                data, ts, model_file = parsed
                if not model_name:
                    return {"found": True, "data": data, "ts": ts, "path": path,
                            "model_file": model_file, "renamed": False}
                if model_file is not None:
                    if model_file == model_name:
                        return {"found": True, "data": data, "ts": ts, "path": path,
                                "model_file": model_file, "renamed": False}
                elif model_name.encode("utf-8", "ignore") in line:
                    return {"found": True, "data": data, "ts": ts, "path": path,
                            "model_file": model_file, "renamed": False}
                key = model_file or "<unknown>"
                candidates.setdefault(key, (data, ts, path))
        except OSError as exc:
            log.warning("read %s failed: %s", path, exc)
        if scanned > HB_SCAN_LINES:
            break
    if len(candidates) == 1:
        key, (data, ts, path) = next(iter(candidates.items()))
        return {"found": True, "data": data, "ts": ts, "path": path,
                "model_file": key, "renamed": True}
    if len(candidates) > 1:
        return {
            "found": False,
            "reason": "ambiguous",
            "detail": "同一 marker 下有多个模型心跳（%s），登记的 model_name=%s 已失效" % (
                "、".join(sorted(candidates)), model_name),
            "candidates": sorted(candidates),
        }
    return {
        "found": False,
        "reason": "no_hb",
        "detail": "未找到心跳（%s 中无 %s 的 hb）" % (os.path.basename(paths[0]), model_name or marker),
    }


def build_status(endpoint: dict, now_ts: float, now_dt: datetime) -> dict:
    """Compute one qmt_endpoint_status doc for a qmt_clients shm endpoint."""
    name = str(endpoint.get("name") or endpoint.get("tag_prefix") or "unknown")
    tag_prefix = str(endpoint.get("tag_prefix") or "")
    kind = str(endpoint.get("endpoint_kind") or "")
    transport = str(endpoint.get("transport") or "")
    log_dir = str(endpoint.get("log_dir") or "")
    model_name = str(endpoint.get("model_name") or "")
    marker = _marker_for(tag_prefix, kind)

    hb = find_latest_hb(log_dir, model_name, marker, now_dt)
    renamed = bool(hb.get("renamed"))
    actual_model = hb.get("model_file") or None
    gateway_ok = False
    model_ok = False
    map_ok = False
    orders_enabled = None
    last_hb_at = None
    hb_age = None
    health_reason = hb.get("reason") or "unknown"
    detail = hb.get("detail") or ""

    if hb.get("found"):
        data = hb["data"]
        last_hb_at = float(hb["ts"])
        hb_age = max(0.0, now_ts - last_hb_at)
        fresh = hb_age <= HB_STALE_SECONDS
        map_ok = bool(data.get("map_ok", True))
        model_ok = fresh
        gateway_ok = bool(fresh and map_ok)
        if isinstance(data.get("orders_enabled"), bool):
            orders_enabled = data["orders_enabled"]
        last_iso = datetime.fromtimestamp(last_hb_at).strftime("%Y-%m-%d %H:%M:%S")
        if not fresh:
            health_reason = "hb_stale"
            detail = "心跳过期 %.0fs（最后 %s）" % (hb_age, last_iso)
        elif not map_ok:
            health_reason = "map_false"
            detail = "map_ok=false（共享内存映射失败）"
        else:
            health_reason = "ok"
            parts = ["hb %.0fs ago" % hb_age, "last=%s" % last_iso]
            if orders_enabled is not None:
                parts.append("orders_enabled=%s" % orders_enabled)
            if data.get("day"):
                parts.append("day=%s" % data.get("day"))
            if data.get("ticks") is not None:
                parts.append("ticks=%s" % data.get("ticks"))
            if data.get("kline_slow"):
                parts.append("kline_slow=%s" % data.get("kline_slow"))
            if renamed:
                # 端点是活的，只是注册表里的模型名过期了（QMT 里被改名）
                health_reason = "model_name_stale"
                parts.append(
                    "model_name=%s 已失效，实际模型=%s（请更新 finance.qmt_clients.model_name）"
                    % (model_name, actual_model)
                )
            detail = " ".join(parts)

    return {
        "node_id": endpoint.get("node_id"),
        "endpoint_name": name,
        "broker": endpoint.get("broker"),
        "endpoint_kind": kind,
        "transport": transport,
        "tag_prefix": tag_prefix,
        "model_name": model_name or None,
        "actual_model_name": actual_model,
        "config_path": endpoint.get("config_path"),
        "terminal_name": endpoint.get("terminal_name"),
        "log_dir": log_dir or None,
        "enabled": endpoint.get("enabled") is not False,
        "gateway_ok": gateway_ok,
        "model_ok": model_ok,
        "map_ok": map_ok,
        "orders_enabled": orders_enabled,
        "last_hb_at": last_hb_at,
        "hb_age_seconds": None if hb_age is None else round(hb_age, 1),
        "health_reason": health_reason,
        "detail": detail,
        "collector_host": socket.gethostname(),
        "updated_at": datetime.now(timezone.utc),
    }


def collect_once(backend, now_dt: datetime | None = None) -> int:
    """Collect this node's shm endpoints and upsert (node_id, tag) status rows."""
    now_dt = now_dt or datetime.now()
    now_ts = now_dt.timestamp()
    docs = backend.list_endpoints()
    written = 0
    for doc in docs:
        try:
            status = build_status(doc, now_ts, now_dt)
            status["node_id"] = backend.node_id
            backend.upsert_status(status)
            written += 1
            if not status["gateway_ok"]:
                log.warning(
                    "endpoint down: node=%s %s tag=%s reason=%s detail=%s",
                    backend.node_id,
                    status["endpoint_name"],
                    status["tag_prefix"],
                    status["health_reason"],
                    status["detail"],
                )
            elif status.get("health_reason") == "model_name_stale":
                log.warning(
                    "endpoint renamed: node=%s %s tag=%s detail=%s",
                    backend.node_id,
                    status["endpoint_name"],
                    status["tag_prefix"],
                    status["detail"],
                )
        except Exception as exc:  # noqa: BLE001 - one bad endpoint must not stop the rest
            log.exception("endpoint %s collect failed: %s", doc.get("name"), exc)
    return written


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Collect QMT shm endpoint health from QMT logs")
    parser.add_argument("--once", action="store_true", help="collect one cycle and exit")
    parser.add_argument("--interval", type=float, default=COLLECT_SECONDS,
                        help="seconds between cycles (default %d)" % int(COLLECT_SECONDS))
    args = parser.parse_args(argv)

    setup_logging()
    try:
        mutex = acquire_single_instance(MUTEX_NAME)
    except Exception as exc:  # noqa: BLE001
        log.warning("%s", exc)
        return 0
    _ = mutex  # keep alive for process lifetime

    win_env = load_win_env()
    env = {**win_env, **os.environ}
    try:
        node_cfg = load_node_config(ROOT, env)
    except NodeConfigError as exc:
        log.error("node config unusable: %s", exc)
        return 1
    transport = node_cfg.get("transport")
    if transport == TRANSPORT_HTTPS:
        log.error(
            "node transport=https (WAN API) is reserved for a later phase; use transport=mongo now"
        )
        return 1
    mongo_uri = _opt_str(node_cfg.get("mongo_uri"))
    if not mongo_uri:
        log.error(
            "MONGO_URI missing: put mongo_uri in node config, %s, or the environment",
            ENV_FILE,
        )
        return 1
    try:
        from pymongo import MongoClient
    except Exception as exc:  # noqa: BLE001
        log.error("pymongo unavailable: %s", exc)
        return 1
    client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000, connectTimeoutMS=5000)
    backend = create_endpoint_backend(node_cfg, client)

    log.info(
        "qmt endpoint monitor starting: pid=%s node=%s interval=%ss pid_host=%s",
        os.getpid(), backend.node_id, args.interval, socket.gethostname(),
    )
    try:
        while True:
            started = time.time()
            try:
                written = collect_once(backend)
                backend.heartbeat_collector(
                    {
                        "collector_host": socket.gethostname(),
                        "collector_pid": os.getpid(),
                        "collector_seen_at": time.time(),
                    }
                )
                log.info(
                    "node=%s collected %d shm endpoints in %.2fs",
                    backend.node_id, written, time.time() - started,
                )
            except NodeTransportNotImplemented as exc:
                log.error("%s", exc)
                return 1
            except Exception as exc:  # noqa: BLE001
                log.exception("collect cycle failed: %s", exc)
            if args.once:
                break
            sleep_for = max(5.0, float(args.interval) - (time.time() - started))
            time.sleep(sleep_for)
    except KeyboardInterrupt:
        log.info("interrupted")
    finally:
        try:
            client.close()
        except Exception:  # noqa: BLE001
            pass
        log.info("qmt endpoint monitor stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
