#!/usr/bin/env python
"""Keep the Windows-native watchlist minute bridge running next to QMT.

The child is ``run_miniqmt_bridge.py`` configured with the shared-memory quote
transport (``bigqmt_rpc_bridge.watchlist_minute_kline.shm.json``). Under
``--dry-run`` it shadows the Guosen gateway into ``minute_bars_shadow`` while
the container keeps writing the production ``minute_bars`` collection.

Same slot rule as qmt_quote_supervisor.py: while a child is alive the
supervisor never touches the shared-memory channel; it only pings the gateway
when it is about to start a child. The bridge tolerates a missing gateway on
its own (retries next interval), so QMT restarts show up as warnings until the
gateway answers again.

Usage (Windows python, from anywhere):
    python scripts\\qmt_minute_supervisor.py             # serve forever
    python scripts\\qmt_minute_supervisor.py --once      # smoke test
    python scripts\\qmt_minute_supervisor.py --dry-run   # shadow (default in cutover prep)
"""
from __future__ import annotations

import argparse
import ctypes
import json
import logging
import logging.handlers
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
SRC = os.path.join(ROOT, "src")
CONFIG = os.path.join(HERE, "bigqmt_rpc_bridge.watchlist_minute_kline.shm.json")
ENV_FILE = os.path.join(HERE, "win_env.local.json")
LOG_DIR = os.path.join(ROOT, "logs")
BRIDGE = os.path.join(HERE, "run_miniqmt_bridge.py")
MUTEX_NAME = "Local\\QuantDataEngineMinuteShadowSupervisor"

PROBE_INTERVAL_SECONDS = 10.0
RESTART_BACKOFF_MIN = 5.0
RESTART_BACKOFF_MAX = 60.0
CHILD_OUT = os.path.join(LOG_DIR, "qmt_minute_shadow.out")
CHILD_ERR = os.path.join(LOG_DIR, "qmt_minute_shadow.err")

if SRC not in sys.path:
    sys.path.insert(0, SRC)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

if sys.platform == "win32":
    from _win_light_import import install as _install_light_import

    _install_light_import(SRC)

log = logging.getLogger("qmt_minute_supervisor")


def setup_logging() -> None:
    os.makedirs(LOG_DIR, exist_ok=True)
    handler = logging.handlers.RotatingFileHandler(
        os.path.join(LOG_DIR, "qmt_minute_supervisor.log"),
        maxBytes=2 * 1024 * 1024, backupCount=3, encoding="utf-8",
    )
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    root.addHandler(handler)
    if sys.stderr is not None and getattr(sys.stderr, "isatty", lambda: False)():
        root.addHandler(logging.StreamHandler(sys.stderr))


def load_config() -> dict:
    with open(CONFIG, "r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise RuntimeError("config %s is not a JSON object" % CONFIG)
    return data


def load_child_env() -> dict:
    env = os.environ.copy()
    env["PYTHONPATH"] = SRC
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    if os.path.exists(ENV_FILE):
        with open(ENV_FILE, "r", encoding="utf-8") as handle:
            extra = json.load(handle)
        for key, value in (extra or {}).items():
            env[str(key)] = str(value)
    if not env.get("MONGO_URI"):
        raise RuntimeError("MONGO_URI missing: put it in %s or the environment" % ENV_FILE)
    return env


def acquire_single_instance() -> object:
    kernel32 = ctypes.windll.kernel32
    handle = kernel32.CreateMutexW(None, False, MUTEX_NAME)
    if not handle:
        raise RuntimeError("CreateMutex failed")
    if kernel32.GetLastError() == 183:  # ERROR_ALREADY_EXISTS
        raise RuntimeError("another minute shadow supervisor is already running")
    return handle


def probe_gateway(tag: str, timeout_seconds: float = 3.0) -> tuple[bool, str]:
    try:
        from quant_data_engine.bridges.bigqmt.shm_rpc_client import BigQmtShmRpcClient
    except Exception as exc:  # noqa: BLE001
        return False, "import failed: %s" % exc
    client = BigQmtShmRpcClient(tag=tag)
    try:
        info = client.ping(timeout_seconds=timeout_seconds).get("data") or {}
        return True, "ver=%s python=%s now=%s" % (
            info.get("ver"), info.get("python"), info.get("now"))
    except Exception as exc:  # noqa: BLE001
        return False, "%s: %s" % (type(exc).__name__, exc)
    finally:
        try:
            client.close()
        except Exception:
            pass


def probe_interval() -> float:
    """Seconds until this supervisor's next gateway probe.

    The minute and daily supervisors share one QMTQ_GS_ gateway. Two pings
    landing in the same instant collide on the single CMD/RSP slot and the
    loser waits out its 3s timeout, so the pid offsets their 10s cadence.
    """
    return PROBE_INTERVAL_SECONDS + 0.35 * (os.getpid() % 7)


class Child:
    def __init__(self, env: dict, dry_run: bool = False) -> None:
        self.env = env
        self.dry_run = dry_run
        self.proc: subprocess.Popen | None = None
        self._out = None
        self._err = None
        self.backoff = RESTART_BACKOFF_MIN

    def start(self) -> None:
        os.makedirs(LOG_DIR, exist_ok=True)
        exe = sys.executable
        if exe.lower().endswith("pythonw.exe"):
            cand = os.path.join(os.path.dirname(exe), "python.exe")
            if os.path.exists(cand):
                exe = cand
        self._out = open(CHILD_OUT, "ab")
        self._err = open(CHILD_ERR, "ab")
        flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        cmd = [exe, "-u", BRIDGE, "--config", CONFIG, "--loop"]
        if self.dry_run:
            cmd.append("--dry-run")
        self.proc = subprocess.Popen(
            cmd, cwd=ROOT, env=self.env, stdout=self._out, stderr=self._err,
            # A pythonw parent has no console: INVALID stdin is inherited and
            # python.exe in the child can die silently at startup (rc=5).
            stdin=subprocess.DEVNULL,
            creationflags=flags,
        )
        log.info("minute bridge started pid=%s dry_run=%s", self.proc.pid, self.dry_run)

    def alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def stop(self, reason: str, timeout: float = 8.0) -> None:
        if self.proc is None:
            return
        if self.proc.poll() is None:
            log.info("stopping minute bridge pid=%s (%s)", self.proc.pid, reason)
            try:
                self.proc.terminate()
                self.proc.wait(timeout=timeout)
            except Exception:
                try:
                    self.proc.kill()
                except Exception:
                    pass
        self._close_logs()
        self.proc = None

    def _close_logs(self) -> None:
        for handle in (self._out, self._err):
            try:
                if handle is not None:
                    handle.close()
            except Exception:
                pass
        self._out = None
        self._err = None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Supervise the QMT shm watchlist minute bridge")
    parser.add_argument("--once", action="store_true", help="start, watch for 15s, stop and exit")
    parser.add_argument("--dry-run", action="store_true",
                        help="shadow mode: child writes minute_bars_shadow, never minute_bars")
    args = parser.parse_args(argv)
    setup_logging()

    config = load_config()
    tag = str(config.get("quote_rpc_shm_tag") or "").strip()
    if not tag:
        log.error("config %s has no quote_rpc_shm_tag", CONFIG)
        return 2
    try:
        env = load_child_env()
        mutex = acquire_single_instance()
    except Exception as exc:  # noqa: BLE001
        log.error("%s", exc)
        return 1
    _ = mutex  # keep the handle alive for the process lifetime

    child = Child(env, dry_run=args.dry_run)
    log.info("minute supervisor ready tag=%s config=%s dry_run=%s", tag, CONFIG, args.dry_run)
    try:
        if args.once:
            ok, detail = probe_gateway(tag)
            log.info("probe: ok=%s %s", ok, detail)
            if not ok:
                return 3
            child.start()
            time.sleep(15.0)
            alive = child.alive()
            log.info("once mode: child alive after 15s=%s", alive)
            child.stop("once done")
            return 0 if alive else 4

        next_probe = 0.0
        while True:
            if child.alive():
                time.sleep(2.0)
                rc = child.proc.poll()
                if rc is not None:
                    log.warning("minute bridge exited rc=%s; restart in %.0fs", rc, child.backoff)
                    child.stop("exited")
                    time.sleep(child.backoff)
                    child.backoff = min(child.backoff * 2, RESTART_BACKOFF_MAX)
                continue
            now = time.time()
            if now < next_probe:
                time.sleep(min(2.0, next_probe - now))
                continue
            ok, detail = probe_gateway(tag)
            if not ok:
                log.warning("gateway not ready: %s", detail)
                next_probe = time.time() + probe_interval()
                continue
            log.info("gateway ready (%s); starting minute bridge", detail)
            child.backoff = RESTART_BACKOFF_MIN
            child.start()
            next_probe = time.time() + probe_interval()
    except KeyboardInterrupt:
        log.info("interrupted")
    finally:
        child.stop("supervisor exiting")
        log.info("supervisor stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
