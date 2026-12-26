from __future__ import annotations

import importlib.util
import json
from datetime import datetime, timedelta
from pathlib import Path

_SPEC = importlib.util.spec_from_file_location(
    "qmt_endpoint_monitor",
    Path(__file__).resolve().parents[1] / "scripts" / "qmt_endpoint_monitor.py",
)
monitor = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(monitor)


def _write_log(log_dir: Path, day: str, lines: list):
    path = log_dir / ("XtClient_FormulaOutput_%s.log" % day)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _line(when: str, script: str, marker: str, payload: dict) -> str:
    body = marker + json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return (
        "%s,500 [INFO] [0x0000a028] reqid = 0D:\\qmt\\python\\%s_0003007, output = %s"
        % (when, script, body)
    )


def test_build_status_marks_fresh_hb_ok(tmp_path):
    now_dt = datetime.now()
    day = now_dt.strftime("%Y%m%d")
    when = now_dt.strftime("%Y-%m-%d %H:%M:%S")
    _write_log(
        tmp_path,
        day,
        [
            _line(when, "QMT_PROBE_STRATEGY.py", "QMTEV|",
                  {"ev": "hb", "day": "20261225", "orders_enabled": True, "ticks": 10, "now": when}),
        ],
    )
    endpoint = {
        "name": "国信-交易网关",
        "broker": "国信证券",
        "endpoint_kind": "trade_gateway",
        "transport": "shm",
        "tag_prefix": "QMTEV_GS_",
        "model_name": "QMT_PROBE_STRATEGY.py",
        "log_dir": str(tmp_path),
        "enabled": True,
    }
    status = monitor.build_status(endpoint, now_dt.timestamp() + 5, now_dt)
    assert status["gateway_ok"] is True
    assert status["model_ok"] is True
    assert status["map_ok"] is True
    assert status["orders_enabled"] is True
    assert status["health_reason"] == "ok"
    assert 4.0 <= status["hb_age_seconds"] <= 6.0


def test_build_status_marks_stale_hb_down(tmp_path):
    now_dt = datetime.now()
    day = now_dt.strftime("%Y%m%d")
    old = (now_dt - timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S")
    _write_log(
        tmp_path,
        day,
        [
            _line(old, "普通账户.py", "QMTEV|",
                  {"ev": "hb", "orders_enabled": True, "now": old}),
        ],
    )
    endpoint = {
        "name": "财通-交易网关",
        "endpoint_kind": "trade_gateway",
        "transport": "shm",
        "tag_prefix": "QMTEV_CT_",
        "model_name": "普通账户.py",
        "log_dir": str(tmp_path),
        "enabled": True,
    }
    status = monitor.build_status(endpoint, now_dt.timestamp(), now_dt)
    assert status["gateway_ok"] is False
    assert status["model_ok"] is False
    assert status["health_reason"] == "hb_stale"
    assert "心跳过期" in status["detail"]


def test_build_status_reports_log_missing(tmp_path):
    endpoint = {
        "name": "缺日志",
        "endpoint_kind": "quote_gateway",
        "transport": "shm",
        "tag_prefix": "QMTQ_GS_",
        "model_name": "QMT_QUOTE_SHM_GATEWAY_GS.py",
        "log_dir": str(tmp_path / "missing"),
        "enabled": True,
    }
    status = monitor.build_status(endpoint, 0.0, datetime.now())
    assert status["gateway_ok"] is False
    assert status["health_reason"] == "log_missing"
