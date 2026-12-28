from __future__ import annotations

import importlib.util
import json
from datetime import datetime, timedelta
from pathlib import Path

import pytest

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


def test_build_status_survives_model_renamed_in_qmt(tmp_path):
    """QMT 里改名后注册表 model_name 过期：端点是活的，不该报成下线。"""
    now_dt = datetime.now()
    day = now_dt.strftime("%Y%m%d")
    when = now_dt.strftime("%Y-%m-%d %H:%M:%S")
    _write_log(
        tmp_path,
        day,
        [
            _line(when, "交易网关.py", "QMTEV|",
                  {"ev": "hb", "day": "20261228", "orders_enabled": True, "ticks": 10, "now": when}),
        ],
    )
    endpoint = {
        "name": "国信-交易网关",
        "endpoint_kind": "trade_gateway",
        "transport": "shm",
        "tag_prefix": "QMTEV_GS_",
        "model_name": "QMT_PROBE_STRATEGY.py",   # 过期名
        "log_dir": str(tmp_path),
        "enabled": True,
    }
    status = monitor.build_status(endpoint, now_dt.timestamp() + 5, now_dt)
    assert status["gateway_ok"] is True
    assert status["health_reason"] == "model_name_stale"
    assert status["actual_model_name"] == "交易网关.py"
    assert "model_name=QMT_PROBE_STRATEGY.py 已失效" in status["detail"]


def test_build_status_reports_ambiguous_when_two_models_share_marker(tmp_path):
    """同一 marker 下有两个模型且 model_name 过期：不做回退，报歧义。"""
    now_dt = datetime.now()
    day = now_dt.strftime("%Y%m%d")
    when = now_dt.strftime("%Y-%m-%d %H:%M:%S")
    _write_log(
        tmp_path,
        day,
        [
            _line(when, "融资账户.py", "QMTEV|",
                  {"ev": "hb", "orders_enabled": True, "now": when}),
            _line(when, "普通账户.py", "QMTEV|",
                  {"ev": "hb", "orders_enabled": True, "now": when}),
        ],
    )
    endpoint = {
        "name": "财通-交易网关",
        "endpoint_kind": "trade_gateway",
        "transport": "shm",
        "tag_prefix": "QMTEV_CT_",
        "model_name": "旧名字.py",
        "log_dir": str(tmp_path),
        "enabled": True,
    }
    status = monitor.build_status(endpoint, now_dt.timestamp() + 5, now_dt)
    assert status["gateway_ok"] is False
    assert status["health_reason"] == "ambiguous"
    assert "多个模型心跳" in status["detail"]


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


class _FakeCol:
    def __init__(self, docs=None):
        self.docs = docs or []
        self.filters = []
        self.updates = []

    def find(self, query=None):
        self.filters.append(query)
        rows = []
        for doc in self.docs:
            if self._match(doc, query or {}):
                rows.append(doc)
        return rows

    def update_one(self, query, update, upsert=False):
        self.updates.append((query, update, upsert))
        return None

    @staticmethod
    def _match(doc, query):
        for key, expected in query.items():
            if isinstance(expected, dict) and "$nin" in expected:
                if doc.get(key) in expected["$nin"]:
                    return False
            elif doc.get(key) != expected:
                return False
        return True


class _FakeClient:
    def __init__(self, collections):
        self.collections = collections

    def __getitem__(self, name):
        return self.collections


def test_load_node_config_from_sibling_trader_checkout(tmp_path):
    parent = tmp_path
    data_engine = parent / "quant-data-engine"
    trader = parent / "quantTrader"
    data_engine.mkdir()
    trader.mkdir()
    (trader / "config.qmt_node.local.json").write_text(
        json.dumps(
            {
                "node_id": "quantworks",
                "transport": "mongo",
                "mongo_uri": "mongodb://lan-mongo:27017/?directConnection=true",
                "mongo_db": "finance",
            }
        ),
        encoding="utf-8",
    )
    cfg = monitor.load_node_config(str(data_engine), env={})
    assert cfg["node_id"] == "quantworks"
    assert cfg["transport"] == "mongo"
    assert cfg["mongo_db"] == "finance"
    assert cfg["source"].endswith("config.qmt_node.local.json")


def test_https_endpoint_transport_is_reserved_not_implemented():
    backend = monitor.create_endpoint_backend(
        {"node_id": "wan-node", "transport": "https", "mongo_uri": "mongodb://unused"},
        client=object(),
    )
    assert isinstance(backend, monitor.HttpEndpointBackend)
    with pytest.raises(monitor.NodeTransportNotImplemented):
        backend.list_endpoints()


def test_collect_once_filters_by_node_and_upserts_composite_key(tmp_path):
    now_dt = datetime.now()
    day = now_dt.strftime("%Y%m%d")
    when = now_dt.strftime("%Y-%m-%d %H:%M:%S")
    log_dir = tmp_path / "qmtlogs"
    log_dir.mkdir()
    _write_log(
        log_dir,
        day,
        [
            _line(when, "QMT_PROBE_STRATEGY.py", "QMTEV|",
                  {"ev": "hb", "orders_enabled": True, "now": when}),
        ],
    )
    own = {
        "name": "国信-交易网关",
        "broker": "国信证券",
        "endpoint_kind": "trade_gateway",
        "transport": "shm",
        "tag_prefix": "QMTEV_GS_",
        "model_name": "QMT_PROBE_STRATEGY.py",
        "log_dir": str(log_dir),
        "enabled": True,
        "node_id": "quantworks",
        "_id": "own",
    }
    other_node = {
        **own,
        "_id": "other",
        "name": "另一节点网关",
        "tag_prefix": "QMTEV_OTHER_",
        "node_id": "other-node",
    }
    file_endpoint = {
        **own,
        "_id": "file",
        "name": "旧信箱",
        "transport": "file",
        "node_id": "quantworks",
    }
    collections = {
        "qmt_clients": _FakeCol([own, other_node, file_endpoint]),
        "qmt_endpoint_status": _FakeCol([]),
        "qmt_nodes": _FakeCol([]),
    }
    backend = monitor.MongoEndpointBackend(_FakeClient(collections), "quantworks")

    written = monitor.collect_once(backend, now_dt)

    assert written == 1
    clients_query = collections["qmt_clients"].filters[0]
    assert clients_query["node_id"] == "quantworks"
    assert clients_query["transport"] == "shm"
    query, update, upsert = collections["qmt_endpoint_status"].updates[0]
    assert query == {"node_id": "quantworks", "tag_prefix": "QMTEV_GS_"}
    assert upsert is True
    assert update["$set"]["node_id"] == "quantworks"
    assert update["$set"]["gateway_ok"] is True
    assert "qmt_clients" not in update["$set"]


def test_collector_heartbeat_upserts_node_scoped_fields():
    collections = {
        "qmt_clients": _FakeCol([]),
        "qmt_endpoint_status": _FakeCol([]),
        "qmt_nodes": _FakeCol([]),
    }
    backend = monitor.MongoEndpointBackend(_FakeClient(collections), "quantworks")
    backend.heartbeat_collector(
        {
            "collector_host": "QUANTWORKS",
            "collector_pid": 123,
            "collector_seen_at": 456.0,
        }
    )
    query, update, upsert = collections["qmt_nodes"].updates[0]
    assert query == {"node_id": "quantworks"}
    assert upsert is True
    assert update["$set"]["node_id"] == "quantworks"
    assert update["$set"]["collector_seen_at"] == 456.0
    assert "last_seen_at" not in update["$set"]
    # Mongo rejects upserts whose $set and $setOnInsert touch the same path.
    assert not (set(update["$set"]) & set(update.get("$setOnInsert", {})))
