"""Shared-memory quote transport: protocol behaviour and factory validation.

The SQL1 channel is exercised on plain ``bytearray`` buffers - a stand-in for
the two named memories - with a ``FakeGateway`` that runs the same framing the
strategy-side gateway runs (two-phase publish, CRC32, single slot). The real
mmap names can only be created on Windows next to the QMT client, so what is
pinned here is everything that does not need Windows: framing, request_id
matching, error propagation, timeouts and the factory's validation.
"""
from __future__ import annotations

import json
import threading
import time

import pytest

from quant_data_engine.bridges.bigqmt.constants import QUOTE_RPC_TRANSPORT_SHM
from quant_data_engine.bridges.bigqmt.rpc_client_factory import (
    QUOTE_RPC_TRANSPORTS,
    create_quote_rpc_client,
    normalize_quote_rpc_transport,
)
from quant_data_engine.bridges.bigqmt.shm_rpc_client import (
    CMD_MEMORY_SIZE,
    RSP_MEMORY_SIZE,
    BigQmtShmRpcClient,
    ShmChannel,
    _read_packet,
    _write_packet,
)
from quant_data_engine.bridges.bigqmt.zmq_rpc_client import (
    RpcTransportError,
    RpcTransportTimeout,
)

TAG = "QMTQ_TEST_"


class FakeGateway:
    """Strategy-side loop over a bytearray pair (same protocol as the model)."""

    def __init__(self, handler=None, delay_seconds: float = 0.0):
        self.cmd = bytearray(CMD_MEMORY_SIZE)
        self.rsp = bytearray(RSP_MEMORY_SIZE)
        self.handler = handler or (lambda action, params: {"echo": action})
        self.delay_seconds = delay_seconds
        self.served = []
        self._cmd_seq = 0
        self._rsp_seq = 0
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        # Baseline like the model's _init_baseline: skip packets left by a dead run.
        for attr, buf in (("_cmd_seq", self.cmd), ("_rsp_seq", self.rsp)):
            packet = _read_packet(buf, len(buf))
            if packet is not None:
                setattr(self, attr, packet[0])
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()
        return self

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2)

    def _loop(self):
        while not self._stop.is_set():
            packet = _read_packet(self.cmd, len(self.cmd))
            if packet is None or packet[0] == self._cmd_seq:
                time.sleep(0.001)
                continue
            seq, request = packet
            self._cmd_seq = seq
            action = str(request.get("action") or "")
            params = request.get("params") or {}
            self.served.append((action, params))
            if self.delay_seconds:
                time.sleep(self.delay_seconds)
            try:
                data = self.handler(action, params)
                envelope = {
                    "request_id": request.get("request_id"),
                    "status": "ok",
                    "data": data,
                    "ms": 1,
                    "schema_version": 1,
                }
            except Exception as exc:  # noqa: BLE001 - the model reports errors the same way
                envelope = {
                    "request_id": request.get("request_id"),
                    "status": "error",
                    "error": "%s: %s" % (type(exc).__name__, exc),
                }
            self._rsp_seq = _write_packet(self.rsp, self._rsp_seq, envelope)

    def client(self, account_id: str = "8885156549") -> BigQmtShmRpcClient:
        channel = ShmChannel(TAG, cmd_mem=self.cmd, rsp_mem=self.rsp)
        return BigQmtShmRpcClient(tag=TAG, account_id=account_id, channel=channel)


def test_shm_transport_is_registered():
    assert QUOTE_RPC_TRANSPORT_SHM == "shm"
    assert QUOTE_RPC_TRANSPORT_SHM in QUOTE_RPC_TRANSPORTS
    assert normalize_quote_rpc_transport("SHM") == "shm"


def test_factory_requires_shm_tag():
    with pytest.raises(ValueError, match="quote_rpc_shm_tag"):
        create_quote_rpc_client(transport="shm")
    client = create_quote_rpc_client(transport="shm", shm_tag=TAG, account_id="8885156549")
    assert isinstance(client, BigQmtShmRpcClient)
    assert client.connect_address == "shm:%s" % TAG
    assert client.account_id == "8885156549"


def test_get_ticks_round_trip():
    ticks = {"000001.SH": {"lastPrice": 3583.724, "lastClose": 3550.0}}
    gateway = FakeGateway(handler=lambda action, params: ticks).start()
    try:
        client = gateway.client()
        data = client.get_ticks(["000001.SH"], timeout_seconds=2.0)
        assert data == ticks
        assert gateway.served[0] == ("get_ticks", {"codes": ["000001.SH"]})
    finally:
        gateway.stop()


def test_get_market_data_ex_sends_mailbox_params():
    observed = {}

    def handler(action, params):
        observed.update(params)
        return {"000001.SZ": {"__bigqmt_type__": "DataFrame", "columns": ["close"], "records": {"close": [1.23]}}}

    gateway = FakeGateway(handler=handler).start()
    try:
        client = gateway.client()
        frames = client.get_market_data_ex(
            field_list=["open", "close"],
            stock_list=["000001.SZ"],
            period="1m",
            count=241,
            start_time="20261224",
            fill_data=False,
            timeout_seconds=2.0,
        )
        assert observed["stock_list"] == ["000001.SZ"]
        # The client appends "time": the shm gateway returns only named
        # fields, and the minute sink needs the bar timestamp.
        assert observed["field_list"] == ["open", "close", "time"]
        assert observed["period"] == "1m"
        assert observed["count"] == 241
        assert observed["start_time"] == "20261224"
        assert observed["fill_data"] is False
        assert frames["000001.SZ"]["records"]["close"] == [1.23]
    finally:
        gateway.stop()


def test_gateway_error_becomes_transport_error():
    def handler(action, params):
        raise ValueError("get_market_data_ex cooling down for 8.0s after a slow call")

    gateway = FakeGateway(handler=handler).start()
    try:
        client = gateway.client()
        with pytest.raises(RpcTransportError, match="cooling down"):
            client.get_market_data_ex(field_list=["close"], stock_list=["000001.SZ"], timeout_seconds=2.0)
    finally:
        gateway.stop()


def test_timeout_and_late_reply_is_ignored():
    gateway = FakeGateway(handler=lambda a, p: {"ok": True}, delay_seconds=0.4).start()
    try:
        client = gateway.client()
        with pytest.raises(RpcTransportTimeout):
            client.ping(timeout_seconds=0.05)
        # The gateway still answers the late request; a fresh call must wait
        # for its own response instead of consuming the stale one.
        time.sleep(0.5)
        gateway.delay_seconds = 0.0
        assert client.ping(timeout_seconds=1.0)["status"] == "ok"
    finally:
        gateway.stop()


def test_stale_published_packet_is_baselined_not_answered():
    gateway = FakeGateway().start()
    gateway.stop()
    # Leave a published response in RSP as a dead run would; the next instance
    # (and the client) must both baseline it instead of consuming it.
    _write_packet(gateway.rsp, 0, {"request_id": "old", "status": "ok", "data": {}})
    gateway._stop = threading.Event()
    gateway.start()
    try:
        client = gateway.client()
        assert client.ping(timeout_seconds=1.0)["status"] == "ok"
    finally:
        gateway.stop()


def test_client_requires_tag_without_channel():
    with pytest.raises(ValueError, match="tag prefix"):
        BigQmtShmRpcClient(tag="")


def test_closed_channel_refuses_calls():
    gateway = FakeGateway().start()
    try:
        client = gateway.client()
        client.close()
        with pytest.raises(RpcTransportError, match="closed"):
            client.ping(timeout_seconds=1.0)
    finally:
        gateway.stop()
