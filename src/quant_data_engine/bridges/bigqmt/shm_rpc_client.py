"""SQL1 named shared-memory RPC client for Big QMT quote data.

Why this exists
---------------
The Guojin QUOTE terminal serves quotes over a file mailbox because the illegal-IP
policy stops every strategy the moment the QMT process owns a TCP endpoint. A
Windows-native consumer in the same logon session can do better: map the same
named shared memory the strategy maps and exchange JSON packets with a single
memcpy + CRC32 per round trip, no disk I/O and no 9p mount involved.

Limits of the transport
-----------------------
``mmap.mmap(-1, size, tagname=...)`` names are Windows kernel objects scoped to
the logon session, so this client only runs on Windows, and only next to the QMT
client that owns the session. WSL2 and containers (separate kernels) cannot map
it — that is why the consumer has to be a native Windows process.

Wire format (identical on both ends, ``QMTQ_GJ_`` gateway):
  header = struct '<4sIQII' = magic b'SQL1', version 1, sequence, body_len, crc32
  sequence odd = published; even = being written (two-phase publish)
  body = UTF-8 JSON request  {"action", "params", "request_id"}
  body = UTF-8 JSON response {"request_id", "status": "ok"|"error",
                              "data", "error", "ms", "schema_version", ...}

Single slot: one outstanding request at a time, like the file mailbox. A call
that times out leaves the gateway free to answer late; that late packet carries
the old request_id and is skipped by the next call.
"""
from __future__ import annotations

import binascii
import json
import struct
import sys
import threading
import time
import uuid
from typing import Any, Mapping, Sequence

from .zmq_rpc_client import RpcTransportError, RpcTransportTimeout

HEADER_FORMAT = "<4sIQII"
HEADER_SIZE = 24
CMD_MEMORY_SIZE = 256 * 1024
RSP_MEMORY_SIZE = 16 * 1024 * 1024

POLL_MIN_INTERVAL_SECONDS = 0.001
POLL_MAX_INTERVAL_SECONDS = 0.005
POLL_BACKOFF = 1.5


def _open_named_memory(tagname: str, size: int) -> Any:
    """Map a named shared memory (Windows only; creates it if absent)."""
    if sys.platform != "win32":
        raise RpcTransportError(
            "shm quote transport requires a Windows process next to the QMT "
            "client (tagname %s cannot be mapped on %s)" % (tagname, sys.platform)
        )
    import mmap

    return mmap.mmap(-1, size, tagname=tagname)


def _mem_read(mem: Any, offset: int, length: int) -> bytes:
    return bytes(mem[offset:offset + length])


def _mem_write(mem: Any, offset: int, data: bytes) -> None:
    mem[offset:offset + len(data)] = data


def _mem_flush(mem: Any) -> None:
    flush = getattr(mem, "flush", None)
    if flush is not None:
        try:
            flush()
        except Exception:
            pass


def _mem_close(mem: Any) -> None:
    close = getattr(mem, "close", None)
    if close is not None:
        try:
            close()
        except Exception:
            pass


def _read_packet(mem: Any, size: int) -> tuple[int, Any] | None:
    """Read one published SQL1 packet from ``mem``, or None if absent/torn."""
    header = _mem_read(mem, 0, HEADER_SIZE)
    try:
        magic, version, seq, length, checksum = struct.unpack(HEADER_FORMAT, header)
    except Exception:
        return None
    if not seq or not (seq & 1):
        return None
    if magic != b"SQL1" or version != 1:
        return None
    if not (0 < length <= size - HEADER_SIZE):
        return None
    body = _mem_read(mem, HEADER_SIZE, length)
    if header != _mem_read(mem, 0, HEADER_SIZE):
        return None
    if binascii.crc32(body) & 0xFFFFFFFF != checksum:
        return None
    try:
        return seq, json.loads(body.decode("utf-8"))
    except Exception:
        return None


def _write_packet(mem: Any, prev_seq: int, packet: Mapping[str, Any]) -> int:
    """Publish ``packet`` with a two-phase sequence; return the published seq."""
    body = json.dumps(packet, ensure_ascii=False, default=str).encode("utf-8")
    checksum = binascii.crc32(body) & 0xFFFFFFFF
    writing = prev_seq + 1 if prev_seq & 1 else prev_seq
    published = writing + 1
    if published > 0xFFFFFFFF:
        writing, published = 0, 1
    _mem_write(mem, 0, struct.pack(HEADER_FORMAT, b"SQL1", 1, writing, len(body), checksum))
    _mem_write(mem, HEADER_SIZE, body)
    _mem_flush(mem)
    _mem_write(mem, 0, struct.pack(HEADER_FORMAT, b"SQL1", 1, published, len(body), checksum))
    _mem_flush(mem)
    return published


class ShmChannel:
    """The SQL1 shared-memory channel used by :class:`BigQmtShmRpcClient`.

    ``cmd_mem`` / ``rsp_mem`` exist for tests: any bytearray-like buffer that
    supports slicing works, so the protocol can be exercised without Windows.
    """

    def __init__(
        self,
        tag_prefix: str,
        *,
        cmd_size: int = CMD_MEMORY_SIZE,
        rsp_size: int = RSP_MEMORY_SIZE,
        cmd_mem: Any = None,
        rsp_mem: Any = None,
    ) -> None:
        self.tag_prefix = str(tag_prefix or "").strip()
        if not self.tag_prefix:
            raise RpcTransportError("shm channel requires a tag prefix")
        self.cmd_size = int(cmd_size)
        self.rsp_size = int(rsp_size)
        # Both ends must agree on the sizes: the gateway maps the same names.
        self._cmd = cmd_mem if cmd_mem is not None else _open_named_memory(self.tag_prefix + "CMD", self.cmd_size)
        try:
            self._rsp = rsp_mem if rsp_mem is not None else _open_named_memory(self.tag_prefix + "RSP", self.rsp_size)
        except Exception:
            if cmd_mem is None:
                _mem_close(self._cmd)
            raise
        self._cmd_seq = self._baseline_seq(self._cmd, self.cmd_size)
        self._rsp_seq = self._baseline_seq(self._rsp, self.rsp_size)
        self._lock = threading.Lock()

    @staticmethod
    def _baseline_seq(mem: Any, size: int) -> int:
        """Ignore a published packet left behind by a dead previous run."""
        packet = _read_packet(mem, size)
        return packet[0] if packet is not None else 0

    def request(self, packet: Mapping[str, Any], *, timeout_seconds: float) -> dict[str, Any]:
        request_id = str(packet.get("request_id") or "")
        body_len = len(json.dumps(packet, ensure_ascii=False, default=str).encode("utf-8"))
        if body_len > self.cmd_size - HEADER_SIZE:
            raise RpcTransportError(
                "shm request too large (%d bytes > %d)"
                % (body_len, self.cmd_size - HEADER_SIZE)
            )
        with self._lock:
            self._cmd_seq = _write_packet(self._cmd, self._cmd_seq, packet)
            deadline = time.monotonic() + float(timeout_seconds)
            delay = POLL_MIN_INTERVAL_SECONDS
            while True:
                response = _read_packet(self._rsp, self.rsp_size)
                if response is not None:
                    seq, payload = response
                    if seq != self._rsp_seq:
                        self._rsp_seq = seq
                        if isinstance(payload, dict) and str(payload.get("request_id") or "") == request_id:
                            status = str(payload.get("status") or "")
                            if status == "ok":
                                return payload
                            raise RpcTransportError(
                                str(payload.get("error") or "shm rpc failed")
                            )
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RpcTransportTimeout(
                        "shm rpc timeout: %s after %.1fs (tag=%s)"
                        % (packet.get("action"), float(timeout_seconds), self.tag_prefix)
                    )
                time.sleep(min(delay, remaining))
                delay = min(delay * POLL_BACKOFF, POLL_MAX_INTERVAL_SECONDS)

    def close(self) -> None:
        with self._lock:
            _mem_close(self._cmd)
            _mem_close(self._rsp)
            self._cmd = None
            self._rsp = None


class BigQmtShmRpcClient:
    """RPC over the QMT shared-memory quote gateway.

    Drop-in for ``BigQmtFileRpcClient`` / ``BigQmtZmqRpcClient``: same method
    set and the same exception classes, so ``source.py`` and the kline source
    retry and report transport failures exactly as before.
    """

    def __init__(
        self,
        *,
        tag: str = "",
        account_id: str = "",
        cmd_size: int = CMD_MEMORY_SIZE,
        rsp_size: int = RSP_MEMORY_SIZE,
        channel: Any = None,
    ) -> None:
        self.tag = str(tag or "").strip()
        if not self.tag and channel is None:
            raise ValueError("shm rpc client requires a tag prefix (e.g. QMTQ_GJ_)")
        self.account_id = str(account_id or "")
        self.cmd_size = int(cmd_size)
        self.rsp_size = int(rsp_size)
        self.connect_address = "shm:%s" % self.tag
        self._channel = channel
        self._lock = threading.Lock()
        self._closed = False

    def _get_channel(self) -> ShmChannel:
        with self._lock:
            if self._closed:
                raise RpcTransportError("shm rpc client is closed")
            if self._channel is None:
                self._channel = ShmChannel(
                    self.tag, cmd_size=self.cmd_size, rsp_size=self.rsp_size
                )
            return self._channel

    def close(self) -> None:
        with self._lock:
            self._closed = True
            channel = self._channel
            self._channel = None
        if channel is not None and hasattr(channel, "close"):
            channel.close()

    def ping(self, *, timeout_seconds: float = 6.0) -> dict[str, Any]:
        return self.call("ping", {}, timeout_seconds=timeout_seconds)

    def get_ticks(self, codes: Sequence[str], *, timeout_seconds: float = 15.0) -> dict[str, Any]:
        response = self.call("get_ticks", {"codes": list(codes)}, timeout_seconds=timeout_seconds)
        data = response.get("data")
        return data if isinstance(data, dict) else {}

    def get_market_data_ex(
        self,
        *,
        field_list: Sequence[str],
        stock_list: Sequence[str],
        period: str = "1m",
        count: int = 241,
        start_time: str = "",
        end_time: str = "",
        dividend_type: str = "none",
        fill_data: bool = True,
        timeout_seconds: float = 15.0,
    ) -> dict[str, Any]:
        # QMT only returns the columns you name. The mailbox strategy injects
        # a time column on its own, but the shared-memory gateway serializes
        # just the requested fields, so without "time" every bar loses its
        # timestamp and the minute sink drops all rows.
        fields = list(field_list)
        if "time" not in fields:
            fields.append("time")
        response = self.call(
            "get_market_data_ex",
            {
                "field_list": fields,
                "stock_list": list(stock_list),
                "period": period,
                "count": int(count),
                "start_time": start_time,
                "end_time": end_time,
                "dividend_type": dividend_type,
                "fill_data": fill_data,
            },
            timeout_seconds=timeout_seconds,
        )
        data = response.get("data")
        return data if isinstance(data, dict) else {}

    def download_history_data(
        self,
        stock_code: str,
        *,
        period: str = "1m",
        start_time: str = "",
        end_time: str = "",
        incrementally: bool | None = None,
        timeout_seconds: float = 180.0,
    ) -> Any:
        params: dict[str, Any] = {
            "stock_code": stock_code,
            "period": period,
            "start_time": start_time,
            "end_time": end_time,
        }
        if incrementally is not None:
            params["incrementally"] = bool(incrementally)
        response = self.call("download_history_data", params, timeout_seconds=timeout_seconds)
        return response.get("data")

    def download_history_data2(
        self,
        stock_list: Sequence[str],
        *,
        period: str = "1m",
        start_time: str = "",
        end_time: str = "",
        incrementally: bool | None = None,
        timeout_seconds: float = 180.0,
    ) -> Any:
        params: dict[str, Any] = {
            "stock_list": list(stock_list),
            "period": period,
            "start_time": start_time,
            "end_time": end_time,
        }
        if incrementally is not None:
            params["incrementally"] = bool(incrementally)
        response = self.call("download_history_data2", params, timeout_seconds=timeout_seconds)
        return response.get("data")

    def call(self, method: str, params: Mapping[str, Any], *, timeout_seconds: float) -> dict[str, Any]:
        request: dict[str, Any] = {
            "action": method,
            "params": dict(params),
            "request_id": uuid.uuid4().hex,
        }
        if self.account_id:
            request["account_id"] = self.account_id
        channel = self._get_channel()
        try:
            envelope = channel.request(request, timeout_seconds=timeout_seconds)
        except RpcTransportTimeout:
            raise
        except RpcTransportError:
            raise
        except Exception as exc:  # noqa: BLE001 - normalize to the shared error type
            raise RpcTransportError("shm rpc failed: %s" % exc) from exc
        out = dict(envelope)
        out.setdefault("ok", True)
        out["method"] = method
        if self.account_id:
            out.setdefault("account_id", self.account_id)
        return out

    def __enter__(self) -> "BigQmtShmRpcClient":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()
