"""Loopback-only HTTPS fixture for DuckIce transport and cancellation tests.

The fixture never creates an outbound connection. It binds only to a literal
loopback IP address and serves deterministic in-memory objects over TLS. The
checked-in local CA and server certificate live under ``certs/`` beside this module.

Public API signatures::

    HttpsServer(
        objects: Mapping[str, bytes] | None = None, *,
        host: str = "127.0.0.1", port: int = 0, status: int = 200,
        delay: float = 0.0, truncate_after: int | None = None,
        disconnect: bool = False, ignore_range: bool = False,
        content_range_override: str | None = None,
    ) -> HttpsServer
    server.start() -> HttpsServer
    server.close() -> None
    server.base_url -> str
    server.object_url(name: str) -> str
    server.marker_url -> str
    server.ca_certificate_path -> pathlib.Path
    server.add_object(name: str, body: bytes) -> None
    server.configure(
        path: str, *, status: int = 200, delay: float = 0.0,
        truncate_after: int | None = None, disconnect: bool = False,
        ignore_range: bool = False, content_range_override: str | None = None,
    ) -> None
    server.clear_configuration(path: str | None = None) -> None
    server.hold_next_request(path: str | None = None) -> RequestBarrier
    server.logs -> tuple[RequestLog, ...]
    server.reset_logs() -> None
    server.bytes_for(
        object_name: str, byte_range: tuple[int, int] | None = None,
    ) -> int
    server.bytes_by_object_range() -> dict[tuple[str, tuple[int, int] | None], int]
    barrier.wait_until_entered(timeout: float | None = 5.0) -> bool
    barrier.release() -> None

Use ``with HttpsServer(...) as server:`` to start and stop it. The marker
endpoint is ``/marker``; its response body contains the request's independent
random marker, also returned in ``X-Response-Marker``. Objects are served at
``/objects/<percent-encoded-name>``. A single satisfiable byte range returns
206; an unsatisfiable range returns 416 with ``Content-Range: bytes */N``.
Malformed, multi-range, or ``If-Range`` requests are ignored and receive the
full 200 body; Range is applied only to GET requests.

Each log record includes a UUID request ID, marker, request and response range,
body bytes successfully written, object payload bytes successfully written,
and ``time.monotonic_ns()`` phase timestamps (``accepted``, barrier entry and
release, response ready, headers sent, body start and finish, disconnect, and
request finish). Byte ranges in logs are inclusive, matching the HTTP Range
header. ``truncate_after`` declares the full response
length, writes the configured prefix, then closes the connection. ``disconnect``
closes before sending response headers. ``delay`` is applied before response
headers; barriers are entered before the delay and response construction.
"""

from __future__ import annotations

import ipaddress
import math
import re
import secrets
import socket
import ssl
import threading
import time
import uuid
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Mapping
from urllib.parse import quote, unquote, urlsplit


_FIXTURE_DIR = Path(__file__).resolve().parent
_CERT_DIR = _FIXTURE_DIR / "certs"
_CA_CERTIFICATE = _CERT_DIR / "ca.pem"
_SERVER_CERTIFICATE = _CERT_DIR / "server.pem"
_SERVER_KEY = _CERT_DIR / "server-key.pem"
_RANGE_RE = re.compile(r"^bytes=(\d*)-(\d*)$", re.IGNORECASE)
_WRITE_CHUNK = 16 * 1024


@dataclass(frozen=True)
class RequestLog:
    """Snapshot of one request; phase values are monotonic nanoseconds."""

    request_id: str
    response_marker: str
    method: str
    path: str
    object_name: str | None
    range_header: str | None
    byte_range: tuple[int, int] | None
    status: int | None
    content_range: str | None
    bytes_written: int
    object_bytes_written: int
    disconnected: bool
    truncated: bool
    phases_ns: Mapping[str, int]


@dataclass
class _RequestState:
    request_id: str
    response_marker: str
    method: str
    path: str
    object_name: str | None
    range_header: str | None
    byte_range: tuple[int, int] | None = None
    status: int | None = None
    content_range: str | None = None
    bytes_written: int = 0
    object_bytes_written: int = 0
    disconnected: bool = False
    truncated: bool = False
    phases_ns: dict[str, int] = field(default_factory=dict)

    def snapshot(self) -> RequestLog:
        return RequestLog(
            request_id=self.request_id,
            response_marker=self.response_marker,
            method=self.method,
            path=self.path,
            object_name=self.object_name,
            range_header=self.range_header,
            byte_range=self.byte_range,
            status=self.status,
            content_range=self.content_range,
            bytes_written=self.bytes_written,
            object_bytes_written=self.object_bytes_written,
            disconnected=self.disconnected,
            truncated=self.truncated,
            phases_ns=dict(self.phases_ns),
        )


@dataclass(frozen=True)
class _Behavior:
    status: int
    delay: float
    truncate_after: int | None
    disconnect: bool
    ignore_range: bool = False
    content_range_override: str | None = None


class RequestBarrier:
    """One-shot gate that exposes when a matching request has reached the server."""

    def __init__(self) -> None:
        self._entered = threading.Event()
        self._released = threading.Event()

    def wait_until_entered(self, timeout: float | None = 5.0) -> bool:
        """Wait until the server has paused this request at the barrier."""
        return self._entered.wait(timeout)

    def release(self) -> None:
        """Allow the paused request to continue; safe to call more than once."""
        self._released.set()

    def _pause(self) -> None:
        self._entered.set()
        self._released.wait()


class _FixtureHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    block_on_close = False
    allow_reuse_address = True


class _FixtureHTTPServerV6(_FixtureHTTPServer):
    address_family = socket.AF_INET6


class HttpsServer:
    """In-process HTTPS object server bound exclusively to a loopback address."""

    def __init__(
        self,
        objects: Mapping[str, bytes] | None = None,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        status: int = 200,
        delay: float = 0.0,
        truncate_after: int | None = None,
        disconnect: bool = False,
        ignore_range: bool = False,
        content_range_override: str | None = None,
    ) -> None:
        try:
            address = ipaddress.ip_address(host)
        except ValueError as exc:
            raise ValueError("host must be a literal loopback IP address") from exc
        if not address.is_loopback:
            raise ValueError("HTTPS fixture may bind only to a loopback IP address")
        self._host = str(address)
        self._port = port
        self._validate_behavior(status, delay, truncate_after)
        self._default_behavior = _Behavior(status, delay, truncate_after, disconnect, ignore_range, content_range_override)
        self._objects: dict[str, bytes] = {}
        for name, body in (objects or {}).items():
            self._validate_object(name, body)
            self._objects[name] = bytes(body)

        self._lock = threading.RLock()
        self._path_behaviors: dict[str, _Behavior] = {}
        self._logs: list[_RequestState] = []
        self._barriers: list[tuple[str | None, RequestBarrier]] = []
        self._active_barriers: set[RequestBarrier] = set()
        self._httpd: _FixtureHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._ready = threading.Event()
        self._closed = False

        missing = [path for path in (_CA_CERTIFICATE, _SERVER_CERTIFICATE, _SERVER_KEY) if not path.is_file()]
        if missing:
            raise FileNotFoundError(f"HTTPS fixture certificate files are missing: {missing}")

    @staticmethod
    def _validate_behavior(
        status: int,
        delay: float,
        truncate_after: int | None,
    ) -> None:
        if not isinstance(status, int) or not 100 <= status <= 599:
            raise ValueError("status must be an HTTP status code from 100 through 599")
        if not isinstance(delay, (int, float)) or not math.isfinite(delay) or delay < 0:
            raise ValueError("delay must be a finite, non-negative number of seconds")
        if truncate_after is not None and (not isinstance(truncate_after, int) or truncate_after < 0):
            raise ValueError("truncate_after must be a non-negative integer or None")

    @staticmethod
    def _validate_object(name: str, body: bytes) -> None:
        if not isinstance(name, str) or not name:
            raise ValueError("object names must be non-empty strings")
        if not isinstance(body, (bytes, bytearray, memoryview)):
            raise TypeError("object bodies must be bytes-like")

    @staticmethod
    def _route_path(path: str) -> str:
        if not isinstance(path, str):
            raise TypeError("path must be a string")
        return urlsplit(path).path or "/"

    @property
    def ca_certificate_path(self) -> Path:
        """Path to the local CA certificate for a test client's trust store."""
        return _CA_CERTIFICATE

    @property
    def base_url(self) -> str:
        """HTTPS origin; available after ``start`` or inside the context manager."""
        with self._lock:
            if self._httpd is None:
                raise RuntimeError("HTTPS fixture has not been started")
            host = f"[{self._host}]" if ":" in self._host else self._host
            return f"https://{host}:{self._httpd.server_address[1]}"

    @property
    def marker_url(self) -> str:
        return f"{self.base_url}/marker"

    @property
    def logs(self) -> tuple[RequestLog, ...]:
        """Thread-safe snapshots of all requests, including in-flight requests."""
        with self._lock:
            return tuple(record.snapshot() for record in self._logs)

    def start(self) -> HttpsServer:
        """Bind the loopback listener, start its request thread, and return self."""
        with self._lock:
            if self._closed:
                raise RuntimeError("a closed HTTPS fixture cannot be restarted")
            if self._httpd is not None:
                return self

            address = ipaddress.ip_address(self._host)
            server_class = _FixtureHTTPServerV6 if address.version == 6 else _FixtureHTTPServer
            httpd = server_class((self._host, self._port), _FixtureHandler)
            tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            tls.minimum_version = ssl.TLSVersion.TLSv1_2
            tls.load_cert_chain(str(_SERVER_CERTIFICATE), str(_SERVER_KEY))
            httpd.socket = tls.wrap_socket(httpd.socket, server_side=True)
            httpd.fixture = self
            self._httpd = httpd
            self._ready.clear()
            self._thread = threading.Thread(target=self._serve, name="duckice-https-fixture", daemon=True)
            self._thread.start()
        if not self._ready.wait(timeout=5):
            self.close()
            raise RuntimeError("HTTPS fixture server thread did not start")
        return self

    def _serve(self) -> None:
        httpd = self._httpd
        if httpd is None:
            return
        self._ready.set()
        httpd.serve_forever()

    def close(self) -> None:
        """Release barriers, stop the listener, and wait for its server thread."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            httpd = self._httpd
            thread = self._thread
            barriers = [barrier for _, barrier in self._barriers]
            barriers.extend(self._active_barriers)
            self._barriers.clear()
        for barrier in barriers:
            barrier.release()
        if httpd is not None:
            if thread is not None and thread.is_alive():
                httpd.shutdown()
            httpd.server_close()
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=5)

    def __enter__(self) -> HttpsServer:
        return self.start()

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()

    def object_url(self, name: str) -> str:
        """Return the URL for an object registered under ``name``."""
        return f"{self.base_url}/objects/{quote(name, safe='')}"

    def add_object(self, name: str, body: bytes) -> None:
        """Add or replace a deterministic in-memory object body."""
        self._validate_object(name, body)
        with self._lock:
            self._objects[name] = bytes(body)

    def configure(
        self,
        path: str,
        *,
        status: int = 200,
        delay: float = 0.0,
        truncate_after: int | None = None,
        disconnect: bool = False,
        ignore_range: bool = False,
        content_range_override: str | None = None,
    ) -> None:
        """Set behavior for a URL path, replacing any prior path configuration."""
        self._validate_behavior(status, delay, truncate_after)
        with self._lock:
            self._path_behaviors[self._route_path(path)] = _Behavior(
                status=status,
                delay=float(delay),
                truncate_after=truncate_after,
                disconnect=bool(disconnect),
                ignore_range=bool(ignore_range),
                content_range_override=content_range_override,
            )

    def clear_configuration(self, path: str | None = None) -> None:
        """Clear one path override or all path overrides."""
        with self._lock:
            if path is None:
                self._path_behaviors.clear()
            else:
                self._path_behaviors.pop(self._route_path(path), None)

    def hold_next_request(self, path: str | None = None) -> RequestBarrier:
        """Pause the next request, optionally only when its URL path matches."""
        barrier = RequestBarrier()
        route_path = self._route_path(path) if path is not None else None
        with self._lock:
            if self._closed:
                raise RuntimeError("cannot add a barrier to a closed HTTPS fixture")
            self._barriers.append((route_path, barrier))
        return barrier

    def reset_logs(self) -> None:
        """Discard completed and in-flight log records."""
        with self._lock:
            self._logs.clear()

    def bytes_for(
        self,
        object_name: str,
        byte_range: tuple[int, int] | None = None,
    ) -> int:
        """Return object payload bytes written, optionally for an inclusive range."""
        with self._lock:
            return sum(
                record.object_bytes_written
                for record in self._logs
                if record.object_name == object_name
                and (byte_range is None or record.byte_range == byte_range)
            )

    def bytes_by_object_range(self) -> dict[tuple[str, tuple[int, int] | None], int]:
        """Return accumulated payload byte counts keyed by object and inclusive range."""
        totals: dict[tuple[str, tuple[int, int] | None], int] = {}
        with self._lock:
            for record in self._logs:
                if record.object_name is None or record.object_bytes_written == 0:
                    continue
                key = (record.object_name, record.byte_range)
                totals[key] = totals.get(key, 0) + record.object_bytes_written
        return totals

    def _begin_request(
        self,
        method: str,
        path: str,
        object_name: str | None,
        range_header: str | None,
    ) -> _RequestState:
        record = _RequestState(
            request_id=str(uuid.uuid4()),
            response_marker=secrets.token_hex(16),
            method=method,
            path=path,
            object_name=object_name,
            range_header=range_header,
        )
        record.phases_ns["accepted"] = time.monotonic_ns()
        with self._lock:
            self._logs.append(record)
        return record

    def _phase(self, record: _RequestState, phase: str) -> None:
        with self._lock:
            record.phases_ns[phase] = time.monotonic_ns()

    def _set_response_metadata(
        self,
        record: _RequestState,
        *,
        status: int,
        byte_range: tuple[int, int] | None,
        content_range: str | None,
    ) -> None:
        with self._lock:
            record.status = status
            record.byte_range = byte_range
            record.content_range = content_range

    def _set_request_flags(
        self,
        record: _RequestState,
        *,
        disconnected: bool | None = None,
        truncated: bool | None = None,
    ) -> None:
        with self._lock:
            if disconnected is not None:
                record.disconnected = disconnected
            if truncated is not None:
                record.truncated = truncated

    def _record_write(self, record: _RequestState, count: int, is_object: bool) -> None:
        with self._lock:
            record.bytes_written += count
            if is_object:
                record.object_bytes_written += count

    def _config_for(self, path: str) -> _Behavior:
        with self._lock:
            return self._path_behaviors.get(path, self._default_behavior)

    def _object_for_path(self, path: str) -> tuple[str | None, bytes | None]:
        prefix = "/objects/"
        if not path.startswith(prefix):
            return None, None
        name = unquote(path[len(prefix):])
        with self._lock:
            body = self._objects.get(name)
        return (name, body) if body is not None else (None, None)

    def _take_barrier(self, path: str) -> RequestBarrier | None:
        with self._lock:
            for index, (barrier_path, barrier) in enumerate(self._barriers):
                if barrier_path is None or barrier_path == path:
                    self._barriers.pop(index)
                    self._active_barriers.add(barrier)
                    return barrier
        return None

    def _finish_barrier(self, barrier: RequestBarrier) -> None:
        with self._lock:
            self._active_barriers.discard(barrier)


class _UnsatisfiableRange:
    pass


_UNSATISFIABLE = _UnsatisfiableRange()


def _parse_range(value: str | None, length: int) -> tuple[int, int] | None | _UnsatisfiableRange:
    """Parse one RFC 9110 byte range; ignore malformed and multi-range values."""
    if value is None or "," in value:
        return None
    match = _RANGE_RE.fullmatch(value.strip())
    if match is None:
        return None
    first, last = match.groups()
    if not first and not last:
        return None
    if not first:
        suffix_length = int(last)
        if suffix_length == 0 or length == 0:
            return _UNSATISFIABLE
        return (max(0, length - suffix_length), length - 1)

    start = int(first)
    end = int(last) if last else length - 1
    if last and start > end:
        return None
    if length == 0 or start >= length:
        return _UNSATISFIABLE
    return (start, min(end, length - 1))


class _FixtureHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: _FixtureHTTPServer

    def log_message(self, format: str, *args: object) -> None:
        return

    def do_GET(self) -> None:
        self._handle_request(send_body=True)

    def do_HEAD(self) -> None:
        self._handle_request(send_body=False)

    def do_POST(self) -> None:
        self._handle_request(send_body=True)

    def _handle_request(self, *, send_body: bool) -> None:
        fixture: HttpsServer = self.server.fixture
        path = urlsplit(self.path).path or "/"
        object_name, object_body = fixture._object_for_path(path)
        range_header = self.headers.get("Range") if path.startswith("/objects/") else None
        record = fixture._begin_request(self.command, path, object_name, range_header)
        behavior = fixture._config_for(path)
        is_marker = path == "/marker"

        try:
            barrier = fixture._take_barrier(path)
            if barrier is not None:
                fixture._phase(record, "barrier_entered")
                try:
                    barrier._pause()
                finally:
                    fixture._finish_barrier(barrier)
                fixture._phase(record, "barrier_released")

            if behavior.delay:
                time.sleep(behavior.delay)

            marker_body = record.response_marker.encode("ascii") + b"\n"
            status = behavior.status
            content_range: str | None = None
            range_used: tuple[int, int] | None = None
            is_object_payload = False

            if is_marker:
                body = marker_body
            elif object_body is None:
                status = 404 if behavior.status == 200 else behavior.status
                body = f"fixture response status {status}\n".encode("ascii")
            elif behavior.status != 200:
                body = f"fixture response status {behavior.status}\n".encode("ascii")
            else:
                parsed_range = (
                    _parse_range(range_header, len(object_body))
                    if self.command == "GET" and self.headers.get("If-Range") is None and not behavior.ignore_range
                    else None
                )
                if parsed_range is _UNSATISFIABLE:
                    status = 416
                    content_range = f"bytes */{len(object_body)}"
                    body = b""
                elif parsed_range is not None:
                    range_used = parsed_range
                    status = 206
                    content_range = f"bytes {range_used[0]}-{range_used[1]}/{len(object_body)}"
                    body = object_body[range_used[0]:range_used[1] + 1]
                    is_object_payload = True
                else:
                    body = object_body
                    is_object_payload = True

            if status in (204, 205, 304) or 100 <= status < 200:
                body = b""
                is_object_payload = False
            fixture._phase(record, "response_ready")

            if behavior.disconnect:
                fixture._set_request_flags(record, disconnected=True)
                self.close_connection = True
                fixture._phase(record, "disconnected")
                self._close_socket()
                return

            declared_length = len(body)
            self.send_response(status)
            self.send_header("X-Request-ID", record.request_id)
            self.send_header("X-Response-Marker", record.response_marker)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(declared_length))
            if object_name is not None:
                self.send_header("Accept-Ranges", "bytes")
            sent_content_range = behavior.content_range_override if behavior.content_range_override is not None else content_range
            if sent_content_range is not None:
                self.send_header("Content-Range", sent_content_range)
            self.send_header("Content-Type", "application/octet-stream" if is_object_payload else "text/plain; charset=utf-8")
            self.end_headers()
            fixture._set_response_metadata(
                record,
                status=status,
                byte_range=range_used,
                content_range=sent_content_range,
            )
            fixture._phase(record, "headers_sent")

            if not send_body:
                fixture._phase(record, "body_started")
                fixture._phase(record, "body_finished")
                return

            limit = declared_length
            truncated = behavior.truncate_after is not None and behavior.truncate_after < declared_length
            if truncated:
                limit = behavior.truncate_after
                fixture._set_request_flags(record, truncated=True)
            payload = body[:limit]
            fixture._phase(record, "body_started")
            self._write_body(fixture, record, payload, is_object_payload)
            fixture._phase(record, "body_finished")

            if truncated:
                fixture._set_request_flags(record, disconnected=True)
                self.close_connection = True
                fixture._phase(record, "disconnected")
                self._close_socket()
        except (BrokenPipeError, ConnectionResetError, ssl.SSLError, OSError):
            fixture._set_request_flags(record, disconnected=True)
            self.close_connection = True
            fixture._phase(record, "disconnected")
            self._close_socket()
        finally:
            fixture._phase(record, "finished")

    def _write_body(
        self,
        fixture: HttpsServer,
        record: _RequestState,
        payload: bytes,
        is_object_payload: bool,
    ) -> None:
        for offset in range(0, len(payload), _WRITE_CHUNK):
            chunk = payload[offset:offset + _WRITE_CHUNK]
            written = self.wfile.write(chunk)
            self.wfile.flush()
            if written is None:
                written = len(chunk)
            fixture._record_write(record, written, is_object_payload)
            if written != len(chunk):
                raise OSError("short write to HTTPS client")

    def _close_socket(self) -> None:
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.connection.close()
        except OSError:
            pass
