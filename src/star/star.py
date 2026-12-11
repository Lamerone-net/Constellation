#!/usr/bin/env python3
"""Star HTTP gateway for ds4-server and Unsloth Studio (Python 3.11+).

Run with `python star.py --help`. Set POLARIS_TOKEN for incoming requests
and UNSLOTH_API_KEY for Unsloth Studio. Star discovers the ready backend
and forwards the backend's native /v1 paths. See /v1/status for readiness.
"""

from __future__ import annotations

import argparse
import hmac
import http.client
import ipaddress
import json
import logging
import os
import socket
import ssl
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from urllib.parse import unquote, urlsplit


LOG = logging.getLogger("star")
MAX_MODEL_LIST_BYTES = 1_000_000
MODEL_OWNERS = {"ds4": "ds4.c", "unsloth": "unsloth-studio"}
INFERENCE_PATHS = frozenset({
    "/v1/chat/completions", "/v1/completions", "/v1/responses", "/v1/messages",
})
REQUEST_HEADERS = ("Accept", "Content-Type", "Anthropic-Version", "Anthropic-Beta")
RESPONSE_HEADERS = (
    "Content-Type", "Content-Encoding", "Retry-After", "Request-Id", "X-Request-Id",
)
ClientAddress = tuple[str, int] | tuple[str, int, int, int]


@dataclass(frozen=True)
class Backend:
    scheme: str
    host: str
    port: int | None
    api_key: str | None

    @classmethod
    def from_url(cls, url: str, api_key: str | None) -> Backend:
        parts = urlsplit(url)
        if (
            parts.scheme not in {"http", "https"}
            or not parts.hostname
            or parts.username is not None
            or parts.password is not None
            or parts.query
            or parts.fragment
            or parts.path.rstrip("/") not in {"", "/v1"}
        ):
            raise ValueError("backend URL must be an HTTP(S) origin, optionally ending in /v1")
        return cls(parts.scheme, parts.hostname, parts.port, api_key)

    def connect(self, timeout: int, tls: ssl.SSLContext) -> http.client.HTTPConnection:
        if self.scheme == "https":
            return http.client.HTTPSConnection(self.host, self.port, timeout=timeout, context=tls)
        return http.client.HTTPConnection(self.host, self.port, timeout=timeout)

    def authorize(self, headers: dict[str, str]) -> None:
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"

    def model_ids(self, service: str, timeout: int, tls: ssl.SSLContext) -> tuple[str, ...]:
        headers = {"Accept": "application/json"}
        self.authorize(headers)
        connection = self.connect(timeout, tls)
        try:
            connection.request("GET", "/v1/models", headers=headers)
            with connection.getresponse() as response:
                if response.status != 200:
                    return ()
                payload = response.read(MAX_MODEL_LIST_BYTES + 1)
            if len(payload) > MAX_MODEL_LIST_BYTES:
                return ()
            data = json.loads(payload)
        except (OSError, http.client.HTTPException, ValueError, RecursionError):
            return ()
        finally:
            connection.close()

        models = data.get("data") if isinstance(data, dict) else None
        if not isinstance(models, list):
            return ()
        # Both server implementations identify their entries with owned_by.
        # Studio also lists unloaded models and models for other modalities.
        return tuple(sorted({
            model["id"] for model in models
            if isinstance(model, dict) and model.get("owned_by") == MODEL_OWNERS[service]
            and isinstance(model.get("id"), str) and model["id"]
            and (service != "unsloth" or (model.get("loaded") is True and not model.get("task")))
        }))


@dataclass(frozen=True)
class ReadyBackend:
    service: str
    backend: Backend
    models: tuple[str, ...]


class StarServer(ThreadingHTTPServer):
    def __init__(
        self,
        address: tuple[str, int],
        backends: dict[str, Backend],
        token: str,
        upstream_timeout: int,
        max_body_bytes: int,
        upstream_tls: ssl.SSLContext,
        server_tls: ssl.SSLContext | None,
        probe_interval: int,
        probe_timeout: int,
    ) -> None:
        self.backends = backends
        self.authorization = f"Bearer {token}".encode("ascii")
        self.upstream_timeout = upstream_timeout
        self.max_body_bytes = max_body_bytes
        self.upstream_tls = upstream_tls
        self.server_tls = server_tls
        self.probe_interval = probe_interval
        self.probe_timeout = probe_timeout
        self.ready_backends: tuple[ReadyBackend, ...] = ()
        # http.server uses an IPv4 listener by default.
        if ":" in address[0]:
            self.address_family = socket.AF_INET6
        super().__init__(address, StarHandler)

    def monitor_backends(self, stop: Event) -> None:
        while not stop.is_set():
            ready = []
            for service, backend in self.backends.items():
                models = backend.model_ids(service, self.probe_timeout, self.upstream_tls)
                if models:
                    ready.append(ReadyBackend(service, backend, models))
            # Publish the full probe cycle at once so each request sees one snapshot.
            snapshot = tuple(ready)
            if snapshot != self.ready_backends:
                self.ready_backends = snapshot
                LOG.info("ready_services=%s", ",".join(item.service for item in snapshot) or "none")
            stop.wait(self.probe_interval)

    def get_request(self) -> tuple[socket.socket, ClientAddress]:
        connection, address = super().get_request()
        connection.settimeout(30)
        return connection, address

    def process_request_thread(self, request: socket.socket, client_address: ClientAddress) -> None:
        if self.server_tls:
            try:
                request = self.server_tls.wrap_socket(request, server_side=True)
            except OSError:
                request.close()
                return
        super().process_request_thread(request, client_address)


class StarHandler(BaseHTTPRequestHandler):
    server: StarServer
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: object) -> None:
        # The request line may contain user data. Log only explicit gateway events.
        return

    def send_json(self, status: int, data: dict[str, object]) -> None:
        content = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Connection", "close")
        if status == 401:
            self.send_header("WWW-Authenticate", "Bearer")
        self.end_headers()
        self.wfile.write(content)

    def do_GET(self) -> None:
        self.dispatch()

    def do_POST(self) -> None:
        self.dispatch()

    def dispatch(self) -> None:
        self.close_connection = True
        try:
            try:
                self.route_request()
            except RequestError as error:
                self.send_json(error.status, {"error": error.code})
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            LOG.debug("Client connection closed")

    def route_request(self) -> None:
        if not self.path.isascii():
            raise RequestError(400, "url_encoding_required")
        path, _, query = self.path.partition("?")
        if self.command == "GET" and path == "/v1/health":
            self.send_json(200, {"status": "ok"})
            return

        credentials = self.headers.get_all("Authorization", [])
        if len(credentials) != 1 or not hmac.compare_digest(
            credentials[0].encode("latin-1"), self.server.authorization
        ):
            raise RequestError(401, "authorization_required")

        snapshot = self.server.ready_backends
        if self.command == "GET" and path == "/v1/status":
            self.send_status(snapshot)
            return
        if not self.can_forward(path):
            raise RequestError(404, "route_not_found")
        if len(snapshot) != 1:
            raise RequestError(503, self.unavailable_reason(snapshot))

        active = snapshot[0]
        body = self.read_body() if self.command == "POST" else None
        target = f"{path}?{query}" if query else path
        self.forward(active.service, active.backend, target, body)

    @staticmethod
    def unavailable_reason(snapshot: tuple[ReadyBackend, ...]) -> str:
        return "multiple_backends_ready" if snapshot else "no_backend_ready"

    def send_status(self, snapshot: tuple[ReadyBackend, ...]) -> None:
        if len(snapshot) == 1:
            active = snapshot[0]
            self.send_json(200, {"status": "ready", "service": active.service, "models": active.models})
            return
        self.send_json(503, {
            "status": "unavailable",
            "service": None,
            "models": [],
            "reason": self.unavailable_reason(snapshot),
            "ready_services": [item.service for item in snapshot],
        })

    def can_forward(self, path: str) -> bool:
        if self.command == "POST":
            return path in INFERENCE_PATHS
        if path == "/v1/models":
            return True
        model = path.removeprefix("/v1/models/")
        decoded = unquote(model)
        # Studio accepts model IDs with literal or URL-encoded slashes.
        return (
            model != path and bool(model)
            and all(part not in {"", ".", ".."} for part in decoded.split("/"))
            and "\\" not in decoded and "%" not in decoded and decoded.isprintable()
        )

    def read_body(self) -> bytes:
        if self.headers.get("Transfer-Encoding") is not None:
            raise RequestError(400, "transfer_encoding_unsupported")
        lengths = self.headers.get_all("Content-Length", [])
        if len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdigit():
            raise RequestError(411, "content_length_required")
        try:
            length = int(lengths[0])
        except ValueError:
            raise RequestError(413, "payload_too_large") from None
        if length > self.server.max_body_bytes:
            raise RequestError(413, "payload_too_large")
        try:
            body = self.rfile.read(length)
        except TimeoutError:
            raise RequestError(408, "request_timeout") from None
        if len(body) != length:
            raise RequestError(400, "incomplete_payload")
        return body

    def forward(self, service: str, backend: Backend, path: str, body: bytes | None) -> None:
        headers = {name: self.headers[name] for name in REQUEST_HEADERS if name in self.headers}
        backend.authorize(headers)

        connection = backend.connect(self.server.upstream_timeout, self.server.upstream_tls)
        try:
            try:
                connection.request(self.command, path, body=body, headers=headers)
                response = connection.getresponse()
            except TimeoutError:
                raise RequestError(504, "backend_timeout") from None
            except (OSError, http.client.HTTPException):
                raise RequestError(502, "backend_unavailable") from None

            with response:
                self.send_response(response.status)
                self.send_header("Connection", "close")
                for name in RESPONSE_HEADERS:
                    value = response.getheader(name)
                    if value is not None:
                        self.send_header(name, value)
                if not response.chunked and response.length is not None:
                    self.send_header("Content-Length", str(response.length))
                self.end_headers()
                LOG.info("service=%s method=%s status=%s", service, self.command, response.status)

                # read1 avoids waiting for a full buffer before relaying live SSE.
                while True:
                    try:
                        chunk = response.read1(65536)
                    except (OSError, http.client.HTTPException):
                        LOG.warning("service=%s backend_response_interrupted", service)
                        break
                    if not chunk:
                        break
                    self.wfile.write(chunk)
        finally:
            connection.close()


class RequestError(Exception):
    def __init__(self, status: int, code: str) -> None:
        super().__init__(code)
        self.status = status
        self.code = code


def is_loopback(host: str) -> bool:
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return host == "localhost"


def get_token(name: str) -> str | None:
    value = os.environ.get(name)
    if value and any(not 33 <= ord(char) <= 126 for char in value):
        raise ValueError(f"{name} must be an ASCII bearer token without spaces")
    return value or None


def main() -> None:
    parser = argparse.ArgumentParser(description="HTTP gateway for DwarfStar4 and Unsloth Studio")
    parser.add_argument("--host", default="127.0.0.1", help="Listen address")
    parser.add_argument("--port", type=int, default=8450, help="Star port (default: 8450)")
    parser.add_argument("--ds4-url", default="http://127.0.0.1:8000", help="ds4-server URL")
    parser.add_argument("--unsloth-url", default="http://127.0.0.1:8888", help="Unsloth Studio URL")
    parser.add_argument("--tls-cert", help="Star PEM certificate")
    parser.add_argument("--tls-key", help="Star PEM private key")
    parser.add_argument("--ca-bundle", help="PEM CA bundle for backends reached over HTTPS")
    parser.add_argument("--timeout", type=int, default=600, help="Backend I/O timeout in seconds")
    parser.add_argument("--probe-interval", type=int, default=2, help="Delay between backend checks in seconds")
    parser.add_argument("--probe-timeout", type=int, default=2, help="I/O timeout for model discovery in seconds")
    parser.add_argument("--max-body-bytes", type=int, default=1_000_000, help="Maximum POST body size in bytes")
    args = parser.parse_args()

    if not 1 <= args.port <= 65535 or min(
        args.timeout, args.max_body_bytes, args.probe_interval, args.probe_timeout
    ) < 1:
        parser.error(
            "set the port to a value between 1 and 65535. "
            "Timeouts, the payload limit, and the interval must be positive"
        )
    if bool(args.tls_cert) != bool(args.tls_key) or (not args.tls_cert and not is_loopback(args.host)):
        parser.error("provide --tls-cert and --tls-key to listen outside the loopback interface")

    try:
        token = get_token("POLARIS_TOKEN")
        if token is None:
            parser.error("set POLARIS_TOKEN")
        backends = {
            "ds4": Backend.from_url(args.ds4_url, get_token("DS4_API_KEY")),
            "unsloth": Backend.from_url(args.unsloth_url, get_token("UNSLOTH_API_KEY")),
        }
        upstream_tls = ssl.create_default_context(cafile=args.ca_bundle)
        server_tls = None
        if args.tls_cert:
            server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server_tls.load_cert_chain(args.tls_cert, args.tls_key)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    with StarServer(
        (args.host, args.port), backends, token, args.timeout, args.max_body_bytes,
        upstream_tls, server_tls, args.probe_interval, args.probe_timeout,
    ) as server:
        stop = Event()
        monitor = Thread(target=server.monitor_backends, args=(stop,), daemon=True, name="backend-monitor")
        monitor.start()
        LOG.info("Star listening on %s:%s", args.host, args.port)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            stop.set()


if __name__ == "__main__":
    main()
