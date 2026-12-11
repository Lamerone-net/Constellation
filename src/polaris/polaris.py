#!/usr/bin/env python3
"""Polaris node registry and status API (Python 3.11+, standard library only)."""

from __future__ import annotations

import argparse
import hmac
import http.client
import ipaddress
import json
import os
import re
import socket
import ssl
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Callable, TypeVar
from urllib.parse import parse_qs


DEFAULT_REGISTRY = Path(__file__).resolve().with_name("stars.json")
STAR_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
MAX_STATUS_BYTES = 1_000_000
ClientAddress = tuple[str, int] | tuple[str, int, int, int]
T = TypeVar("T")


@dataclass(frozen=True)
class Star:
    star_id: str
    ip: str
    port: int = 8450
    scheme: str = "https"

    def __post_init__(self) -> None:
        if not isinstance(self.star_id, str) or not STAR_ID.fullmatch(self.star_id):
            raise ValueError("star_id must start with a letter or digit and use only letters, digits, periods, hyphens, or underscores")
        if not isinstance(self.ip, str):
            raise ValueError("ip must be an IPv4 or IPv6 address")
        address = ipaddress.ip_address(self.ip)
        object.__setattr__(self, "ip", str(address))
        if type(self.port) is not int or not 1 <= self.port <= 65535:
            raise ValueError("port must be an integer between 1 and 65535")
        if self.scheme != "https" and (self.scheme != "http" or not address.is_loopback):
            raise ValueError("use https for network nodes. http is allowed only on loopback addresses")


def retry_sharing_violation(operation: Callable[[], T]) -> T:
    # Windows readers and atomic replacement can briefly deny each other access.
    if os.name == "nt":
        for _ in range(20):
            try:
                return operation()
            except PermissionError:
                time.sleep(0.025)
    return operation()


def load_registry(path: Path) -> dict[str, Star]:
    try:
        contents = retry_sharing_violation(lambda: path.read_text(encoding="utf-8-sig"))
    except FileNotFoundError:
        return {}
    data = json.loads(contents)
    if not isinstance(data, dict) or set(data) != {"stars"} or not isinstance(data["stars"], list):
        raise ValueError("the registry must be a JSON object with a 'stars' list")
    stars: dict[str, Star] = {}
    for index, record in enumerate(data["stars"], start=1):
        try:
            star = Star(**record)
            if star.star_id in stars:
                raise ValueError(f"duplicate ID {star.star_id!r}")
        except (TypeError, ValueError) as exc:
            raise ValueError(f"registry entry {index}: {exc}") from exc
        stars[star.star_id] = star
    return stars


def save_registry(path: Path, stars: dict[str, Star]) -> None:
    payload = {"stars": [asdict(star) for star in stars.values()]}
    temporary = NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=path.parent, prefix=f".{path.name}.", delete=False
    )
    temporary_path = Path(temporary.name)
    try:
        with temporary:
            json.dump(payload, temporary, indent=2)
            temporary.write("\n")
            temporary.flush()
            os.fsync(temporary.fileno())
        retry_sharing_violation(lambda: os.replace(temporary_path, path))
    finally:
        temporary_path.unlink(missing_ok=True)


def update_registry(path: Path, star_id: str, replacement: Star | None) -> None:
    # Keep one lock file for all writers. Deleting it after a write could split the lock.
    with path.with_name(f"{path.name}.lock").open("a+b") as lock:
        if os.name == "nt":
            import msvcrt

            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)

        stars = load_registry(path)
        if replacement is not None:
            stars[star_id] = replacement
        else:
            if star_id not in stars:
                raise ValueError(f"unknown node: {star_id}")
            del stars[star_id]
        save_registry(path, stars)


def token_from_env(name: str) -> str | None:
    value = os.environ.get(name)
    if value and any(not 33 <= ord(char) <= 126 for char in value):
        raise ValueError(f"{name} must be an ASCII bearer token without spaces")
    return value or None


class NodeProbe:
    def __init__(self, token: str, timeout: int, tls: ssl.SSLContext) -> None:
        self.authorization = f"Bearer {token}"
        self.timeout = timeout
        self.tls = tls

    def __call__(self, star: Star) -> dict[str, object]:
        headers = {"Authorization": self.authorization, "Accept": "application/json"}
        connection: http.client.HTTPConnection
        if star.scheme == "https":
            connection = http.client.HTTPSConnection(star.ip, star.port, timeout=self.timeout, context=self.tls)
        else:
            connection = http.client.HTTPConnection(star.ip, star.port, timeout=self.timeout)
        try:
            connection.request("GET", "/v1/status", headers=headers)
            with connection.getresponse() as response:
                if response.status not in {200, 503}:
                    return {"status": "unavailable", "http_status": response.status}
                body = response.read(MAX_STATUS_BYTES + 1)
                if len(body) > MAX_STATUS_BYTES:
                    raise ValueError("status response too large")
                data = json.loads(body)
                if isinstance(data, dict):
                    if response.status == 503 and data.get("status") == "unavailable":
                        reason = data.get("reason")
                        return {"status": "unavailable", "reason": reason if isinstance(reason, str) else None}
                    service, models = data.get("service"), data.get("models")
                    if (
                        response.status == 200 and data.get("status") == "ready"
                        and isinstance(service, str) and service
                        and isinstance(models, list) and models and all(isinstance(model, str) for model in models)
                    ):
                        return {"status": "ready", "service": service, "models": models}
                raise ValueError("invalid status response")
        except ssl.SSLError:
            return {"status": "unreachable", "reason": "tls_error"}
        except TimeoutError:
            return {"status": "unreachable", "reason": "timeout"}
        except (OSError, http.client.HTTPException):
            return {"status": "unreachable", "reason": "connection_error"}
        except (ValueError, RecursionError):
            return {"status": "unavailable", "reason": "invalid_status_response"}
        finally:
            connection.close()


class PolarisServer(ThreadingHTTPServer):
    def __init__(
        self, address: tuple[str, int], registry: Path, admin_token: str,
        probe: NodeProbe | None, tls: ssl.SSLContext | None,
    ) -> None:
        self.registry = registry
        self.authorization = f"Bearer {admin_token}".encode("ascii")
        self.probe = probe
        self.tls = tls
        if ":" in address[0]:
            self.address_family = socket.AF_INET6
        super().__init__(address, PolarisHandler)

    def get_request(self) -> tuple[socket.socket, ClientAddress]:
        connection, address = super().get_request()
        connection.settimeout(30)
        return connection, address

    def process_request_thread(self, request: socket.socket, client_address: ClientAddress) -> None:
        if self.tls is not None:
            try:
                request = self.tls.wrap_socket(request, server_side=True)
            except OSError:
                request.close()
                return
        super().process_request_thread(request, client_address)


class PolarisHandler(BaseHTTPRequestHandler):
    server: PolarisServer

    def log_message(self, format: str, *args: object) -> None:
        return

    def send_json(self, status: int, data: dict[str, object]) -> None:
        body = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if status == 401:
            self.send_header("WWW-Authenticate", "Bearer")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        path, _, query = self.path.partition("?")
        if path == "/v1/health":
            self.send_json(200, {"status": "ok"})
            return
        if path != "/v1/stars":
            self.send_json(404, {"error": "route_not_found"})
            return
        credentials = self.headers.get_all("Authorization", [])
        if len(credentials) != 1 or not hmac.compare_digest(
            credentials[0].encode("latin-1"), self.server.authorization
        ):
            self.send_json(401, {"error": "authorization_required"})
            return
        try:
            stars = list(load_registry(self.server.registry).values())
        except (OSError, ValueError, RecursionError):
            self.send_json(500, {"error": "invalid_registry"})
            return

        nodes = [asdict(star) for star in stars]
        if stars and parse_qs(query).get("probe") == ["true"]:
            probe = self.server.probe
            if probe is None:
                self.send_json(503, {"error": "star_token_not_configured"})
                return
            with ThreadPoolExecutor(max_workers=min(8, len(stars))) as executor:
                for node, status in zip(nodes, executor.map(probe, stars), strict=True):
                    node["probe"] = status
        self.send_json(200, {"stars": nodes})


def start_server(args: argparse.Namespace, registry: Path) -> None:
    admin_token = token_from_env("POLARIS_ADMIN_TOKEN")
    star_token = token_from_env("POLARIS_TOKEN")
    if admin_token is None:
        raise ValueError("set POLARIS_ADMIN_TOKEN to access /v1/stars")
    if not 1 <= args.port <= 65535 or args.probe_timeout < 1:
        raise ValueError("set the port to a value between 1 and 65535 and use a positive probe timeout")
    if args.host == "localhost":
        local = True
    else:
        local = ipaddress.ip_address(args.host).is_loopback
    if bool(args.tls_cert) != bool(args.tls_key) or (not args.tls_cert and not local):
        raise ValueError("provide --tls-cert and --tls-key to listen outside the loopback interface")
    tls = None
    if args.tls_cert:
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(args.tls_cert, args.tls_key)
    probe = None
    if star_token is not None:
        probe = NodeProbe(star_token, args.probe_timeout, ssl.create_default_context(cafile=args.ca_bundle))
    load_registry(registry)
    with PolarisServer((args.host, args.port), registry, admin_token, probe, tls) as server:
        print(f"Polaris listening on {args.host}:{args.port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


def main() -> None:
    parser = argparse.ArgumentParser(description="Polaris, the Star node registry")
    parser.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY, help="Path to stars.json")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve", help="Start the Polaris API")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8440)
    serve.add_argument("--tls-cert", help="Polaris PEM certificate")
    serve.add_argument("--tls-key", help="Polaris PEM private key")
    serve.add_argument("--ca-bundle", help="PEM CA bundle for verifying Star certificates")
    serve.add_argument("--probe-timeout", type=int, default=3, help="I/O timeout per Star in seconds")

    stars = commands.add_parser("stars", help="Read or update the registry")
    actions = stars.add_subparsers(dest="action", required=True)
    actions.add_parser("list", help="List configured nodes")
    set_star = actions.add_parser("set", help="Add or update a node by ID")
    set_star.add_argument("star_id")
    set_star.add_argument("ip")
    set_star.add_argument("--port", type=int, default=8450)
    set_star.add_argument("--scheme", choices=("http", "https"), default="https")
    remove = actions.add_parser("remove", help="Remove a node by ID")
    remove.add_argument("star_id")

    args = parser.parse_args()
    try:
        registry = args.registry.resolve()
        if args.command == "serve":
            start_server(args, registry)
        elif args.action == "list":
            print(json.dumps({"stars": [asdict(star) for star in load_registry(registry).values()]}, indent=2))
        elif args.action == "set":
            star = Star(args.star_id, args.ip, args.port, args.scheme)
            update_registry(registry, star.star_id, star)
            print(f"Saved node {star.star_id} to {registry}")
        else:
            update_registry(registry, args.star_id, None)
            print(f"Removed node {args.star_id} from {registry}")
    except (OSError, ValueError, RecursionError) as exc:
        parser.exit(1, f"Polaris: {exc}\n")


if __name__ == "__main__":
    main()
