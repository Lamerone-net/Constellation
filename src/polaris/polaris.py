#!/usr/bin/env python3
"""Polaris node registry and status API (Python 3.11+, standard library only)."""

from __future__ import annotations

import argparse
import hashlib
import hmac
import http.client
import ipaddress
import json
import os
import re
import secrets
import socket
import ssl
import subprocess
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import Callable, TypeVar
from urllib.parse import parse_qs


DEFAULT_REGISTRY = Path(__file__).resolve().with_name("stars.json")
STAR_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
MAX_STATUS_BYTES = 1_000_000
MAX_ENROLLMENT_BYTES = 16_384
ENROLLMENT_SECONDS = 900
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


def write_atomic(path: Path, contents: bytes) -> None:
    temporary = NamedTemporaryFile(
        mode="wb", dir=path.parent, prefix=f".{path.name}.", delete=False
    )
    temporary_path = Path(temporary.name)
    try:
        with temporary:
            temporary.write(contents)
            temporary.flush()
            os.fsync(temporary.fileno())
        retry_sharing_violation(lambda: os.replace(temporary_path, path))
    finally:
        temporary_path.unlink(missing_ok=True)


@contextmanager
def locked_path(path: Path) -> Iterator[None]:
    # Keep one lock file for all writers. Deleting it after a write could split the lock.
    with path.with_name(f"{path.name}.lock").open("a+b") as lock:
        if os.name == "nt":
            import msvcrt

            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)

        yield


def update_registry(path: Path, star_id: str, replacement: Star | None) -> None:
    with locked_path(path):
        stars = load_registry(path)
        if replacement is not None:
            stars[star_id] = replacement
        else:
            if star_id not in stars:
                raise ValueError(f"unknown node: {star_id}")
            del stars[star_id]
        payload = {"stars": [asdict(star) for star in stars.values()]}
        write_atomic(path, (json.dumps(payload, indent=2) + "\n").encode("utf-8"))


def token_from_env(name: str) -> str | None:
    value = os.environ.get(name)
    if value and any(not 33 <= ord(char) <= 126 for char in value):
        raise ValueError(f"{name} must be an ASCII bearer token without spaces")
    return value or None


def openssl(*args: str | Path) -> bytes:
    try:
        return subprocess.run(
            ["openssl", *map(str, args)], check=True, capture_output=True,
            stdin=subprocess.DEVNULL, timeout=30,
        ).stdout
    except FileNotFoundError as exc:
        raise ValueError("OpenSSL is required to manage certificates") from exc
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        raise ValueError(f"OpenSSL {args[0]} failed. Check the certificate, key, or request.") from exc


def certificate_ips(ips: tuple[str, ...]) -> tuple[str, ...]:
    addresses = {}
    for ip in ips:
        address = ipaddress.ip_address(ip)
        if address.is_unspecified or "%" in ip:
            raise ValueError("certificate IP must be a specific address without a scope ID")
        addresses[str(address)] = None
    if not addresses:
        raise ValueError("provide at least one certificate IP")
    return tuple(addresses)


class CertificateAuthority:
    def __init__(self, directory: Path) -> None:
        self.cert = directory / "cert.crt"
        self.key = directory / "cert.key"

    def require_keys(self) -> None:
        if not (self.cert.is_file() and self.key.is_file()):
            raise ValueError("cert.crt and cert.key are required in the Polaris installation directory")

    def initialize(self) -> None:
        with locked_path(self.cert):
            if self.cert.exists() or self.key.exists():
                self.require_keys()
                return
            with TemporaryDirectory() as temporary:
                stage = Path(temporary)
                cert, key = stage / "cert.crt", stage / "cert.key"
                openssl(
                    "req", "-x509", "-newkey", "rsa:3072", "-nodes", "-sha256", "-days", "3650",
                    "-subj", "/CN=Constellation CA", "-addext", "basicConstraints=critical,CA:TRUE,pathlen:0",
                    "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-addext", "subjectKeyIdentifier=hash",
                    "-out", cert, "-keyout", key,
                )
                write_atomic(self.key, key.read_bytes())
                write_atomic(self.cert, cert.read_bytes())

    def verify_server(self, cert: Path, ip: str | None = None) -> None:
        options = ["-verify_ip", ip] if ip is not None else []
        openssl("verify", "-purpose", "sslserver", "-no-CApath", "-CAfile", self.cert, *options, cert)

    def sign(self, request: bytes, *ips: str) -> bytes:
        alternative_names = ",".join(f"IP:{address}" for address in certificate_ips(ips))
        with TemporaryDirectory() as temporary:
            stage = Path(temporary)
            csr, extensions = stage / "node.csr", stage / "extensions.cnf"
            csr.write_bytes(request)
            extensions.write_text(
                "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
                f"extendedKeyUsage=serverAuth\nsubjectAltName={alternative_names}\n",
                encoding="ascii",
            )
            return openssl(
                "x509", "-req", "-in", csr, "-CA", self.cert, "-CAkey", self.key,
                "-set_serial", "0x" + secrets.token_hex(16), "-days", "365", "-sha256", "-extfile", extensions,
            )

    def setup_polaris(self, *ips: str) -> None:
        addresses = certificate_ips(ips)
        self.initialize()
        cert, key = self.cert.with_name("polaris.crt"), self.key.with_name("polaris.key")
        with locked_path(cert):
            if cert.is_file() and key.is_file():
                try:
                    for address in addresses:
                        self.verify_server(cert, address)
                    ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(cert, key)
                except (ValueError, ssl.SSLError):
                    pass
                else:
                    return
            with TemporaryDirectory() as temporary:
                staged_key = Path(temporary) / "polaris.key"
                key_path = key if key.is_file() else staged_key
                key_args = ("-key", key_path) if key.is_file() else ("-newkey", "rsa:2048", "-nodes", "-keyout", key_path)
                request = openssl("req", "-new", "-subj", "/CN=Constellation Polaris", *key_args)
                signed = self.sign(request, *addresses)
                if key_path == staged_key:
                    write_atomic(key, staged_key.read_bytes())
                write_atomic(cert, signed)


class EnrollmentStore:
    def __init__(self, registry: Path) -> None:
        self.registry = registry
        self.path = registry.with_name("enrollments.json")

    def load(self) -> dict:
        try:
            return json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}

    def save(self, records: dict) -> None:
        write_atomic(self.path, (json.dumps(records, indent=2) + "\n").encode("utf-8"))

    def issue_code(self, star_id: str) -> str:
        star = load_registry(self.registry).get(star_id)
        if star is None or star.scheme != "https" or ipaddress.ip_address(star.ip).is_unspecified or "%" in star.ip:
            raise ValueError("register the Star with its HTTPS IP address before issuing a code")
        code = secrets.token_urlsafe(32)
        now = time.time()
        with locked_path(self.path):
            records = {key: value for key, value in self.load().items() if value["expires_at"] > now}
            records[star_id] = {
                "ip": star.ip, "digest": hashlib.sha256(code.encode("ascii")).hexdigest(),
                "expires_at": now + ENROLLMENT_SECONDS,
            }
            self.save(records)
        return f"{star_id}:{code}"

    def redeem(self, authorization: str, request: bytes, authority: CertificateAuthority) -> bytes | None:
        star_id, _, code = authorization.removeprefix("Bearer ").partition(":")
        if not authorization.startswith("Bearer ") or not STAR_ID.fullmatch(star_id) or not code.isascii() or not code:
            return None
        digest = hashlib.sha256(code.encode("ascii")).hexdigest()
        with locked_path(self.path):
            records = self.load()
            record = records.get(star_id)
            if not record or record["expires_at"] <= time.time() or not hmac.compare_digest(record["digest"], digest):
                return None
            star = load_registry(self.registry).get(star_id)
            if star is None or star.scheme != "https" or star.ip != record["ip"]:
                return None
            certificate = authority.sign(request, star.ip)
            del records[star_id]
            self.save(records)
            return certificate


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
        authority: CertificateAuthority | None, star_token: str | None,
    ) -> None:
        self.registry = registry
        self.authorization = f"Bearer {admin_token}".encode("ascii")
        self.probe = probe
        self.tls = tls
        self.authority = authority
        self.star_token = star_token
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

    def send_json(self, status: int, data: dict[str, object], *, no_store: bool = False) -> None:
        body = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if no_store:
            self.send_header("Cache-Control", "no-store")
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

    def do_POST(self) -> None:
        authority = self.server.authority
        if self.path != "/v1/stars/enroll" or authority is None:
            self.send_json(404, {"error": "route_not_found"})
            return
        credentials = self.headers.get_all("Authorization", [])
        if len(credentials) != 1 or not credentials[0].startswith("Bearer "):
            self.send_json(401, {"error": "invalid_enrollment_code"})
            return
        lengths = self.headers.get_all("Content-Length", [])
        if (self.headers.get("Transfer-Encoding") or len(lengths) != 1 or not lengths[0].isascii()
                or not lengths[0].isdigit() or len(lengths[0]) > 5):
            self.send_json(400, {"error": "invalid_request_length"})
            return
        length = int(lengths[0])
        if not 0 < length <= MAX_ENROLLMENT_BYTES:
            self.send_json(413, {"error": "certificate_request_size"})
            return
        try:
            request = self.rfile.read(length)
        except TimeoutError:
            self.send_json(408, {"error": "request_timeout"})
            return
        header = request.partition(b"\n")[0].removesuffix(b"\r")
        if header != b"-----BEGIN CERTIFICATE REQUEST-----" or len(request) != length:
            self.send_json(400, {"error": "invalid_certificate_request"})
            return
        try:
            certificate = EnrollmentStore(self.server.registry).redeem(credentials[0], request, authority)
        except ValueError:
            self.send_json(400, {"error": "invalid_certificate_request"})
            return
        except OSError:
            self.send_json(500, {"error": "certificate_enrollment_failed"})
            return
        if certificate is None:
            self.send_json(401, {"error": "invalid_enrollment_code"})
            return
        self.send_json(
            200, {"certificate": certificate.decode("ascii"), "polaris_token": self.server.star_token}, no_store=True,
        )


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
    authority = None
    if args.enroll:
        if tls is None or star_token is None:
            raise ValueError("star enrollment requires HTTPS and POLARIS_TOKEN")
        authority = CertificateAuthority(DEFAULT_REGISTRY.parent)
        authority.require_keys()
        authority.verify_server(Path(args.tls_cert))
    probe = None
    if star_token is not None:
        probe = NodeProbe(star_token, args.probe_timeout, ssl.create_default_context(cafile=args.ca_bundle))
    load_registry(registry)
    with PolarisServer((args.host, args.port), registry, admin_token, probe, tls, authority, star_token) as server:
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
    serve.add_argument("--enroll", action="store_true", help="Enable one-time Star enrollment over HTTPS")

    tls = commands.add_parser("tls", help="Set up the Polaris certificate authority and HTTPS certificate")
    tls.add_argument("--ip", action="append", required=True, help="IP address to include in the Polaris certificate (repeatable)")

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
    enroll = actions.add_parser("enroll", help="Issue a Star enrollment code valid for 15 minutes")
    enroll.add_argument("star_id")

    args = parser.parse_args()
    try:
        registry = args.registry.resolve()
        if args.command == "serve":
            start_server(args, registry)
        elif args.command == "tls":
            CertificateAuthority(DEFAULT_REGISTRY.parent).setup_polaris(*args.ip)
        elif args.action == "enroll":
            CertificateAuthority(DEFAULT_REGISTRY.parent).require_keys()
            print(EnrollmentStore(registry).issue_code(args.star_id))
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
