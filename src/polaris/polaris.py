#!/usr/bin/env python3
"""Polaris task queue, scheduler and Star registry (Python 3.11+, standard library only)."""

from __future__ import annotations

import argparse
import getpass
from collections import deque
from logging.handlers import RotatingFileHandler
import hashlib
import importlib
import hmac
import http.client
import ipaddress
import json
import logging
import os
import re
import secrets
import shutil
import socket
import sqlite3
import ssl
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from threading import Condition, Event, Thread
from typing import Any, Callable, TypeVar
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4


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
        if sys.platform == "win32":
            import msvcrt

            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)

        yield


class UnknownStar(ValueError):
    pass


def update_registry(path: Path, star_id: str, replacement: Star | None) -> None:
    with locked_path(path):
        stars = load_registry(path)
        if replacement is not None:
            stars[star_id] = replacement
        else:
            if star_id not in stars:
                raise UnknownStar(f"unknown node: {star_id}")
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
    addresses: dict[str, None] = {}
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

    def request(self, star: Star, method: str, path: str, payload: str | None = None) -> tuple[int, dict]:
        headers = {"Authorization": self.authorization, "Accept": "application/json",
                   "Content-Type": "application/json"}
        connection: http.client.HTTPConnection
        if star.scheme == "https":
            connection = http.client.HTTPSConnection(star.ip, star.port, timeout=self.timeout, context=self.tls)
        else:
            connection = http.client.HTTPConnection(star.ip, star.port, timeout=self.timeout)
        try:
            connection.request(method, path, body=payload.encode() if payload else None, headers=headers)
            with connection.getresponse() as response:
                limit = MAX_STATUS_BYTES if path == "/v1/status" else 32_000_000
                body = response.read(limit + 1)
                if len(body) > limit:
                    raise ValueError("Star response too large")
                data = json.loads(body)
                if not isinstance(data, dict):
                    raise ValueError("invalid Star response")
                return response.status, data
        finally:
            connection.close()

    def __call__(self, star: Star) -> dict:
        try:
            status, data = self.request(star, "GET", "/v1/status")
            return self.normalize(status, data)
        except ssl.SSLError:
            return {"status": "unreachable", "reason": "tls_error"}
        except TimeoutError:
            return {"status": "unreachable", "reason": "timeout"}
        except (OSError, http.client.HTTPException):
            return {"status": "unreachable", "reason": "connection_error"}
        except (ValueError, RecursionError):
            return {"status": "unavailable", "reason": "invalid_status_response"}

    @staticmethod
    def normalize(status: int, data: dict) -> dict:
        try:
            result: dict = {}
            if status == 503 and data.get("status") == "unavailable":
                result.update(status="unavailable", reason=data.get("reason"))
            elif status == 200 and data.get("status") == "ready":
                service, models = data.get("service"), data.get("models")
                if (not isinstance(service, str) or not service or not isinstance(models, list)
                        or not models or not all(isinstance(m, str) for m in models)):
                    raise ValueError("invalid status response")
                result.update(status="ready", service=service, models=models)
            else:
                return {"status": "unavailable", "http_status": status}
            total, busy, types = data.get("slots_total"), data.get("slots_busy"), data.get("types")
            if (type(total) is int and type(busy) is int and 0 <= busy <= total
                    and isinstance(types, list) and all(isinstance(t, str) for t in types)):
                result.update(slots_total=total, slots_busy=busy, types=types)
            services = data.get("services", [])
            if not isinstance(services, list):
                raise ValueError("invalid service inventory")
            for engine in services:
                if (not isinstance(engine, dict) or not isinstance(engine.get("name"), str)
                        or not isinstance(engine.get("models"), list)):
                    raise ValueError("invalid engine")
                for model in engine["models"]:
                    if (not isinstance(model, dict) or not isinstance(model.get("id"), str)
                            or not isinstance(model.get("types"), list)
                            or not all(isinstance(k, str) for k in model["types"])):
                        raise ValueError("invalid model")
            for field, expected in (("services", list), ("jobs", list), ("load", dict),
                                    ("activation", dict), ("state", str), ("ready_services", list)):
                if isinstance(data.get(field), expected):
                    result[field] = data[field]
            return result
        except (ValueError, RecursionError):
            return {"status": "unavailable", "reason": "invalid_status_response"}


TERMINAL = {"completed", "failed", "cancelled", "expired"}
NETWORK_ERRORS = (OSError, ValueError, RecursionError, http.client.HTTPException)
PRIVACY_NOTICE = (
    "Prompts, documents and results are confidential. Operators must not publish, share, train on "
    "or reuse them without authorization. Polaris sends work to selected Stars and may retry on "
    "another Star. Use only trusted operators. A server administrator can modify software or copy data. "
    "Star owners are responsible for their systems. Users are responsible for choosing the service and "
    "submitting only authorized data. Constellation's maintainers do not operate independent deployments. "
    "Applicable legal obligations remain in force. Polaris schedules cleanup 30 days after a task ends. "
    "Updated Stars remove job content after confirmed delivery. External engines, backups and "
    "administrator copies have separate retention policies."
)

LOG = logging.getLogger("polaris")


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="microseconds")


class ApiError(Exception):
    def __init__(self, status: int, code: str) -> None:
        super().__init__(code)
        self.status = status
        self.code = code


def validate_prompt(data: dict) -> None:
    if ("prompt" in data) == ("messages" in data):
        raise ApiError(400, "provide_prompt_or_messages")
    if "prompt" in data and (not isinstance(data["prompt"], str) or not data["prompt"].strip()):
        raise ApiError(400, "invalid_prompt")
    if "messages" in data:
        messages = data["messages"]
        if not isinstance(messages, list) or not messages or not all(isinstance(m, dict) for m in messages):
            raise ApiError(400, "invalid_messages")
    for field in ("service", "model", "target_star"):
        value = data.get(field)
        if value is not None and (not isinstance(value, str) or not value.strip() or not value.isprintable()):
            raise ApiError(400, f"invalid_{field}")
    if data.get("service") not in (None, "ds4", "unsloth", "ollama", "comfy", "mock"):
        raise ApiError(422, "unknown_service")
    if data.get("service") == "comfy" and ("prompt" not in data or data.get("params")):
        raise ApiError(400, "expected_workflow_prompt")
    if data.get("type", "llm") not in ("llm", "vision", "sound", "video", "image"):
        raise ApiError(422, "unsupported_type")
    for field, low, high in (("priority", 0, 9), ("timeout_s", 1, 86400)):
        if field in data and (type(data[field]) is not int or not low <= data[field] <= high):
            raise ApiError(400, f"invalid_{field}")
    params = data.get("params", {})
    if not isinstance(params, dict) or not isinstance(data.get("metadata", {}), dict):
        raise ApiError(400, "invalid_parameters")
    if {"messages", "model", "prompt", "stream"} & params.keys():
        raise ApiError(400, "reserved_parameter")


class Record(tuple):
    """Provide positional and named access, as in sqlite3.Row."""
    names: tuple[str, ...]

    def keys(self) -> tuple[str, ...]:
        return self.names

    def __getitem__(self, key: Any) -> Any:
        return super().__getitem__(self.names.index(key) if isinstance(key, str) else key)


def record_factory(cursor: Any) -> Callable:
    names = tuple(col.name for col in cursor.description or ())

    def make(values: tuple) -> Record:
        row = Record(values)
        row.names = names
        return row

    return make


def pg_driver() -> Any:
    packages = Path(__file__).resolve().with_name("polaris-packages")
    if packages.is_dir() and str(packages) not in sys.path:
        sys.path.insert(0, str(packages))
    try:
        return importlib.import_module("psycopg")
    except ImportError:
        raise ValueError("PostgreSQL requires psycopg. Run polaris.py --init or install psycopg[binary].") from None


def db_secret(path: Path) -> str:
    if path.is_symlink() or (os.name == "posix" and path.stat().st_mode & 0o077):
        raise ValueError(f"require a private credential file (chmod 600): {path.name}")
    value = path.read_text(encoding="utf-8").strip()
    if not value:
        raise ValueError(f"empty credential file: {path.name}")
    return value


def node_identity(root: Path) -> str:
    path = root / "polaris.id"
    with locked_path(path):
        if not path.exists():
            write_atomic(path, str(uuid4()).encode())
        return str(UUID(path.read_text().strip()))


class Postgres:
    """One serialized connection per queue. Never replay a transaction of uncertain outcome."""

    def __init__(self, dsn: str, node: str, *, federation: str = "") -> None:
        self.driver = pg_driver()
        self.dsn = dsn
        self.node = node
        self.federation = federation
        self.conn: Any = None
        self.transaction = False
        self.leader = False
        self.connect()

    def connect(self) -> None:
        try:
            params = self.driver.conninfo.conninfo_to_dict(self.dsn)
        except self.driver.Error:
            raise ValueError("invalid PostgreSQL connection settings") from None
        hosts = params.get("host", "").split(",")
        if any(h and not h.startswith("/") and h not in ("localhost", "127.0.0.1", "::1") for h in hosts):
            if params.get("sslmode") != "verify-full":
                raise ValueError("network PostgreSQL connections require sslmode=verify-full")
        try:
            self.conn = self.driver.connect(self.dsn, autocommit=True, connect_timeout=4,
                                            target_session_attrs="read-write", row_factory=record_factory,
                                            application_name="polaris-" + self.node)
            self.conn.execute("SET client_encoding='UTF8'")
            self.conn.execute("SET TIME ZONE 0")
            self.conn.execute("SET search_path=public")
            self.conn.execute("SET lock_timeout='5s'")
            self.conn.execute("SELECT set_config('constellation.node', %s, false)", (self.node,))
            if self.federation:
                self.conn.execute("SET synchronous_commit='remote_apply'")
                result = self.conn.execute("SELECT id FROM federation WHERE singleton=1").fetchone()
                if not result or result[0] != self.federation:
                    self.close()
                    raise ValueError("wrong federation database")
            self.leader = False
        except self.driver.Error as exc:
            self.close()
            raise sqlite3.OperationalError("PostgreSQL connection failed: " + type(exc).__name__) from None

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
        self.leader = False

    def execute(self, query: str, params: Any = ()) -> Any:
        if query == "BEGIN IMMEDIATE":
            if not self.transaction:
                raise ValueError("transaction context required")
            return None
        if self.conn.closed and not self.transaction:
            self.connect()
        try:
            if params:
                return self.conn.execute(query.replace("?", "%s"), params)
            return self.conn.execute(query)
        except self.driver.Error as exc:
            if not self.transaction or isinstance(exc, self.driver.OperationalError):
                self.close()
            raise sqlite3.OperationalError(f"PostgreSQL {type(exc).__name__} ({exc.sqlstate})") from None

    def __enter__(self) -> Postgres:
        if self.transaction:
            raise RuntimeError("nested queue transaction")
        self.execute("BEGIN")
        self.transaction = True
        try:
            # Serialize admissions, quota charging and assignment transitions across processes.
            self.execute("SELECT pg_advisory_xact_lock(617410,1)")
            if self.federation:
                self.check_member()
        except BaseException:
            self.__exit__(*sys.exc_info())
            raise
        return self

    def __exit__(self, kind: Any, exc: Any, trace: Any) -> None:
        try:
            if not self.conn.closed:
                self.execute("ROLLBACK" if kind else "COMMIT")
            elif kind is None:
                raise sqlite3.OperationalError("PostgreSQL connection lost during transaction")
        except sqlite3.Error:
            self.close()
            raise
        finally:
            self.transaction = False

    def check_member(self) -> None:
        if not self.execute("SELECT 1 FROM members WHERE node_id=? AND enabled=1", (self.node,)).fetchone():
            raise sqlite3.OperationalError("Polaris is not an active federation member")
        self.require_replica()

    def require_replica(self) -> None:
        if not self.execute("""SELECT 1 WHERE NOT pg_is_in_recovery()
                AND current_setting('synchronous_standby_names') <> ''
                AND EXISTS (SELECT 1 FROM pg_stat_replication WHERE state='streaming'
                            AND sync_state IN ('sync','quorum'))""").fetchone():
            raise sqlite3.OperationalError("federation requires a synchronous PostgreSQL standby")

    def scheduler(self) -> bool:
        if self.federation:
            self.check_member()
        if not self.leader:
            self.leader = self.execute("SELECT pg_try_advisory_lock(617410,2)").fetchone()[0]
        return self.leader

    def initialize(self, scope: str) -> None:
        with self:
            self.execute("""CREATE TABLE IF NOT EXISTS deployment (
                singleton integer PRIMARY KEY CHECK(singleton=1), scope text NOT NULL, owner text NOT NULL
            )""")
            self.execute("INSERT INTO deployment VALUES(1,?,?) ON CONFLICT DO NOTHING", (scope, self.node))
            entry = self.execute("SELECT scope,owner FROM deployment").fetchone()
            if entry[0] != scope or (scope == "local" and entry[1] != self.node):
                raise ValueError("database belongs to another node or visibility scope")
            self.execute(PG_SCHEMA)


PG_SCHEMA = """
CREATE TABLE IF NOT EXISTS clients (
    client_id text PRIMARY KEY, name text NOT NULL, digest text UNIQUE NOT NULL, role text NOT NULL DEFAULT 'user',
    valid_from text, valid_until text, request_limit bigint, requests_used bigint NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS tasks (
    rowid bigint GENERATED BY DEFAULT AS IDENTITY UNIQUE, uuid text PRIMARY KEY, client_id text NOT NULL,
    type text NOT NULL, prompt text, messages text, service text, model text, target_star text,
    params text, metadata text, priority integer, timeout_s integer, status text NOT NULL, attempts integer DEFAULT 0,
    star_id text, job_id text, created_at text, dispatched_at text, datetime_start text, datetime_end text,
    output text, error text, origin_polaris text DEFAULT current_setting('constellation.node'),
    version bigint NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS queue ON tasks(status,priority DESC,created_at);
CREATE INDEX IF NOT EXISTS client_tasks ON tasks(client_id,created_at);
CREATE INDEX IF NOT EXISTS age ON tasks(datetime_end);
CREATE TABLE IF NOT EXISTS assignments (
    rowid bigint GENERATED BY DEFAULT AS IDENTITY UNIQUE, task_id text REFERENCES tasks(uuid) ON DELETE CASCADE,
    star_id text, job_id text, service text, state text, updated_at text, PRIMARY KEY(task_id,star_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active ON assignments(task_id) WHERE state IN ('active','pending');
CREATE INDEX IF NOT EXISTS worker_jobs ON assignments(star_id,state);
CREATE TABLE IF NOT EXISTS workers (
    star_id text PRIMARY KEY, digest text UNIQUE, enabled integer DEFAULT 1,
    last_seen double precision, inventory text, command text
);
CREATE TABLE IF NOT EXISTS pairing (
    singleton integer PRIMARY KEY CHECK(singleton=1), "window" text, expires double precision,
    star_id text, binding text, code_hash text, failures integer DEFAULT 0
);
CREATE TABLE IF NOT EXISTS delivery_receipts (
    star_id text, task_id text, job_id text, created_at text, rowid bigint GENERATED BY DEFAULT AS IDENTITY UNIQUE,
    PRIMARY KEY(star_id,task_id,job_id)
);
CREATE TABLE IF NOT EXISTS request_keys (
    client_id text, request_key text, task_id text REFERENCES tasks(uuid) ON DELETE CASCADE,
    payload_hash text NOT NULL, PRIMARY KEY(client_id,request_key)
);
CREATE TABLE IF NOT EXISTS imports (source text PRIMARY KEY, imported_at timestamptz DEFAULT now());
CREATE TABLE IF NOT EXISTS event_log (
    sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, event_id uuid DEFAULT gen_random_uuid(),
    origin text NOT NULL, entity text NOT NULL, entity_id text NOT NULL, operation text NOT NULL,
    version bigint, recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS tombstones (
    entity text, entity_id text, deleted_at timestamptz DEFAULT clock_timestamp(),
    PRIMARY KEY(entity,entity_id)
);
CREATE OR REPLACE FUNCTION polaris_event() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE ident text; revision bigint;
BEGIN
    IF TG_TABLE_NAME='tasks' THEN
        ident := COALESCE(NEW.uuid,OLD.uuid);
        revision := COALESCE(NEW.version,OLD.version);
    ELSIF TG_TABLE_NAME='clients' THEN
        ident := COALESCE(NEW.client_id,OLD.client_id);
    ELSIF TG_TABLE_NAME='assignments' THEN
        ident := COALESCE(NEW.task_id,OLD.task_id);
        IF TG_OP='UPDATE' AND NEW.state=OLD.state THEN RETURN NEW; END IF;
    ELSE
        ident := COALESCE(NEW.star_id,OLD.star_id);
        IF TG_OP='UPDATE' AND NEW.digest IS NOT DISTINCT FROM OLD.digest
            AND NEW.enabled=OLD.enabled AND NEW.command IS NOT DISTINCT FROM OLD.command THEN RETURN NEW; END IF;
    END IF;
    INSERT INTO event_log(origin,entity,entity_id,operation,version)
        VALUES(current_setting('constellation.node'),TG_TABLE_NAME,ident,TG_OP,revision);
    IF TG_OP='DELETE' THEN
        IF TG_TABLE_NAME <> 'assignments' THEN
            INSERT INTO tombstones(entity,entity_id) VALUES(TG_TABLE_NAME,ident)
                ON CONFLICT(entity,entity_id) DO UPDATE SET deleted_at=clock_timestamp();
        END IF;
        RETURN OLD;
    END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION bump_task_version() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.version := OLD.version + 1;
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER task_version BEFORE UPDATE ON tasks
    FOR EACH ROW EXECUTE FUNCTION bump_task_version();
DO $$
DECLARE name text;
BEGIN
    FOREACH name IN ARRAY ARRAY['tasks','clients','workers','assignments'] LOOP
        EXECUTE format('CREATE OR REPLACE TRIGGER record_event AFTER INSERT OR UPDATE OR DELETE ON %I
                        FOR EACH ROW EXECUTE FUNCTION polaris_event()',name);
    END LOOP;
END $$;
"""


FEDERATION_SCHEMA = """
CREATE TABLE IF NOT EXISTS federation (
    singleton integer PRIMARY KEY CHECK(singleton=1), id text UNIQUE NOT NULL, name text NOT NULL
);
CREATE TABLE IF NOT EXISTS members (
    node_id text PRIMARY KEY, url text UNIQUE NOT NULL, enabled integer NOT NULL DEFAULT 1,
    last_seen timestamptz, is_scheduler boolean NOT NULL DEFAULT false
);
CREATE TABLE IF NOT EXISTS invitations (
    digest text PRIMARY KEY, expires timestamptz NOT NULL
);
"""


def public_origin(value: str) -> str:
    parsed = urlsplit(value)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username is not None
            or parsed.path.rstrip("/") or parsed.query or parsed.fragment or not value.isprintable()
            or "\\" in value or parsed.port == 0):
        raise ValueError("use a public HTTPS origin without a path or credentials")
    return value.rstrip("/")


def federation_db(root: Path) -> Postgres:
    config = json.loads(db_secret(root / "federation.json"))
    db = Postgres(config["dsn"], node_identity(root), federation=str(UUID(config["id"])))
    try:
        db.check_member()
    except BaseException:
        db.close()
        raise
    return db


def peer_urls(db: Postgres) -> list[str]:
    return [r[0] for r in db.execute("SELECT url FROM members WHERE enabled=1 ORDER BY node_id")]


def register_member(root: Path, dsn: str, url: str, *, name: str = "", invitation: str = "") -> str:
    if (root / "federation.json").exists():
        raise ValueError("this node is already configured")
    url = public_origin(url)
    identifier = str(uuid4())
    node = node_identity(root)
    with closing(Postgres(dsn, node)) as db:
        db.require_replica()
        db.execute("SET synchronous_commit='remote_apply'")
        if name:
            if not re.fullmatch("[a-zA-Z0-9._-]{1,64}", name):
                raise ValueError("choose a short federation name")
            db.initialize("federated")
        with db:
            if name:
                db.execute(FEDERATION_SCHEMA)
                if db.execute("SELECT 1 FROM federation").fetchone():
                    raise ValueError("federation exists. Use federation join")
                db.execute("INSERT INTO federation VALUES(1,?,?)", (identifier, name))
            else:
                identifier = db.execute("SELECT id FROM federation WHERE singleton=1").fetchone()[0]
                digest = hashlib.sha256(invitation.encode()).hexdigest()
                if not db.execute("DELETE FROM invitations WHERE digest=? AND expires>clock_timestamp()",
                                  (digest,)).rowcount:
                    raise ValueError("invalid or expired federation invitation")
            db.execute("INSERT INTO members(node_id,url) VALUES(?,?)", (node, url))
    write_atomic(root / "federation.json", json.dumps({"id": identifier, "dsn": dsn}).encode())
    return identifier


def federation_command(root: Path, args: argparse.Namespace) -> dict:
    action = args.action
    if action in ("create", "join"):
        identifier = register_member(root, db_secret(args.dsn_file), args.url,
                                     name=args.name if action == "create" else "",
                                     invitation=getpass.getpass("Invitation: ").strip() if action == "join" else "")
        return {"federation_id": identifier, "node_id": node_identity(root), "restart_required": True}
    with closing(federation_db(root)) as db:
        if action == "pair":
            secret = secrets.token_urlsafe(32)
            with db:
                db.execute("DELETE FROM invitations WHERE expires<=clock_timestamp()")
                db.execute("INSERT INTO invitations VALUES(?,clock_timestamp()+interval '60 seconds')",
                           (hashlib.sha256(secret.encode()).hexdigest(),))
            return {"invitation": secret, "expires_in": 60}
        if action in ("remove", "leave"):
            target = db.node if action == "leave" else str(UUID(args.node_id))
            with db:
                if not db.execute("SELECT 1 FROM members WHERE enabled=1 AND node_id<>?", (target,)).fetchone():
                    raise ValueError("cannot remove the last member")
                if not db.execute("UPDATE members SET enabled=0,is_scheduler=false WHERE node_id=? AND enabled=1",
                                  (target,)).rowcount:
                    raise ValueError("unknown member")
            if target == db.node:
                (root / "federation.json").unlink()
            return {"removed": target, "restart_required": target == db.node}
        if action == "events":
            return {"events": [dict(row) for row in db.execute(
                "SELECT * FROM event_log WHERE sequence>? ORDER BY sequence LIMIT 500", (args.after,))]}
        if action == "sync":
            # A committed marker with remote_apply is a synchronous replay barrier.
            with db:
                db.execute("""INSERT INTO event_log(origin,entity,entity_id,operation)
                              VALUES(?,'federation',?,'BARRIER')""", (db.node, db.federation))
        if action == "verify":
            if db.execute("""SELECT 1 FROM tasks t JOIN tombstones d ON d.entity='tasks' AND d.entity_id=t.uuid
                             UNION ALL SELECT 1 FROM assignments WHERE state IN ('pending','active')
                             GROUP BY task_id HAVING count(*)>1""").fetchone():
                raise ValueError("federation consistency check failed")
        members = [dict(r) for r in db.execute("""SELECT node_id,url,enabled,last_seen,
            (last_seen>clock_timestamp()-interval '30 seconds') AS online,is_scheduler FROM members ORDER BY url""")]
        replicas = [dict(r) for r in db.execute("""SELECT application_name,state,sync_state,
            pg_wal_lsn_diff(pg_current_wal_lsn(),replay_lsn)::bigint AS replay_lag_bytes
            FROM pg_stat_replication""")]
        return {"federation_id": db.federation, "node_id": db.node, "members": members, "replicas": replicas,
                "sequence": db.execute("SELECT coalesce(max(sequence),0) FROM event_log").fetchone()[0]}


MIGRATION_TABLES = ("clients", "tasks", "assignments", "workers", "delivery_receipts")


def migrate_database(root: Path, dsn: str) -> dict:
    """Copy one consistent SQLite snapshot. Publish the new DSN only after verification."""
    source = root / "polaris.db"
    if (root / "postgres.dsn").exists():
        raise ValueError("PostgreSQL is already configured")
    with closing(Postgres(dsn, node_identity(root))) as pg:
        pg.initialize("local")
        if not source.exists():
            write_atomic(root / "postgres.dsn", dsn.encode())
            return {"status": "initialized", "node_id": pg.node}
        directory = root / "backups"
        directory.mkdir(mode=0o700, exist_ok=True)
        backup = directory / f"polaris-{uuid4()}.db"
        backup.touch(mode=0o600, exist_ok=False)
        with closing(sqlite3.connect(source)) as locked, closing(sqlite3.connect(backup)) as snapshot:
            locked.execute("BEGIN IMMEDIATE")
            with closing(sqlite3.connect(source)) as reader:
                reader.backup(snapshot)
            if snapshot.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                raise ValueError("SQLite backup failed integrity check")
            counts: dict[str, int] = {}
            with closing(sqlite_database(backup)) as old, pg:
                if pg.execute("SELECT 1 FROM imports").fetchone() or any(
                    pg.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone() for table in MIGRATION_TABLES
                ):
                    raise ValueError("migration requires an empty destination database")
                for table in MIGRATION_TABLES:
                    columns = [c[1] for c in old.execute(f"PRAGMA table_info({table})")]
                    target = {r[0] for r in pg.execute("""SELECT column_name FROM information_schema.columns
                            WHERE table_schema=current_schema() AND table_name=?""", (table,))}
                    if set(columns) - target:
                        raise ValueError(f"unknown source columns in {table}")
                    if "rowid" in target:
                        columns.insert(0, "rowid")
                    fields = ",".join(columns)
                    marks = ",".join("?" for _ in columns)
                    counts[table] = 0
                    for row in old.execute(f"SELECT {fields} FROM {table} ORDER BY rowid"):
                        result = pg.execute(f"INSERT INTO {table} ({fields}) VALUES ({marks}) RETURNING {fields}",
                                            tuple(row)).fetchone()
                        if tuple(row) != tuple(result):
                            raise ValueError(f"migration verification failed for {table}")
                        counts[table] += 1
                    if counts[table] != pg.execute(f"SELECT count(*) FROM {table}").fetchone()[0]:
                        raise ValueError(f"row count mismatch in {table}")
                    if "rowid" in target:
                        pg.execute(f"""SELECT setval(pg_get_serial_sequence('{table}','rowid'),
                            coalesce(max(rowid),0)+1,false) FROM {table}""")
                pg.execute("INSERT INTO imports(source) VALUES (?)", (backup.name,))
            write_atomic(root / "postgres.dsn", dsn.encode())
            return {"status": "migrated", "node_id": pg.node, "backup": str(backup), "rows": counts}


def service_active(root: Path) -> bool:
    if sys.platform != "linux" or not shutil.which("systemctl"):
        return False
    unit = root / "constellation-polaris.service"
    if not unit.is_file():
        return False
    return any(subprocess.run(["systemctl", scope, "is-active", "--quiet", unit.name],
                              capture_output=True, timeout=5).returncode == 0
               for scope in ("--system", "--user"))


def setup_postgres(root: Path, external: Path | None, port: int) -> None:
    if (root / "postgres.dsn").exists():
        with closing(open_database(root / "polaris.db")) as db:
            db.execute("SELECT 1")
        print("Existing PostgreSQL connection verified.")
        return
    if not 1 <= port <= 65535:
        raise ValueError("invalid PostgreSQL port")
    if (root / "polaris.db").exists():
        if service_active(root):
            raise ValueError("stop constellation-polaris.service before migrating")
        print("Stop the Polaris service before migrating. A private SQLite backup will be created.")
        if input("Migrate the existing database now? [y/N]: ").strip().lower() not in ("yes", "y"):
            raise ValueError("migration cancelled")
    try:
        pg_driver()
    except ValueError:
        packages = Path(__file__).resolve().with_name("polaris-packages")
        subprocess.run([sys.executable, "-m", "pip", "install", "--target", str(packages),
                        "psycopg[binary]==3.3.10"], check=True)
        importlib.invalidate_caches()
        pg_driver()
    if external:
        dsn = db_secret(external)
    else:
        if not shutil.which("docker"):
            raise ValueError("install Docker with the Compose plugin or provide --dsn-file")
        secret = root / "postgres.password"
        if not secret.exists():
            write_atomic(secret, secrets.token_hex(32).encode())
        password = db_secret(secret)
        if not re.fullmatch("[0-9a-f]{64}", password):
            raise ValueError("unexpected postgres.password format")
        compose = root / "postgres.compose.yaml"
        manifest = f"""# Generated by Constellation
services:
  postgres:
    image: postgres:18
    restart: unless-stopped
    environment:
      POSTGRES_DB: constellation
      POSTGRES_USER: polaris
      POSTGRES_PASSWORD_FILE: /run/secrets/password
      POSTGRES_INITDB_ARGS: --data-checksums
    secrets: [password]
    ports: ["127.0.0.1:{port}:5432"]
    volumes: ["./postgres:/var/lib/postgresql"]
    healthcheck:
      test: ["CMD", "pg_isready", "-h", "127.0.0.1", "-U", "polaris", "-d", "constellation"]
      interval: 3s
      timeout: 3s
      retries: 30
secrets:
  password:
    file: ./postgres.password
"""
        if compose.exists() and compose.read_text() != manifest:
            raise ValueError("existing PostgreSQL Compose file differs. Review before retrying")
        write_atomic(compose, manifest.encode())
        subprocess.run(["docker", "compose", "-p", "constellation-" + node_identity(root)[:8],
                        "-f", str(compose), "up", "-d", "--wait"], check=True)
        # Reserve the image's bootstrap role for setup. Polaris gets a dedicated non-superuser.
        app_secret = root / "polaris.password"
        if not app_secret.exists():
            write_atomic(app_secret, secrets.token_hex(32).encode())
        app_password = db_secret(app_secret)
        if not re.fullmatch("[0-9a-f]{64}", app_password):
            raise ValueError("unexpected polaris.password format")
        admin = f"postgresql://polaris:{password}@127.0.0.1:{port}/constellation"
        with closing(Postgres(admin, node_identity(root))) as db, db:
            if not db.execute("SELECT 1 FROM pg_roles WHERE rolname='constellation_app'").fetchone():
                db.execute(f"CREATE ROLE constellation_app LOGIN PASSWORD '{app_password}'")
            db.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
            db.execute("GRANT USAGE,CREATE ON SCHEMA public TO constellation_app")
        dsn = f"postgresql://constellation_app:{app_password}@127.0.0.1:{port}/constellation"
    print(json.dumps(migrate_database(root, dsn), indent=2))


def open_database(path: Path, *, federated: bool = False) -> Any:
    root = path.parent
    if federated:
        return federation_db(root)
    if (root / "postgres.dsn").is_file():
        db = Postgres(db_secret(root / "postgres.dsn"), node_identity(root))
        try:
            scope = db.execute("SELECT scope,owner FROM deployment").fetchone()
            if not scope or scope != ("local", db.node):
                raise ValueError("local database identity mismatch")
        except BaseException:
            db.close()
            raise
        return db
    return sqlite_database(path)


def sqlite_database(path: Path) -> sqlite3.Connection:
    path.touch(mode=0o600, exist_ok=True)
    db = sqlite3.connect(path, check_same_thread=False)
    db.row_factory = sqlite3.Row
    db.executescript("""
        PRAGMA journal_mode=WAL;
        PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS clients (
            client_id TEXT PRIMARY KEY, name TEXT NOT NULL, digest TEXT UNIQUE NOT NULL
        );
        CREATE TABLE IF NOT EXISTS tasks (
            uuid TEXT PRIMARY KEY, client_id TEXT NOT NULL, type TEXT NOT NULL, prompt TEXT,
            messages TEXT, service TEXT, model TEXT, target_star TEXT, params TEXT, metadata TEXT,
            priority INTEGER, timeout_s INTEGER, status TEXT NOT NULL, attempts INTEGER DEFAULT 0,
            star_id TEXT, job_id TEXT, created_at TEXT, dispatched_at TEXT,
            datetime_start TEXT, datetime_end TEXT, output TEXT, error TEXT
        );
        CREATE INDEX IF NOT EXISTS queue ON tasks(status, priority DESC, created_at);
        CREATE INDEX IF NOT EXISTS client_tasks ON tasks(client_id,created_at);
        CREATE INDEX IF NOT EXISTS age ON tasks(datetime_end);
        CREATE TABLE IF NOT EXISTS assignments (
            task_id TEXT REFERENCES tasks(uuid) ON DELETE CASCADE,
            star_id TEXT, job_id TEXT, service TEXT, state TEXT, updated_at TEXT,
            PRIMARY KEY(task_id, star_id)
        );
        CREATE INDEX IF NOT EXISTS active ON assignments(state, updated_at);
        CREATE TABLE IF NOT EXISTS workers (
            star_id TEXT PRIMARY KEY, digest TEXT UNIQUE, enabled INTEGER DEFAULT 1,
            last_seen REAL, inventory TEXT, command TEXT
        );
        CREATE TABLE IF NOT EXISTS pairing (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), window TEXT, expires REAL,
            star_id TEXT, binding TEXT, code_hash TEXT, failures INTEGER DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS worker_jobs ON assignments(star_id,state);
        CREATE TABLE IF NOT EXISTS delivery_receipts (
            star_id TEXT, task_id TEXT, job_id TEXT, created_at TEXT,
            PRIMARY KEY(star_id,task_id,job_id)
        );
    """)
    # Serialize the upgrade with concurrent server and CLI starts. Existing keys
    # keep their UUIDs and inherit the number of submissions still on record.
    with db:
        db.execute("BEGIN IMMEDIATE")
        columns = {row["name"] for row in db.execute("PRAGMA table_info(clients)")}
        if "role" not in columns:
            db.execute("ALTER TABLE clients ADD COLUMN role TEXT NOT NULL DEFAULT 'user'")
            db.execute("ALTER TABLE clients ADD COLUMN valid_from TEXT")
            db.execute("ALTER TABLE clients ADD COLUMN valid_until TEXT")
            db.execute("ALTER TABLE clients ADD COLUMN request_limit INTEGER")
            db.execute("ALTER TABLE clients ADD COLUMN requests_used INTEGER NOT NULL DEFAULT 0")
            db.execute("""UPDATE clients SET requests_used=(
                SELECT count(*) FROM tasks WHERE tasks.client_id=clients.client_id)""")
    return db


USER_FIELDS = ("name", "role", "valid_from", "valid_until", "request_limit")
USER_COLUMNS = "client_id,name,role,valid_from,valid_until,request_limit,requests_used"


def timestamp(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        try:
            moment = datetime.fromisoformat(value)
            if moment.tzinfo is not None:
                return moment.astimezone(UTC).isoformat(timespec="microseconds")
        except (ValueError, OverflowError):
            pass
    raise ApiError(400, "expected_iso_timestamp_with_timezone")


def time_range(start: object, end: object) -> tuple[str | None, str | None]:
    first, last = timestamp(start), timestamp(end)
    if first and last and first >= last:
        raise ApiError(400, "invalid_time_range")
    return first, last


def user_view(row: sqlite3.Row) -> dict:
    item = dict(row)
    limit = row["request_limit"]
    item["requests_remaining"] = None if limit is None else max(0, limit - row["requests_used"])
    return item


def users(db: sqlite3.Connection) -> dict:
    rows = db.execute(f"SELECT {USER_COLUMNS} FROM clients ORDER BY name,client_id")
    return {"users": [user_view(row) for row in rows]}


def get_user(db: sqlite3.Connection, client_id: str) -> dict:
    row = db.execute(f"SELECT {USER_COLUMNS} FROM clients WHERE client_id=?", (client_id,)).fetchone()
    if not row:
        raise ApiError(404, "user_not_found")
    return user_view(row)


def save_user(db: sqlite3.Connection, changes: dict, client_id: str | None = None) -> dict:
    if not changes or changes.keys() - set(USER_FIELDS):
        raise ApiError(400, "invalid_user_fields")
    with db:
        db.execute("BEGIN IMMEDIATE")
        user = get_user(db, client_id) if client_id is not None else {"role": "user"}
        user.update(changes)
        name, role = user.get("name"), user.get("role")
        if not isinstance(name, str) or not name.strip() or len(name) > 128 or not name.isprintable():
            raise ApiError(400, "invalid_user_name")
        if role not in ("admin", "user"):
            raise ApiError(400, "invalid_role")
        limit = user.get("request_limit")
        if limit is not None and (type(limit) is not int or not 0 <= limit < 2**63):
            raise ApiError(400, "invalid_request_limit")
        start, end = time_range(user.get("valid_from"), user.get("valid_until"))
        fields = (name.strip(), role, start, end, limit)
        if client_id is None:
            client_id, key = str(uuid4()), secrets.token_urlsafe(32)
            if getattr(db, "federation", ""):
                key = "fed." + key
            digest = hashlib.sha256(key.encode()).hexdigest()
            db.execute("""INSERT INTO clients
                (name,role,valid_from,valid_until,request_limit,client_id,digest) VALUES (?,?,?,?,?,?,?)""",
                       (*fields, client_id, digest))
            return {**get_user(db, client_id), "api_key": key}
        db.execute("""UPDATE clients SET name=?,role=?,valid_from=?,valid_until=?,request_limit=?
                      WHERE client_id=?""", (*fields, client_id))
        return get_user(db, client_id)


def delete_user(db: sqlite3.Connection, client_id: str) -> dict:
    with db:
        if not db.execute("DELETE FROM clients WHERE client_id=?", (client_id,)).rowcount:
            raise ApiError(404, "user_not_found")
    return {"client_id": client_id, "status": "deleted"}


def check_access(row: sqlite3.Row | None) -> sqlite3.Row:
    if row is None:
        raise ApiError(401, "authorization_required")
    now = utc_now()
    if row["valid_from"] and now < row["valid_from"]:
        raise ApiError(403, "access_not_started")
    if row["valid_until"] and now >= row["valid_until"]:
        raise ApiError(403, "access_expired")
    return row


def statistics(db: sqlite3.Connection, since: object = None, until: object = None) -> dict:
    first, last = time_range(since, until)
    # Group only metadata. Count missing usage separately from a reported zero.
    sql = """
        SELECT t.client_id,c.name,t.star_id,t.type,t.status,count(*) AS requests,
            count(json_extract(t.output,'$.usage.prompt_tokens')) AS usage_reports,
            total(json_extract(t.output,'$.usage.prompt_tokens')) AS input_tokens,
            total(json_extract(t.output,'$.usage.completion_tokens')) AS output_tokens,
            total(json_extract(t.output,'$.timing.inference_ms')) AS inference_ms,
            count(json_extract(t.output,'$.timing.inference_ms')) AS timings
        FROM tasks t LEFT JOIN clients c ON t.client_id=c.client_id
        WHERE t.created_at>=? AND t.created_at<?
        GROUP BY t.client_id,c.name,t.star_id,t.type,t.status
    """
    if isinstance(db, Postgres):
        sql = re.sub(r"json_extract\(t.output,'\$\.(\w+)\.(\w+)'\)",
                     r"(t.output::jsonb->'\1'->>'\2')::double precision", sql)
        sql = re.sub(r"total\((.*?)\) AS", r"coalesce(sum(\1),0) AS", sql)
    rows = db.execute(sql, (first or "", last or "9999-12-31T23:59:59.999999+00:00"))
    totals: dict = {}
    by_user: dict[str, dict] = {}
    by_star: dict[str | None, dict] = {}
    by_type: dict[str, dict] = {}
    for row in rows:
        user = by_user.setdefault(row["client_id"], {"client_id": row["client_id"], "name": row["name"]})
        star = by_star.setdefault(row["star_id"], {"star_id": row["star_id"]})
        kind = by_type.setdefault(row["type"], {"type": row["type"]})
        for bucket in (totals, user, star, kind):
            statuses = bucket.setdefault("statuses", {})
            statuses[row["status"]] = statuses.get(row["status"], 0) + row["requests"]
            for field in ("requests", "usage_reports", "input_tokens", "output_tokens", "inference_ms", "timings"):
                bucket[field] = bucket.get(field, 0) + int(row[field])
    for bucket in (totals, *by_user.values(), *by_star.values(), *by_type.values()):
        bucket.setdefault("statuses", {})
        for field in ("requests", "usage_reports", "input_tokens", "output_tokens"):
            bucket.setdefault(field, 0)
        timings = bucket.pop("timings", 0)
        elapsed = bucket.pop("inference_ms", 0)
        bucket["avg_inference_ms"] = round(elapsed / timings, 2) if timings else None
    return {"since": first, "until": last, "totals": totals, "users": list(by_user.values()),
            "stars": list(by_star.values()), "types": list(by_type.values())}



def task_view(row: sqlite3.Row, full: bool, raw: bool) -> dict:
    item = dict(row)
    item.pop("rowid", None)
    item.update(task_id=row["uuid"], started_at=row["datetime_start"], finished_at=row["datetime_end"])
    item["error"] = {"code": row["error"]} if row["error"] else None
    item["metadata"] = json.loads(row["metadata"])
    if full:
        item["params"] = json.loads(row["params"])
        item["input"] = ({"messages": json.loads(row["messages"])} if row["messages"]
                         else {"prompt": row["prompt"]})
        item.pop("messages")
        if row["output"]:
            output = json.loads(row["output"])
            if not raw:
                output.pop("raw", None)
            item["output"] = output
    else:
        for field in ("params", "messages", "prompt", "output"):
            item.pop(field, None)
    return item


class PullStar(Star):
    """Scheduler identity only. Pull nodes never have a dialable backend address."""

    def __init__(self, star_id: str) -> None:
        super().__init__(star_id, "", 0, "pull")

    def __post_init__(self) -> None:
        if not STAR_ID.fullmatch(self.star_id):
            raise ValueError("invalid Star ID")


def fingerprint(binding: str) -> str:
    return "-".join(binding[i:i + 4].upper() for i in range(0, 12, 4))


def worker_view(row: sqlite3.Row) -> dict:
    seen = row["last_seen"]
    age = time.time() - seen if seen else float("inf")
    state = "offline" if age >= 60 else "suspect" if age >= 30 else "online"
    if not row["digest"]:
        state = "revoked"
    elif not row["enabled"]:
        state = "disabled"
    return {"star_id": row["star_id"], "mode": "pull", "connection": state,
            "last_seen": datetime.fromtimestamp(seen, UTC).isoformat() if seen else None}


def pairing_cli(db: sqlite3.Connection) -> None:
    window = secrets.token_hex(16)
    with db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM pairing WHERE expires>?", (time.time(),)).fetchone():
            raise ValueError("another pairing session is active")
        db.execute("DELETE FROM pairing")
        db.execute('INSERT INTO pairing(singleton,"window",expires) VALUES (1,?,?)',
                   (window, time.time() + 180))
    print("Pairing open for 3 minutes. Run star.py --pair on the worker.", flush=True)
    try:
        while True:
            row = db.execute('SELECT * FROM pairing WHERE "window"=? AND expires>?', (window, time.time())).fetchone()
            if not row:
                raise ValueError("pairing expired or closed")
            if row["binding"]:
                break
            time.sleep(0.5)
        print(f"Star {row['star_id']}   Fingerprint {fingerprint(row['binding'])}")
        if input("Does this match the Star console? [y/N]: ").lower().strip() not in ("yes", "y"):
            raise ValueError("pairing declined")
        code = f"{secrets.randbelow(100_000_000):08d}"
        expires = time.time() + 60
        with db:
            changed = db.execute('UPDATE pairing SET expires=?,code_hash=? WHERE "window"=? AND expires>?',
                                 (expires, hashlib.sha256(code.encode()).hexdigest(), window, time.time()))
            if not changed.rowcount:
                raise ValueError("pairing expired")
        print(f"Pairing code: {code[:4]}-{code[4:]} (60 seconds, 3 attempts)", flush=True)
        while time.time() < expires:
            if not db.execute('SELECT 1 FROM pairing WHERE "window"=?', (window,)).fetchone():
                if db.execute("SELECT 1 FROM workers WHERE digest=?", (row["binding"],)).fetchone():
                    print(f"Paired {row['star_id']}")
                    return
                raise ValueError("pairing failed")
            time.sleep(0.5)
        raise ValueError("pairing expired")
    finally:
        with db:
            db.execute('DELETE FROM pairing WHERE "window"=?', (window,))


def pair_request(db: sqlite3.Connection, registry: Path, data: dict, digest: str | None) -> dict:
    # The caller holds the queue mutex. BEGIN IMMEDIATE also serializes the local CLI.
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM pairing WHERE expires>?", (time.time(),)).fetchone()
        if not row:
            raise ApiError(403, "pairing_closed")
        if digest is None:
            name, binding = data.get("star_id"), data.get("binding")
            if (not isinstance(name, str) or len(name) > 64 or not STAR_ID.fullmatch(name)
                    or not isinstance(binding, str) or not re.fullmatch("[0-9a-f]{64}", binding)):
                raise ApiError(400, "invalid_pairing_request")
            if row["binding"] and (binding != row["binding"] or name != row["star_id"]):
                raise ApiError(409, "pairing_busy")
            if ((not getattr(db, "federation", "") and name in load_registry(registry))
                    or db.execute("SELECT 1 FROM workers WHERE star_id=?", (name,)).fetchone()):
                raise ApiError(409, "star_id_in_use")
            db.execute("UPDATE pairing SET star_id=?,binding=?", (name, binding))
            return {"status": "pending"}
        if row["binding"] != digest or not row["code_hash"]:
            raise ApiError(403, "pairing_not_authorized")
        code = data.get("code")
        if (isinstance(code, str) and re.fullmatch("[0-9]{8}", code)
                and hmac.compare_digest(row["code_hash"], hashlib.sha256(code.encode()).hexdigest())):
            if not getattr(db, "federation", "") and row["star_id"] in load_registry(registry):
                raise ApiError(409, "star_id_in_use")
            db.execute("INSERT INTO workers(star_id,digest) VALUES (?,?)", (row["star_id"], digest))
            db.execute("DELETE FROM pairing")
            LOG.info("event=paired star_id=%s", row["star_id"])
            return {"star_id": row["star_id"], "status": "paired"}
        db.execute("UPDATE pairing SET failures=failures+1")
        db.execute("DELETE FROM pairing WHERE failures>=3")
    raise ApiError(403, "incorrect_pairing_code")


def manage_worker(db: sqlite3.Connection, name: str, action: str) -> dict:
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM workers WHERE star_id=?", (name,)).fetchone()
        if row is None:
            raise UnknownStar(f"unknown paired Star: {name}")
        if action == "remove":
            if db.execute("SELECT 1 FROM assignments WHERE star_id=? AND state IN ('pending','active')",
                          (name,)).fetchone():
                raise ValueError("disable this Star and wait for outstanding work before removing it")
            db.execute("UPDATE assignments SET state='closed' WHERE star_id=? AND state='cancel'", (name,))
            db.execute("DELETE FROM workers WHERE star_id=?", (name,))
            return {"star_id": name, "status": "removed"}
        if action == "revoke":
            db.execute("UPDATE workers SET enabled=0,digest=NULL,command=NULL WHERE star_id=?", (name,))
        elif action in ("disable", "enable"):
            if not row["digest"]:
                raise ValueError("revoked credentials cannot be enabled")
            db.execute("UPDATE workers SET enabled=?, command=NULL WHERE star_id=?", (int(action == "enable"), name))
        elif action in ("refresh", "unload"):
            if worker_view(row)["connection"] != "online" or row["command"]:
                raise ValueError("Star is offline or already has a pending command")
            if action == "unload" and db.execute("""SELECT 1 FROM assignments WHERE star_id=?
                    AND state IN ('active','pending')""", (name,)).fetchone():
                raise ValueError("Star has outstanding work")
            db.execute("UPDATE workers SET command=? WHERE star_id=?",
                       (json.dumps(dict(command=action, command_id=str(uuid4()))), name))
            return {"star_id": name, "command": action, "status": "queued"}
        result = worker_view(db.execute("SELECT * FROM workers WHERE star_id=?", (name,)).fetchone())
        if action == "info":
            result["inventory"] = json.loads(row["inventory"] or "{}")
        return result


class TaskQueue:
    def __init__(self, registry: Path, probe: NodeProbe | None, poll_interval: float,
                 queue_timeout: int, max_queue: int, max_attempts: int, offline_after: float,
                 rate_limit: int, *, federated: bool = False) -> None:
        self.registry = registry
        self.federated = federated
        self.probe = probe
        self.db = open_database(registry.with_name("polaris.db"), federated=federated)
        self.changed = Condition()
        self.wake = Event()
        self.stop = Event()
        self.interval = poll_interval
        self.queue_timeout = queue_timeout
        self.max_queue = max_queue
        self.max_attempts = max_attempts
        self.rate_limit = rate_limit
        self.offline_after = offline_after
        self.last_poll: dict[tuple[str, str], float] = {}
        self.snapshot: dict[Star, dict] = {}
        self.switch_backoff: dict[tuple[Star, str, str], float] = {}
        self.refresh_slots = False
        self.thread = Thread(target=self.run, name="scheduler", daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.stop.set()
        self.wake.set()
        self.thread.join()
        with self.changed:
            self.changed.notify_all()
            self.db.close()

    def nodes(self) -> dict[str, Star]:
        nodes = {} if self.federated else load_registry(self.registry)
        with self.changed:
            for row in self.db.execute("SELECT star_id FROM workers"):
                nodes[row[0]] = PullStar(row[0])
        return nodes

    def inspect_node(self, node: Star) -> dict:
        if not isinstance(node, PullStar):
            return self.probe(node) if self.probe else {"status": "unavailable", "reason": "star_token_not_configured"}
        with self.changed:
            row = self.db.execute("SELECT * FROM workers WHERE star_id=?", (node.star_id,)).fetchone()
        if not row:
            return {"status": "unreachable", "reason": "removed"}
        state = worker_view(row)["connection"]
        if state != "online":
            return {"status": "unreachable", "reason": state}
        info = json.loads(row["inventory"])
        if row["command"]:
            info.update(state="switching", status="unavailable", activation={"status": "loading"})
        return info

    def activate(self, node: Star, target: dict) -> tuple[int, dict]:
        if not isinstance(node, PullStar):
            if not self.probe:
                raise ApiError(503, "star_token_not_configured")
            return self.probe.request(node, "POST", "/v1/activate", json.dumps(target))
        with self.changed, self.db:
            info = self.inspect_node(node)
            if (info.get("state") in ("busy", "switching") or info.get("slots_busy") or
                    self.db.execute("SELECT 1 FROM assignments WHERE star_id=? AND state IN ('pending','active')",
                                    (node.star_id,)).fetchone()):
                return 409, {"error": "star_busy"}
            if not any(s["name"] == target["service"] and m.get("managed") is True and m["id"] == target["model"]
                       for s in info.get("services", []) for m in s["models"]):
                return 422, {"error": "unknown_profile"}
            command = dict(command="activate", command_id=str(uuid4()), target=target)
            self.db.execute("UPDATE workers SET command=? WHERE star_id=? AND enabled=1",
                            (json.dumps(command), node.star_id))
            self.changed.notify_all()
            return 202, {**target, "status": "loading"}

    def worker(self, digest: str) -> sqlite3.Row:
        row = self.db.execute("SELECT * FROM workers WHERE digest=?", (digest,)).fetchone()
        if not row:
            raise ApiError(401, "invalid_star_token")
        return row

    def accept_report(self, name: str, report: dict, nodes: dict[str, Star]) -> None:
        task_id, job_id = report.get("task_id"), report.get("job_id")
        if not isinstance(task_id, str):
            raise ApiError(400, "invalid_report")
        row = self.db.execute("""SELECT a.*, t.dispatched_at,t.timeout_s,t.status FROM assignments a
            JOIN tasks t ON t.uuid=a.task_id WHERE a.star_id=? AND a.task_id=?""", (name, task_id)).fetchone()
        if not row or row["state"] == "closed":
            return
        if row["state"] == "cancel":
            if report.get("status") == "cancelled" and row["job_id"] == job_id:
                self.db.execute("UPDATE assignments SET state='closed' WHERE task_id=? AND star_id=?", (task_id, name))
                if job_id is None and report.get("unstarted") is True:
                    self.db.execute("DELETE FROM assignments WHERE task_id=? AND star_id=?", (task_id, name))
            return
        if row["state"] == "pending":
            if report.get("status") == "rejected":
                self.db.execute("DELETE FROM assignments WHERE task_id=? AND star_id=?", (task_id, name))
                self.db.execute("UPDATE tasks SET star_id=NULL WHERE uuid=? AND status='queued'", (task_id,))
                if report.get("http") in (400, 413):
                    self.finish(task_id, "failed", "invalid_job")
                return
            if (not isinstance(job_id, str) or str(UUID(job_id)) != job_id or job_id == task_id or
                    report.get("status") not in ("accepted", "running", "completed", "failed", "cancelled")):
                raise ApiError(400, "invalid_job_id")
            now = utc_now()
            accepted = self.db.execute("""UPDATE tasks SET status='dispatched',attempts=attempts+1,
                dispatched_at=?, job_id=?, error=NULL WHERE uuid=? AND status='queued' AND star_id=?""",
                (now, job_id, task_id, name))
            self.db.execute("""UPDATE assignments SET job_id=?,state=?,updated_at=? WHERE task_id=? AND star_id=?""",
                            (job_id, "active" if accepted.rowcount else "cancel", now, task_id, name))
            LOG.info("event=pull_accepted task_id=%s star_id=%s job_id=%s", task_id, name, job_id)
            return
        if job_id == row["job_id"]:
            self.reconcile(row, 404 if report.get("status") == "missing" else 200, report, nodes)

    def exchange(self, digest: str, data: dict) -> dict:
        raw = data.get("inventory")
        reports = data.get("reports", [])
        if (not isinstance(raw, dict) or raw.get("status") not in ("ready", "unavailable")
                or len(json.dumps(raw)) > MAX_STATUS_BYTES or not isinstance(reports, list)
                or not all(isinstance(item, dict) for item in reports)):
            raise ApiError(400, "invalid_worker_update")
        info = NodeProbe.normalize(200 if raw["status"] == "ready" else 503, raw)
        if "slots_total" not in info or info.get("service") not in (None, "mock", "comfy", "ds4", "unsloth", "ollama"):
            raise ApiError(400, "invalid_inventory")
        nodes = self.nodes()
        with self.changed:
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                row = self.worker(digest)
                name = row["star_id"]
                self.db.execute("UPDATE workers SET last_seen=?,inventory=? WHERE star_id=?",
                                (time.time(), json.dumps(info), name))
                if row["command"] and data.get("ack") == json.loads(row["command"])["command_id"]:
                    LOG.info("event=worker_command star_id=%s command=%s success=%s", name,
                             json.loads(row["command"])["command"], data.get("success") is True)
                    self.db.execute("UPDATE workers SET command=NULL WHERE star_id=?", (name,))
                for report in reports:
                    if report.get("status") == "purged":
                        self.db.execute("""DELETE FROM delivery_receipts WHERE star_id=? AND task_id=? AND job_id=?""",
                                        (name, report.get("task_id"), report.get("job_id")))
                    else:
                        self.accept_report(name, report, nodes)
            self.refresh_slots = True
            self.wake.set()
            deadline = time.monotonic() + (0 if data.get("wait") is False else 25)
            while not self.stop.is_set():
                row = self.worker(digest)
                if self.federated:
                    self.db.check_member()
                work = self.db.execute("""SELECT a.task_id,a.job_id,a.state,a.service,t.status FROM assignments a
                    JOIN tasks t ON t.uuid=a.task_id WHERE a.star_id=? AND a.state!='closed' ORDER BY a.rowid""",
                                       (name,)).fetchall()
                watch = [{"task_id": a["task_id"], "job_id": a["job_id"]} for a in work if a["state"] == "active"]
                receipt = self.db.execute("""SELECT task_id,job_id FROM delivery_receipts
                    WHERE star_id=? ORDER BY rowid LIMIT 1""", (name,)).fetchone()
                if receipt and raw.get("cleanup_ack") is True:
                    return dict(command="purge", **receipt, watch=watch)
                for a in work:
                    if a["state"] == "cancel":
                        return dict(command="cancel", task_id=a["task_id"], job_id=a["job_id"], watch=watch)
                if row["enabled"]:
                    for a in work:
                        if a["state"] == "pending" and a["status"] == "queued":
                            task = self.db.execute("SELECT * FROM tasks WHERE uuid=?", (a["task_id"],)).fetchone()
                            return dict(command="execute", job=self.payload(task, a["service"]), watch=watch)
                    if row["command"]:
                        return {**json.loads(row["command"]), "watch": watch}
                if watch or info.get("state") == "switching" or not row["enabled"]:
                    deadline = min(deadline, time.monotonic() + 1)
                elif not info.get("services"):
                    deadline = min(deadline, time.monotonic() + 2)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return {"command": "idle" if row["enabled"] else "drain", "watch": watch}
                self.changed.wait(min(remaining, 1))
            raise ApiError(503, "shutting_down")

    def authenticate(self, header: str) -> sqlite3.Row:
        if not header.startswith("Bearer ") or not header.isascii():
            raise ApiError(401, "authorization_required")
        digest = hashlib.sha256(header[7:].encode()).hexdigest()
        with self.changed:
            row = self.db.execute(f"SELECT {USER_COLUMNS} FROM clients WHERE digest=?", (digest,)).fetchone()
            return check_access(row)

    def submit(self, client: str, data: dict, request_key: str | None = None) -> dict:
        validate_prompt(data)
        visibility = "federated" if self.federated else "local"
        if data.get("visibility", "local") != visibility:
            raise ApiError(400, "visibility_mismatch")
        if request_key is not None and (not isinstance(self.db, Postgres)
                                        or not re.fullmatch(r"[a-zA-Z0-9._:-]{1,128}", request_key)):
            raise ApiError(400, "invalid_or_unsupported_idempotency_key")
        fingerprint = hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest() if request_key else ""
        stars = self.nodes()
        if not self.probe and not any(isinstance(s, PullStar) for s in stars.values()):
            raise ApiError(503, "star_token_not_configured")
        target = data.get("target_star")
        if not stars or (target and target not in stars):
            raise ApiError(422, "no_registered_star")
        kind = data.get("type", "llm")
        candidates = [s for s in stars.values() if not target or s.star_id == target]
        snapshot = self.snapshot
        # An offline or busy node may become usable before the queue expires.
        if all(snapshot.get(s, {}).get("status") == "ready" for s in candidates):
            requested = {"service": data.get("service"), "model": data.get("model")}
            if not any(self.compatible(requested, snapshot[s], kind)
                       or self.profile(requested, snapshot[s], kind) for s in candidates):
                raise ApiError(422, "unsupported_request")
        task_id = str(uuid4())
        with self.changed, self.db:
            # Recheck access after reading the body, under the same write lock as
            # the quota charge and task insert. A rejected request rolls both back.
            self.db.execute("BEGIN IMMEDIATE")
            row = check_access(self.db.execute(
                f"SELECT {USER_COLUMNS} FROM clients WHERE client_id=?", (client,)
            ).fetchone())
            if request_key:
                replay = self.db.execute("""SELECT t.uuid,t.status,t.created_at,k.payload_hash FROM request_keys k
                    JOIN tasks t ON t.uuid=k.task_id WHERE k.client_id=? AND k.request_key=?""",
                    (client, request_key)).fetchone()
                if replay:
                    if not hmac.compare_digest(replay["payload_hash"], fingerprint):
                        raise ApiError(409, "idempotency_key_conflict")
                    return {"uuid": replay["uuid"], "task_id": replay["uuid"], "status": replay["status"],
                            "created_at": replay["created_at"], "visibility": visibility}
            if row["request_limit"] is not None and row["requests_used"] >= row["request_limit"]:
                raise ApiError(429, "request_limit_exceeded")
            created = utc_now()
            since = (datetime.now(UTC) - timedelta(minutes=1)).isoformat()
            recent = self.db.execute("SELECT count(*) FROM tasks WHERE client_id=? AND created_at>=?",
                                     (client, since)).fetchone()[0]
            if recent >= self.rate_limit:
                raise ApiError(429, "rate_limit_exceeded")
            if self.db.execute("SELECT count(*) FROM tasks WHERE status='queued'").fetchone()[0] >= self.max_queue:
                raise ApiError(429, "queue_full")
            self.db.execute("UPDATE clients SET requests_used=requests_used+1 WHERE client_id=?", (client,))
            self.db.execute("""INSERT INTO tasks
                (uuid,client_id,type,prompt,messages,service,model,target_star,params,metadata,
                 priority,timeout_s,status,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,'queued',?)""",
                (task_id, client, kind, data.get("prompt"),
                 json.dumps(data["messages"]) if "messages" in data else None,
                 data.get("service"), data.get("model"), target,
                 json.dumps(data.get("params", {})), json.dumps(data.get("metadata", {})),
                 data.get("priority", 5), data.get("timeout_s", 600), created))
            if request_key:
                self.db.execute("INSERT INTO request_keys VALUES(?,?,?,?)", (client, request_key, task_id, fingerprint))
        LOG.info("task_id=%s status=queued type=%s", task_id, kind)
        self.wake.set()
        return {"uuid": task_id, "task_id": task_id, "status": "queued", "created_at": created, "visibility": visibility}

    def detail(self, client: str, task_id: str, wait: int, raw: bool, delete: bool, purge: bool) -> dict:
        deadline = time.monotonic() + wait
        with self.changed:
            while True:
                row = self.db.execute("SELECT * FROM tasks WHERE uuid=?", (task_id,)).fetchone()
                if not row or (client != "admin" and row["client_id"] != client):
                    raise ApiError(404, "task_not_found")
                if delete:
                    with self.db:
                        if row["status"] in TERMINAL:
                            if not purge:
                                raise ApiError(409, "terminal_task")
                            self.db.execute("DELETE FROM tasks WHERE uuid=?", (task_id,))
                            return {"task_id": task_id, "status": "purged"}
                        self.finish(task_id, "cancelled")
                    self.wake.set()
                    delete = False
                    continue
                remaining = deadline - time.monotonic()
                if row["status"] in TERMINAL or remaining <= 0:
                    return {**task_view(row, True, raw), "visibility": "federated" if self.federated else "local"}
                self.changed.wait(min(remaining, 0.5) if self.federated else remaining)
                if self.stop.is_set():
                    raise ApiError(503, "shutting_down")

    def list_tasks(self, client: str, query: dict[str, str]) -> dict:
        limit = int(query.get("limit", "50"))
        if not 1 <= limit <= 500:
            raise ApiError(400, "invalid_limit")
        filters = {"status": "status=?", "service": "service=?", "model": "model=?", "star_id": "star_id=?",
                   "since": "created_at>=?", "until": "created_at<=?", "cursor": "rowid<?"}
        where = ["1"] if client == "admin" else ["client_id=?"]
        values: list[str | int] = [] if client == "admin" else [client]
        for key, clause in filters.items():
            if key in query:
                where.append(clause)
                values.append(int(query[key]) if key == "cursor" else query[key])
        full = query.get("full") == "true"
        with self.changed:
            columns = "*" if full else ("uuid,client_id,type,service,model,target_star,metadata,priority,timeout_s,"
                                        "status,attempts,star_id,job_id,created_at,dispatched_at,"
                                        "datetime_start,datetime_end,error")
            rows = self.db.execute("SELECT rowid, " + columns + " FROM tasks WHERE " + " AND ".join(where)
                                   + " ORDER BY rowid DESC LIMIT ?", (*values, limit + 1))
            items: list[dict] = []
            cursor = None
            for row in rows:
                if len(items) == limit:
                    cursor = str(items[-1]["rowid"])
                    break
                items.append({**task_view(row, full, query.get("include_raw") != "false"), "rowid": row["rowid"]})
            for item in items:
                item.pop("rowid")
                item["visibility"] = "federated" if self.federated else "local"
        return {"items": items, "next_cursor": cursor}

    def finish(self, task_id: str, status: str, error: str | None = None, output: str | None = None) -> None:
        # Caller holds the transaction lock. A late reply cannot overwrite a terminal task.
        updated = self.db.execute("""UPDATE tasks SET status=?,error=?,output=?,datetime_end=?
                           WHERE uuid=? AND datetime_end IS NULL""", (status, error, output, utc_now(), task_id))
        if updated.rowcount:
            known = {"timeout", "invalid_job", "star_unreachable", "star_restarted", "backend_unavailable",
                     "backend_rejected", "workflow_failed", "workflow_rejected", "invalid_backend_response",
                     "invalid_job_result", "result_too_large"}
            LOG.info("task_id=%s status=%s error=%s", task_id, status,
                     error if error in known else ("other" if error else "-"))
        self.db.execute("""UPDATE assignments SET state='cancel' WHERE task_id=? AND state='active'""", (task_id,))
        self.db.execute("""UPDATE assignments SET state='cancel' WHERE task_id=? AND state='pending'
            AND star_id IN (SELECT star_id FROM workers)""", (task_id,))
        self.changed.notify_all()

    @staticmethod
    def compatible(task: dict | sqlite3.Row, status: dict, kind: str) -> bool:
        if (status.get("status") != "ready" or kind not in status.get("types", [])
                or task["service"] not in (None, status["service"])):
            return False
        for service in status.get("services", []):
            if service["name"] == status["service"]:
                return any(m.get("ready") and kind in m["types"] and task["model"] in (None, m["id"])
                           for m in service["models"])
        return task["model"] is None or task["model"] in status["models"]

    @staticmethod
    def profile(task: dict | sqlite3.Row, info: dict, kind: str) -> tuple[str, str] | None:
        for service in info.get("services", []):
            if task["service"] not in (None, service["name"]):
                continue
            for model in service["models"]:
                if (model.get("managed") is True and kind in model["types"]
                        and task["model"] in (None, model["id"])):
                    return service["name"], model["id"]
        return None

    def rank(self, star: Star, slots: int) -> tuple[float, float]:
        info = self.snapshot[star]
        load = info.get("load", {})
        readings = [load.get("cpu_percent"), load.get("ram_percent")]
        devices = load.get("gpus")
        if isinstance(devices, list):
            for gpu in devices:
                if isinstance(gpu, dict):
                    readings.extend((gpu.get("busy_percent"), gpu.get("temperature_c")))
        temperatures = load.get("temperatures_c")
        if isinstance(temperatures, dict):
            readings.append(max((t for t in temperatures.values() if type(t) in (float, int)), default=None))
        values = [v for v in readings if type(v) in (float, int) and 0 <= v <= 150]
        pressure = sum(values) / len(values) if values else 50.0
        return -slots / info["slots_total"], pressure

    def prepare(self, task: sqlite3.Row, free: dict[Star, int], excluded: set[str], demand: int) -> None:
        kind = task["type"]
        choices = []
        warm_slots = 0
        for star, info in self.snapshot.items():
            if task["target_star"] not in (None, star.star_id) or star.star_id in excluded:
                continue
            # A small backlog can wait for warm slots. For a larger backlog
            # expand capacity one switch at a time for each requested model.
            if self.compatible(task, info, kind):
                warm_slots += info.get("slots_total", 0)
                continue
            activation = info.get("activation", {})
            target = self.profile(task, info, kind)
            if not target:
                continue
            if (activation.get("status") == "loading"
                    and target == (activation.get("service"), activation.get("model"))):
                return
            if (free.get(star) == info.get("slots_total", 0) and free.get(star)
                    and time.monotonic() >= self.switch_backoff.get((star, *target), 0)):
                choices.append((star, target))
        if demand <= warm_slots:
            return
        for star, (service, model) in sorted(choices, key=lambda pair: self.rank(pair[0], free[pair[0]])):
            payload = {"service": service, "model": model}
            try:
                code, _ = self.activate(star, payload)
            except NETWORK_ERRORS:
                code = 0
            free[star] = 0
            LOG.info("event=activation star_id=%s http=%d", star.star_id, code)
            if code in (200, 202):
                self.snapshot = {**self.snapshot, star: {**self.snapshot[star], "state": "switching",
                                 "status": "unavailable", "activation": {**payload, "status": "loading"}}}
                self.refresh_slots = True
                return
            self.switch_backoff[star, service, model] = time.monotonic() + (5 if code == 409 else 30)

    def run(self) -> None:
        last_probe = -10.0
        heartbeat = 0.0
        cleanup = 0.0
        with ThreadPoolExecutor(max_workers=8) as pool:
            while not self.stop.is_set():
                self.wake.clear()
                try:
                    if isinstance(self.db, Postgres):
                        with self.changed:
                            leader = self.db.scheduler()
                            if self.federated and time.monotonic() >= heartbeat:
                                with self.db:
                                    if leader:
                                        self.db.execute("UPDATE members SET is_scheduler=false WHERE is_scheduler")
                                    self.db.execute("UPDATE members SET last_seen=clock_timestamp(),is_scheduler=? "
                                                    "WHERE node_id=?", (leader, self.db.node))
                                heartbeat = time.monotonic() + 5
                        if not leader:
                            self.wake.wait(0.5)
                            continue
                    stars = self.nodes()
                    now = time.monotonic()
                    if now >= cleanup:
                        with self.changed, self.db:
                            self.db.execute("DELETE FROM tasks WHERE datetime_end<?",
                                            ((datetime.now(UTC) - timedelta(days=30)).isoformat(),))
                            self.db.execute("DELETE FROM delivery_receipts WHERE created_at<?",
                                            ((datetime.now(UTC) - timedelta(days=7)).isoformat(),))
                        cleanup = now + 3600
                    self.poll(stars, pool)
                    with self.changed, self.db:
                        expired = self.db.execute("""UPDATE tasks SET status='expired', datetime_end=?
                            WHERE status='queued' AND created_at<?""",
                            (utc_now(), (datetime.now(UTC) - timedelta(seconds=self.queue_timeout)).isoformat()))
                        if expired.rowcount:
                            LOG.warning("event=queue_expired count=%d", expired.rowcount)
                            self.changed.notify_all()
                        waiting = self.db.execute("SELECT 1 FROM tasks WHERE status='queued' LIMIT 1").fetchone()
                    # A burst of submissions shares one capacity snapshot. Workers still
                    # enforce their slots atomically when accepting individual jobs.
                    interval = 1 if waiting else 10
                    if (self.refresh_slots or now - last_probe >= interval
                            or tuple(self.snapshot) != tuple(stars.values())):
                        previous = self.snapshot
                        self.refresh_slots = False
                        self.snapshot = dict(zip(stars.values(), pool.map(self.inspect_node, stars.values()), strict=True))
                        for star, info in self.snapshot.items():
                            if info.get("status") != previous.get(star, {}).get("status"):
                                reason = info.get("reason")
                                if reason not in ("tls_error", "timeout", "connection_error", "invalid_status_response",
                                                  "engine_switching", "offline", "suspect", "revoked", "disabled",
                                                  "no_backend_ready", "multiple_backends_ready"):
                                    reason = "-"
                                LOG.info("event=probe star_id=%s status=%s reason=%s http=%s",
                                         star.star_id, info["status"], reason, info.get("http_status", "-"))
                        last_probe = time.monotonic()
                    if waiting:
                        self.schedule()
                except Exception as exc:
                    if isinstance(self.db, Postgres):
                        with self.changed:
                            self.db.close()
                    LOG.error("event=scheduler_failed error=%s", type(exc).__name__)
                self.wake.wait(min(1.0, self.interval))

    def schedule(self) -> None:
        self.switch_backoff = {key: t for key, t in self.switch_backoff.items() if t > time.monotonic()}
        with self.changed:
            reserved_slots = dict(self.db.execute("""SELECT star_id,count(*) FROM assignments
                WHERE state IN ('active','pending') GROUP BY star_id"""))
            free = {}
            for star, info in self.snapshot.items():
                if (info.get("state") in ("switching", "busy")
                        or any(engine.get("busy") for engine in info.get("services", []))):
                    continue
                busy = max(info.get("slots_busy", 0), reserved_slots.get(star.star_id, 0))
                if info.get("slots_total", 0) > busy:
                    free[star] = info["slots_total"] - busy
            if not free:
                return
            waiting = self.db.execute("""SELECT uuid,service,model,type,target_star FROM tasks
                WHERE status='queued' AND NOT EXISTS (SELECT 1 FROM assignments
                WHERE task_id=tasks.uuid AND state='pending') ORDER BY priority DESC,created_at,rowid""").fetchall()
        demand = Counter((row["service"], row["model"], row["type"], row["target_star"]) for row in waiting)
        for row in waiting:
            if self.stop.is_set() or not any(free.values()):
                break
            group = row["service"], row["model"], row["type"], row["target_star"]
            remaining = demand[group]
            demand[group] -= 1
            excluded: set[str] = set()
            for star in sorted(free, key=lambda node: self.rank(node, free[node])):
                if not free[star] or row["target_star"] not in (None, star.star_id):
                    continue
                info = self.snapshot[star]
                if not self.compatible(row, info, row["type"]):
                    continue
                task_id = row["uuid"]
                with self.changed, self.db:
                    if isinstance(self.db, Postgres) and not self.db.leader:
                        return
                    task = self.db.execute("SELECT * FROM tasks WHERE uuid=? AND status='queued'",
                                           (task_id,)).fetchone()
                    if not task:
                        break
                    # Persist the destination before sending. Replay the same UUID after a lost ACK.
                    if isinstance(star, PullStar):
                        eligible = self.db.execute("""SELECT 1 FROM workers WHERE star_id=? AND enabled=1
                            AND last_seen>? AND command IS NULL""", (star.star_id, time.time() - 30)).fetchone()
                        if not eligible:
                            free[star] = 0
                            continue
                    reserved = self.db.execute("""INSERT INTO assignments
                        (task_id, star_id, service, state, updated_at) VALUES (?,?,?,'pending',?) ON CONFLICT DO NOTHING""",
                        (task_id, star.star_id, info["service"], utc_now()))
                    if not reserved.rowcount:
                        excluded.add(star.star_id)
                        continue
                    self.db.execute("UPDATE tasks SET star_id=?,job_id=NULL WHERE uuid=?", (star.star_id, task_id))
                if self.dispatch(star, task, info["service"]):
                    free[star] -= 1
                    break
                free[star] = 0
            else:
                self.prepare(row, free, excluded, remaining)

    @staticmethod
    def payload(task: sqlite3.Row, service: str) -> dict:
        task_id = task["uuid"]
        payload = {"task_id": task_id, "uuid": task_id, "type": task["type"], "service": service,
                   "model": task["model"], "params": json.loads(task["params"]), "timeout_s": task["timeout_s"]}
        if task["messages"]:
            payload["messages"] = json.loads(task["messages"])
        else:
            payload["prompt"] = task["prompt"]
        return payload

    def dispatch(self, star: Star, task: sqlite3.Row, service: str) -> bool:
        if isinstance(star, PullStar):
            with self.changed:
                self.changed.notify_all()
            return True
        if not self.probe:
            return False
        task_id = task["uuid"]
        payload = self.payload(task, service)
        job_id = None
        # A dropped response can hide a committed job. Retry on that Star first.
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        for _ in range(2):
            try:
                status, reply = self.probe.request(star, "POST", "/v1/jobs", body)
                if status == 202 and reply.get("task_id", task_id) == task_id:
                    value = reply.get("job_id")
                    if isinstance(value, str) and str(UUID(value)) == value:
                        job_id = value
                break
            except NETWORK_ERRORS:
                status = 0
        with self.changed, self.db:
            if job_id is None:
                LOG.warning("event=dispatch_failed task_id=%s star_id=%s http=%d", task_id, star.star_id, status)
                # Avoid retrying a saturated or unreachable Star for every queued prompt.
                self.snapshot = {**self.snapshot, star: {"status": "unavailable"}}
                self.db.execute("DELETE FROM assignments WHERE task_id=? AND star_id=?", (task_id, star.star_id))
                self.db.execute("UPDATE tasks SET star_id=NULL WHERE uuid=? AND status='queued'", (task_id,))
                if status in (400, 413):
                    self.finish(task_id, "failed", "invalid_job")
                return False
            accepted = self.db.execute("""UPDATE tasks SET status='dispatched',attempts=attempts+1,
                dispatched_at=?, job_id=?, error=NULL WHERE uuid=? AND status='queued'""",
                (utc_now(), job_id, task_id))
            self.db.execute("""UPDATE assignments SET job_id=?,state=?,updated_at=?
                WHERE task_id=? AND star_id=?""", (job_id, "active" if accepted.rowcount else "cancel",
                                                 utc_now(), task_id, star.star_id))
        LOG.info("task_id=%s star_id=%s job_id=%s", task_id, star.star_id, job_id)
        return True

    def poll(self, stars: dict[str, Star], pool: ThreadPoolExecutor) -> None:
        with self.changed:
            rows = self.db.execute("""SELECT a.*, t.dispatched_at,t.timeout_s,t.status FROM assignments a
                JOIN tasks t ON t.uuid=a.task_id WHERE a.state IN ('active','pending','cancel')""").fetchall()
            rows.extend(self.db.execute("""SELECT *, 'receipt' AS state FROM delivery_receipts
                WHERE star_id NOT IN (SELECT star_id FROM workers)""").fetchall())
        now = time.monotonic()
        due = []
        current = set()
        for row in rows:
            task_id, job_id = row["task_id"], row["job_id"]
            star = stars.get(row["star_id"])
            if isinstance(star, PullStar):
                with self.changed, self.db:
                    # Reports renew individual assignments. A heartbeat alone cannot keep a lost job alive.
                    age = (datetime.now(UTC) - datetime.fromisoformat(row["updated_at"])).total_seconds()
                    if row["state"] == "pending" and (age >= 90 or row["status"] != "queued"):
                        deleted = self.db.execute("""UPDATE assignments SET state='cancel' WHERE task_id=? AND star_id=?
                            AND state='pending'""", (task_id, row["star_id"]))
                        if deleted.rowcount:
                            self.db.execute("UPDATE tasks SET star_id=NULL WHERE uuid=? AND status='queued'", (task_id,))
                    elif row["state"] == "active" and (age >= 90 or self.timed_out(row)):
                        if self.db.execute("""SELECT 1 FROM assignments WHERE task_id=? AND star_id=?
                                AND state='active' AND updated_at=?""", (task_id, row["star_id"], row["updated_at"])).fetchone():
                            self.reconcile(row, 404, {}, stars)
                continue
            if not self.probe and star:
                continue
            if row["state"] == "pending":
                with self.changed, self.db:
                    task = self.db.execute("SELECT * FROM tasks WHERE uuid=?", (task_id,)).fetchone()
                    if not star or not task or task["status"] != "queued":
                        self.db.execute("DELETE FROM assignments WHERE task_id=? AND star_id=?", (task_id, row["star_id"]))
                        continue
                self.dispatch(star, task, row["service"])
                continue
            overdue = row["state"] == "active" and self.timed_out(row)
            current.add(job_id)
            poll_key = (job_id, row["state"])
            delay = max(10, self.interval) if row["state"] == "receipt" else self.interval
            if not overdue and now - self.last_poll.get(poll_key, -delay) < delay:
                continue
            self.last_poll[poll_key] = now
            due.append(row)
        self.last_poll = {k: v for k, v in self.last_poll.items() if k[0] in current}
        futures = [pool.submit(self.read_job, stars.get(row["star_id"]), row) for row in due]
        for row, future in zip(due, futures, strict=True):
            status, reply = future.result()
            with self.changed, self.db:
                self.reconcile(row, status, reply, stars)

    @staticmethod
    def timed_out(row: sqlite3.Row) -> bool:
        elapsed = datetime.now(UTC) - datetime.fromisoformat(row["dispatched_at"])
        return elapsed.total_seconds() >= row["timeout_s"]

    def read_job(self, star: Star | None, row: sqlite3.Row) -> tuple[int, dict]:
        if not star or not self.probe:
            return 404, {}
        method = "DELETE" if row["state"] == "cancel" else "GET"
        try:
            if row["state"] == "receipt":
                return self.probe.request(star, "POST", "/v1/jobs/" + row["job_id"] + "/ack",
                                          json.dumps({"task_id": row["task_id"]}))
            return self.probe.request(star, method, "/v1/jobs/" + row["job_id"])
        except NETWORK_ERRORS:
            return 0, {}

    def reconcile(self, row: sqlite3.Row, status: int, reply: dict, stars: dict[str, Star]) -> None:
        task_id, job_id = row["task_id"], row["job_id"]
        if row["state"] == "receipt":
            if (status == 200 and reply.get("task_id") == task_id and reply.get("job_id") == job_id
                    and reply.get("status") == "purged"):
                self.db.execute("DELETE FROM delivery_receipts WHERE task_id=? AND job_id=?", (task_id, job_id))
            elif status in (400, 404, 405):
                LOG.warning("event=cleanup_unsupported star_id=%s job_id=%s http=%d", row["star_id"], job_id, status)
                self.db.execute("DELETE FROM delivery_receipts WHERE task_id=? AND job_id=?", (task_id, job_id))
            return
        if row["state"] == "cancel":
            if status in (200, 404):
                self.refresh_slots = True
                self.db.execute("UPDATE assignments SET state='closed' WHERE task_id=? AND job_id=?", (task_id, job_id))
            return
        task = self.db.execute("""SELECT * FROM tasks WHERE uuid=? AND job_id=? AND datetime_end IS NULL""",
                               (task_id, job_id)).fetchone()
        if not task:
            return
        valid = status == 200 and reply.get("task_id") == task_id and reply.get("job_id") == job_id
        state = reply.get("status")
        if self.timed_out(row) and not (valid and state in ("completed", "failed", "cancelled")):
            self.finish(task_id, "failed", "timeout")
            self.wake.set()
            return
        if not valid or state not in ("accepted", "running", "completed", "failed", "cancelled"):
            lost = (datetime.now(UTC) - datetime.fromisoformat(row["updated_at"])).total_seconds()
            if status != 404 and lost < self.offline_after:
                return
            error = "star_unreachable"
        else:
            if state != "accepted":
                started = reply.get("started_at")
                if not isinstance(started, str):
                    started = row["dispatched_at"]
                self.db.execute("UPDATE tasks SET datetime_start=coalesce(datetime_start,?) WHERE uuid=?",
                                (started, task_id))
            if state in ("accepted", "running"):
                if state == "running":
                    self.db.execute("UPDATE tasks SET status='running' WHERE uuid=?", (task_id,))
                self.db.execute("UPDATE assignments SET updated_at=? WHERE task_id=? AND job_id=?",
                                (utc_now(), task_id, job_id))
                return
            # Commit the cleanup request with the terminal result. Delivery runs only after commit.
            self.db.execute("""INSERT INTO delivery_receipts(star_id,task_id,job_id,created_at)
                            VALUES (?,?,?,?) ON CONFLICT DO NOTHING""",
                            (row["star_id"], task_id, job_id, utc_now()))
            self.wake.set()
            self.db.execute("UPDATE assignments SET state='closed' WHERE task_id=? AND job_id=?", (task_id, job_id))
            self.refresh_slots = True
            if state == "completed":
                output = reply.get("output")
                if isinstance(output, dict) and isinstance(output.get("text"), str):
                    output["served_by"] = {"star_id": row["star_id"], "service": row["service"],
                                           "model": reply.get("model", task["model"])}
                    self.finish(task_id, "completed", output=json.dumps(output))
                else:
                    self.finish(task_id, "failed", "invalid_job_result")
                return
            if state == "cancelled":
                self.finish(task_id, "cancelled")
                return
            detail = reply.get("error")
            code = detail.get("code") if isinstance(detail, dict) else None
            error = code if isinstance(code, str) else "job_failed"
        used = {r[0] for r in self.db.execute("SELECT star_id FROM assignments WHERE task_id=?", (task_id,))}
        if (error in {"star_unreachable", "star_restarted", "backend_unavailable"}
                and task["attempts"] < self.max_attempts and not task["target_star"] and stars.keys() - used):
            LOG.warning("event=retry task_id=%s job_id=%s error=%s", task_id, job_id, error)
            self.db.execute("UPDATE assignments SET state='cancel' WHERE task_id=? AND state='active'", (task_id,))
            self.db.execute("UPDATE tasks SET status='queued',error=? WHERE uuid=?", (error, task_id))
        else:
            self.finish(task_id, "failed", error)



class PolarisServer(ThreadingHTTPServer):
    def __init__(
        self, address: tuple[str, int], registry: Path, admin_token: str,
        probe: NodeProbe | None, tls: ssl.SSLContext | None,
        authority: CertificateAuthority | None, star_token: str | None,
        *, poll_interval: float = 5, queue_timeout: int = 3600, max_queue: int = 10000,
        max_attempts: int = 3, offline_after: float = 30, rate_limit: int = 60,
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
        self.tasks = TaskQueue(registry, probe, poll_interval, queue_timeout, max_queue, max_attempts,
                               offline_after, rate_limit)
        self.shared: TaskQueue | None = None
        self.shutdown_federation = Event()
        self.connector: Thread | None = None
        if (registry.parent / "federation.json").is_file():
            def connect() -> None:
                while not self.shutdown_federation.is_set():
                    try:
                        self.shared = TaskQueue(registry, None, poll_interval, queue_timeout, max_queue,
                                                max_attempts, offline_after, rate_limit, federated=True)
                        LOG.info("event=federation_connected")
                        return
                    except (sqlite3.Error, OSError, ValueError, KeyError) as exc:
                        LOG.warning("event=federation_unavailable error=%s", type(exc).__name__)
                        self.shutdown_federation.wait(5)
            self.connector = Thread(target=connect, daemon=True)
            self.connector.start()

    def server_close(self) -> None:
        super().server_close()
        if getattr(self, "connector", None) is not None:
            self.shutdown_federation.set()
            if self.connector:
                self.connector.join()
            if self.shared:
                self.shared.close()
        if hasattr(self, "tasks"):
            self.tasks.close()

    def get_request(self) -> tuple[socket.socket, ClientAddress]:
        connection, address = super().get_request()
        connection.settimeout(30)
        return connection, address

    def process_request_thread(self, request: socket.socket | tuple[bytes, socket.socket], client_address: ClientAddress) -> None:
        assert isinstance(request, socket.socket)
        if self.tls is not None:
            try:
                request = self.tls.wrap_socket(request, server_side=True)
            except OSError as exc:
                LOG.warning("event=tls_handshake_failed error=%s errno=%s", type(exc).__name__, exc.errno)
                request.close()
                return
        super().process_request_thread(request, client_address)


class PolarisHandler(BaseHTTPRequestHandler):
    server: PolarisServer
    queue: TaskQueue

    def select_queue(self) -> TaskQueue:
        scope = self.headers.get("X-Constellation-Visibility", "local")
        if scope not in ("local", "federated"):
            raise ApiError(400, "invalid_visibility")
        if scope == "federated" or self.headers.get("Authorization", "").startswith("Bearer fed."):
            queue = self.server.shared
            if queue is None:
                raise ApiError(503, "federation_unavailable")
            if self.headers.get("X-Constellation-Federation", queue.db.federation) != queue.db.federation:
                raise ApiError(503, "wrong_federation")
            with queue.changed:
                queue.db.check_member()
            return queue
        return self.server.tasks

    def log_message(self, format: str, *args: object) -> None:
        return

    def send_json(self, status: int, data: dict[str, object], *, no_store: bool = False) -> None:
        if status >= 400:
            LOG.warning("event=http_error status=%d", status)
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

    def read_json(self, limit: int = 1_000_000) -> dict:
        lengths = self.headers.get_all("Content-Length", [])
        if "Transfer-Encoding" in self.headers or len(lengths) != 1 or not lengths[0].isdecimal():
            raise ApiError(400, "invalid_request_length")
        length = int(lengths[0])
        if length > limit:
            raise ApiError(413, "payload_too_large")
        body = self.rfile.read(length)
        data = json.loads(body.decode("utf-8"))
        if len(body) != length or not isinstance(data, dict):
            raise ApiError(400, "invalid_request")
        json.dumps(data, ensure_ascii=False, allow_nan=False).encode()
        return data

    def identity(self, *, admin_only: bool) -> str:
        credentials = self.headers.get_all("Authorization", [])
        if len(credentials) != 1:
            raise ApiError(401, "authorization_required")
        if hmac.compare_digest(credentials[0].encode("latin-1"), self.server.authorization):
            if admin_only or self.command == "GET":
                return "admin"
            raise ApiError(401, "client_key_required")
        user = self.queue.authenticate(credentials[0])
        if admin_only and user["role"] != "admin":
            raise ApiError(403, "admin_required")
        if user["role"] == "admin" and self.command == "GET":
            return "admin"
        return user["client_id"]

    def api_request(self) -> None:
        path, _, search = self.path.partition("?")
        query = {k: v[0] for k, v in parse_qs(search).items()}
        try:
            self.queue = tasks = self.select_queue()
            if path == "/v1/federation" and self.command == "GET":
                self.identity(admin_only=False)
                if not tasks.federated:
                    raise ApiError(404, "local_only")
                with tasks.changed:
                    peers = peer_urls(tasks.db)
                self.send_json(200, {"federation_id": tasks.db.federation, "origins": peers}, no_store=True)
                return
            prompts = path == "/v1/prompts" or path.startswith("/v1/prompts/")
            client = self.identity(admin_only=not prompts)
            if not prompts:
                code, result = self.admin_request(path, query)
                self.send_json(code, result, no_store=True)
                return
            if path == "/v1/prompts" and self.command == "POST":
                self.send_json(202, tasks.submit(client, self.read_json(), self.headers.get("Idempotency-Key")),
                               no_store=True)
                return
            if path == "/v1/prompts" and self.command == "GET":
                result = tasks.list_tasks(client, query)
            elif path.startswith("/v1/prompts/") and self.command in ("GET", "DELETE"):
                wait = int(query.get("wait", "0"))
                if not 0 <= wait <= 60:
                    raise ApiError(400, "invalid_wait")
                result = tasks.detail(client, path.removeprefix("/v1/prompts/"), wait,
                                      query.get("include_raw") != "false", self.command == "DELETE",
                                      query.get("purge") == "true")
                if wait and self.identity(admin_only=False) != client:
                    raise ApiError(403, "access_changed")
            else:
                raise ApiError(404, "route_not_found")
            self.send_json(200, result, no_store=True)
        except ApiError as exc:
            self.send_json(exc.status, {"error": exc.code})
        except (ValueError, OverflowError, RecursionError):
            self.send_json(400, {"error": "invalid_request"})
        except TimeoutError:
            self.send_json(408, {"error": "request_timeout"})
        except (sqlite3.Error, OSError):
            self.send_json(503, {"error": "storage_unavailable"})

    def admin_request(self, path: str, query: dict[str, str]) -> tuple[int, dict]:
        if path == "/v1/stars" and self.command == "GET":
            return 200, self.star_registry(query.get("probe") == "true")
        operation = re.fullmatch(r"/v1/stars/([A-Za-z0-9_.-]+)/(drain|resume)", path)
        if self.command == "POST" and operation:
            name, action = operation.groups()
            with self.queue.changed:
                try:
                    result = manage_worker(self.queue.db, name, "disable" if action == "drain" else "enable")
                except UnknownStar:
                    raise ApiError(404, "paired_star_not_found") from None
                self.queue.changed.notify_all()
                self.queue.refresh_slots = True
                self.queue.wake.set()
                return 200, result
        if self.command == "POST" and path.startswith("/v1/stars/") and path.endswith("/activate"):
            target = self.read_json()
            if set(target) != {"service", "model"} or not all(isinstance(v, str) and v for v in target.values()):
                raise ApiError(400, "expected_service_and_model")
            self.identity(admin_only=True)
            star_id = path.removeprefix("/v1/stars/").removesuffix("/activate")
            node = self.queue.nodes().get(star_id)
            if node is None:
                raise ApiError(404, "star_not_found")
            try:
                code, reply = self.queue.activate(node, target)
            except NETWORK_ERRORS:
                raise ApiError(502, "star_unreachable") from None
            self.queue.refresh_slots = True
            self.queue.wake.set()
            return code, reply
        if path.startswith("/v1/stars/") and self.command in ("PUT", "DELETE"):
            if self.queue.federated:
                raise ApiError(409, "federation_requires_paired_stars")
            star_id = path.removeprefix("/v1/stars/")
            if isinstance(self.queue.nodes().get(star_id), PullStar):
                raise ApiError(409, "use_local_worker_management")
            if not STAR_ID.fullmatch(star_id):
                raise ApiError(400, "invalid_star_id")
            star = None
            if self.command == "PUT":
                data = self.read_json()
                try:
                    star = Star(star_id=star_id, **data)
                except (TypeError, ValueError):
                    raise ApiError(400, "invalid_star_configuration") from None
                self.identity(admin_only=True)
            try:
                update_registry(self.server.registry, star_id, star)
            except UnknownStar:
                raise ApiError(404, "star_not_found") from None
            except ValueError:
                raise ApiError(500, "invalid_registry") from None
            self.queue.wake.set()
            return 200, asdict(star) if star else {"star_id": star_id, "status": "deleted"}
        if path == "/v1/stats" and self.command == "GET":
            # Use a separate WAL reader so reports do not block dispatch and polling.
            with closing(open_database(self.server.registry.with_name("polaris.db"),
                                       federated=self.queue.federated)) as db:
                return 200, statistics(db, query.get("since"), query.get("until"))
        if path != "/v1/users" and not path.startswith("/v1/users/"):
            raise ApiError(404, "route_not_found")
        data = self.read_json() if self.command in ("POST", "PATCH") else {}
        tasks = self.queue
        with tasks.changed:
            self.identity(admin_only=True)
            if path == "/v1/users":
                if self.command == "GET":
                    return 200, users(tasks.db)
                if self.command == "POST":
                    return 201, save_user(tasks.db, data)
            else:
                client_id = path.removeprefix("/v1/users/")
                if self.command == "GET":
                    return 200, get_user(tasks.db, client_id)
                if self.command == "PATCH":
                    return 200, save_user(tasks.db, data, client_id)
                if self.command == "DELETE":
                    return 200, delete_user(tasks.db, client_id)
        raise ApiError(404, "route_not_found")

    def star_registry(self, include_probe: bool) -> dict:
        try:
            stars = list(self.queue.nodes().values())
        except (OSError, ValueError, RecursionError):
            raise ApiError(500, "invalid_registry") from None
        with self.queue.changed:
            workers = {r["star_id"]: worker_view(r) for r in self.queue.db.execute("SELECT * FROM workers")}
        nodes = [workers.get(star.star_id, asdict(star)) for star in stars]
        if stars and include_probe:
            probe = self.server.probe
            if probe is None and not workers:
                raise ApiError(503, "star_token_not_configured")
            with ThreadPoolExecutor(max_workers=min(8, len(stars))) as executor:
                for node, status in zip(nodes, executor.map(self.queue.inspect_node, stars), strict=True):
                    node["probe"] = status
        return {"stars": nodes}

    def do_DELETE(self) -> None:
        self.api_request()

    def do_PATCH(self) -> None:
        self.api_request()

    def do_PUT(self) -> None:
        self.api_request()

    def do_GET(self) -> None:
        if self.path == "/v1/federation/health":
            try:
                if self.server.shared is None:
                    raise ValueError
                with self.server.shared.changed:
                    self.server.shared.db.check_member()
                self.send_json(200, {"status": "ok"})
            except (sqlite3.Error, ValueError):
                self.send_json(503, {"status": "unavailable"})
            return
        if self.path.partition("?")[0] == "/v1/privacy":
            self.send_json(200, {"notice": PRIVACY_NOTICE})
            return
        if self.path.partition("?")[0] == "/v1/health":
            self.send_json(200, {"status": "ok"})
            return
        self.api_request()

    def worker_request(self, path: str) -> None:
        try:
            self.queue = tasks = self.select_queue()
            if self.server.tls is None and not ipaddress.ip_address(self.client_address[0]).is_loopback:
                raise ApiError(403, "https_required")
            opening = path == "/v1/worker/pair"
            digest = None
            if not opening:
                headers = self.headers.get_all("Authorization", [])
                if len(headers) != 1 or not re.fullmatch("Bearer [0-9a-f]{64}", headers[0]):
                    raise ApiError(401, "invalid_star_token")
                digest = hashlib.sha256(headers[0][7:].encode()).hexdigest()
            if path == "/v1/worker/poll" and digest:
                with tasks.changed:
                    tasks.worker(digest)
                reply = tasks.exchange(digest, self.read_json(34_000_000))
            elif opening or path == "/v1/worker/confirm":
                data = self.read_json(2048)
                with tasks.changed:
                    reply = pair_request(tasks.db, self.server.registry, data, digest)
                tasks.wake.set()
            else:
                raise ApiError(404, "route_not_found")
            if tasks.federated and not opening:
                with tasks.changed:
                    reply.update(federation_id=tasks.db.federation, origins=peer_urls(tasks.db))
            self.send_json(200, reply, no_store=True)
        except ApiError as exc:
            self.send_json(exc.status, {"error": exc.code})
        except (ValueError, RecursionError, TypeError, OverflowError):
            self.send_json(400, {"error": "invalid_worker_request"})
        except (sqlite3.Error, OSError):
            self.send_json(503, {"error": "worker_unavailable"})

    def do_POST(self) -> None:
        if self.path.startswith("/v1/worker/"):
            self.worker_request(self.path)
            return
        path = self.path.partition("?")[0]
        if path in ("/v1/prompts", "/v1/users") or (
                path.startswith("/v1/stars/") and path.endswith(("/activate", "/drain", "/resume"))):
            self.api_request()
            return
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
    if not (0.01 <= args.poll_interval <= 3600 and 0.01 <= args.offline_after <= 86400
            and 1 <= args.queue_timeout <= 31536000 and min(args.max_queue_size, args.max_attempts, args.rate_limit) >= 1):
        raise ValueError("invalid scheduler intervals or limits")
    with PolarisServer((args.host, args.port), registry, admin_token, probe, tls, authority, star_token,
                       poll_interval=args.poll_interval, queue_timeout=args.queue_timeout,
                       max_queue=args.max_queue_size, max_attempts=args.max_attempts,
                       offline_after=args.offline_after, rate_limit=args.rate_limit) as server:
        LOG.info("event=listening port=%d tls=%s", args.port, bool(tls))
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


def user_command(db: sqlite3.Connection, args: argparse.Namespace) -> dict:
    if args.command == "stats":
        return statistics(db, args.since, args.until)
    if args.action == "list":
        if args.command == "keys":
            return {"clients": [dict(row) for row in db.execute("SELECT client_id,name FROM clients ORDER BY name")]}
        return users(db)
    if args.action in ("delete", "revoke"):
        return delete_user(db, args.client_id)
    if args.action == "show":
        return get_user(db, args.client_id)
    changes = {key: vars(args)[key] for key in USER_FIELDS if key in vars(args)}
    for field in ("valid_from", "valid_until"):
        if changes.get(field) == "none":
            changes[field] = None
    if "request_limit" in changes:
        limit = changes["request_limit"]
        changes["request_limit"] = None if limit == "unlimited" else int(limit)
    result = save_user(db, changes, getattr(args, "client_id", None))
    if args.command == "keys":
        return {"client_id": result["client_id"], "api_key": result["api_key"]}
    return result



def configure_log(directory: Path, name: str) -> None:
    """Keep local UTC records private even after rotation."""
    folder = directory / "logs"
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    file = folder / (name + ".log")
    if folder.is_symlink() or file.is_symlink():
        raise ValueError("refusing symbolic links for logs")
    handler = RotatingFileHandler(file, maxBytes=5 * 1024**2, backupCount=4, encoding="utf-8")
    formatter = logging.Formatter("%(asctime)sZ %(levelname)s pid=%(process)d %(message)s", "%Y-%m-%dT%H:%M:%S")
    formatter.converter = time.gmtime
    handler.setFormatter(formatter)
    LOG.addHandler(handler)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def show_log(directory: Path, name: str, lines: int) -> None:
    if not 1 <= lines <= 10000:
        raise ValueError("use between 1 and 10000 lines")
    file = directory / "logs" / (name + ".log")
    if file.is_symlink() or file.parent.is_symlink():
        raise ValueError("refusing symbolic links for logs")
    if not file.exists():
        print(f"No log yet at {file}")
        return
    with file.open(encoding="utf-8", errors="replace") as stream:
        print("".join(deque(stream, maxlen=lines)), end="")


def federated_request(origins: list[str], key: str, *, payload: dict | None = None,
                      task_id: str | None = None, request_key: str | None = None,
                      tls: ssl.SSLContext | None = None) -> dict:
    """Retry the same logical operation only against explicitly trusted endpoints."""
    if not key.startswith("fed.") or not origins:
        raise ValueError("use a federated API_KEY and at least one trusted --origin")
    if task_id:
        path = "/v1/prompts/" + str(UUID(task_id))
        method, body = "GET", None
    else:
        if not isinstance(payload, dict) or payload.get("visibility") != "federated":
            raise ValueError("read a JSON object with explicit federated visibility from stdin")
        if not request_key:
            raise ValueError("set a unique --request-key for this prompt and reuse it for retries")
        path = "/v1/prompts"
        method, body = "POST", json.dumps(payload, allow_nan=False).encode()
    headers = {"Authorization": "Bearer " + key, "Content-Type": "application/json"}
    if request_key:
        headers["Idempotency-Key"] = request_key
    context = tls or ssl.create_default_context()
    for origin in origins:
        url = urlsplit(public_origin(origin))
        assert url.hostname
        connection = http.client.HTTPSConnection(url.hostname, url.port, timeout=8, context=context)
        try:
            connection.request(method, path, body=body, headers=headers)
            with connection.getresponse() as response:
                if response.status >= 500 or response.status == 408:
                    continue
                if response.status not in (200, 202):
                    raise ApiError(response.status, f"request rejected (HTTP {response.status})")
                result = json.loads(response.read(40_000_000))
                if not isinstance(result, dict) or result.get("visibility") != "federated":
                    raise ValueError("unexpected response from federation")
                return result
        except (OSError, http.client.HTTPException):
            continue
        finally:
            connection.close()
    raise ValueError("federation unavailable. Retry with the same request key or task ID")


def main() -> None:
    parser = argparse.ArgumentParser(description="Manage Polaris, Star nodes, users and prompt statistics")
    parser.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY, help="Path to stars.json")
    parser.add_argument("--federated", action="store_true", help="Manage shared users and paired Stars")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("privacy", help="Display the data handling notice")
    request = commands.add_parser("request", help="Submit or retrieve a federated job with automatic HTTPS failover")
    request.add_argument("--origin", action="append", required=True, help="Trusted HTTPS origin (repeatable)")
    request.add_argument("--ca-bundle")
    operation = request.add_mutually_exclusive_group(required=True)
    operation.add_argument("--request-key")
    operation.add_argument("--task-id")
    database = commands.add_parser("database", help="Configure PostgreSQL (--init is an alias for database init)")
    operations = database.add_subparsers(dest="action", required=True)
    for action in ("init", "migrate"):
        config = operations.add_parser(action)
        config.add_argument("--dsn-file", type=Path, help="Existing database credentials instead of Docker")
        config.add_argument("--port", type=int, default=5432)
    operations.add_parser("status")
    fed = commands.add_parser("federation", help="Manage a replicated PostgreSQL federation")
    operations = fed.add_subparsers(dest="action", required=True)
    for action in ("create", "join"):
        config = operations.add_parser(action)
        if action == "create":
            config.add_argument("name")
        config.add_argument("--url", required=True, help="This Polaris HTTPS origin")
        config.add_argument("--dsn-file", type=Path, required=True, help="Private connection file for the HA database")
    for action in ("pair", "status", "sync", "verify", "leave"):
        operations.add_parser(action)
    operations.add_parser("remove").add_argument("node_id")
    operations.add_parser("events").add_argument("--after", type=int, default=0)
    logs = commands.add_parser("logs", help="Show recent local diagnostic events")
    logs.add_argument("source", choices=("runtime", "install"), nargs="?", default="runtime")
    logs.add_argument("--lines", type=int, default=80)
    serve = commands.add_parser("serve", help="Start the Polaris API")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8440)
    serve.add_argument("--tls-cert", help="Polaris PEM certificate")
    serve.add_argument("--tls-key", help="Polaris PEM private key")
    serve.add_argument("--ca-bundle", help="PEM CA bundle for verifying Star certificates")
    serve.add_argument("--probe-timeout", type=int, default=3, help="I/O timeout per Star in seconds")
    serve.add_argument("--enroll", action="store_true", help="Enable one-time Star enrollment over HTTPS")
    serve.add_argument("--poll-interval", type=float, default=5, help="Seconds between job status requests")
    serve.add_argument("--offline-after", type=float, default=30, help="Seconds before retrying lost jobs")
    serve.add_argument("--queue-timeout", type=int, default=3600, help="Maximum queue age in seconds")
    serve.add_argument("--max-queue-size", type=int, default=10000)
    serve.add_argument("--max-attempts", type=int, default=3)
    serve.add_argument("--rate-limit", type=int, default=60, help="Prompt submissions per client per minute")

    accounts = commands.add_parser("users", help="Manage users, roles and access limits")
    actions = accounts.add_subparsers(dest="action", required=True)
    actions.add_parser("list", help="List users and quotas")
    for action in ("create", "update", "show", "delete"):
        command = actions.add_parser(action, argument_default=argparse.SUPPRESS)
        if action != "create":
            command.add_argument("client_id", help="UUID from users list")
        if action in ("create", "update"):
            command.add_argument("--name", required=action == "create")
            command.add_argument("--role", choices=("user", "admin"), help="Default: user")
            command.add_argument("--valid-from", help="Inclusive ISO 8601 timestamp with timezone, or none")
            command.add_argument("--valid-until", help="Exclusive ISO 8601 timestamp with timezone, or none")
            command.add_argument("--requests", dest="request_limit", help="Total accepted prompts, or unlimited")

    stats = commands.add_parser("stats", help="Summarize retained tasks by user, Star and type")
    stats.add_argument("--since", help="Inclusive creation timestamp with timezone")
    stats.add_argument("--until", help="Exclusive creation timestamp with timezone")

    keys = commands.add_parser("keys", help="Manage client API keys")
    key_actions = keys.add_subparsers(dest="action", required=True)
    key_actions.add_parser("list", help="List client names and IDs without secrets")
    create = key_actions.add_parser("create", help="Print a new client key once")
    create.add_argument("--name", required=True)
    revoke = key_actions.add_parser("revoke", help="Revoke a client key by ID")
    revoke.add_argument("client_id")

    tls = commands.add_parser("tls", help="Set up the Polaris certificate authority and HTTPS certificate")
    tls.add_argument("--ip", action="append", required=True, help="IP address to include in the Polaris certificate (repeatable)")

    stars = commands.add_parser("stars", help="Read or update the registry")
    actions = stars.add_subparsers(dest="action", required=True)
    actions.add_parser("pair", help="Open a temporary pairing window for one outbound Star")
    for action in ("info", "enable", "disable", "revoke", "unload", "refresh"):
        actions.add_parser(action).add_argument("star_id")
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

    argv = sys.argv[1:]
    if argv[:1] == ["--init"]:
        argv[:1] = ["database", "init"]
    args = parser.parse_args(argv)
    try:
        registry = args.registry.resolve()
        if args.federated and (args.command not in ("users", "keys", "stats", "stars")
                               or getattr(args, "action", "") in ("set", "enroll")):
            parser.error("use --federated with users, keys, stats or paired Star management")
        if args.command == "request":
            result = federated_request(args.origin, token_from_env("API_KEY") or "",
                                       payload=None if args.task_id else json.load(sys.stdin), task_id=args.task_id,
                                       request_key=args.request_key, tls=ssl.create_default_context(cafile=args.ca_bundle))
            print(json.dumps(result))
        elif args.command == "database":
            os.umask(0o077)
            if args.action == "status":
                configured = (registry.parent / "postgres.dsn").is_file()
                if configured:
                    with closing(open_database(registry.with_name("polaris.db"))) as db:
                        print(json.dumps({"engine": "postgresql", "node_id": db.node,
                                          "version": db.execute("SHOW server_version").fetchone()[0]}))
                else:
                    print(json.dumps({"engine": "sqlite", "legacy": True}))
            else:
                setup_postgres(registry.parent, args.dsn_file, args.port)
        elif args.command == "federation":
            os.umask(0o077)
            print(json.dumps(federation_command(registry.parent, args), indent=2, default=str))
        elif args.command == "privacy":
            print(PRIVACY_NOTICE)
        elif args.command == "logs":
            show_log(registry.parent, "polaris" if args.source == "runtime" else "polaris-install", args.lines)
        elif args.command == "serve":
            os.umask(0o077)
            configure_log(registry.parent, "polaris")
            start_server(args, registry)
        elif args.command in ("users", "keys", "stats"):
            with closing(open_database(registry.with_name("polaris.db"), federated=args.federated)) as db:
                result = user_command(db, args)
            if args.command == "keys" and args.action == "revoke":
                print("Client key revoked")
            else:
                print(json.dumps(result, indent=2 if args.command != "keys" else None))
        elif args.command == "tls":
            CertificateAuthority(DEFAULT_REGISTRY.parent).setup_polaris(*args.ip)
        elif args.action == "enroll":
            CertificateAuthority(DEFAULT_REGISTRY.parent).require_keys()
            print(EnrollmentStore(registry).issue_code(args.star_id))
        else:
            with closing(open_database(registry.with_name("polaris.db"), federated=args.federated)) as db:
                paired = {r["star_id"]: worker_view(r) for r in db.execute("SELECT * FROM workers")}
                if args.action == "pair":
                    pairing_cli(db)
                elif args.action == "list":
                    entries = [] if args.federated else [
                        asdict(s) for s in load_registry(registry).values() if s.star_id not in paired]
                    print(json.dumps({"stars": entries + list(paired.values())}, indent=2))
                elif args.action == "set":
                    if args.star_id in paired:
                        raise ValueError("ID belongs to a paired Star")
                    star = Star(args.star_id, args.ip, args.port, args.scheme)
                    update_registry(registry, star.star_id, star)
                    print(f"Saved node {star.star_id} to {registry}")
                elif args.action == "remove" and args.star_id not in paired and not args.federated:
                    update_registry(registry, args.star_id, None)
                    print(f"Removed node {args.star_id} from {registry}")
                else:
                    print(json.dumps(manage_worker(db, args.star_id, args.action), indent=2))
    except (KeyboardInterrupt, EOFError):
        parser.exit(1, "Operation cancelled.\n")
    except subprocess.CalledProcessError as exc:
        parser.exit(1, f"Polaris: setup command failed (exit {exc.returncode})\n")
    except (ApiError, OSError, ValueError, RecursionError, sqlite3.Error) as exc:
        if args.command == "serve":
            LOG.error("event=startup_failed error=%s errno=%s", type(exc).__name__, getattr(exc, "errno", None))
        parser.exit(1, f"Polaris: {exc}\n")


if __name__ == "__main__":
    main()
