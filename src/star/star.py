#!/usr/bin/env python3
"""Star worker and local engine controller (Python 3.11+).

Run with `python star.py --help`. Set POLARIS_TOKEN for incoming requests
and UNSLOTH_API_KEY for Unsloth Studio. Star discovers the ready backend
and forwards the backend's native /v1 paths. See /v1/status for readiness.
"""

from __future__ import annotations

import argparse
import base64
from collections import deque
from logging.handlers import RotatingFileHandler
import copy
import getpass
import hashlib
import secrets
import hmac
import http.client
import ipaddress
import json
import logging
import os
import platform
import re
import shutil
import socket
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import urllib.request
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Lock, Thread
from urllib.parse import parse_qs, quote, unquote, urlsplit
from uuid import UUID, uuid4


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

LOG = logging.getLogger("star")
MAX_MODEL_LIST_BYTES = 1_000_000
MODEL_OWNERS = {"ds4": "ds4.c", "unsloth": "unsloth-studio"}
ENGINE_NAMES = {"ds4", "unsloth", "ollama", "comfy"}
PROBE_ERRORS = (OSError, http.client.HTTPException, ValueError, RecursionError, TypeError, AttributeError)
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
    key_file: Path | None = None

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
        key = self.api_key
        if self.key_file:
            key = self.key_file.read_text(encoding="ascii").strip()
            if not key or not key.isprintable():
                raise ValueError("invalid Studio key")
        if key:
            headers["Authorization"] = f"Bearer {key}"

    def json_call(self, path: str, timeout: int, tls: ssl.SSLContext,
                  data: dict | None = None) -> dict | list:
        headers = {"Accept": "application/json", "Content-Type": "application/json"}
        self.authorize(headers)
        connection = self.connect(timeout, tls)
        try:
            body = json.dumps(data).encode() if data is not None else None
            connection.request("POST" if body else "GET", path, body=body, headers=headers)
            with connection.getresponse() as response:
                if response.status != 200:
                    raise ValueError(f"engine returned HTTP {response.status}")
                payload = response.read(MAX_MODEL_LIST_BYTES + 1)
            if not payload and path == "/history" and data is not None:
                return {}
            if len(payload) > MAX_MODEL_LIST_BYTES:
                raise ValueError("engine response too large")
            parsed = json.loads(payload)
            if not isinstance(parsed, (dict, list)):
                raise ValueError("invalid engine response")
            return parsed
        finally:
            connection.close()


@dataclass(frozen=True)
class Profile:
    service: str
    model: str
    unit: str
    types: tuple[str, ...]
    folder: str = "checkpoints"
    workflow: dict | None = None
    prompt_node: str = ""
    preset: str = ""
    directory: Path | None = None


def load_profiles(path: Path) -> dict[tuple[str, str], Profile]:
    config = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(config, dict) or not isinstance(config.get("profiles"), list):
        raise ValueError("expected a profiles array in the engine configuration")
    profiles: dict[tuple[str, str], Profile] = {}
    owners: dict[str, str] = {}
    for entry in config["profiles"]:
        if not isinstance(entry, dict):
            raise ValueError("expected an engine profile object")
        service, model, unit = (entry.get(k) for k in ("service", "model", "unit"))
        if not isinstance(service, str) or service not in ENGINE_NAMES:
            raise ValueError("unknown engine service")
        if not isinstance(model, str) or not model.strip() or not model.isprintable() or (service, model) in profiles:
            raise ValueError("expected a unique, nonempty engine and model pair")
        if (not isinstance(unit, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9@_.-]*\.service", unit)
                or unit.startswith("constellation-") or owners.setdefault(unit, service) != service):
            raise ValueError("invalid or conflicting local systemd unit")
        kinds = entry.get("types", ["llm"])
        supported = ("image", "video") if service == "comfy" else ("llm", "vision")
        if not isinstance(kinds, list) or not kinds or any(k not in supported for k in kinds):
            raise ValueError("invalid request types for engine")
        folder, node = entry.get("folder", "checkpoints"), entry.get("prompt_node", "")
        workflow = None
        if service == "comfy":
            file = entry.get("workflow")
            if (not isinstance(file, str) or not isinstance(node, str) or not isinstance(folder, str)
                    or not re.fullmatch(r"[a-zA-Z0-9_-]+", folder)):
                raise ValueError("invalid ComfyUI workflow configuration")
            workflow = json.loads((path.parent / file).read_text(encoding="utf-8-sig"))
            if (not isinstance(workflow, dict) or not isinstance(workflow.get(node), dict)
                    or not isinstance(workflow[node].get("inputs"), dict)
                    or not isinstance(workflow[node]["inputs"].get("text"), str)
                    or not any(isinstance(n, dict) and isinstance(n.get("inputs"), dict)
                               and model in n["inputs"].values() for n in workflow.values())):
                raise ValueError("workflow must reference the configured model and a text input node")
        preset = entry.get("star_preset", "")
        if preset:
            item = CATALOG.get(preset) if isinstance(preset, str) else None
            if not item or (service, model, unit) != (item.service, item.model, item.unit):
                raise ValueError("invalid Star preset")
        profiles[service, model] = Profile(service, model, unit, tuple(kinds), folder, workflow, node,
                                            preset, path.resolve().parent if preset else None)
    return profiles


class Resources:
    """Linux counters are optional. Missing sensors stay unknown."""

    def __init__(self) -> None:
        self.previous: tuple[int, int] | None = None
        self.nvidia_smi = shutil.which("nvidia-smi") if Path("/proc/stat").exists() else None
        self.gpus: list[dict] = []
        self.next_gpu_sample = 0.0

    def gpu_sample(self) -> list[dict]:
        devices: list[dict] = []
        for device in Path("/sys/class/drm").glob("card[0-9]*/device"):
            if "-" in device.parent.name or not (device / "gpu_busy_percent").exists():
                continue
            gpu: dict = {"id": device.parent.name, "vendor": "amd"}
            for name, key in (("gpu_busy_percent", "busy_percent"), ("mem_info_vram_used", "memory_used_bytes"),
                              ("mem_info_vram_total", "memory_total_bytes")):
                try:
                    gpu[key] = int((device / name).read_text())
                except (OSError, ValueError):
                    gpu[key] = None
            devices.append(gpu)
        if self.nvidia_smi:
            try:
                output = subprocess.run([
                    self.nvidia_smi, "--query-gpu=index,utilization.gpu,memory.used,memory.total,temperature.gpu",
                    "--format=csv,noheader,nounits",
                ], capture_output=True, check=True, text=True, timeout=2).stdout
                for line in output.splitlines():
                    index, busy, used, total, temp = [v.strip() for v in line.split(",")]
                    devices.append({"id": index, "vendor": "nvidia",
                                    "busy_percent": int(busy) if busy.isdecimal() else None,
                                    "memory_used_bytes": int(used) * 1048576 if used.isdecimal() else None,
                                    "memory_total_bytes": int(total) * 1048576 if total.isdecimal() else None,
                                    "temperature_c": int(temp) if temp.isdecimal() else None})
            except (OSError, ValueError, subprocess.SubprocessError):
                pass
        return devices

    def sample(self) -> dict:
        info: dict = {"sampled_at": utc_now(), "cpu_count": os.cpu_count(), "cpu_percent": None,
                      "ram_total_bytes": None, "ram_available_bytes": None, "ram_percent": None,
                      "temperatures_c": {}}
        try:
            values = [int(v) for v in Path("/proc/stat").read_text().splitlines()[0].split()[1:9]]
            total, idle = sum(values), values[3] + values[4]
            if self.previous and total > self.previous[0]:
                fraction = (idle - self.previous[1]) / (total - self.previous[0])
                info["cpu_percent"] = round(100 * max(0, min(1, 1 - fraction)), 1)
            self.previous = total, idle
        except (OSError, ValueError, IndexError):
            pass
        try:
            mem = {parts[0]: int(parts[1]) * 1024 for line in Path("/proc/meminfo").read_text().splitlines()
                   if (parts := line.split()) and parts[0] in ("MemTotal:", "MemAvailable:")}
            total, available = mem["MemTotal:"], mem["MemAvailable:"]
            if total:
                info.update(ram_total_bytes=total, ram_available_bytes=available,
                            ram_percent=round(100 * (1 - available / total), 1))
        except (OSError, KeyError, ValueError, IndexError):
            pass
        for pattern in ("thermal/thermal_zone*/temp", "hwmon/hwmon*/temp*_input"):
            for sensor in Path("/sys/class").glob(pattern):
                try:
                    value = int(sensor.read_text()) / 1000
                    label = sensor.with_name("type" if sensor.name == "temp" else "name").read_text().strip()
                    if -40 <= value <= 150:
                        info["temperatures_c"][f"{label}:{sensor.parent.name}:{sensor.name}"] = value
                except (OSError, ValueError):
                    continue
        if time.monotonic() >= self.next_gpu_sample:
            self.gpus = self.gpu_sample()
            self.next_gpu_sample = time.monotonic() + 5
        info["gpus"] = self.gpus
        return info


@dataclass(frozen=True)
class ReadyBackend:
    service: str
    backend: Backend | None
    models: tuple[str, ...]


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="microseconds")


class Engines:
    """Discover native catalogs and serialize local systemd transitions."""

    def __init__(self, server: StarServer, profiles: dict[tuple[str, str], Profile],
                 scope: str, timeout: int) -> None:
        self.server = server
        self.profiles = profiles
        self.scope = scope
        self.timeout = timeout
        self.services: dict[str, dict] = {}
        self.resources = Resources()
        self.load = self.resources.sample()
        self.requested: Profile | None = None
        self.unloading = False
        self.activation: dict = {}
        self.retry_after: dict[tuple[str, str], float] = {}
        self.wake = Event()
        self.ollama_features: dict[str, list[str]] = {}

    def fetch(self, service: str, path: str, data: dict | None = None) -> dict | list:
        return self.server.backends[service].json_call(
            path, self.server.probe_timeout, self.server.upstream_tls, data
        )

    def discover(self, service: str) -> dict:
        entries: dict[str, dict] = {}
        for (engine, model), declared in self.profiles.items():
            if engine == service:
                entries[model] = {"id": model, "loaded": False, "ready": False,
                                  "types": list(declared.types), "managed": True}
        result: dict = {"name": service, "online": False, "busy": False}
        try:
            if service == "comfy":
                queue = self.fetch(service, "/prompt")
                if not isinstance(queue, dict):
                    raise ValueError
                result["busy"] = bool(queue["exec_info"]["queue_remaining"])
                folders = self.fetch(service, "/models")
                if not isinstance(folders, list):
                    raise ValueError
                for folder in folders:
                    if folder not in ("checkpoints", "diffusion_models", "unet") and not any(
                        p.service == "comfy" and p.folder == folder for p in self.profiles.values()
                    ):
                        continue
                    files = self.fetch(service, "/models/" + quote(folder, safe=""))
                    if not isinstance(files, list):
                        continue
                    for name in files:
                        profile = self.profiles.get((service, name))
                        if profile and profile.folder != folder:
                            continue
                        entries[name] = {"id": name, "folder": folder, "loaded": None,
                                         "ready": bool(profile), "managed": bool(profile),
                                         "types": list(profile.types) if profile else []}
            elif service == "ollama":
                tags, running = self.fetch(service, "/api/tags"), self.fetch(service, "/api/ps")
                if not isinstance(tags, dict) or not isinstance(running, dict):
                    raise ValueError
                resident = {model["name"] for model in running["models"]}
                for item in tags["models"]:
                    name = item["name"]
                    profile = self.profiles.get((service, name))
                    kinds = list(profile.types) if profile else ["llm"]
                    if name in resident:
                        digest = item.get("digest") or name
                        if digest not in self.ollama_features:
                            details = self.fetch(service, "/api/show", {"model": name})
                            if isinstance(details, dict) and isinstance(details.get("capabilities"), list):
                                self.ollama_features[digest] = details["capabilities"]
                        features = self.ollama_features.get(digest)
                        if features is not None:
                            kinds = ["llm"] if "completion" in features else []
                            if "vision" in features:
                                kinds.append("vision")
                    entries[name] = {"id": name, "loaded": name in resident, "ready": name in resident and bool(kinds),
                                     "types": kinds, "managed": bool(profile)}
            else:
                catalog = self.fetch(service, "/v1/models")
                if not isinstance(catalog, dict) or not isinstance(catalog.get("data"), list):
                    raise ValueError
                for item in catalog["data"]:
                    if not isinstance(item, dict) or item.get("owned_by") != MODEL_OWNERS[service]:
                        continue
                    name = item.get("id")
                    if not isinstance(name, str) or not name:
                        continue
                    profile = self.profiles.get((service, name))
                    loaded = service == "ds4" or item.get("loaded") is True
                    kinds = list(profile.types) if profile else list(self.server.types)
                    modalities = (item.get("architecture") or {}).get("input_modalities")
                    if isinstance(modalities, list):
                        kinds = ["llm", "vision"] if "image" in modalities else ["llm"]
                    if item.get("task"):
                        kinds = []
                    entries[name] = {"id": name, "loaded": loaded, "ready": loaded and bool(kinds),
                                     "types": kinds, "managed": bool(profile)}
            result["online"] = True
        except (*PROBE_ERRORS, KeyError) as exc:
            if self.services.get(service, {}).get("online") or service not in self.services:
                status = str(exc)[-3:] if re.fullmatch(r"engine returned HTTP [0-9]{3}", str(exc)) else "-"
                LOG.info("event=probe engine=%s online=false error=%s errno=%s http=%s",
                         service, type(exc).__name__, getattr(exc, "errno", None), status)
            for entry in entries.values():
                entry.update(ready=False, loaded=None)
        result["models"] = list(entries.values())
        return result

    def refresh(self, pool: ThreadPoolExecutor) -> None:
        backends = self.server.backends
        services = dict(zip(backends, pool.map(self.discover, backends), strict=True))
        load = self.resources.sample()
        ready = []
        for service, info in services.items():
            models = tuple(sorted(m["id"] for m in info["models"] if m["ready"]))
            if info["online"] and self.services.get(service) != info:
                LOG.info("event=probe engine=%s online=true ready_models=%d busy=%s",
                         service, len(models), info["busy"])
            if models:
                ready.append(ReadyBackend(service, backends[service], models))
        with self.server.jobs.lock:
            self.services = services
            self.load = load
            self.server.ready_backends = tuple(ready)

    def supports(self, active: ReadyBackend, model: str, kind: str) -> bool:
        if active.service not in self.services:
            return kind in self.server.types and model in active.models
        return any(m["id"] == model and m["ready"] and kind in m["types"]
                   for m in self.services[active.service]["models"])

    def busy(self) -> bool:
        return self.unloading or any(info["busy"] for info in self.services.values())

    def unload(self) -> None:
        with self.server.jobs.lock:
            if self.requested or self.busy() or self.server.jobs.busy:
                raise RequestError(409, "star_busy")
            self.unloading = True
        try:
            for unit in sorted({profile.unit for profile in self.profiles.values()}):
                if self.systemctl("ActiveState", unit) == "active":
                    self.systemctl("stop", unit)
            self.check_ports()
        finally:
            with self.server.jobs.lock:
                self.server.ready_backends = ()
                self.unloading = False
            self.wake.set()

    def request(self, data: dict) -> dict:
        if set(data) != {"service", "model"} or not all(isinstance(v, str) for v in data.values()):
            raise RequestError(400, "expected_service_and_model")
        key = data["service"], data["model"]
        profile = self.profiles.get(key)
        if profile is None:
            raise RequestError(422, "unknown_profile")
        with self.server.jobs.lock:
            if self.requested == profile:
                return self.activation
            if self.requested or self.server.jobs.busy or self.busy() or not self.services:
                raise RequestError(409, "star_busy")
            if self.is_ready(profile):
                return {**data, "status": "ready"}
            if time.monotonic() < self.retry_after.get(key, 0):
                raise RequestError(409, "activation_cooldown")
            self.requested = profile
            self.activation = {**data, "status": "loading", "started_at": utc_now()}
            self.wake.set()
            return self.activation

    def is_ready(self, profile: Profile) -> bool:
        ready = self.server.ready_backends
        return (len(ready) == 1 and ready[0].service == profile.service
                and profile.model in ready[0].models)

    def systemctl(self, action: str, unit: str) -> str:
        args = ["systemctl", "--" + self.scope]
        if action in ("LoadState", "ActiveState"):
            args.extend(["show", unit, "--property=" + action, "--value"])
        else:
            args.extend([action, unit])
        return subprocess.run(args, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True, timeout=self.timeout, stdin=subprocess.DEVNULL).stdout.strip()

    def start_profile(self, target: Profile) -> None:
        # Only local configuration supplies unit names. Confirm every managed unit
        # is stopped before starting the next one, including same-engine changes.
        units = sorted({p.unit for p in self.profiles.values()})
        if self.systemctl("LoadState", target.unit) != "loaded":
            raise RequestError(409, "engine_unit_unavailable")
        for service, info in self.services.items():
            if info["online"] and not any(p.service == service for p in self.profiles.values()):
                raise RequestError(409, "unmanaged_engine_online")
        for unit in units:
            if self.systemctl("ActiveState", unit) not in ("inactive", "failed"):
                self.systemctl("stop", unit)
            if self.systemctl("ActiveState", unit) not in ("inactive", "failed"):
                raise RequestError(409, "engine_not_stopped")
        self.check_ports()
        if target.preset and target.directory:
            with setup_lock(target.directory):
                current = load_profiles(target.directory / "engines.json")
                if current.get((target.service, target.model)) != target:
                    raise RequestError(409, "profiles_changed_restart_star")
                provision(target.directory, target.preset)
                self.systemctl("start", target.unit)
        else:
            self.systemctl("start", target.unit)

    def check_ports(self) -> None:
        for backend in self.server.backends.values():
            port = backend.port or (443 if backend.scheme == "https" else 80)
            try:
                with socket.create_connection((backend.host, port), timeout=self.server.probe_timeout):
                    raise RequestError(409, "engine_port_still_open")
            except ConnectionRefusedError:
                continue

    def switch(self, target: Profile, pool: ThreadPoolExecutor, stop: Event) -> None:
        failure = None
        started = time.monotonic()
        LOG.info("event=activation engine=%s unit=%s status=starting", target.service, target.unit)
        try:
            self.refresh(pool)
            if self.busy():
                raise RequestError(409, "engine_busy")
            if not self.is_ready(target):
                self.start_profile(target)
            deadline = time.monotonic() + self.timeout
            preloaded = False
            while not stop.is_set():
                self.refresh(pool)
                if self.is_ready(target):
                    break
                if time.monotonic() >= deadline:
                    raise RequestError(504, "model_load_timeout")
                if target.service == "ollama" and self.services["ollama"]["online"] and not preloaded:
                    self.server.backends["ollama"].json_call(
                        "/api/generate", self.timeout, self.server.upstream_tls,
                        {"model": target.model, "stream": False, "keep_alive": -1},
                    )
                    preloaded = True
                stop.wait(min(1, self.server.probe_interval))
            if stop.is_set():
                failure = "shutdown"
        except RequestError as exc:
            failure = exc.code
        except (*PROBE_ERRORS, subprocess.SubprocessError) as exc:
            LOG.error("event=control_failed engine=%s error=%s exit=%s", target.service,
                      type(exc).__name__, getattr(exc, "returncode", None))
            failure = "engine_control_failed"
        if failure and not stop.is_set():
            self.refresh(pool)
        with self.server.jobs.lock:
            if failure:
                self.retry_after[target.service, target.model] = time.monotonic() + 60
            self.activation = {**self.activation, "status": "failed" if failure else "ready",
                               "finished_at": utc_now(), "error": failure}
            self.requested = None
        LOG.info("engine=%s activation=%s duration_ms=%d", target.service, failure or "ready",
                 (time.monotonic() - started) * 1000)



class Jobs:
    """Serialize admission and transitions, keeping backend I/O outside the lock."""

    def __init__(self, path: Path, slots: int, server: StarServer) -> None:
        self.server = server
        self.slots = slots
        self.busy = 0
        self.idle_since = time.monotonic()
        self.local_clear_until = 0.0
        self.loan_delay = 60
        self.loan_timeout = 120
        self.lock = Lock()
        self.stops: dict[str, Event] = {}
        self.next_cleanup = 0.0
        self.closing = False
        path.touch(mode=0o600, exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA secure_delete=ON;
            CREATE TABLE IF NOT EXISTS jobs (
                job_id TEXT PRIMARY KEY, task_id TEXT UNIQUE NOT NULL, type TEXT,
                service TEXT, model TEXT, status TEXT, created_at TEXT, started_at TEXT,
                finished_at TEXT, output TEXT, error TEXT
            );
            CREATE INDEX IF NOT EXISTS job_age ON jobs(finished_at);
        """)
        with self.db:
            if "scope" not in {r[1] for r in self.db.execute("PRAGMA table_info(jobs)")}:
                self.db.execute("ALTER TABLE jobs ADD COLUMN scope TEXT NOT NULL DEFAULT ''")
            self.db.execute("""UPDATE jobs SET status='failed', error='star_restarted', finished_at=?
                               WHERE status IN ('accepted','running')""", (utc_now(),))

    def close(self) -> None:
        with self.lock:
            self.closing = True
            for stop in self.stops.values():
                stop.set()
            if not self.stops:
                self.db.close()

    def cleanup(self) -> None:
        with self.lock, self.db:
            if time.monotonic() >= self.next_cleanup:
                self.db.execute("DELETE FROM jobs WHERE finished_at<?",
                                ((datetime.now(UTC) - timedelta(days=7)).isoformat(),))
                self.next_cleanup = time.monotonic() + 3600

    def acknowledge(self, task_id: str, job_id: str, scope: str = "") -> dict:
        """Erase content after a committed delivery, keeping only a short-lived deduplication record."""
        if not isinstance(task_id, str) or not isinstance(job_id, str):
            raise RequestError(400, "invalid_receipt")
        with self.lock:
            row = self.db.execute("SELECT task_id,status,service FROM jobs WHERE job_id=? AND scope=?",
                                  (job_id, scope)).fetchone()
            if row:
                if row["task_id"] != task_id:
                    raise RequestError(409, "receipt_mismatch")
                if row["status"] not in ("completed", "failed", "cancelled"):
                    raise RequestError(409, "job_not_finished")
                if row["service"] is not None:
                    with self.db:
                        self.db.execute("""UPDATE jobs SET output=NULL,error=NULL,model=NULL,service=NULL,
                            type=NULL,created_at=NULL,started_at=NULL WHERE job_id=?""", (job_id,))
                    busy = self.db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0]
                    LOG.info("event=job_purged task_id=%s job_id=%s checkpoint_busy=%s", task_id, job_id, busy)
        return {"task_id": task_id, "job_id": job_id, "status": "purged"}

    def lendable(self) -> bool:
        # Called under the same lock as slot admission. Losing local contact fails closed.
        now = time.monotonic()
        return self.busy == 0 and self.local_clear_until > now >= self.idle_since + self.loan_delay

    def submit(self, data: dict, scope: str = "") -> dict:
        task_id = data["task_id"]
        with self.lock:
            existing = self.db.execute(
                "SELECT job_id, status, scope FROM jobs WHERE task_id=?", (task_id,)
            ).fetchone()
            if existing:
                if existing["scope"] != scope:
                    raise RequestError(409, "task_conflict")
                return {"job_id": existing["job_id"], "status": existing["status"], "task_id": task_id, "uuid": task_id}
            if scope and not self.lendable():
                raise RequestError(409, "local_capacity_reserved")
            kind = data.get("type", "llm")
            engines = self.server.engines
            snapshot = self.server.ready_backends
            if engines.requested or engines.busy():
                raise RequestError(409, "star_busy")
            if len(snapshot) != 1:
                raise RequestError(422, "unsupported_job")
            active = snapshot[0]
            model = next((name for name in active.models if data.get("model") in (None, name)
                          and engines.supports(active, name, kind)), None)
            if data.get("service") != active.service or model is None:
                raise RequestError(422, "service_or_model_unavailable")
            if active.service == "comfy" and ("prompt" not in data or data.get("params")):
                raise RequestError(400, "expected_workflow_prompt")
            if self.busy >= self.slots:
                raise RequestError(409, "no_free_slots")
            timeout = data.get("timeout_s", 600)
            params = data.get("params", {})
            if ("prompt" in data) == ("messages" in data) or (
                "prompt" in data and not isinstance(data["prompt"], str)
            ) or ("messages" in data and not isinstance(data["messages"], list)):
                raise RequestError(400, "invalid_input")
            if not isinstance(params, dict) or type(timeout) is not int or not 1 <= timeout <= 86400:
                raise RequestError(400, "invalid_parameters")
            if scope:
                data = {**data, "timeout_s": min(timeout, self.loan_timeout)}
            job_id = str(uuid4())
            with self.db:
                self.db.execute("""INSERT INTO jobs
                    (job_id, task_id, type, service, model, status, created_at, scope)
                    VALUES (?,?,?,?,?,'accepted',?,?)""", (job_id, task_id, kind, active.service, model, utc_now(), scope))
            stop = self.stops[job_id] = Event()
            self.busy += 1
            Thread(target=self.run, args=(job_id, active, model, data, stop), daemon=True).start()
            return {"job_id": job_id, "task_id": task_id, "uuid": task_id, "status": "accepted"}

    def get(self, job_id: str, *, cancel: bool, scope: str = "") -> dict:
        with self.lock, self.db:
            if not self.db.execute("SELECT 1 FROM jobs WHERE job_id=? AND scope=?", (job_id, scope)).fetchone():
                raise RequestError(404, "job_not_found")
            if cancel:
                self.db.execute("""UPDATE jobs SET status='cancelled', finished_at=?
                                   WHERE job_id=? AND status IN ('accepted','running')""", (utc_now(), job_id))
                if job_id in self.stops:
                    self.stops[job_id].set()
            row = dict(self.db.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone())
            row.pop("scope")
            if row is None:
                raise RequestError(404, "job_not_found")
            return {**row, "uuid": row["task_id"], "output": json.loads(row["output"]) if row["output"] else None,
                    "error": {"code": row["error"]} if row["error"] else None}

    def list_jobs(self, query: dict[str, list[str]]) -> list[dict]:
        try:
            limit = int(query.get("limit", ["50"])[0])
            if not 1 <= limit <= 500:
                raise ValueError
        except ValueError:
            raise RequestError(400, "invalid_limit") from None
        status = query.get("status", [None])[0]
        since = query.get("since", [""])[0]
        with self.lock:
            rows = self.db.execute("""SELECT job_id,task_id,task_id AS uuid,type,service,model,status,
                created_at,started_at,finished_at FROM jobs WHERE scope='' AND (? IS NULL OR status=?)
                AND coalesce(created_at,finished_at)>=?
                ORDER BY rowid DESC LIMIT ?""", (status, status, since, limit))
            return [dict(row) for row in rows]

    def run(self, job_id: str, active: ReadyBackend, model: str, data: dict, stop: Event) -> None:
        output = None
        error = None
        started = time.monotonic()
        try:
            with self.lock, self.db:
                if stop.is_set():
                    return
                self.db.execute("UPDATE jobs SET status='running', started_at=? WHERE job_id=?", (utc_now(), job_id))
            LOG.info("task_id=%s job_id=%s engine=%s status=running", data["task_id"], job_id, active.service)
            result = self.generate(active, model, {**data, "_job_id": job_id}, stop)
            result["timing"] = {"inference_ms": round((time.monotonic() - started) * 1000)}
            output = json.dumps(result, allow_nan=False)
        except TimeoutError:
            error = "timeout"
        except (OSError, http.client.HTTPException):
            error = "backend_unavailable"
        except RequestError as exc:
            error = exc.code
        except (ValueError, KeyError, TypeError, IndexError, AttributeError, RecursionError):
            error = "invalid_backend_response"
        finally:
            with self.lock:
                self.busy -= 1
                self.idle_since = time.monotonic()
                del self.stops[job_id]
                if self.closing and not self.stops:
                    self.db.close()
                if not stop.is_set():
                    status = "completed" if output is not None else "failed"
                    with self.db:
                        self.db.execute("""UPDATE jobs SET status=?, finished_at=?, output=?, error=?
                                           WHERE job_id=? AND status='running'""",
                                        (status, utc_now(), output, error, job_id))
                    LOG.info("task_id=%s job_id=%s status=%s duration_ms=%d error=%s",
                             data["task_id"], job_id, status, (time.monotonic() - started) * 1000, error or "-")

    def generate(self, active: ReadyBackend, model: str, data: dict, stop: Event) -> dict:
        timeout = min(data.get("timeout_s", 600), self.server.upstream_timeout)
        if active.backend is None:
            delay = self.server.mock_delay or 0
            if stop.wait(min(delay, timeout)) or delay >= timeout:
                raise TimeoutError
            return {"text": data.get("prompt", "mock"), "finish_reason": "stop", "usage": None}
        if active.service == "comfy":
            profile = self.server.engines.profiles["comfy", model]
            return self.workflow(active.backend, profile, data["prompt"], timeout, stop, data["_job_id"])

        messages = data.get("messages", [{"role": "user", "content": data.get("prompt")}])
        payload = {**data.get("params", {}), "model": model, "messages": messages, "stream": False}
        headers = {"Content-Type": "application/json"}
        active.backend.authorize(headers)
        connection = active.backend.connect(timeout, self.server.upstream_tls)
        try:
            connection.request("POST", "/v1/chat/completions", json.dumps(payload).encode(), headers)
            with connection.getresponse() as response:
                if response.status >= 500 or response.status in (408, 429):
                    raise RequestError(503, "backend_unavailable")
                if response.status != 200:
                    raise RequestError(400, "backend_rejected")
                body = response.read(8_000_001)
                if len(body) > 8_000_000:
                    raise RequestError(502, "result_too_large")
        finally:
            connection.close()
        raw = json.loads(body)
        choice = raw["choices"][0]
        text = choice["message"]["content"]
        if not isinstance(text, str):
            raise ValueError
        return {"text": text, "finish_reason": choice.get("finish_reason"),
                "usage": raw.get("usage"), "raw": raw}

    def workflow(self, backend: Backend, profile: Profile, text: str, timeout: int, stop: Event, job_id: str) -> dict:
        graph = copy.deepcopy(profile.workflow)
        assert graph is not None
        graph[profile.prompt_node]["inputs"]["text"] = text
        prefix = "Star-" + job_id
        if profile.preset:
            for node in graph.values():
                if node["class_type"] in ("SaveImage", "SaveAnimatedWEBP"):
                    node["inputs"]["filename_prefix"] = prefix
        deadline = time.monotonic() + timeout
        tls = self.server.upstream_tls
        try:
            submitted = backend.json_call("/prompt", timeout, tls, {"prompt": graph})
        except ValueError:
            raise RequestError(400, "workflow_rejected") from None
        if not isinstance(submitted, dict) or not isinstance(submitted.get("prompt_id"), str):
            raise ValueError
        prompt_id = submitted["prompt_id"]
        while time.monotonic() < deadline and not stop.is_set():
            history = backend.json_call("/history/" + quote(prompt_id, safe=""), timeout, tls)
            if isinstance(history, dict) and prompt_id in history:
                entry = history[prompt_id]
                status = entry.get("status", {})
                if profile.preset and (status.get("completed") is True or status.get("status_str") == "error"):
                    try:
                        backend.json_call("/history", 5, tls, {"delete": [prompt_id]})
                    except PROBE_ERRORS:
                        LOG.warning("event=backend_history_cleanup_failed job_id=%s", job_id)
                if status.get("status_str") == "error":
                    raise RequestError(502, "workflow_failed")
                if status.get("completed") is True:
                    if profile.preset and profile.directory:
                        collect_media(profile.directory / "outputs", prefix, entry["outputs"])
                    return {"text": "", "finish_reason": "stop", "usage": None,
                            "prompt_id": prompt_id, "outputs": entry["outputs"]}
            stop.wait(0.5)
        raise TimeoutError



def collect_media(directory: Path, prefix: str, outputs: dict) -> None:
    """Transfer only files emitted by this preset job. Never follow backend-supplied paths."""
    if directory.is_symlink() or not re.fullmatch(r"Star-[a-f0-9-]{36}", prefix):
        raise ValueError("invalid output location")
    remaining = 20 * 1024**2
    files = []
    try:
        for node in outputs.values():
            for image in node.get("images", []):
                name = image.get("filename")
                if (not isinstance(name, str) or not re.fullmatch(prefix + r"_[0-9]+_?\.(png|webp)", name)
                        or image.get("subfolder") or image.get("type") != "output"):
                    raise ValueError("unexpected managed output name")
                path = directory / name
                if path.is_symlink() or not path.is_file():
                    raise ValueError("invalid output file")
                files.append(path)
                with path.open("rb") as stream:
                    content = stream.read(remaining + 1)
                remaining -= len(content)
                if remaining < 0:
                    raise RequestError(502, "result_too_large")
                image["data_base64"] = base64.b64encode(content).decode("ascii")
        if not files:
            raise ValueError("missing managed output")
    finally:
        for path in files:
            path.unlink(missing_ok=True)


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
        *, database: Path, slots: int = 1, mock_delay: float | None = None,
        vision: bool = False, profiles: dict[tuple[str, str], Profile] | None = None,
        scope: str = "system", switch_timeout: int = 180, outbound: bool = False,
    ) -> None:
        self.backends = backends
        self.initial_profile: Profile | None = None
        self.authorization = f"Bearer {token}".encode("ascii")
        self.upstream_timeout = upstream_timeout
        self.max_body_bytes = max_body_bytes
        self.upstream_tls = upstream_tls
        self.server_tls = server_tls
        self.probe_interval = probe_interval
        self.probe_timeout = probe_timeout
        self.ready_backends: tuple[ReadyBackend, ...] = ()
        self.mock_delay = mock_delay
        self.types = ["llm"]
        if mock_delay is not None:
            self.ready_backends = (ReadyBackend("mock", None, ("mock",)),)
            self.types += ["vision", "sound", "video", "image"]
        elif vision:
            self.types.append("vision")
        # http.server uses an IPv4 listener by default.
        if ":" in address[0]:
            self.address_family = socket.AF_INET6
        super().__init__(address, StarHandler, bind_and_activate=not outbound)
        if outbound:
            self.socket.close()
        self.jobs = Jobs(database, slots, self)
        self.engines = Engines(self, profiles or {}, scope, switch_timeout)

    def service_actions(self) -> None:
        if time.monotonic() >= self.jobs.next_cleanup:
            self.jobs.cleanup()

    def server_close(self) -> None:
        super().server_close()
        if hasattr(self, "jobs"):
            self.jobs.close()

    def monitor_backends(self, stop: Event) -> None:
        if self.mock_delay is not None:
            return
        with ThreadPoolExecutor(max_workers=4) as pool:
            while not stop.is_set():
                self.engines.wake.clear()
                target = self.engines.requested
                if target:
                    self.engines.switch(target, pool, stop)
                else:
                    self.engines.refresh(pool)
                    initial = self.initial_profile
                    if initial:
                        self.initial_profile = None
                        if not any(info["online"] for info in self.engines.services.values()):
                            try:
                                self.engines.request({"service": initial.service, "model": initial.model})
                            except RequestError as exc:
                                LOG.warning("event=startup_profile error=%s", exc.code)
                self.engines.wake.wait(self.probe_interval)

    def get_request(self) -> tuple[socket.socket, ClientAddress]:
        connection, address = super().get_request()
        connection.settimeout(30)
        return connection, address

    def process_request_thread(self, request: socket.socket | tuple[bytes, socket.socket], client_address: ClientAddress) -> None:
        assert isinstance(request, socket.socket)
        if self.server_tls:
            try:
                request = self.server_tls.wrap_socket(request, server_side=True)
            except OSError as exc:
                LOG.warning("event=tls_handshake_failed error=%s errno=%s", type(exc).__name__, exc.errno)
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
        if status >= 400 and not (status == 503 and self.path == "/v1/status"):
            LOG.warning("event=http_error status=%d", status)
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

    def do_DELETE(self) -> None:
        self.dispatch()

    def dispatch(self) -> None:
        self.close_connection = True
        try:
            try:
                self.route_request()
            except RequestError as error:
                self.send_json(error.status, {"error": error.code})
            except sqlite3.Error:
                self.send_json(503, {"error": "job_storage_unavailable"})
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

        if self.command == "POST" and path == "/v1/activate":
            try:
                data = json.loads(self.read_body())
            except (ValueError, RecursionError):
                raise RequestError(400, "invalid_profile") from None
            if not isinstance(data, dict):
                raise RequestError(400, "invalid_profile")
            result = self.server.engines.request(data)
            self.send_json(202 if result["status"] == "loading" else 200, result)
            return
        if path == "/v1/jobs" or path.startswith("/v1/jobs/"):
            self.job_request(path, query)
            return
        if self.command == "GET" and path == "/v1/status":
            self.send_status()
            return
        if not self.can_forward(path):
            raise RequestError(404, "route_not_found")
        snapshot = self.server.ready_backends
        if self.server.engines.requested:
            raise RequestError(503, "engine_switching")
        if len(snapshot) != 1:
            raise RequestError(503, self.unavailable_reason(snapshot))

        active = snapshot[0]
        if active.backend is None or active.service == "comfy":
            raise RequestError(404, "route_not_found")
        body = self.read_body() if self.command == "POST" else None
        target = f"{path}?{query}" if query else path
        if self.command == "GET":
            self.forward(active.service, active.backend, target, body)
            return
        jobs = self.server.jobs
        with jobs.lock:
            if self.server.engines.requested or self.server.ready_backends != snapshot:
                raise RequestError(409, "engine_changed")
            if jobs.busy >= jobs.slots:
                raise RequestError(409, "no_free_slots")
            jobs.busy += 1
        try:
            self.forward(active.service, active.backend, target, body)
        finally:
            with jobs.lock:
                jobs.busy -= 1

    def job_request(self, path: str, query: str) -> None:
        jobs = self.server.jobs
        if path == "/v1/jobs" and self.command == "POST":
            try:
                data = json.loads(self.read_body())
                if not isinstance(data, dict) or not isinstance(data.get("task_id"), str):
                    raise ValueError
                task = UUID(data["task_id"])
                if task.version != 4 or str(task) != data["task_id"]:
                    raise ValueError
            except (ValueError, RecursionError):
                raise RequestError(400, "invalid_job") from None
            self.send_json(202, jobs.submit(data))
        elif path == "/v1/jobs" and self.command == "GET":
            self.send_json(200, {"items": jobs.list_jobs(parse_qs(query))})
        elif self.command == "POST" and path.endswith("/ack"):
            try:
                receipt = json.loads(self.read_body())
            except (ValueError, RecursionError):
                raise RequestError(400, "invalid_receipt") from None
            if not isinstance(receipt, dict) or set(receipt) != {"task_id"}:
                raise RequestError(400, "invalid_receipt")
            job_id = path.removeprefix("/v1/jobs/").removesuffix("/ack")
            self.send_json(200, jobs.acknowledge(receipt["task_id"], job_id))
        elif path.startswith("/v1/jobs/") and self.command in {"GET", "DELETE"}:
            job = jobs.get(path.removeprefix("/v1/jobs/"), cancel=self.command == "DELETE")
            if self.command == "DELETE":
                jobs.acknowledge(job["task_id"], job["job_id"])
                job["output"] = None
            self.send_json(200, job)
        else:
            raise RequestError(404, "route_not_found")

    @staticmethod
    def unavailable_reason(snapshot: tuple[ReadyBackend, ...]) -> str:
        return "multiple_backends_ready" if snapshot else "no_backend_ready"

    def send_status(self) -> None:
        info = worker_inventory(self.server)
        self.send_json(200 if info["status"] == "ready" else 503, info)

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
        # A queued job adds the task UUID and routing fields to the client's payload.
        overhead = 1024 if self.path.partition("?")[0] == "/v1/jobs" else 0
        if length > self.server.max_body_bytes + overhead:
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


def worker_inventory(server: StarServer, scope: str = "") -> dict:
    jobs, engines = server.jobs, server.engines
    with jobs.lock:
        busy, snapshot = jobs.busy, server.ready_backends
        active_jobs = jobs.db.execute("""SELECT job_id,task_id,type,service,model,status,started_at
            FROM jobs WHERE scope=? AND status IN ('accepted','running')""", (scope,)).fetchall()
        active = snapshot[0] if len(snapshot) == 1 and not engines.requested else None
        services = list(engines.services.values())
        kinds = server.types
        if active and active.service in engines.services:
            kinds = sorted({t for m in engines.services[active.service]["models"] if m["ready"]
                            for t in m["types"]})
        elif active:
            services = [{"name": active.service, "online": True, "busy": False,
                         "models": [{"id": name, "ready": True, "loaded": True, "types": kinds,
                                     "managed": False} for name in active.models]}]
        state = "busy" if busy == jobs.slots or engines.busy() else "available" if busy else "idle"
        info: dict = {"status": "ready" if active else "unavailable", "cleanup_ack": True,
                      "slots_total": jobs.slots, "slots_busy": busy, "services": services,
                      "service": active.service if active else None, "models": active.models if active else [],
                      "types": kinds if active else [], "state": state, "load": engines.load,
                      "activation": engines.activation, "jobs": [dict(row) for row in active_jobs]}
        if not active:
            info.update(state="switching" if engines.requested else "degraded",
                        reason="engine_switching" if engines.requested else StarHandler.unavailable_reason(snapshot),
                        ready_services=[item.service for item in snapshot])
        if scope:
            # A secondary queue sees one warm slot and only its own job IDs.
            info.update(slots_total=1, slots_busy=int(not jobs.lendable()), lend_only=True,
                        services=[], activation={}, load={}, loan_timeout=jobs.loan_timeout)
            if info["slots_busy"]:
                info.update(state="busy")
    return info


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


GIB = 1024**3
ROOT = Path(__file__).resolve().parent
PORTS = {"ollama": 11434, "comfy": 8188, "ds4": 8000, "unsloth": 8888}
RESERVE = 5
ENGINE_GIB = {"ollama": 12, "ds4": 4, "unsloth": 12, "comfy": 30}
DS4_REV = "f9d70f7b2b962523c4d93624d1ff1651153031df"
STUDIO_REV = "e158a461263b51b1d7645b591bfd5bf13956f41e"
WAN = "Comfy-Org/Wan_2.1_ComfyUI_repackaged/resolve/d6258323e18f14c60d37899da97ca555f3118259/split_files/"
FLASH = "DeepSeek-V4-Flash-IQ2XXS-w2Q2K-AProjQ8-SExpQ8-OutQ8-chat-v2-imatrix-0731.gguf"
QWEN = "Qwen3-4B-Q4_K_M.gguf"
SD = "v1-5-pruned-emaonly.safetensors"
VIDEO = "wan2.1_t2v_1.3B_fp16.safetensors"
ENCODER = "umt5_xxl_fp8_e4m3fn_scaled.safetensors"
VAE = "wan_2.1_vae.safetensors"


@dataclass(frozen=True)
class Artifact:
    path: str
    remote: str
    digest: str


@dataclass(frozen=True)
class Model:
    service: str
    model: str
    kinds: str
    memory: int
    disk: int
    files: tuple[Artifact, ...] = ()

    @property
    def unit(self) -> str:
        return f"star-engine-{self.service}.service"


# Estimated GiB per model including a modest inference context. Only one engine runs at a time.
CATALOG = {
    "tiny": Model("ollama", "llama3.2:1b", "llm", 3, 2),
    "text": Model("ollama", "qwen3:8b", "llm", 8, 6),
    "large": Model("ollama", "qwen3:32b", "llm", 28, 21),
    "coding": Model("ollama", "qwen2.5-coder:7b", "llm", 8, 6),
    "vision": Model("ollama", "gemma3:4b", "llm vision", 7, 4),
    "flash": Model("ds4", "deepseek-v4-flash", "llm", 96, 82, (
        Artifact(FLASH, "antirez/deepseek-v4-gguf/resolve/f71f23d552d664e523b422157b2befbf74040380/" + FLASH,
                 "ca22ae2f838e14077c22bc1c1417b71b45b5e5a3687bd96c2ac6e17fdb6261c0"),)),
    "studio": Model("unsloth", Path(QWEN).stem, "llm", 6, 3, (
        Artifact(QWEN, "unsloth/Qwen3-4B-GGUF/resolve/22c9fc8a8c7700b76a1789366280a6a5a1ad1120/" + QWEN,
                 "f6f851777709861056efcdad3af01da38b31223a3ba26e61a4f8bf3a2195813a"),)),
    "image": Model("comfy", SD, "image", 6, 5, (
        Artifact("checkpoints/" + SD,
                 "stable-diffusion-v1-5/stable-diffusion-v1-5/resolve/451f4fe16113bff5a5d2269ed5ad43b0592e9a14/" + SD,
                 "6ce0161689b3853acaa03779ec93eafe75a02f4ced659bee03f50797806fa2fa"),)),
    "video": Model("comfy", VIDEO, "video", 16, 10, (
        Artifact("diffusion_models/" + VIDEO, WAN + "diffusion_models/" + VIDEO,
                 "be531024cd9018cb5b48c40cfbb6a6191645b1c792eb8bf4f8c1c6e10f924dc5"),
        Artifact("text_encoders/" + ENCODER, WAN + "text_encoders/" + ENCODER,
                 "c3355d30191f1f066b26d93fba017ae9809dce6c627dda5f6a66eaa651204f68"),
        Artifact("vae/" + VAE, WAN + "vae/" + VAE,
                 "2fc39d31359a4b0a64f55876d8ff7fa8d780956ae2cb13463b0223e15148976b"))),
}


def capture(*args: str) -> str:
    try:
        return subprocess.run(args, stdin=subprocess.DEVNULL, capture_output=True, check=True,
                              text=True, errors="replace", timeout=6).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ""


def read_sensor(path: Path) -> str:
    try:
        return path.read_text(errors="replace").strip()
    except OSError:
        return ""


def detect(root: Path) -> dict:
    ram = Resources().sample()
    total = ram.get("ram_total_bytes", 0) or 0
    if sys.platform == "win32" and not total:
        import ctypes
        # MEMORYSTATUSEX starts with two DWORDs followed by 64-bit counters.
        memory = (ctypes.c_uint64 * 8)()
        memory[0] = ctypes.sizeof(memory)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(memory)):
            total, ram["ram_available_bytes"] = int(memory[1]), int(memory[2])
    arch = platform.machine().lower()
    cpu = next((line.split(":", 1)[-1].strip() for line in read_sensor(Path("/proc/cpuinfo")).splitlines()
                if line.startswith("model name")), platform.processor())
    product = read_sensor(Path("/sys/class/dmi/id/product_name"))
    nv = capture("nvidia-smi", "--query-gpu=name,memory.total,driver_version", "--format=csv,noheader,nounits")
    amd = capture("rocminfo")
    cards = [p for p in Path("/sys/class/drm").glob("card*/device") if read_sensor(p / "vendor") == "0x1002"]
    preset, gpu, driver, vram, gtt = "generic_cpu", "", "", 0, 0
    if nv:
        parts = [s.strip() for s in nv.splitlines()[0].split(",")]
        gpu, driver = parts[0], parts[-1]
        if len(parts) == 3 and parts[1].isdigit():
            vram = int(parts[1]) * 1024**2
        preset = "nvidia_dgx_spark" if "GB10" in gpu.upper() or "DGX Spark" in product else "nvidia_cuda"
    elif cards or "gfx" in amd:
        chip = re.search(r"\bgfx[0-9a-f]{3,5}\b", amd)
        gpu = chip.group() if chip else "AMD"
        driver = read_sensor(Path("/sys/module/amdgpu/version")) or platform.release()
        preset = "amd_strix_halo" if "gfx1151" in amd or "AI MAX" in cpu.upper() else "amd_rocm"
        for card in cards:
            vram = max(vram, int(read_sensor(card / "mem_info_vram_total") or "0"))
            gtt = max(gtt, int(read_sensor(card / "mem_info_gtt_total") or "0"))
    usable = max(0, total - 4 * GIB)
    if preset == "amd_strix_halo":
        usable = min(usable, gtt or vram)
    elif preset in ("nvidia_cuda", "amd_rocm"):
        usable = min(usable, vram)
    return dict(preset=preset, os=platform.system(), kernel=platform.release(), arch=arch, cpu=cpu,
                product=product, gpu=gpu, driver=driver, ram_gib=round(total / GIB, 1),
                available_gib=round((ram.get("ram_available_bytes") or 0) / GIB, 1),
                vram_gib=round(vram / GIB, 1), gtt_gib=round(gtt / GIB, 1),
                budget_gib=usable // GIB, disk_gib=shutil.disk_usage(root).free // GIB,
                docker=capture("docker", "info", "--format", "{{.ServerVersion}}"),
                systemd=Path("/run/systemd/system").is_dir(), kfd=Path("/dev/kfd").exists(),
                star=capture("systemctl", "is-active", "constellation-star.service") or "inactive",
                profiles=(root / "engines.json").is_file())


def compatible(item: Model, hw: dict) -> bool:
    if item.service == "ds4" and hw["preset"] not in ("amd_strix_halo", "nvidia_dgx_spark", "nvidia_cuda"):
        return False
    return item.memory <= hw["budget_gib"]


def recommend(hw: dict, mode: str) -> list[str]:
    choices = ["tiny"] if mode == "minimal" else ["text" if hw["budget_gib"] >= 8 else "tiny",
                                                 "coding", "vision", "image", "video"]
    selected: list[str] = []
    remaining = hw["disk_gib"] - RESERVE
    for name in choices:
        item = CATALOG[name]
        extra = 0 if any(CATALOG[k].service == item.service for k in selected) else ENGINE_GIB[item.service]
        if compatible(item, hw) and remaining >= extra + item.disk:
            selected.append(name)
            remaining -= extra + item.disk
    return selected


def write_local(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", dir=path.parent, encoding="utf-8", delete=False) as handle:
        handle.write(content)
    Path(handle.name).replace(path)


def write_json(path: Path, data: dict) -> None:
    write_local(path, json.dumps(data, indent=2) + "\n")


def workflow(name: str) -> dict:
    def node(kind: str, **inputs: object) -> dict:
        return {"class_type": kind, "inputs": inputs}

    video = name == "video"
    clip = ["10", 0] if video else ["4", 1]
    graph = {
        "3": node("KSampler", model=["4", 0], positive=["6", 0], negative=["7", 0], latent_image=["5", 0],
                  seed=42, steps=20, cfg=6.0, sampler_name="euler", scheduler="simple", denoise=1.0),
        "6": node("CLIPTextEncode", text="", clip=clip),
        "7": node("CLIPTextEncode", text="", clip=clip),
        "8": node("VAEDecode", samples=["3", 0], vae=["11", 0] if video else ["4", 2]),
    }
    if video:
        graph.update({
            "4": node("UNETLoader", unet_name=VIDEO, weight_dtype="default"),
            "5": node("EmptyHunyuanLatentVideo", width=832, height=480, length=33, batch_size=1),
            "9": node("SaveAnimatedWEBP", images=["8", 0], filename_prefix="Star", fps=16.0,
                      lossless=False, quality=90, method="default"),
            "10": node("CLIPLoader", clip_name=ENCODER, type="wan"),
            "11": node("VAELoader", vae_name=VAE),
        })
    else:
        graph.update({
            "4": node("CheckpointLoaderSimple", ckpt_name=SD),
            "5": node("EmptyLatentImage", width=512, height=512, batch_size=1),
            "9": node("SaveImage", images=["8", 0], filename_prefix="Star"),
        })
    return graph


def execute(phase: str, args: list[str], *, cwd: Path | None = None, env: dict | None = None,
            timeout: int = 7200) -> None:
    start = time.monotonic()
    LOG.info("phase=%s status=started", phase)
    # Never copy command arguments, process output or the Star environment into diagnostics.
    safe_env = {k: v for k, v in os.environ.items()
                if k in ("PATH", "HOME", "USER", "LANG", "TERM", "CUDA_HOME", "ROCM_PATH", "LD_LIBRARY_PATH")}
    try:
        subprocess.run(args, cwd=cwd, env={**safe_env, **(env or {})}, check=True, timeout=timeout,
                       stdin=subprocess.DEVNULL, stdout=None if sys.stdout.isatty() else subprocess.DEVNULL,
                       stderr=None if sys.stderr.isatty() else subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError) as exc:
        LOG.error("phase=%s error=%s exit=%s errno=%s", phase, type(exc).__name__,
                  getattr(exc, "returncode", None), getattr(exc, "errno", None))
        raise
    LOG.info("phase=%s status=completed duration_ms=%d", phase, (time.monotonic() - start) * 1000)


def download(path: Path, url: str, digest: str) -> None:
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    partial = path.with_name(path.name + ".part")
    if path.is_symlink() or partial.is_symlink():
        raise ValueError("unexpected symlink in download directory")
    if path.exists():
        with path.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                raise ValueError(f"unexpected checksum for existing file {path.name}")
        return
    offset = partial.stat().st_size if partial.exists() else 0
    LOG.info("phase=download file=%s offset=%d", path.name, offset)
    request = urllib.request.Request(url, headers={"Range": f"bytes={offset}-"} if offset else {})
    with urllib.request.urlopen(request, timeout=120) as response:
        if not response.url.startswith("https://"):
            raise ValueError("insecure download redirect")
        append = response.status == 206 and offset > 0
        if append and not response.headers.get("Content-Range", "").startswith(f"bytes {offset}-"):
            raise ValueError("invalid download range")
        with partial.open("ab" if append else "wb") as target:
            next_report = target.tell() + GIB
            while chunk := response.read(1024**2):
                target.write(chunk)
                if target.tell() >= next_report:
                    LOG.info("phase=download file=%s bytes=%d", path.name, target.tell())
                    next_report += GIB
    with partial.open("rb") as stream:
        verified = hashlib.file_digest(stream, "sha256").hexdigest() == digest
    if not verified:
        partial.unlink()
        LOG.error("phase=checksum file=%s error=hash_mismatch", path.name)
        raise ValueError(f"checksum failed for {path.name}")
    partial.replace(path)
    LOG.info("phase=verified file=%s", path.name)


def model_ready(root: Path, item: Model) -> bool:
    store = root / "models" / item.service
    if item.service == "ollama":
        repo, tag = item.model.split(":")
        return (store / "models/manifests/registry.ollama.ai/library" / repo / tag).is_file()
    return all((store / f.path).is_file() and not (store / f.path).is_symlink() for f in item.files)


def remaining_gib(root: Path, item: Model) -> int:
    if model_ready(root, item):
        return 0
    store = root / "models" / item.service
    existing = sum(path.stat().st_size for f in item.files for path in
                   (store / f.path, store / (f.path + ".part")) if path.is_file() and not path.is_symlink())
    return max(1, item.disk - existing // GIB)


def ollama_image(hw: dict) -> str:
    return "ollama/ollama:rocm" if hw["preset"].startswith("amd") else "ollama/ollama:latest"


def provision(root: Path, name: str, *, remove: bool = False) -> None:
    item = CATALOG[name]
    store = root / "models" / item.service
    if not remove and model_ready(root, item):
        return
    if not remove and shutil.disk_usage(root).free < (remaining_gib(root, item) + RESERVE) * GIB:
        LOG.error("phase=model preset=%s error=disk_full", name)
        raise ValueError("insufficient free disk space for model")
    LOG.info("phase=model preset=%s action=%s", name, "remove" if remove else "install")
    if item.service == "ollama":
        if remove and not model_ready(root, item):
            return
        hw = json.loads((root / "hardware.json").read_text())
        # No published ports or GPU access while managing the model store.
        execute("ollama_store", ["docker", "run", "--rm", "-v", f"{store}:/root/.ollama",
                                 "--entrypoint", "/bin/sh", ollama_image(hw), "-ec",
                                 'ollama serve & i=0; until ollama list >/dev/null 2>&1; do '
                                 'i=$((i+1)); [ "$i" -lt 60 ] || exit 1; sleep 1; done; ollama "$1" "$2"',
                                 "star", "rm" if remove else "pull", item.model])
    else:
        # Publish the primary file last so a partial workflow is never advertised as ready.
        for artifact in reversed(item.files):
            dest = store / artifact.path
            if remove:
                dest.unlink(missing_ok=True)
                dest.with_name(dest.name + ".part").unlink(missing_ok=True)
            else:
                download(dest, "https://huggingface.co/" + artifact.remote, artifact.digest)
    if model_ready(root, item) == remove:
        raise ValueError("model store verification failed")


def ds4_target(hw: dict) -> str:
    return {"amd_strix_halo": "strix-halo", "nvidia_dgx_spark": "cuda-spark",
            "nvidia_cuda": "cuda-generic"}[hw["preset"]]


def install_engine(root: Path, service: str, hw: dict, update: bool) -> None:
    base = root / "engines" / service
    base.mkdir(mode=0o700, parents=True, exist_ok=True)
    (root / "models" / service).mkdir(mode=0o700, parents=True, exist_ok=True)
    if service == "ds4":
        if update or not (base / "ds4-server").is_file():
            with tempfile.TemporaryDirectory(dir=base) as tmp:
                source = Path(tmp)
                execute("ds4_clone", ["git", "init", "-q"], cwd=source)
                execute("ds4_fetch", ["git", "fetch", "--depth=1", "https://github.com/antirez/ds4.git",
                                      DS4_REV], cwd=source)
                execute("ds4_checkout", ["git", "checkout", "--detach", DS4_REV], cwd=source)
                execute("ds4_build", ["make", ds4_target(hw)], cwd=source)
                (source / "ds4-server").replace(base / "ds4-server")
    elif service == "unsloth":
        if update or not (base / "bin/unsloth").is_file():
            script = base / ("install-" + STUDIO_REV + ".sh")
            download(script, f"https://raw.githubusercontent.com/unslothai/unsloth/{STUDIO_REV}/install.sh",
                     "f2f0ea7713ba6fb3dd84e8eb213f4eb89fa0a3e153c27c6320cedc0ad57db2e4")
            execute("studio_setup", ["bash", str(script), "--no-torch"], cwd=base,
                    env={"UNSLOTH_STUDIO_HOME": str(base), "UNSLOTH_SKIP_AUTOSTART": "1",
                         "UNSLOTH_INSTALL_SYSTEMD": "0"})
            if not (base / "bin/unsloth").is_file():
                raise ValueError("Studio CLI missing after installation")
    elif service == "ollama":
        image = ollama_image(hw)
        if update or not capture("docker", "image", "inspect", "--format", "{{.Id}}", image):
            execute("ollama_pull", ["docker", "pull", image])
    else:
        (root / "outputs").mkdir(exist_ok=True, mode=0o700)
        wheel = "rocm7.2" if hw["preset"].startswith("amd") else (
            "cu130" if hw["preset"].startswith("nvidia") else "cpu")
        dockerfile = f"""FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends git libgl1 libglib2.0-0 libgomp1
RUN git clone --depth 1 --branch v0.49.0 https://github.com/Comfy-Org/ComfyUI.git /app
WORKDIR /app
RUN pip install --no-cache-dir torch torchvision torchaudio --index-url https://download.pytorch.org/whl/{wheel}
RUN pip install --no-cache-dir -r requirements.txt
ENTRYPOINT ["python","main.py","--listen","0.0.0.0","--port","8188","--disable-metadata"]
"""
        image = "constellation-comfy:" + wheel
        if update or not capture("docker", "image", "inspect", "--format", "{{.Id}}", image):
            with tempfile.TemporaryDirectory(dir=base) as tmp:
                write_local(Path(tmp) / "Dockerfile", dockerfile)
                execute("comfy_build", ["docker", "build", "--pull", "-t", image, tmp])
        hw["comfy_image"] = image


UNIT_DIR = Path("/etc/systemd/system")
UNIT_HEADER = "# Generated by Star --init\n"


def unit_text(root: Path, service: str, hw: dict) -> str:
    base = root / "engines" / service
    store = root / "models" / service
    port = str(PORTS[service])
    settings = ""
    if service == "ds4":
        command = [str(base / "ds4-server"), "-m", str(store / FLASH), "--host", "127.0.0.1",
                   "--port", port, "--ctx", "8192"]
    elif service == "unsloth":
        settings = f'Environment="UNSLOTH_STUDIO_HOME={base}"\nStandardOutput=null\nStandardError=null\n'
        command = [str(base / "bin/unsloth"), "run", "--model", str(store / QWEN), "--host", "127.0.0.1",
                   "--port", port, "--disable-tools", "--api-key-name", "star", "--yes"]
    else:
        docker = shutil.which("docker") or "/usr/bin/docker"
        name = "constellation-engine-" + service
        settings = f'ExecStop="{docker}" stop -t 25 {name}\n'
        command = [docker, "run", "--rm", "--name", name, "-p", f"127.0.0.1:{port}:{port}"]
        if hw["preset"].startswith("nvidia"):
            command += ["--gpus", "all"]
        elif hw["preset"].startswith("amd"):
            command += ["--device", "/dev/kfd", "--device", "/dev/dri"]
        if service == "ollama":
            command += ["-v", f"{store}:/root/.ollama", "-e", "OLLAMA_MAX_LOADED_MODELS=1", ollama_image(hw)]
        else:
            command += ["-v", f"{store}:/app/models:ro", "-v", f"{root / 'outputs'}:/app/output", hw["comfy_image"]]
            if hw["preset"] == "generic_cpu":
                command.append("--cpu")
    if any(not arg.isprintable() or any(c in arg for c in '"$%\\') for arg in [*command, str(root)]):
        raise ValueError("use a simple absolute path for Star")
    line = " ".join(f'"{arg}"' for arg in command)
    return (UNIT_HEADER + f"[Unit]\nDescription=Star managed {service}\nAfter=network.target docker.service\n"
            f"[Service]\nWorkingDirectory={base}\n{settings}ExecStart={line}\nTimeoutStopSec=45\n")


def check_unit(root: Path, unit: str) -> None:
    path, link = root / unit, UNIT_DIR / unit
    if path.is_symlink() or (path.exists() and not read_sensor(path).startswith(UNIT_HEADER)):
        raise ValueError(f"refusing to overwrite {unit}")
    if (link.exists() or link.is_symlink()) and (not link.is_symlink() or link.resolve() != path):
        raise ValueError(f"unrelated system unit {unit}")
    existing = capture("systemctl", "show", unit, "--property=FragmentPath", "--value")
    if existing and Path(existing).resolve() != path:
        raise ValueError(f"existing unit {unit} is not managed by this installation")


def profile_entry(name: str) -> dict:
    item = CATALOG[name]
    entry = dict(star_preset=name, service=item.service, model=item.model, unit=item.unit, types=item.kinds.split())
    if item.service == "comfy":
        entry.update(folder=item.files[0].path.split("/")[0], prompt_node="6",
                     workflow=f"workflows/{name}.workflow.json")
    return entry


def setup_lock(root: Path):
    if sys.platform != "linux":
        raise ValueError("applying a preset requires Linux")
    import fcntl
    lock = (root / ".star-setup.lock").open("a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        lock.close()
        raise ValueError("a setup or model download is already running") from None
    return lock


def prepare_host(root: Path, hw: dict, services: set[str]) -> None:
    if sys.platform != "linux" or os.geteuid() or not hw["systemd"]:
        raise ValueError("run as root on a Linux systemd host")
    if hw["arch"] not in ("x86_64", "aarch64", "arm64", "amd64"):
        raise ValueError("unsupported Linux architecture")
    if any(p.stat().st_uid or p.stat().st_mode & 0o022 for p in (root, *root.parents)):
        raise ValueError("use a root-owned installation path without group or public write access")
    if ":" in str(root) or any((root / p).is_symlink() for p in ("engines", "models", "outputs", "workflows")):
        raise ValueError("use local installation folders without symlinks or colons")
    if hw["preset"].startswith("amd") and not hw["kfd"]:
        raise ValueError("AMD compute device /dev/kfd missing. Check the ROCm driver.")
    if "ds4" in services:
        compiler = "hipcc" if hw["preset"] == "amd_strix_halo" else "nvcc"
        if not shutil.which(compiler):
            raise ValueError(f"install the GPU toolkit providing {compiler} before selecting DS4")
    packages = []
    if "ds4" in services:
        if not shutil.which("make") or not shutil.which("cc"):
            packages.append("build-essential")
        if not shutil.which("git"):
            packages.append("git")
    docker = bool(services & {"ollama", "comfy"})
    if docker and not shutil.which("docker"):
        packages.append("docker.io")
    if packages:
        if not shutil.which("apt-get"):
            raise ValueError("install prerequisites first: " + ", ".join(packages))
        execute("package_index", ["apt-get", "update"])
        execute("prerequisites", ["apt-get", "install", "-y", *packages])
    if docker and not hw["docker"]:
        execute("docker_start", ["systemctl", "enable", "--now", "docker"])
        hw["docker"] = capture("docker", "info", "--format", "{{.ServerVersion}}")
        if not hw["docker"]:
            raise ValueError("Docker is not responding")
    if docker and hw["preset"].startswith("nvidia"):
        if "nvidia" not in capture("docker", "info", "--format", "{{json .Runtimes}}"):
            raise ValueError("configure NVIDIA Container Toolkit for Docker and retry")


def inventory(root: Path) -> dict:
    config = root / "engines.json"
    if not config.exists():
        return {"profiles": []}
    load_profiles(config)
    return json.loads(config.read_text(encoding="utf-8-sig"))


def install_plan(root: Path, hw: dict, config: dict, names: list[str], policy: str, update: bool) -> None:
    services = {CATALOG[k].service for k in names}
    for entry in config["profiles"]:
        if not entry.get("star_preset") and (entry["service"] in services or
                any(entry["unit"] == CATALOG[k].unit for k in names)):
            raise ValueError("existing manual engine profile conflicts with this selection")
    for service in sorted(services):
        unit = f"star-engine-{service}.service"
        check_unit(root, unit)
        if capture("systemctl", "is-active", unit) == "active":
            raise ValueError(f"stop {unit} during a maintenance window before modifying it")
        if port_open(PORTS[service]):
            raise ValueError(f"another service is using port {PORTS[service]}")
    prepare_host(root, hw, services)
    for service in sorted(services):
        LOG.info("phase=engine service=%s", service)
        install_engine(root, service, hw, update)
        unit_path = root / f"star-engine-{service}.service"
        write_local(unit_path, unit_text(root, service, hw))
        link = UNIT_DIR / unit_path.name
        if not link.is_symlink():
            link.symlink_to(unit_path)
    execute("reload_units", ["systemctl", "daemon-reload"])
    write_json(root / "hardware.json", hw)
    for index, name in enumerate(names):
        entry = profile_entry(name)
        if entry.get("workflow"):
            path = root / entry["workflow"]
            if not path.exists():
                write_json(path, workflow(name))
        if policy == "preload" or (policy == "hybrid" and index == 0):
            provision(root, name)
        if not any(row.get("star_preset") == name for row in config["profiles"]):
            config["profiles"].append(entry)
    if not config.get("startup") and policy != "on-demand":
        config["startup"] = names[0]
    save_config(root, config)


def save_config(root: Path, config: dict) -> None:
    staging = root / ".engines.json.pending"
    write_json(staging, config)
    try:
        load_profiles(staging)
        staging.replace(root / "engines.json")
    finally:
        staging.unlink(missing_ok=True)


def port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True
    except OSError:
        return False


def model_alias(value: str) -> str:
    for name, item in CATALOG.items():
        if value in (name, item.model):
            return name
    raise ValueError(f"unknown model {value}. Run models available")


def choose(hw: dict, args: argparse.Namespace, config: dict) -> tuple[list[str], str]:
    interactive = not args.yes and not args.dry_run
    mode = args.mode or "recommended"
    if interactive and not (args.mode or args.select):
        mode = input("Setup [recommended / minimal / custom / manage] (recommended): ").strip() or mode
    if mode == "manage":
        print_inventory(ROOT, config, hw, "models", False)
        print("Use engines install/update NAME or models install/remove NAME.")
        return [], "on-demand"
    if mode not in ("recommended", "minimal", "custom"):
        raise ValueError("unknown setup mode")
    names = recommend(hw, mode)
    services = args.select
    if interactive and not services:
        defaults = ",".join(dict.fromkeys(CATALOG[n].service for n in names))
        services = input(f"Engines (ollama,unsloth,comfy,ds4) [{defaults}]: ").strip() or defaults
    if services:
        chosen = list(dict.fromkeys(s.strip() for s in services.split(",")))
        if any(s not in ENGINE_NAMES for s in chosen):
            raise ValueError("choose ollama, unsloth, comfy or ds4")
        names = [name for s in chosen for name in
                 ([k for k in names if CATALOG[k].service == s] or
                  [{"ollama": "tiny", "ds4": "flash", "unsloth": "studio", "comfy": "image"}[s]])]
    else:
        chosen = list(PORTS)
    models = args.model_set
    if interactive and not models:
        print_inventory(ROOT, config, hw, "models", True)
        models = input(f"Model aliases, comma separated [{','.join(names)}]: ").strip()
    if models:
        names = list(dict.fromkeys(model_alias(v.strip()) for v in models.split(",")))
        if any(CATALOG[n].service not in chosen for n in names):
            raise ValueError("select the engine for each requested model")
    if not names:
        raise ValueError("no recommended models fit. Check --doctor and models available")
    policy = args.download or "hybrid"
    if interactive and not args.download:
        policy = input("Downloads [hybrid / preload / on-demand] (hybrid): ").strip() or policy
    if policy not in ("hybrid", "preload", "on-demand"):
        raise ValueError("invalid download policy")
    return names, policy


def print_inventory(root: Path, config: dict, hw: dict, group: str, available: bool) -> None:
    if group == "engines":
        for service, port in PORTS.items():
            count = sum(p["service"] == service for p in config["profiles"])
            print(f"{service:9} port={port} listening={port_open(port)} profiles={count}")
        return
    if available:
        for name, item in CATALOG.items():
            print(f"{name:8} {item.service:8} {item.model:34} {item.kinds:10} "
                  f"RAM={item.memory} GiB disk~{item.disk} GiB compatible={compatible(item, hw)}")
    else:
        for p in config["profiles"]:
            preset = p.get("star_preset")
            state = ("local" if model_ready(root, CATALOG[preset]) else "pending") if preset else "manual"
            print(f"{p['service']:9} {p['model']} {preset or '-'} {state}")


def doctor(root: Path, hw: dict, config: dict) -> list[str]:
    issues = []
    if hw["os"] != "Linux" or not hw["systemd"]:
        issues.append("Preset installation requires Linux and systemd.")
    services = {p["service"] for p in config["profiles"] if p.get("star_preset")}
    if not hw["docker"] and (not services or services & {"ollama", "comfy"}):
        issues.append("Docker is not responding. Check systemctl status docker.")
    if hw["preset"].startswith("amd") and not hw["kfd"]:
        issues.append("Missing /dev/kfd. Check the AMD driver.")
    if hw["disk_gib"] <= RESERVE:
        issues.append("Low disk space.")
    if not (root / "star.env").is_file() and not (root / "pairing.json").is_file() and not os.getenv("POLARIS_TOKEN"):
        issues.append("Run the Star service installer to configure credentials and enrollment.")
    for p in config["profiles"]:
        if p.get("star_preset") and not compatible(CATALOG[p["star_preset"]], hw):
            issues.append(f"{p['star_preset']} exceeds the detected hardware budget.")
        if capture("systemctl", "show", p["unit"], "--property=LoadState", "--value") != "loaded":
            issues.append(f"Unit unavailable: {p['unit']}")
    return list(dict.fromkeys(issues))


def management(root: Path, args: argparse.Namespace) -> None:
    if args.logs:
        show_log(args.db.resolve().parent if args.logs == "runtime" else root,
                 "star" if args.logs == "runtime" else "star-" + args.logs, args.lines)
        return
    hw = detect(root)
    if args.detect:
        print(json.dumps(hw, indent=2))
        return
    config = inventory(root)
    if args.status or args.doctor:
        print(f"Star {hw['star']} | {hw['preset']} | disk free {hw['disk_gib']} GiB")
        print("Transport: outbound HTTPS" if (root / "pairing.json").is_file() else "Transport: inbound API")
        print_inventory(root, config, hw, "engines", False)
        print_inventory(root, config, hw, "models", False)
        if args.doctor:
            issues = doctor(root, hw, config)
            print("\n".join(issues) or "No local configuration issues detected.")
            if issues:
                raise SystemExit(1)
        return
    LOG.info("phase=detection preset=%s ram_gib=%s budget_gib=%d disk_gib=%d docker=%s",
             hw["preset"], hw["ram_gib"], hw["budget_gib"], hw["disk_gib"], bool(hw["docker"]))
    if args.action in ("list", "available"):
        print_inventory(root, config, hw, args.group, args.action == "available")
        return
    print(f"{hw['preset']} | {hw['arch']} | RAM {hw['ram_gib']} GiB | "
          f"model budget {hw['budget_gib']} GiB | disk free {hw['disk_gib']} GiB")
    remove = args.action == "remove"
    update = args.action == "update"
    if args.init:
        names, policy = choose(hw, args, config)
        if not names:
            return
    elif args.group == "engines":
        names = [p["star_preset"] for p in config["profiles"]
                 if p["service"] == args.name and p.get("star_preset")]
        if update and not names:
            raise ValueError("no preset installed for this engine")
        if not names:
            names = [{"ollama": "text" if hw["budget_gib"] >= 8 else "tiny", "ds4": "flash",
                      "unsloth": "studio", "comfy": "image"}[args.name]]
        policy = "on-demand" if update else (args.download or "hybrid")
    else:
        names, policy = [model_alias(args.name)], "preload"
    services = {CATALOG[k].service for k in names}
    missing = [k for k in names if not model_ready(root, CATALOG[k])]
    LOG.info("phase=plan policy=%s models=%s missing=%d", policy, ",".join(names), len(missing))
    if remove:
        if not any(p.get("star_preset") == names[0] for p in config["profiles"]):
            raise ValueError("model is not managed by a Star preset")
        print(f"Remove {names[0]} from the registry and delete its local weights.")
    else:
        engine_disk = sum(ENGINE_GIB[s] for s in services if update or
                          not any(p.get("star_preset") and p["service"] == s for p in config["profiles"]))
        now = sum(remaining_gib(root, CATALOG[k]) for k in missing if policy == "preload" or
                  (policy == "hybrid" and k == names[0]))
        eventual = sum(remaining_gib(root, CATALOG[k]) for k in missing)
        print(f"Engines: {', '.join(sorted(services))} | downloads: {policy}")
        print(f"Models: {', '.join(CATALOG[k].model for k in names)}")
        print(f"Estimates in GiB: engines {engine_disk}, weights now {now}, weights including deferred {eventual}, "
              f"disk reserve {RESERVE}")
        print("Setup may install missing build tools and Docker via apt, start Docker and link systemd units.")
        for name in names:
            if not compatible(CATALOG[name], hw):
                LOG.error("phase=plan error=incompatible_model preset=%s memory_gib=%d", name, CATALOG[name].memory)
                raise ValueError(f"{name} is incompatible or exceeds the detected memory budget")
        if engine_disk + eventual + RESERVE > hw["disk_gib"]:
            LOG.error("phase=plan error=disk_full required_gib=%d", engine_disk + eventual + RESERVE)
            raise ValueError("not enough disk space. Select fewer models")
    if args.dry_run:
        return
    if not args.yes and input("Apply this plan? [y/N]: ").strip().lower() not in ("y", "yes"):
        LOG.info("event=setup_cancelled")
        print("Cancelled.")
        raise SystemExit(2)
    with setup_lock(root):
        if inventory(root) != config:
            raise ValueError("profiles changed during setup. Review the plan again")
        if remove:
            item = CATALOG[names[0]]
            prepare_host(root, hw, services)
            if port_open(PORTS[item.service]) or capture("systemctl", "is-active", item.unit) == "active":
                raise ValueError("stop the engine before removing its model")
            provision(root, names[0], remove=True)
            config["profiles"] = [p for p in config["profiles"] if p.get("star_preset") != names[0]]
            if config.get("startup") == names[0]:
                del config["startup"]
            save_config(root, config)
        else:
            install_plan(root, hw, config, names, policy, update)
    LOG.info("event=setup_complete models=%d", len(names))
    if (root / "constellation-star.service").is_file():
        print("Restart Star when idle to apply profiles: systemctl restart constellation-star.service")
    else:
        print("Use the Star installer with --service to enroll with Polaris and start Star.")


def add_management(parser: argparse.ArgumentParser) -> None:
    modes = parser.add_mutually_exclusive_group()
    for flag in ("init", "detect", "doctor", "status"):
        modes.add_argument("--" + flag, action="store_true")
    modes.add_argument("--logs", nargs="?", const="runtime", choices=("runtime", "setup", "install"))
    parser.add_argument("--lines", type=int, default=80)
    parser.add_argument("--mode", choices=("minimal", "recommended", "custom", "manage"))
    parser.add_argument("--select", help="Comma-separated engines for --init")
    parser.add_argument("--model-set", help="Comma-separated preset aliases")
    parser.add_argument("--download", choices=("hybrid", "preload", "on-demand"))
    parser.add_argument("--yes", action="store_true", help="Apply the displayed setup plan without prompting")
    parser.add_argument("--dry-run", action="store_true", help="Preview setup without writing or downloading")
    parser.set_defaults(action=None)
    groups = parser.add_subparsers(dest="group")
    for group in ("engines", "models"):
        actions = groups.add_parser(group).add_subparsers(dest="action", required=True)
        actions.add_parser("list")
        if group == "models":
            actions.add_parser("available")
        for action in ("install", "update" if group == "engines" else "remove"):
            actions.add_parser(action).add_argument("name", choices=sorted(PORTS) if group == "engines" else None)


class WorkerClient:
    def __init__(self, origin: str, tls: ssl.SSLContext, token: str, *, federated: bool = False,
                 federation_id: str = "", origins: list[str] | None = None) -> None:
        self.federated = federated
        self.federation_id = federation_id
        self.remotes = []
        for value in dict.fromkeys([origin, *(origins or [])]):
            remote = Backend.from_url(value, None)
            if remote.scheme != "https" or urlsplit(value).path.rstrip("/"):
                raise ValueError("use the Polaris HTTPS origin without a path")
            self.remotes.append(remote)
        if len(self.remotes) > 1 and not (self.federated and federation_id):
            raise ValueError("backup endpoints require a federation identity")
        self.index = 0
        self.tls = tls
        self.token = token

    def post(self, action: str, data: dict) -> dict:
        try:
            return self.send(action, data)
        except (RequestError, OSError, http.client.HTTPException) as exc:
            if action == "poll" and len(self.remotes) > 1 and (
                    not isinstance(exc, RequestError) or exc.status >= 500):
                self.index = (self.index + 1) % len(self.remotes)
                LOG.warning("event=worker_failover endpoint_index=%d", self.index)
            raise

    def send(self, action: str, data: dict) -> dict:
        connection = self.remotes[self.index].connect(5, self.tls)
        headers = {"Content-Type": "application/json"}
        if self.federated:
            headers["X-Constellation-Visibility"] = "federated"
            if self.federation_id:
                headers["X-Constellation-Federation"] = self.federation_id
        if action != "pair":
            headers["Authorization"] = "Bearer " + self.token
        try:
            connection.connect()
            if connection.sock:
                connection.sock.settimeout(40)
            connection.request("POST", "/v1/worker/" + action, json.dumps(data).encode(), headers)
            with connection.getresponse() as response:
                raw = response.read(8_000_001)
                if len(raw) > 8_000_000:
                    raise ValueError("Polaris response too large")
                if response.status != 200:
                    reason = {401: "Star token invalid or revoked", 403: "pairing closed or unauthorized",
                              409: "pairing busy or Star ID already in use", 413: "check proxy body size"}
                    raise RequestError(response.status, reason.get(response.status, "Polaris request failed"))
                reply = json.loads(raw)
                if not isinstance(reply, dict):
                    raise ValueError("invalid Polaris response")
                if self.federation_id and reply.get("federation_id") != self.federation_id:
                    raise RequestError(503, "unexpected federation identity")
                return reply
        finally:
            connection.close()


def pair_star(root: Path, ca: str | None, federated: bool = False, share_idle: bool = False,
              idle_seconds: int = 60, max_external_seconds: int = 120) -> None:
    print(PRIVACY_NOTICE)
    path = root / ("sharing.json" if share_idle else "pairing.json")
    if share_idle:
        primary = load_pairing(root / "pairing.json")
        if not federated or primary.federated:
            raise ValueError("pair with a local Polaris first, then use --pair --federated --share-idle")
        if not 0 <= idle_seconds <= 86400 or not 1 <= max_external_seconds <= 86400:
            raise ValueError("idle and external time limits must be within one day")
        print("Offer one idle slot to trusted federation members. Only the local Polaris can switch engines.")
    if path.exists() and input("Replace existing pairing? [y/N]: ").lower().strip() not in ("y", "yes"):
        return
    origin = input("Polaris HTTPS hostname or URL: ").strip().rstrip("/")
    if "://" not in origin:
        origin = "https://" + origin
    name = input(f"Star name [{socket.gethostname()}]: ").strip() or socket.gethostname()
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}", name):
        raise ValueError("use a Star name with letters, digits, periods, underscores and hyphens")
    token = secrets.token_hex(32)
    binding = hashlib.sha256(token.encode()).hexdigest()
    client = WorkerClient(origin, ssl.create_default_context(cafile=ca), token, federated=federated)
    client.post("pair", {"star_id": name, "binding": binding})
    print("Match this fingerprint on Polaris:", "-".join(binding[i:i+4].upper() for i in range(0, 12, 4)))
    for attempt in range(3):
        code = getpass.getpass("Pairing code from Polaris (hidden): ").strip().replace("-", "")
        try:
            result = client.post("confirm", {"code": code})
        except RequestError as exc:
            if exc.status != 403 or attempt == 2:
                raise
            print("Check the code and confirm that pairing is still open.")
            continue
        if result.get("status") != "paired" or result.get("star_id") != name:
            raise ValueError("unexpected pairing response")
        config: dict = {"star_id": name, "url": origin, "token": token,
                        "ca": str(Path(ca).resolve()) if ca else None}
        if federated:
            if not isinstance(result.get("origins"), list) or not result.get("federation_id"):
                raise ValueError("Polaris did not confirm the requested federation")
            print("Federation HTTPS endpoints:", ", ".join(result["origins"]))
            trusted = input("Allow failover to these endpoints? [y/N]: ").lower().strip() in ("yes", "y")
            config.update(federation_id=str(UUID(result["federation_id"])),
                          origins=result["origins"] if trusted else [])
        if share_idle:
            config.update(primary=hashlib.sha256(primary.token.encode()).hexdigest(),
                          idle_seconds=idle_seconds, max_external_seconds=max_external_seconds)
        write_json(path, config)
        LOG.info("event=paired star_id=%s", name)
        print(f"Paired {name}. Start or restart Star to switch to outbound mode.")
        return


def load_pairing(path: Path) -> WorkerClient:
    saved = json.loads(path.read_text(encoding="utf-8"))
    if (not isinstance(saved, dict) or not isinstance(saved.get("url"), str) or
            not isinstance(saved.get("token"), str) or not re.fullmatch("[0-9a-f]{64}", saved["token"])):
        raise ValueError(f"invalid {path.name}")
    return WorkerClient(saved["url"], ssl.create_default_context(cafile=saved.get("ca")), saved["token"],
                        federated=bool(saved.get("federation_id")), federation_id=saved.get("federation_id", ""),
                        origins=saved.get("origins"))


def worker_update(server: StarServer, reply: dict, scope: str = "") -> dict:
    reports: list[dict] = []
    update: dict = {"reports": reports}
    jobs = server.jobs
    for pair in reply.get("watch", []):
        job_id = pair["job_id"]
        try:
            job = jobs.get(job_id, cancel=False, scope=scope)
            if job["task_id"] != pair["task_id"]:
                raise RequestError(404, "job_not_found")
        except RequestError:
            reports.append({"job_id": job_id, "task_id": pair["task_id"], "status": "missing"})
            continue
        reports.append(job)
        if job["status"] in ("failed", "completed", "cancelled"):
            # Keep large terminal outputs in separate requests.
            if any(r.get("output") for r in reports[:-1]):
                reports.pop()
    action = reply.get("command")
    if action == "purge":
        reports.append(jobs.acknowledge(reply["task_id"], reply["job_id"], scope))
    elif action == "execute":
        job = reply["job"]
        task_id = job["task_id"]
        if not isinstance(task_id, str) or str(UUID(task_id)) != task_id:
            raise ValueError("invalid assignment")
        try:
            reports.append(jobs.submit(job, scope))
        except RequestError as exc:
            reports.append({"task_id": task_id, "status": "rejected", "http": exc.status})
            LOG.warning("event=job_rejected task_id=%s error=%s", task_id, exc.code)
            time.sleep(0.5)
    elif action == "cancel":
        with jobs.lock:
            row = jobs.db.execute("SELECT job_id FROM jobs WHERE task_id=? AND scope=?",
                                  (reply["task_id"], scope)).fetchone()
        if row and reply.get("job_id") in (None, row[0]):
            jobs.get(row[0], cancel=True, scope=scope)
            jobs.acknowledge(reply["task_id"], row[0], scope)
        reports.append({"job_id": reply.get("job_id"), "task_id": reply["task_id"],
                        "status": "cancelled", "unstarted": row is None})
    elif action in ("activate", "refresh", "unload"):
        if scope:
            update.update(success=False, ack=reply["command_id"])
            return update
        try:
            if action == "activate":
                server.engines.request(reply["target"])
            elif action == "unload":
                server.engines.unload()
            else:
                server.engines.wake.set()
            update["success"] = True
        except (RequestError, OSError, subprocess.SubprocessError) as exc:
            LOG.warning("event=command_rejected command=%s error=%s", action, type(exc).__name__)
            update["success"] = False
        update["ack"] = reply["command_id"]
    elif action not in ("idle", "drain"):
        raise ValueError("unknown Polaris command")
    return update


def outbound_loop(server: StarServer, client: WorkerClient, stop: Event,
                  sharing: bool = False, scope: str = "") -> None:
    update: dict = {}
    backoff = 1
    connected = False
    while not stop.is_set():
        try:
            if not scope:
                server.service_actions()
            data = {**update, "inventory": worker_inventory(server, scope)}
            if sharing:
                data.update(wait=False, check_backlog=not scope)
            reply = client.post("poll", data)
            if sharing and not scope:
                with server.jobs.lock:
                    now = time.monotonic()
                    if reply.get("command") == "idle" and reply.get("backlog") is False:
                        if server.jobs.local_clear_until < now:
                            server.jobs.idle_since = now
                        server.jobs.local_clear_until = now + 4
                    else:
                        server.jobs.local_clear_until = 0
            if not connected:
                LOG.info("event=worker_connected")
                connected = True
            update = worker_update(server, reply, scope)
            if sharing and reply.get("command") in ("idle", "drain"):
                stop.wait(1)
            del reply
            backoff = 1
        except (RequestError, *PROBE_ERRORS, KeyError, sqlite3.Error) as exc:
            if sharing and not scope:
                with server.jobs.lock:
                    server.jobs.local_clear_until = 0
            connected = False
            if isinstance(exc, RequestError) and exc.status == 401:
                LOG.error("event=worker_credentials_rejected")
                stop.wait(60)
                continue
            LOG.warning("event=worker_disconnected error=%s http=%s retry_s=%d", type(exc).__name__,
                        getattr(exc, "status", None), backoff)
            stop.wait(backoff)
            backoff = min(30, backoff * 2)


def main() -> None:
    os.umask(0o077)
    parser = argparse.ArgumentParser(description="Star worker for DwarfStar4, Unsloth Studio, Ollama and ComfyUI")
    parser.add_argument("--host", default="127.0.0.1", help="Listen address")
    parser.add_argument("--port", type=int, default=8450, help="Star port (default: 8450)")
    parser.add_argument("--ds4-url", default="http://127.0.0.1:8000", help="ds4-server URL")
    parser.add_argument("--unsloth-url", default="http://127.0.0.1:8888", help="Unsloth Studio URL")
    parser.add_argument("--ollama-url", default="http://127.0.0.1:11434")
    parser.add_argument("--comfy-url", default="http://127.0.0.1:8188")
    parser.add_argument("--engines", type=Path, help="Local engine profiles (default: engines.json if present)")
    parser.add_argument("--engine-scope", choices=("system", "user"), default="system")
    parser.add_argument("--switch-timeout", type=int, default=180, help="Engine activation timeout in seconds")
    parser.add_argument("--tls-cert", help="Star PEM certificate")
    parser.add_argument("--tls-key", help="Star PEM private key")
    parser.add_argument("--ca-bundle", help="PEM CA bundle for backends reached over HTTPS")
    parser.add_argument("--timeout", type=int, default=600, help="Backend I/O timeout in seconds")
    parser.add_argument("--probe-interval", type=int, default=2, help="Delay between backend checks in seconds")
    parser.add_argument("--probe-timeout", type=int, default=2, help="I/O timeout for model discovery in seconds")
    parser.add_argument("--max-body-bytes", type=int, default=1_000_000, help="Maximum POST body size in bytes")
    parser.add_argument("--db", type=Path, default=Path(__file__).resolve().with_name("star.db"))
    parser.add_argument("--slots", type=int, default=1, help="Maximum concurrent generations")
    parser.add_argument("--mock-delay-ms", type=int, help="Use the test backend with this delay")
    parser.add_argument("--vision", action="store_true", help="Advertise vision for a vision-capable backend")
    add_management(parser)
    parser.add_argument("--privacy", action="store_true", help="Display the data handling notice")
    parser.add_argument("--pair", action="store_true", help="Pair with Polaris over outbound HTTPS")
    parser.add_argument("--federated", action="store_true", help="Pair with the shared worker queue")
    parser.add_argument("--share-idle", action="store_true", help="Keep local pairing and offer one idle slot")
    parser.add_argument("--idle-seconds", type=int, default=60, help="Idle time before offering a shared slot")
    parser.add_argument("--max-external-seconds", type=int, default=120, help="Maximum shared job timeout")
    parser.add_argument("--pair-ca", help="Optional trusted CA for pairing with a private Polaris origin")
    args = parser.parse_args()
    if args.federated and not args.pair:
        parser.error("--federated requires --pair")
    if args.share_idle and not args.federated:
        parser.error("--share-idle requires --pair --federated")
    if args.privacy:
        print(PRIVACY_NOTICE)
        return
    if args.pair:
        if args.dry_run or args.group or args.init:
            parser.error("run --pair separately")
        try:
            configure_log(ROOT, "star-setup")
            pair_star(ROOT, args.pair_ca, args.federated, args.share_idle, args.idle_seconds, args.max_external_seconds)
        except (RequestError, ValueError, OSError, EOFError, http.client.HTTPException) as exc:
            LOG.error("event=pairing_failed error=%s http=%s", type(exc).__name__, getattr(exc, "status", None))
            parser.exit(1, f"Pairing failed: {exc}\n")
        return
    if args.group or args.init or args.logs or args.detect or args.doctor or args.status:
        if args.group and (args.init or args.logs or args.detect or args.doctor or args.status):
            parser.error("choose a single management command")
        try:
            if not args.dry_run and (args.init or args.action in ("install", "update", "remove")):
                configure_log(ROOT, "star-setup")
                LOG.info("event=setup_start action=%s", args.action or "init")
            management(ROOT, args)
        except (ValueError, OSError, subprocess.SubprocessError, EOFError, http.client.HTTPException) as exc:
            LOG.error("event=management_failed error=%s errno=%s http=%s location=%s", type(exc).__name__,
                      getattr(exc, "errno", None), getattr(exc, "code", None), failure_location(exc))
            parser.exit(1, f"Star: {exc}\n")
        except KeyboardInterrupt:
            LOG.warning("event=setup_interrupted")
            parser.exit(130, "Interrupted. Run the same command to resume.\n")
        return
    if args.dry_run or args.yes or args.mode or args.select or args.model_set or args.download:
        parser.error("use --init or a management command with setup options")
    if args.slots < 1 or (args.mock_delay_ms is not None and not 0 <= args.mock_delay_ms <= 86400000):
        parser.error("set positive slots and a mock delay between 0 and 86400000 ms")

    if not 1 <= args.port <= 65535 or min(
        args.timeout, args.max_body_bytes, args.probe_interval, args.probe_timeout, args.switch_timeout
    ) < 1:
        parser.error(
            "set the port to a value between 1 and 65535. "
            "Timeouts, the payload limit, and the interval must be positive"
        )
    pairing_file = ROOT / "pairing.json"
    if not pairing_file.exists() and (bool(args.tls_cert) != bool(args.tls_key)
                                      or (not args.tls_cert and not is_loopback(args.host))):
        parser.error("provide --tls-cert and --tls-key to listen outside the loopback interface")

    try:
        configure_log(args.db.resolve().parent, "star")
        client = None
        secondary = None
        sharing_file = ROOT / "sharing.json"
        if pairing_file.exists():
            client = load_pairing(pairing_file)
            if sharing_file.exists() and not client.federated:
                shared = json.loads(sharing_file.read_text(encoding="utf-8"))
                if shared.get("primary") == hashlib.sha256(client.token.encode()).hexdigest():
                    secondary = load_pairing(sharing_file)
                    if (not secondary.federated or type(shared.get("idle_seconds")) is not int
                            or not 0 <= shared["idle_seconds"] <= 86400
                            or type(shared.get("max_external_seconds")) is not int
                            or not 1 <= shared["max_external_seconds"] <= 86400):
                        raise ValueError("invalid sharing.json")
        token = get_token("POLARIS_TOKEN") if not client else secrets.token_hex(32)
        if token is None:
            raise ValueError("set POLARIS_TOKEN")
        backends = {
            "ds4": Backend.from_url(args.ds4_url, get_token("DS4_API_KEY")),
            "unsloth": Backend.from_url(args.unsloth_url, get_token("UNSLOTH_API_KEY")),
            "ollama": Backend.from_url(args.ollama_url, get_token("OLLAMA_API_KEY")),
            "comfy": Backend.from_url(args.comfy_url, get_token("COMFY_API_KEY")),
        }
        config = args.engines or Path(__file__).resolve().with_name("engines.json")
        profiles = load_profiles(config) if args.engines or config.exists() else {}
        startup = None
        if any(p.preset for p in profiles.values()):
            startup = json.loads(config.read_text(encoding="utf-8-sig")).get("startup")
            for profile in profiles.values():
                if not profile.preset:
                    continue
                service = profile.service
                local = backends[service]
                if (args.engine_scope != "system" or local.host != "127.0.0.1" or
                        local.port != PORTS[service] or local.scheme != "http"):
                    raise ValueError("presets require system scope and the default local engine URLs")
                if service == "unsloth":
                    digest = hashlib.sha256(b"star").hexdigest()[:12]
                    key = config.parent / "engines/unsloth/auth" / (".cli_api_key_star_" + digest)
                    backends[service] = Backend(local.scheme, local.host, local.port, None, key)
        if profiles and any(not is_loopback(backends[p.service].host) for p in profiles.values()):
            parser.error("managed engine profiles require local backend URLs")
        upstream_tls = ssl.create_default_context(cafile=args.ca_bundle)
        server_tls = None
        if args.tls_cert and not client:
            server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server_tls.load_cert_chain(args.tls_cert, args.tls_key)
    except (ValueError, OSError) as exc:
        LOG.error("event=startup_failed error=%s errno=%s", type(exc).__name__, getattr(exc, "errno", None))
        parser.error(str(exc))

    with StarServer(
        (args.host, args.port), backends, token, args.timeout, args.max_body_bytes,
        upstream_tls, server_tls, args.probe_interval, args.probe_timeout,
        database=args.db, slots=args.slots, vision=args.vision,
        profiles=profiles, scope=args.engine_scope, switch_timeout=args.switch_timeout,
        outbound=client is not None,
        mock_delay=None if args.mock_delay_ms is None else args.mock_delay_ms / 1000,
    ) as server:
        server.initial_profile = next((p for p in profiles.values() if p.preset and p.preset == startup), None)
        stop = Event()
        monitor = Thread(target=server.monitor_backends, args=(stop,), daemon=True, name="backend-monitor")
        monitor.start()
        lender = None
        try:
            if client:
                LOG.info("event=outbound_start profiles=%d", len(profiles))
                if secondary:
                    server.jobs.loan_delay = shared["idle_seconds"]
                    server.jobs.loan_timeout = shared["max_external_seconds"]
                    scope = hashlib.sha256(secondary.token.encode()).hexdigest()
                    lender = Thread(target=outbound_loop, args=(server, secondary, stop, True, scope),
                                    name="idle-sharing", daemon=True)
                    lender.start()
                outbound_loop(server, client, stop, lender is not None)
            else:
                LOG.info("event=listening port=%d tls=%s profiles=%d", args.port, bool(server_tls), len(profiles))
                server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            stop.set()
            if lender:
                lender.join()
            server.engines.wake.set()


def failure_location(exc: BaseException) -> str:
    trace = exc.__traceback__
    location = "-"
    while trace:
        code = trace.tb_frame.f_code
        if code.co_filename == __file__:
            location = f"{code.co_name}:{trace.tb_lineno}"
        trace = trace.tb_next
    return location


if __name__ == "__main__":
    try:
        main()
    except (OSError, sqlite3.Error) as exc:
        LOG.error("event=server_failed error=%s errno=%s location=%s", type(exc).__name__,
                  getattr(exc, "errno", None), failure_location(exc))
        raise SystemExit(1) from None
