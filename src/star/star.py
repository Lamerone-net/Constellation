#!/usr/bin/env python3
"""Star worker and local engine controller (Python 3.11+).

Run with `python star.py --help`. Set POLARIS_TOKEN for incoming requests
and UNSLOTH_API_KEY for Unsloth Studio. Star discovers the ready backend
and forwards the backend's native /v1 paths. See /v1/status for readiness.
"""

from __future__ import annotations

import argparse
import copy
import hmac
import http.client
import ipaddress
import json
import logging
import os
import re
import shutil
import socket
import sqlite3
import ssl
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Lock, Thread
from urllib.parse import parse_qs, quote, unquote, urlsplit
from uuid import UUID, uuid4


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
        profiles[service, model] = Profile(service, model, unit, tuple(kinds), folder, workflow, node)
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
        except (*PROBE_ERRORS, KeyError):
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
        return any(info["busy"] for info in self.services.values())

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
        except (*PROBE_ERRORS, subprocess.SubprocessError):
            failure = "engine_control_failed"
        if failure and not stop.is_set():
            self.refresh(pool)
        with self.server.jobs.lock:
            if failure:
                self.retry_after[target.service, target.model] = time.monotonic() + 60
            self.activation = {**self.activation, "status": "failed" if failure else "ready",
                               "finished_at": utc_now(), "error": failure}
            self.requested = None
        LOG.info("engine=%s activation=%s", target.service, failure or "ready")



class Jobs:
    """Serialize admission and transitions, keeping backend I/O outside the lock."""

    def __init__(self, path: Path, slots: int, server: StarServer) -> None:
        self.server = server
        self.slots = slots
        self.busy = 0
        self.lock = Lock()
        self.stops: dict[str, Event] = {}
        self.next_cleanup = 0.0
        self.closing = False
        path.touch(mode=0o600, exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS jobs (
                job_id TEXT PRIMARY KEY, task_id TEXT UNIQUE NOT NULL, type TEXT,
                service TEXT, model TEXT, status TEXT, created_at TEXT, started_at TEXT,
                finished_at TEXT, output TEXT, error TEXT
            );
            CREATE INDEX IF NOT EXISTS job_age ON jobs(finished_at);
        """)
        with self.db:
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

    def submit(self, data: dict) -> dict:
        task_id = data["task_id"]
        with self.lock:
            existing = self.db.execute(
                "SELECT job_id, status FROM jobs WHERE task_id=?", (task_id,)
            ).fetchone()
            if existing:
                return {**existing, "task_id": task_id, "uuid": task_id}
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
            job_id = str(uuid4())
            with self.db:
                self.db.execute("""INSERT INTO jobs
                    (job_id, task_id, type, service, model, status, created_at)
                    VALUES (?,?,?,?,?,'accepted',?)""", (job_id, task_id, kind, active.service, model, utc_now()))
            stop = self.stops[job_id] = Event()
            self.busy += 1
            Thread(target=self.run, args=(job_id, active, model, data, stop), daemon=True).start()
            return {"job_id": job_id, "task_id": task_id, "uuid": task_id, "status": "accepted"}

    def get(self, job_id: str, *, cancel: bool) -> dict:
        with self.lock, self.db:
            if cancel:
                self.db.execute("""UPDATE jobs SET status='cancelled', finished_at=?
                                   WHERE job_id=? AND status IN ('accepted','running')""", (utc_now(), job_id))
                if job_id in self.stops:
                    self.stops[job_id].set()
            row = self.db.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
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
                created_at,started_at,finished_at FROM jobs WHERE (? IS NULL OR status=?) AND created_at>=?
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
            result = self.generate(active, model, data, stop)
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
                del self.stops[job_id]
                if self.closing and not self.stops:
                    self.db.close()
                if not stop.is_set():
                    status = "completed" if output is not None else "failed"
                    with self.db:
                        self.db.execute("""UPDATE jobs SET status=?, finished_at=?, output=?, error=?
                                           WHERE job_id=? AND status='running'""",
                                        (status, utc_now(), output, error, job_id))
                    LOG.info("task_id=%s job_id=%s status=%s", data["task_id"], job_id, status)

    def generate(self, active: ReadyBackend, model: str, data: dict, stop: Event) -> dict:
        timeout = min(data.get("timeout_s", 600), self.server.upstream_timeout)
        if active.backend is None:
            delay = self.server.mock_delay or 0
            if stop.wait(min(delay, timeout)) or delay >= timeout:
                raise TimeoutError
            return {"text": data.get("prompt", "mock"), "finish_reason": "stop", "usage": None}
        if active.service == "comfy":
            profile = self.server.engines.profiles["comfy", model]
            return self.workflow(active.backend, profile, data["prompt"], timeout, stop)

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

    def workflow(self, backend: Backend, profile: Profile, text: str, timeout: int, stop: Event) -> dict:
        graph = copy.deepcopy(profile.workflow)
        assert graph is not None
        graph[profile.prompt_node]["inputs"]["text"] = text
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
                if status.get("status_str") == "error":
                    raise RequestError(502, "workflow_failed")
                if status.get("completed") is True:
                    return {"text": "", "finish_reason": "stop", "usage": None,
                            "prompt_id": prompt_id, "outputs": entry["outputs"]}
            stop.wait(0.5)
        raise TimeoutError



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
        scope: str = "system", switch_timeout: int = 180,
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
        super().__init__(address, StarHandler)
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
        elif path.startswith("/v1/jobs/") and self.command in {"GET", "DELETE"}:
            self.send_json(200, jobs.get(path.removeprefix("/v1/jobs/"), cancel=self.command == "DELETE"))
        else:
            raise RequestError(404, "route_not_found")

    @staticmethod
    def unavailable_reason(snapshot: tuple[ReadyBackend, ...]) -> str:
        return "multiple_backends_ready" if snapshot else "no_backend_ready"

    def send_status(self) -> None:
        jobs, engines = self.server.jobs, self.server.engines
        with jobs.lock:
            busy, snapshot = jobs.busy, self.server.ready_backends
            active_jobs = jobs.db.execute("""SELECT job_id,task_id,type,service,model,status,started_at
                FROM jobs WHERE status IN ('accepted','running')""").fetchall()
            active = snapshot[0] if len(snapshot) == 1 and not engines.requested else None
            services = list(engines.services.values())
            kinds = self.server.types
            if active and active.service in engines.services:
                kinds = sorted({t for m in engines.services[active.service]["models"] if m["ready"]
                                for t in m["types"]})
            elif active:
                services = [{"name": active.service, "online": True, "busy": False,
                             "models": [{"id": name, "ready": True, "loaded": True, "types": kinds,
                                         "managed": False} for name in active.models]}]
            state = "busy" if busy == jobs.slots or engines.busy() else "available" if busy else "idle"
            info: dict = {"status": "ready" if active else "unavailable",
                          "slots_total": jobs.slots, "slots_busy": busy, "services": services,
                          "service": active.service if active else None, "models": active.models if active else [],
                          "types": kinds if active else [], "state": state, "load": engines.load,
                          "activation": engines.activation, "jobs": [dict(row) for row in active_jobs]}
            if not active:
                info.update(state="switching" if engines.requested else "degraded",
                            reason="engine_switching" if engines.requested else self.unavailable_reason(snapshot),
                            ready_services=[item.service for item in snapshot])
        self.send_json(200 if active else 503, info)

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
    args = parser.parse_args()
    if args.slots < 1 or (args.mock_delay_ms is not None and not 0 <= args.mock_delay_ms <= 86400000):
        parser.error("set positive slots and a mock delay between 0 and 86400000 ms")

    if not 1 <= args.port <= 65535 or min(
        args.timeout, args.max_body_bytes, args.probe_interval, args.probe_timeout, args.switch_timeout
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
            "ollama": Backend.from_url(args.ollama_url, get_token("OLLAMA_API_KEY")),
            "comfy": Backend.from_url(args.comfy_url, get_token("COMFY_API_KEY")),
        }
        config = args.engines or Path(__file__).resolve().with_name("engines.json")
        profiles = load_profiles(config) if args.engines or config.exists() else {}
        if profiles and any(not is_loopback(backends[p.service].host) for p in profiles.values()):
            parser.error("managed engine profiles require local backend URLs")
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
        database=args.db, slots=args.slots, vision=args.vision,
        profiles=profiles, scope=args.engine_scope, switch_timeout=args.switch_timeout,
        mock_delay=None if args.mock_delay_ms is None else args.mock_delay_ms / 1000,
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
            server.engines.wake.set()


if __name__ == "__main__":
    main()
