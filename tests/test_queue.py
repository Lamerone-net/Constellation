"""Exercise the queued API over real loopback connections."""

import http.client
import hashlib
import json
import shutil
import sqlite3
import ssl
import subprocess
import sys
import time
from collections import Counter
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from uuid import UUID, uuid4

import pytest

from src.polaris import polaris
from src.star import star

HOST = "127.0.0.1"
TLS = ssl.create_default_context()
PROMPTS = "/v1/prompts"
JOBS = "/v1/jobs"


def request(server, method, path, key, payload=None, expected=200):
    connection = http.client.HTTPConnection(*server.server_address, timeout=15)
    try:
        headers = {"Authorization": f"Bearer {key}", "Content-Type": "application/json"}
        connection.request(method, path, json.dumps(payload) if payload is not None else None, headers)
        with connection.getresponse() as response:
            value = json.load(response)
            if expected is not None:
                assert response.status == expected, value
            return value
    finally:
        connection.close()


def until(check, timeout=8):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.02)
    raise AssertionError("Condition was not satisfied before the deadline")


class Fleet:
    def __init__(self, path):
        self.path = path
        self.registry = path / "stars.json"
        self.servers = []
        self.probe = polaris.NodeProbe("internal", 1, TLS)
        self.client = self.keys("create", "--name", "alpha")["api_key"]

    def keys(self, *args):
        return self.cli("keys", *args)

    def cli(self, *args):
        return json.loads(subprocess.check_output([
            sys.executable, polaris.__file__, "--registry", str(self.registry), *args
        ]))

    def start(self, server):
        self.servers.append(server)
        Thread(target=server.serve_forever, args=(0.02,), daemon=True).start()
        return server

    def stop(self, server):
        server.shutdown()
        server.server_close()
        self.servers.remove(server)

    def node(self, name="first", delay=0.1, slots=1):
        node = self.start(star.StarServer(
            (HOST, 0), {}, "internal", 5, 1_000_000, TLS, None, 1, 1,
            database=self.path / f"{name}.db", mock_delay=delay, slots=slots,
        ))
        polaris.update_registry(self.registry, name, polaris.Star(name, HOST, node.server_port, "http"))
        if delay is not None:
            node.engines.load = {}
        return node

    def central(self, **kwargs):
        self.api = self.start(polaris.PolarisServer(
            (HOST, 0), self.registry, "admin", self.probe, None, None, "internal",
            poll_interval=0.05, offline_after=0.3, **kwargs,
        ))
        return self.api

    def submit(self, text="hello", **kwargs):
        data = request(self.api, "POST", PROMPTS, self.client, {"prompt": text, **kwargs}, 202)
        assert data["uuid"] == data["task_id"] and UUID(data["uuid"]).version == 4
        assert data["status"] == "queued"
        return PROMPTS + "/" + data["uuid"]

    def read(self, path, wait=0):
        return request(self.api, "GET", f"{path}?wait={wait}", self.client)


@pytest.fixture
def fleet(tmp_path):
    cluster = Fleet(tmp_path)
    try:
        yield cluster
    finally:
        for server in reversed(cluster.servers.copy()):
            cluster.stop(server)


def public_get(api, path, headers=None, status=200):
    connection = http.client.HTTPConnection(*api.server_address, timeout=5)
    try:
        connection.request("GET", path, headers=headers or {})
        with connection.getresponse() as response:
            assert response.status == status
            assert "Python" not in response.getheader("Server")
            assert response.getheader("Cache-Control") == "no-store"
            assert "default-src 'none'" in response.getheader("Content-Security-Policy")
            return response.read().decode()
    finally:
        connection.close()


def test_public_status_redaction_and_cache(fleet, monkeypatch):
    fleet.node("private-node", delay=15)
    api = fleet.central()
    path = fleet.submit("private-prompt", metadata={"secret": "private-metadata"})
    until(lambda: fleet.read(path)["status"] == "running")
    token = "b" * 64
    pair_test_worker(fleet, token, name="private-pull")
    request(api, "POST", "/v1/worker/confirm", token, {"code": "11223344"})
    raw = {"status": "ready", "slots_total": 3, "slots_busy": 1, "service": "mock",
           "models": ["private-model"], "types": ["llm"], "state": "private-state",
           "jobs": [{"task_id": "private-id", "text": "<script>private-output</script>"}],
           "load": {"cpu_percent": 37.6, "ram_percent": 67, "cpu_count": 123,
                    "gpus": [{"busy_percent": 23}, {"busy_percent": 91, "name": "private-gpu"}]}}
    request(api, "POST", "/v1/worker/poll", token, {"inventory": raw, "wait": False})
    original = polaris.public_snapshot
    calls = []

    def observe(queue):
        calls.append(True)
        return original(queue)

    monkeypatch.setattr(polaris, "public_snapshot", observe)
    headers = {"Authorization": "Bearer admin", "X-Constellation-Visibility": "federated"}
    html = public_get(api, "/")
    assert html == public_get(api, "/status?probe=true&include_raw=true", headers)
    assert "Local network status" in html and "Star 02" in html
    payload = public_get(api, "/v1/public/status?full=true&probe=true", headers)
    assert calls == [True]
    for secret in ("private-", "alpha", "127.0.0.1", "internal", token, fleet.client, path.split("/")[-1],
                   "<script>", "client_id", "task_id", "hostname", "api_key"):
        assert secret not in html + payload
    data = json.loads(payload)
    assert data["scope"] == "local" and data["status"] == "online"
    assert data["queue"] == {"active": 1, "queued": 0}
    assert data["slots"] == {"busy": 2, "total": 4}
    assert data["stars"][1] == {"label": "Star 02", "status": "active", "slots_total": 3, "slots_busy": 1,
                                "cpu_percent": 40, "ram_percent": 65, "gpu_percent": 90}
    with api.tasks.changed, api.tasks.db as db:
        db.execute("UPDATE workers SET last_seen=?", (time.time() - 70,))
    api.status_expires = 0
    stale = json.loads(public_get(api, "/v1/public/status"))
    assert stale["status"] == "degraded"
    offline = stale["stars"][1]
    assert offline["status"] == "offline" and offline["cpu_percent"] is None and offline["slots_total"] == 0
    with api.tasks.changed:
        polaris.manage_worker(api.tasks.db, "private-pull", "disable")
        assert polaris.public_snapshot(api.tasks)["stars"][1]["status"] == "disabled"
        polaris.manage_worker(api.tasks.db, "private-pull", "revoke")
        assert len(polaris.public_snapshot(api.tasks)["stars"]) == 1
    request(api, "GET", "/v1/stars", "", expected=401)
    request(api, "GET", "/v1/users", "", expected=401)
    request(api, "GET", "/v1/stats", "", expected=401)


def test_public_status_missing_federation_never_falls_back(fleet):
    fleet.node("private-local")
    (fleet.path / "federation.json").write_text("{}")
    api = fleet.central()
    data = json.loads(public_get(api, "/v1/public/status", status=503))
    assert data["scope"] == "federation" and data["status"] == "unavailable"
    assert "stars" not in data and "queue" not in data
    html = public_get(api, "/status", status=503)
    assert "temporarily unavailable" in html and "Star 01" not in html
    request(api, "GET", "/v1/health", "")


def test_public_status_opt_out_and_invalid_metrics(fleet):
    api = fleet.central(public_status=False)
    for path in ("/", "/status", "/status/", "/v1/public/status"):
        request(api, "GET", path, "", expected=404)
    request(api, "GET", "/v1/health", "")
    item = polaris.public_worker(1, "online", {"status": "ready", "slots_total": "private", "slots_busy": True,
                                "load": {"cpu_percent": float("nan"), "ram_percent": True,
                                         "gpus": [0, {"busy_percent": 101}]}}, 0)
    assert item["status"] == "unavailable" and item["slots_total"] == 0
    assert item["cpu_percent"] is item["ram_percent"] is item["gpu_percent"] is None


def test_public_status_concurrent_reads_and_empty_fleet(fleet, monkeypatch):
    api = fleet.central()
    original = polaris.public_snapshot
    calls = []

    def observe(queue):
        calls.append(True)
        time.sleep(0.05)
        return original(queue)

    monkeypatch.setattr(polaris, "public_snapshot", observe)
    with ThreadPoolExecutor(4) as pool:
        pages = list(pool.map(lambda _: public_get(api, "/status"), range(12)))
    assert calls == [True] and len(set(pages)) == 1
    assert "No Stars registered yet" in pages[0] and "No compute slots" in pages[0]



def test_correlated_private_logs(fleet, caplog):
    caplog.set_level("INFO")
    fleet.node()
    fleet.central()
    prompt = "private-prompt-847"
    path = fleet.submit(prompt)
    assert fleet.read(path, wait=5)["status"] == "completed"
    request(fleet.api, "GET", "/v1/stars?secret=private-query", "private-token", expected=401)
    task_id = path.split("/")[-1]
    for logger in ("star", "polaris"):
        assert any(rec.name == logger and task_id in rec.getMessage() and "job_id=" in rec.getMessage()
                   for rec in caplog.records)
    assert "private-" not in caplog.text and fleet.client not in caplog.text


def pair_test_worker(fleet, token, name="outbound", code="11223344"):
    digest = hashlib.sha256(token.encode()).hexdigest()
    with closing(polaris.open_database(fleet.path / "polaris.db")) as db, db:
        db.execute("""INSERT OR REPLACE INTO pairing(singleton,window,expires,code_hash)
                      VALUES (1,'test',?,?)""", (time.time() + 60, hashlib.sha256(code.encode()).hexdigest()))
    request(fleet.api, "POST", "/v1/worker/pair", "", {"star_id": name, "binding": digest})


def pull_node(fleet):
    server = star.StarServer((HOST, 0), {}, "unused", 5, 1_000_000, TLS, None, 1, 1,
                             database=fleet.path / "worker.db", mock_delay=0.1, outbound=True)
    assert server.socket.fileno() == -1
    return server


def poll_worker(fleet, worker, token, update=None):
    return request(fleet.api, "POST", "/v1/worker/poll", token,
                   {"inventory": star.worker_inventory(worker), "wait": False, **(update or {})})


def test_pairing_binding_limits_and_revoke(fleet):
    api = fleet.central()
    token = "a" * 64
    confirm = "/v1/worker/confirm"
    request(api, "POST", "/v1/worker/pair", "", {}, 403)
    pair_test_worker(fleet, token)
    request(api, "POST", confirm, "b" * 64, {"code": "11223344"}, 403)
    for _ in range(3):
        request(api, "POST", confirm, token, {"code": "00000000"}, 403)
    request(api, "POST", confirm, token, {"code": "11223344"}, 403)
    pair_test_worker(fleet, token)
    with api.tasks.changed, api.tasks.db:
        api.tasks.db.execute("UPDATE pairing SET expires=0")
    request(api, "POST", confirm, token, {"code": "11223344"}, 403)
    pair_test_worker(fleet, token)
    request(api, "POST", confirm, token, {"code": "11223344"})
    request(api, "POST", confirm, token, {"code": "11223344"}, 403)
    request(api, "GET", "/v1/stars", token, expected=401)
    request(api, "POST", "/v1/worker/poll", fleet.client, {}, 401)
    assert fleet.cli("stars", "disable", "outbound")["connection"] == "disabled"
    with pull_node(fleet) as worker:
        assert poll_worker(fleet, worker, token)["command"] == "drain"
        assert fleet.cli("stars", "enable", "outbound")["connection"] == "online"
    assert fleet.cli("stars", "revoke", "outbound")["connection"] == "revoked"
    request(api, "POST", "/v1/worker/poll", token, {}, 401)


def test_two_queue_outbound_worker(fleet):
    partner_root = fleet.path / "partner"
    partner_root.mkdir()
    partner = Fleet(partner_root)
    stop = Event()
    threads = []

    class Poller:
        def __init__(self, api, token):
            self.api, self.token = api, token

        def post(self, action, data):
            assert action == "poll"
            return request(self.api, "POST", "/v1/worker/poll", self.token, data)

    try:
        with pull_node(fleet) as worker:
            worker.jobs.loan_delay = 0
            try:
                for network, scope in ((fleet, ""), (partner, "guest")):
                    queue = network.central().tasks
                    token = hashlib.sha256(scope.encode()).hexdigest()
                    digest = hashlib.sha256(token.encode()).hexdigest()
                    with queue.changed, queue.db:
                        queue.db.execute("INSERT INTO workers(star_id,digest) VALUES('dual',?)", (digest,))
                    thread = Thread(target=star.outbound_loop,
                                    args=(worker, Poller(network.api, token), stop, True, scope), daemon=True)
                    thread.start()
                    threads.append(thread)
                shared = partner.submit("partner text")
                assert partner.read(shared, 12)["output"]["text"] == "partner text"
                local = fleet.submit("private text")
                assert fleet.read(local, 12)["output"]["text"] == "private text"
                request(partner.api, "GET", local, partner.client, expected=404)
                request(fleet.api, "GET", shared, fleet.client, expected=404)
                def erased():
                    with worker.jobs.lock:
                        return not worker.jobs.db.execute("SELECT 1 FROM jobs WHERE output IS NOT NULL").fetchone()
                until(erased)
            finally:
                stop.set()
                for thread in threads:
                    thread.join(3)
    finally:
        for server in partner.servers.copy():
            partner.stop(server)



def test_idle_lending_scopes_and_local_veto(fleet):
    api = fleet.central()
    token = "c" * 64
    pair_test_worker(fleet, token)
    request(api, "POST", "/v1/worker/confirm", token, {"code": "11223344"})
    with pull_node(fleet) as worker:
        jobs = worker.jobs
        jobs.loan_delay = 0
        scope = "secondary"
        assert star.worker_inventory(worker, scope)["slots_busy"] == 1
        assert poll_worker(fleet, worker, token, {"check_backlog": True})["backlog"] is False
        path = fleet.submit(target_star="outbound")
        reply = poll_worker(fleet, worker, token, {"check_backlog": True})
        assert reply["command"] == "execute" or reply["backlog"]
        request(api, "DELETE", path, fleet.client)
        data = {"task_id": str(uuid4()), "service": "mock", "prompt": "secondary"}
        with pytest.raises(star.RequestError, match="local_capacity_reserved"):
            jobs.submit(data, scope)
        jobs.local_clear_until = time.monotonic() + 4
        assert star.worker_inventory(worker, scope)["slots_busy"] == 0
        job = star.worker_update(worker, {"command": "execute", "job": data}, scope)["reports"][0]
        job_id = job["job_id"]
        assert jobs.submit(data, scope)["job_id"] == job_id
        assert not star.worker_inventory(worker)["jobs"]
        assert not jobs.list_jobs({})
        with pytest.raises(star.RequestError, match="task_conflict"):
            jobs.submit(data)
        with pytest.raises(star.RequestError, match="job_not_found"):
            jobs.get(job_id, cancel=True)
        assert not star.worker_update(worker, {"command": "unload", "command_id": "test"}, scope)["success"]
        watch = {"command": "idle", "watch": [job]}
        assert star.worker_update(worker, watch)["reports"][0]["status"] == "missing"
        until(lambda: jobs.get(job_id, cancel=False, scope=scope)["status"] == "completed")
        jobs.acknowledge(data["task_id"], job_id)
        assert star.worker_update(worker, watch, scope)["reports"][0]["output"]["text"] == "secondary"
        jobs.acknowledge(data["task_id"], job_id, scope)
        assert jobs.get(job_id, cancel=False, scope=scope)["output"] is None
        local = jobs.submit({**data, "task_id": str(uuid4())})
        assert star.worker_update(worker, {"command": "idle", "watch": [local]}, scope)["reports"][0]["status"] == "missing"
        assert not star.worker_inventory(worker, scope)["jobs"]
        with pytest.raises(star.RequestError, match="local_capacity_reserved"):
            jobs.submit({**data, "task_id": str(uuid4())}, scope)
        until(lambda: jobs.busy == 0)



def test_pull_and_push_replay_and_reconnect(fleet):
    fleet.node("legacy")
    api = fleet.central()
    token = "c" * 64
    pair_test_worker(fleet, token)
    request(api, "POST", "/v1/worker/confirm", token, {"code": "11223344"})
    with pull_node(fleet) as worker:
        poll_worker(fleet, worker, token)
        path = fleet.submit("outbound text", target_star="outbound")
        legacy = fleet.submit("legacy text", target_star="legacy")
        def receive():
            reply = poll_worker(fleet, worker, token)
            return reply if reply["command"] == "execute" else None
        first = star.worker_update(worker, until(receive))
        second = star.worker_update(worker, until(receive))
        assert first["reports"][0]["job_id"] == second["reports"][0]["job_id"]
        watched = poll_worker(fleet, worker, token, second)
        assert watched["watch"][0]["task_id"] == path.split("/")[-1]
        assert fleet.read(legacy, 4)["status"] == "completed"
        fleet.stop(api)
        fleet.central()
        resumed = poll_worker(fleet, worker, token)
        report = star.worker_update(worker, resumed)
        receipt = poll_worker(fleet, worker, token, report)
        assert receipt["command"] == "purge"
        assert worker.jobs.get(receipt["job_id"], cancel=False)["output"]["text"] == "outbound text"
        assert poll_worker(fleet, worker, token, report) == receipt
        confirmation = star.worker_update(worker, receipt)
        assert worker.jobs.get(receipt["job_id"], cancel=False)["output"] is None
        assert star.worker_update(worker, receipt) == confirmation
        assert poll_worker(fleet, worker, token, confirmation)["command"] == "idle"
        result = fleet.read(path)
        assert result["status"] == "completed" and result["output"]["text"] == "outbound text"
        nodes = request(fleet.api, "GET", "/v1/stars?probe=true", "admin")["stars"]
        assert nodes[1]["mode"] == "pull" and nodes[1]["probe"]["status"] == "ready"
        assert token not in json.dumps(nodes)


def test_pull_only_long_poll_and_cancel(fleet):
    fleet.probe = None
    api = fleet.central()
    token = "d" * 64
    pair_test_worker(fleet, token)
    request(api, "POST", "/v1/worker/confirm", token, {"code": "11223344"})
    with pull_node(fleet) as worker, ThreadPoolExecutor(max_workers=1) as pool:
        worker.mock_delay = 20
        future = pool.submit(request, api, "POST", "/v1/worker/poll", token,
                             {"inventory": star.worker_inventory(worker)})
        path = fleet.submit()
        reply = future.result(timeout=5)
        update = star.worker_update(worker, reply)
        poll_worker(fleet, worker, token, update)
        assert request(api, "DELETE", path, fleet.client)["status"] == "cancelled"
        cancel = poll_worker(fleet, worker, token)
        assert cancel["command"] == "cancel"
        poll_worker(fleet, worker, token, star.worker_update(worker, cancel))
        assert worker.jobs.get(cancel["job_id"], cancel=False)["status"] == "cancelled"
        assert fleet.read(path)["status"] == "cancelled"


@pytest.mark.skipif(not shutil.which("openssl"), reason="requires OpenSSL")
def test_full_pairing_and_job_over_https(fleet, monkeypatch, caplog):
    root = fleet.path
    authority = polaris.CertificateAuthority(root)
    authority.setup_polaris(HOST)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(root / "polaris.crt", root / "polaris.key")
    api = fleet.start(polaris.PolarisServer((HOST, 0), fleet.registry, "admin", None, tls, None, None))
    origin = f"https://{HOST}:{api.server_port}"
    with pytest.raises(ssl.SSLCertVerificationError):
        star.WorkerClient(origin, TLS, "x" * 64).post("pair", {})
    monkeypatch.setattr(polaris.secrets, "randbelow", lambda n: 12345678)

    def answer(prompt):
        if prompt.startswith("Does this"):
            return "yes"
        return origin if "Polaris" in prompt else "tls-worker"

    monkeypatch.setattr("builtins.input", answer)
    with closing(polaris.open_database(root / "polaris.db")) as db, ThreadPoolExecutor(max_workers=1) as pool:
        def code(prompt):
            until(lambda: db.execute("SELECT 1 FROM pairing WHERE code_hash IS NOT NULL").fetchone())
            return "1234-5678"
        monkeypatch.setattr(star.getpass, "getpass", code)
        future = pool.submit(polaris.pairing_cli, db)
        until(lambda: db.execute("SELECT 1 FROM pairing").fetchone())
        try:
            star.pair_star(root, str(authority.cert))
        finally:
            if not (root / "pairing.json").exists():
                with db:
                    db.execute("DELETE FROM pairing")
        future.result(timeout=5)
    config = json.loads((root / "pairing.json").read_text())
    context = ssl.create_default_context(cafile=config["ca"])
    client = star.WorkerClient(config["url"], context, config["token"])
    with pull_node(fleet) as worker:
        account = api.tasks.authenticate("Bearer " + fleet.client)
        task = api.tasks.submit(account["client_id"], {"prompt": "private HTTPS test"})
        update = {}
        for _ in range(8):
            reply = client.post("poll", {"inventory": star.worker_inventory(worker), **update, "wait": False})
            update = star.worker_update(worker, reply)
            time.sleep(0.1)
            result = api.tasks.detail(account["client_id"], task["uuid"], 0, True, False, False)
            if result["status"] == "completed":
                break
        assert result["output"]["text"] == "private HTTPS test"
        assert config["token"] not in caplog.text and "1234-5678" not in caplog.text


def test_pull_expiry_and_late_result(fleet):
    api = fleet.central()
    token = "e" * 64
    pair_test_worker(fleet, token)
    request(api, "POST", "/v1/worker/confirm", token, {"code": "11223344"})
    with pull_node(fleet) as worker:
        poll_worker(fleet, worker, token)
        path = fleet.submit()
        def receive():
            reply = poll_worker(fleet, worker, token)
            return reply if reply["command"] == "execute" else None
        accepted = star.worker_update(worker, until(receive))
        watch = poll_worker(fleet, worker, token, accepted)
        fleet.node("backup")
        with api.tasks.changed, api.tasks.db:
            api.tasks.db.execute("UPDATE assignments SET updated_at='2001-01-01T00:00:00+00:00'")
        api.tasks.wake.set()
        result = fleet.read(path, wait=5)
        assert result["output"]["served_by"]["star_id"] == "backup"
        late = star.worker_update(worker, watch)
        poll_worker(fleet, worker, token, late)
        assert fleet.read(path)["output"] == result["output"]


def test_keys_and_ownership(fleet):
    fleet.node()
    api = fleet.central(rate_limit=1)
    other = fleet.keys("create", "--name", "beta")
    assert len(fleet.keys("list")["clients"]) == 2
    for secret in ("admin", "internal", "invalid"):
        request(api, "POST", PROMPTS, secret, {"prompt": "hello"}, 401)
    request(api, "GET", "/v1/stars", fleet.client, expected=403)
    request(api, "POST", PROMPTS, fleet.client, {"messages": [], "prompt": "hello"}, 400)
    request(api, "POST", PROMPTS, fleet.client, {"prompt": "x", "target_star": "unknown"}, 422)
    path = fleet.submit()
    request(api, "POST", PROMPTS, fleet.client, {"prompt": "too soon"}, 429)
    request(api, "GET", path, other["api_key"], expected=404)
    request(api, "DELETE", path, other["api_key"], expected=404)
    assert request(api, "GET", PROMPTS, other["api_key"])["items"] == []
    assert request(api, "GET", path, "admin")["prompt"] == "hello"
    subprocess.run([sys.executable, polaris.__file__, "--registry", str(fleet.registry),
                    "keys", "revoke", other["client_id"]], check=True)
    request(api, "GET", PROMPTS, other["api_key"], expected=401)
    assert fleet.read(path, 5)["status"] == "completed"


def test_upgrade_existing_client_and_retained_usage(fleet):
    fleet.node()
    api = fleet.central()
    path = fleet.submit()
    assert fleet.read(path, 5)["status"] == "completed"
    fleet.stop(api)
    # Recreate the previous three-column client table with the actual key hash.
    db = sqlite3.connect(fleet.path / "polaris.db")
    db.executescript("""
        ALTER TABLE clients RENAME TO previous;
        CREATE TABLE clients (client_id TEXT PRIMARY KEY, name TEXT NOT NULL, digest TEXT UNIQUE NOT NULL);
        INSERT INTO clients SELECT client_id,name,digest FROM previous;
        DROP TABLE previous;
    """)
    db.close()
    fleet.central()
    user = fleet.cli("users", "list")["users"][0]
    assert user["requests_used"] == 1 and user["role"] == "user"
    assert user["client_id"] == fleet.read(path)["client_id"]
    assert fleet.cli("users", "show", user["client_id"]) == user


def test_user_cli_and_access_window(fleet):
    fleet.node()
    api = fleet.central()
    user = fleet.cli("users", "create", "--name", "timed", "--role", "admin",
                     "--valid-from", "2099-01-01T10:00:00+02:00", "--requests", "3")
    uid, key = user["client_id"], user["api_key"]
    assert user["valid_from"] == "2099-01-01T08:00:00.000000+00:00"
    assert request(api, "GET", "/v1/stats", key, expected=403)["error"] == "access_not_started"
    updated = fleet.cli("users", "update", uid, "--name", "new", "--valid-from", "none",
                        "--valid-until", "2000-01-01T00:00:00Z")
    assert updated["role"] == "admin" and updated["requests_remaining"] == 3
    assert request(api, "GET", PROMPTS, key, expected=403)["error"] == "access_expired"
    fleet.cli("users", "update", uid, "--valid-until", "none", "--requests", "unlimited")
    assert request(api, "GET", "/v1/stats", key)["totals"]["requests"] == 0
    assert request(api, "GET", "/v1/stars", key)["stars"][0]["star_id"] == "first"
    fleet.cli("users", "update", uid, "--role", "user")
    request(api, "GET", "/v1/stats", key, expected=403)
    fleet.cli("users", "delete", uid)
    request(api, "GET", PROMPTS, key, expected=401)


def test_user_administration_and_quota_race(fleet):
    fleet.node()
    api = fleet.central()
    admin = fleet.cli("users", "create", "--name", "operator", "--role", "admin")["api_key"]
    for path in ("/v1/users", "/v1/stats", "/v1/stars"):
        request(api, "GET", path, "internal", expected=401)
        request(api, "GET", path, fleet.client, expected=403)
    request(api, "POST", "/v1/users", fleet.client, {"name": "new"}, 403)
    created = request(api, "POST", "/v1/users", admin, {"name": "limited", "request_limit": 1}, 201)
    path, key = "/v1/users/" + created["client_id"], created["api_key"]
    request(api, "PATCH", path, key, {"role": "admin"}, 403)
    request(api, "DELETE", path, key, expected=403)
    for invalid in ({"role": "root"}, {"request_limit": -1}, {"request_limit": True},
                    {"requests_used": 0}, {"valid_from": "2026-01-01T00:00:00"},
                    {"valid_from": "2026-01-02T00:00:00Z", "valid_until": "2026-01-01T00:00:00Z"}):
        request(api, "PATCH", path, admin, invalid, 400)
    request(api, "POST", PROMPTS, key, {"prompt": ""}, 400)
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(lambda _: request(api, "POST", PROMPTS, key, {"prompt": "go"}, None), range(4)))
    assert Counter(r.get("error", "accepted") for r in results) == {"accepted": 1, "request_limit_exceeded": 3}
    uid = next(r["uuid"] for r in results if "uuid" in r)
    task_path = PROMPTS + "/" + uid
    assert request(api, "GET", task_path + "?wait=5", key)["status"] == "completed"
    assert request(api, "GET", task_path, admin)["client_id"] == created["client_id"]
    request(api, "DELETE", task_path + "?purge=true", key)
    assert request(api, "GET", path, admin)["requests_remaining"] == 0
    request(api, "POST", PROMPTS, key, {"prompt": "go"}, 429)
    changed = request(api, "PATCH", path, admin, {"request_limit": 2})
    assert changed["requests_remaining"] == 1
    listing = json.dumps(request(api, "GET", "/v1/users", "admin"))
    assert key not in listing and "digest" not in listing and "api_key" not in listing
    request(api, "POST", PROMPTS, key, {"prompt": "again"}, 202)
    request(api, "DELETE", path, admin)
    request(api, "GET", PROMPTS, key, expected=401)
    report = request(api, "GET", "/v1/stats", admin)
    assert report["users"][0]["client_id"] == created["client_id"]
    assert report["users"][0]["name"] is None


def test_admin_star_configuration(fleet):
    node = fleet.node()
    api = fleet.central()
    admin = fleet.cli("users", "create", "--name", "fleet-manager", "--role", "admin")["api_key"]
    path = "/v1/stars/extra"
    config = {"ip": HOST, "port": node.server_port, "scheme": "http"}
    request(api, "PUT", path, fleet.client, config, 403)
    request(api, "PUT", path, admin, dict(config, ip="192.0.2.1"), 400)
    assert request(api, "PUT", path, admin, config) == {"star_id": "extra", **config}
    assert len(request(api, "GET", "/v1/stars", admin)["stars"]) == 2
    request(api, "DELETE", path, fleet.client, expected=403)
    request(api, "DELETE", path, admin)
    request(api, "DELETE", path, admin, expected=404)
    assert len(fleet.cli("stars", "list")["stars"]) == 1



def test_star_idempotency_capacity_and_cancellation(fleet):
    node = fleet.node(delay=5)
    payload = {"task_id": str(uuid4()), "service": "mock", "prompt": "Hello"}
    with ThreadPoolExecutor(4) as pool:
        ids = list(pool.map(lambda _: request(node, "POST", JOBS, "internal", payload, 202)["job_id"], range(4)))
    assert len(set(ids)) == 1 and ids[0] != payload["task_id"]
    request(node, "POST", JOBS, "internal", dict(payload, task_id=str(uuid4())), 409)
    path = JOBS + "/" + ids[0]
    assert request(node, "GET", path, "internal")["uuid"] == payload["task_id"]
    assert request(node, "DELETE", path, "internal")["status"] == "cancelled"
    assert request(node, "POST", JOBS, "internal", payload, 202)["status"] == "cancelled"
    assert len(request(node, "GET", JOBS, "internal")["items"]) == 1


def test_queue_expiry_and_no_head_of_line_blocking(fleet):
    first = fleet.node(delay=None)
    fleet.node("second")
    api = fleet.central(queue_timeout=2, max_queue=1)
    blocked = fleet.submit(target_star="first")
    request(api, "POST", PROMPTS, fleet.client, {"prompt": "extra"}, 429)
    assert fleet.read(blocked, 5)["status"] == "expired"
    api.tasks.max_queue = 10
    blocked = fleet.submit(target_star="first", priority=9)
    ready = fleet.submit("answer", type="vision")
    assert fleet.read(ready, 5)["star_id"] == "second"
    assert request(api, "DELETE", blocked, fleet.client)["status"] == "cancelled"
    request(api, "DELETE", blocked, fleet.client, expected=409)
    assert request(first, "GET", JOBS, "internal")["items"] == []


def test_polaris_restart_and_result_retention(fleet):
    node = fleet.node(delay=0.5)
    api = fleet.central()
    path = fleet.submit("caffè", type="llm", service="mock")
    until(lambda: fleet.read(path)["status"] == "running")
    before = fleet.read(path)
    fleet.stop(api)
    fleet.central()
    result = fleet.read(path, 5)
    assert result["job_id"] == before["job_id"] and result["attempts"] == 1
    assert result["status"] == "completed" and result["output"]["text"] == "caffè"
    assert result["created_at"] <= result["datetime_start"] <= result["datetime_end"]
    assert result["prompt"] == "caffè" and result["type"] == "llm"
    job = JOBS + "/" + result["job_id"]
    until(lambda: request(node, "GET", job, "internal")["output"] is None)
    fleet.stop(node)
    assert fleet.read(path) == result


def test_receipt_requires_matching_ids_and_completed_job(fleet):
    node = fleet.node(delay=0.5)
    task = {"task_id": str(uuid4()), "prompt": "private text 12984", "service": "mock"}
    ack = request(node, "POST", JOBS, "internal", task, 202)
    path = JOBS + "/" + ack["job_id"]
    receipt = {"task_id": task["task_id"]}
    request(node, "POST", path + "/ack", "internal", receipt, 409)
    until(lambda: request(node, "GET", path, "internal")["status"] == "completed")
    request(node, "POST", path + "/ack", "other", receipt, 401)
    request(node, "POST", path + "/ack", "internal", {"task_id": str(uuid4())}, 409)
    assert request(node, "GET", path, "internal")["output"]["text"] == task["prompt"]
    for _ in range(2):
        assert request(node, "POST", path + "/ack", "internal", receipt)["status"] == "purged"
    assert request(node, "POST", JOBS, "internal", task, 202)["job_id"] == ack["job_id"]
    assert request(node, "GET", path, "internal")["output"] is None
    with node.jobs.lock:
        assert node.jobs.db.execute("PRAGMA secure_delete").fetchone()[0] == 1
        for file in fleet.path.glob("first.db*"):
            assert task["prompt"].encode() not in file.read_bytes()


def test_legacy_receipt_survives_client_purge_and_restart(fleet, monkeypatch):
    node = fleet.node()
    api = fleet.central()
    original = fleet.probe.request

    def offline(node, method, path, payload=None):
        if path.endswith("/ack"):
            raise TimeoutError
        return original(node, method, path, payload)

    monkeypatch.setattr(fleet.probe, "request", offline)
    path = fleet.submit()
    result = fleet.read(path, wait=5)
    assert result["status"] == "completed"
    job = JOBS + "/" + result["job_id"]
    assert request(node, "GET", job, "internal")["output"]
    request(api, "DELETE", path + "?purge=true", fleet.client)
    fleet.stop(api)
    monkeypatch.setattr(fleet.probe, "request", original)
    api = fleet.central()
    until(lambda: not request(node, "GET", job, "internal")["output"])
    assert "confidential" in request(api, "GET", "/v1/privacy", "")["notice"]


def test_lost_ack_and_full_node(fleet, monkeypatch):
    first = fleet.node()
    second = fleet.node("second")
    original = fleet.probe.request
    accepted = []

    def unreliable(node, method, path, payload=None):
        if method == "POST" and path == JOBS and node.star_id == "first":
            return 409, {"error": "no_free_slots"}
        status, reply = original(node, method, path, payload)
        if method == "POST" and path == JOBS:
            accepted.append(reply["job_id"])
            if len(accepted) == 1:
                raise TimeoutError
        return status, reply

    monkeypatch.setattr(fleet.probe, "request", unreliable)
    fleet.central()
    result = fleet.read(fleet.submit(), 5)
    assert result["status"] == "completed" and result["attempts"] == 1
    assert accepted == [result["job_id"], result["job_id"]]
    assert not request(first, "GET", JOBS, "internal")["items"]
    assert len(request(second, "GET", JOBS, "internal")["items"]) == 1


def test_running_cancellation_and_timeout(fleet):
    node = fleet.node(delay=4)
    api = fleet.central()
    path = fleet.submit()
    until(lambda: fleet.read(path)["status"] == "running")
    job = JOBS + "/" + fleet.read(path)["job_id"]
    request(api, "DELETE", path, fleet.client)
    until(lambda: request(node, "GET", job, "internal")["status"] == "cancelled")
    result = fleet.read(fleet.submit(timeout_s=1), 5)
    assert result["status"] == "failed" and result["error"]["code"] == "timeout"
    assert fleet.read(path)["status"] == "cancelled"


def test_lost_star_and_restart(fleet):
    first = fleet.node(delay=5)
    fleet.node("second")
    fleet.central()
    path = fleet.submit()
    until(lambda: fleet.read(path)["status"] == "running")
    job = fleet.read(path)["job_id"]
    fleet.stop(first)
    result = fleet.read(path, 8)
    assert result["status"] == "completed" and result["attempts"] == 2
    assert result["star_id"] == "second" and result["job_id"] != job
    restarted = fleet.node()
    assert request(restarted, "GET", JOBS + "/" + job, "internal")["error"]["code"] == "star_restarted"


def test_flood_limits_and_priority(fleet):
    fleet.node(delay=None)
    api = fleet.central()
    queue = api.tasks
    user = queue.authenticate("Bearer " + fleet.client)["client_id"]

    def attempt(_):
        try:
            queue.submit(user, {"prompt": "burst", "priority": 9})
            return "accepted"
        except polaris.ApiError as exc:
            assert exc.status == 429
            return exc.code

    with ThreadPoolExecutor(max_workers=8) as pool:
        assert Counter(pool.map(attempt, range(1000))) == {"accepted": 10, "user_queue_limit_exceeded": 990}
    with queue.changed:
        assert queue.db.execute("SELECT max(priority) FROM tasks").fetchone()[0] == 5
        assert polaris.get_user(queue.db, user)["requests_used"] == 10
    other = fleet.cli("users", "create", "--profile", "guest", "--name", "second", "--role", "admin")
    assert other["max_priority"] == 3 and other["max_running"] == 1
    request(api, "POST", PROMPTS, other["api_key"], {"prompt": "my turn"}, 202)
    fleet.cli("organizations", "set", "default", "--max-pending", "11")
    assert request(api, "POST", PROMPTS, other["api_key"], {"prompt": "blocked"}, 429) == {
        "error": "organization_queue_limit_exceeded"}
    request(api, "GET", "/v1/organizations", fleet.client, expected=403)
    assert request(api, "GET", "/v1/organizations", "admin")["organizations"][0]["max_pending"] == 11


def test_purge_does_not_reset_rate_window(fleet):
    fleet.node(delay=None)
    api = fleet.central(rate_limit=1)
    path = fleet.submit()
    request(api, "DELETE", path, fleet.client)
    request(api, "DELETE", path + "?purge=true", fleet.client)
    assert request(api, "POST", PROMPTS, fleet.client, {"prompt": "another"}, 429)["error"] == "rate_limit_exceeded"


def test_owner_first_and_compute_receipts(fleet):
    fleet.node("spark", delay=.25)
    fleet.cli("organizations", "set", "partner")
    guest = fleet.cli("users", "create", "--name", "partner", "--org-id", "partner")
    fleet.cli("organizations", "assign", "spark", "default", "--rate-milli", "1500")
    api = fleet.central()
    def borrow():
        task = request(api, "POST", PROMPTS, guest["api_key"], {"prompt": "guest", "priority": 9}, 202)
        return PROMPTS + "/" + task["uuid"]

    first = borrow()
    time.sleep(.15)
    assert fleet.read(fleet.submit("owner"), 4)["status"] == "completed"
    assert request(api, "GET", first, guest["api_key"])["status"] == "queued"
    fleet.cli("organizations", "set", "default", "--sharing", "idle", "--idle-seconds", "0",
              "--max-external-seconds", "9")
    until(lambda: request(api, "GET", first, guest["api_key"])["status"] == "running")
    second = borrow()
    owner = fleet.submit("next", priority=0)
    done = request(api, "GET", first + "?wait=4", guest["api_key"])
    own = fleet.read(owner, 4)
    last = request(api, "GET", second + "?wait=4", guest["api_key"])
    assert done["datetime_end"] <= own["datetime_start"] <= own["datetime_end"] <= last["datetime_start"]
    report = request(api, "GET", "/v1/compute", "admin")
    assert report["mode"] == "simulation"
    balances = {r["org_id"]: r["balance_cc"] for r in report["accounts"]}
    assert balances["default"] == -balances["partner"] > 0
    assert report["benchmarks"][0]["samples"] == 4
    with api.tasks.changed, api.tasks.db as db:
        row = db.execute("SELECT * FROM tasks WHERE uuid=?", (done["uuid"],)).fetchone()
        assert row["budget_s"] == 9
        polaris.record_usage(db, row["uuid"], "completed", row["output"], row["datetime_end"])
        assert polaris.compute_report(db) == report


def test_daily_budget_anomalies_and_donations(fleet):
    fleet.node(delay=None)
    user = fleet.cli("users", "create", "--name", "metered", "--daily-seconds", "1")
    q = fleet.central().tasks
    with q.changed:
        polaris.configure_org(q.db, "provider", {"sharing": "donation"})
        for donated, reported in [(1, 200), (0, 100000000)]:
            tid = q.submit(user["client_id"], {"prompt": "private"})["uuid"]
            with q.db:
                q.db.execute("""UPDATE tasks SET dispatched_at='2000-01-01T00:00:00+00:00',
                    star_id='first',provider_org='provider',budget_s=1,donated=? WHERE uuid=?""", (donated, tid))
                q.finish(tid, "completed", output=json.dumps({"timing": {"inference_ms": reported}}))
            q.detail(user["client_id"], tid, 0, False, True, True)
        with pytest.raises(polaris.ApiError, match="daily_compute_limit_exceeded"):
            q.submit(user["client_id"], {"prompt": "extra"})
        report = polaris.compute_report(q.db)
        assert all(r["balance_cc"] == 0 for r in report["accounts"])
        assert report["accounts"][1]["provided_ms"] == 200
        assert report["benchmarks"][0]["anomalies"] == 1
        assert "private" not in json.dumps(report)



def test_reserved_capacity_and_weighted_order(fleet):
    api = fleet.central()
    q = api.tasks
    with q.changed:
        polaris.configure_org(q.db, "sparks", {"sharing": "reserved", "reserved_stars": 2, "idle_seconds": 60})
        polaris.configure_org(q.db, "asus", {"sharing": "idle", "max_borrowed_stars": 3})
        nodes = [polaris.Star(str(i), HOST, 8000 + i, "http") for i in range(4)]
        for node in nodes:
            polaris.update_registry(fleet.registry, node.star_id, node)
            polaris.set_owner(q.db, fleet.registry, node.star_id, "asus" if node == nodes[-1] else "sparks", 1000, False)
        q.snapshot = {node: {"slots_total": 1, "status": "ready"} for node in nodes}
        row = dict(org_id="asus", client_id="a", weight=2, type="llm", max_running=4, daily_seconds=0,
                   model=None, target_star=None, timeout_s=600, priority=5, max_priority=5,
                   uuid="one", created_at=polaris.utc_now())
        assert polaris.FairRound(q).placement(row, "0") is None
        q.idle_since = {node.star_id: time.monotonic() - 61 for node in nodes}
        state = polaris.FairRound(q)
        assert state.placement(row, "0") == (120, 5000, 1000)
        assert state.placement({**row, "type": "video"}, "1") is None
        state.reserve(row, "0", "sparks", 5000, 1000, 120)
        assert state.placement(row, "1") is None
        assert state.placement(row, "3") == (600, 5000, 1000)
        assert state.placement({**row, "max_running": 1}, "3") is None
        assert state.placement({**row, "daily_seconds": 60}, "3") is None
        assert state.order({**row, "client_id": "b", "priority": 0}) < state.order(row)
        state.charge("asus", "b", "llm", 6000)
        assert state.order({**row, "client_id": "b", "weight": 4}) < state.order(row)
        assert state.order({**row, "type": "video"}) < state.order(row)
        assert state.order({**row, "priority": 0, "created_at": "2020-01-01T00:00:00+00:00"}) < state.order(row)
        polaris.set_owner(q.db, fleet.registry, "3", "asus", 1000, True)
        assert polaris.FairRound(q).placement({**row, "org_id": "sparks"}, "3") is None


def test_hundred_tasks(fleet, monkeypatch):
    fleet.cli("users", "update", fleet.keys("list")["clients"][0]["client_id"], "--profile", "professional")
    nodes = [fleet.node(str(i), delay=0.15, slots=2) for i in range(3)]
    # Measure slot usage at the worker. Delivery removes per-job start times.
    timings = {node: [] for node in nodes}
    original = star.Jobs.generate

    def observe(jobs, *args):
        started = time.monotonic()
        try:
            return original(jobs, *args)
        finally:
            timings[jobs.server].append((started, time.monotonic()))

    monkeypatch.setattr(star.Jobs, "generate", observe)
    api = fleet.central(rate_limit=100)
    assert request(api, "GET", "/v1/health", "")["status"] == "ok"
    assert all(request(node, "GET", "/v1/health", "")["status"] == "ok" for node in nodes)
    paths = [fleet.submit(str(i)) for i in range(100)]
    results = [fleet.read(path, 10) for path in paths]
    assert all(r["status"] == "completed" for r in results)
    assert [r["output"]["text"] for r in results] == list(map(str, range(100)))
    counts = Counter(r["star_id"] for r in results)
    assert len(counts) == 3 and min(counts.values()) >= 20
    events = []
    for item in results:
        events.extend([(item["datetime_start"], 1), (item["datetime_end"], -1)])
    running = peak = 0
    for _, delta in sorted(events):
        running += delta
        peak = max(peak, running)
    assert peak <= 6
    items = request(api, "GET", PROMPTS + "?limit=100", fleet.client)["items"]
    assert len(items) == 100 and "prompt" not in items[0]
    for i, node in enumerate(nodes):
        rows = timings[node]
        assert len(rows) == counts[str(i)]
        changes = [(start, 1) for start, _ in rows] + [(end, -1) for _, end in rows]
        running = 0
        for _, delta in sorted(changes):
            running += delta
            assert running <= 2


def test_gpu_telemetry_with_unavailable_memory(monkeypatch):
    resources = star.Resources()
    resources.nvidia_smi = "nvidia-smi"
    output = "0, 77, [N/A], [N/A], 67\n1, 23, 100, 500, 33\n"
    monkeypatch.setattr(subprocess, "run", lambda *args, **kwargs: subprocess.CompletedProcess([], 0, output))
    devices = [gpu for gpu in resources.gpu_sample() if gpu["vendor"] == "nvidia"]
    assert devices[0]["busy_percent"] == 77 and devices[0]["memory_total_bytes"] is None
    assert devices[1]["memory_used_bytes"] == 100 * 1024**2 and devices[1]["temperature_c"] == 33


def test_ollama_preload_and_native_confirmation(fleet, monkeypatch):
    node = fleet.node(delay=None)
    node.probe_interval = 0.01
    node.backends["ollama"] = star.Backend("http", HOST, 11434, None)
    engines = node.engines
    profile = star.Profile("ollama", "local:1", "ollama.service", ("llm",))
    engines.profiles["ollama", profile.model] = profile
    calls = []

    def native(self, path, timeout, tls, data=None):
        calls.append((path, data))
        if path == "/api/tags":
            return {"models": [{"name": "local:1"}]}
        if path == "/api/ps":
            return {"models": [{"name": "local:1"}] if any(p == "/api/generate" for p, _ in calls) else []}
        if path == "/api/generate":
            assert data == {"model": "local:1", "stream": False, "keep_alive": -1}
            return {"done": True}
        assert path == "/api/show"
        return {"capabilities": ["completion"]}

    monkeypatch.setattr(star.Backend, "json_call", native)
    monkeypatch.setattr(engines, "start_profile", lambda _: None)
    with ThreadPoolExecutor(1) as pool:
        engines.refresh(pool)
        assert not node.ready_backends
        engines.request({"service": "ollama", "model": "local:1"})
        engines.switch(profile, pool, Event())
    assert engines.activation["status"] == "ready"
    assert node.ready_backends[0].models == ("local:1",)



def test_resource_routing_and_active_job_inventory(fleet):
    hot = fleet.node("hot", delay=0.5)
    cold = fleet.node("cold", delay=0.5)
    hot.engines.load = {"cpu_percent": 96, "ram_percent": 89, "temperatures_c": {"cpu": 87}}
    cold.engines.load = {"cpu_percent": 15, "ram_percent": 24, "temperatures_c": {"cpu": 45}}
    api = fleet.central()
    path = fleet.submit()
    until(lambda: fleet.read(path)["status"] == "running")
    probe = request(api, "GET", "/v1/stars?probe=true", "admin")["stars"][1]["probe"]
    assert probe["load"] == cold.engines.load
    assert probe["jobs"][0]["task_id"] == path.split("/")[-1]
    assert "prompt" not in probe["jobs"][0]
    assert fleet.read(path, 5)["star_id"] == "cold"


def test_engine_catalog_and_control_guards(fleet, monkeypatch):
    node = fleet.node(delay=None)
    manager = node.engines
    replies = {
        "/api/tags": {"models": [{"name": "local:1"}, {"name": "local:2"}]},
        "/api/ps": {"models": [{"name": "local:1"}]},
        "/api/show": {"capabilities": ["completion", "vision"]},
        "/v1/models": {"data": [{"owned_by": "unsloth-studio", "id": "vl", "loaded": False}]},
    }
    monkeypatch.setattr(manager, "fetch", lambda service, path, data=None: replies[path])
    models = manager.discover("ollama")["models"]
    assert models[0]["ready"] and "vision" in models[0]["types"] and not models[1]["ready"]
    assert not manager.discover("unsloth")["models"][0]["loaded"]
    profile = star.Profile("unsloth", "vl", "vision.service", ("vision",))
    manager.profiles["unsloth", "vl"] = profile
    manager.services = {"unsloth": manager.discover("unsloth")}
    api = fleet.central()
    path = "/v1/stars/first/activate"
    target = {"service": "unsloth", "model": "vl"}
    request(api, "POST", path, fleet.client, target, 403)
    request(api, "POST", path, "admin", dict(target, unit="something.service"), 400)
    request(api, "POST", path, "admin", dict(target, model="unknown"), 422)
    node.jobs.busy = 1
    request(api, "POST", path, "admin", target, 409)
    node.jobs.busy = 0
    assert request(api, "POST", path, "admin", target, 202)["status"] == "loading"
    assert request(api, "POST", path, "admin", target, 202)["status"] == "loading"
    assert request(node, "GET", "/v1/status", "internal", expected=503)["state"] == "switching"
    request(node, "POST", JOBS, "internal", {**target, "task_id": str(uuid4()), "prompt": "go"}, 409)
    calls = []

    def stuck(action, unit):
        calls.append(action)
        return "loaded" if action == "LoadState" else "active"

    monkeypatch.setattr(manager, "systemctl", stuck)
    node.backends["unsloth"] = star.Backend("http", HOST, 8888, None)
    with ThreadPoolExecutor(1) as pool:
        manager.switch(profile, pool, Event())
    assert "start" not in calls
    assert manager.activation["error"] == "engine_not_stopped"
    request(api, "POST", path, "admin", target, 409)


def test_mixed_queue_with_model_switches(fleet, monkeypatch):
    fleet.cli("users", "update", fleet.keys("list")["clients"][0]["client_id"], "--profile", "premium")
    workflow = {"1": {"inputs": {"text": "template"}}, "2": {"inputs": {"unet_name": "video.safetensors"}}}
    (fleet.path / "video.json").write_text(json.dumps(workflow))
    config = fleet.path / "engines.json"
    config.write_text(json.dumps({"profiles": [
        {"service": "ds4", "model": "flash", "unit": "ds4.service"},
        {"service": "unsloth", "model": "vl", "unit": "unsloth.service", "types": ["vision"]},
        {"service": "comfy", "model": "video.safetensors", "unit": "comfy.service", "types": ["video"],
         "folder": "diffusion_models", "workflow": "video.json", "prompt_node": "1"},
    ]}))
    profiles = star.load_profiles(config)
    transitions, generated, premature = [], [], []

    class ChatHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            generated.append(data["model"])
            time.sleep(0.06)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"choices":[{"message":{"content":"done"}}]}')

    chat = fleet.start(ThreadingHTTPServer((HOST, 0), ChatHandler))
    stop = Event()
    monitors = []

    def setup(name):
        node = fleet.node(name, delay=None)
        node.backends = {k: star.Backend("http", HOST, chat.server_port, None)
                         for k in ("ds4", "unsloth", "comfy")}
        node.probe_interval = 0.04
        manager = node.engines
        manager.profiles = profiles
        current = "ds4"
        ready_at = 0.0

        def control(action, unit):
            nonlocal current, ready_at
            service = unit.removesuffix(".service")
            if action == "LoadState":
                return "loaded"
            if action == "ActiveState":
                return "active" if service == current else "inactive"
            if action == "stop":
                assert not node.jobs.busy
                current = None
            if action == "start":
                assert current is None
                transitions.append((name, service))
                current = service
                ready_at = time.monotonic() + 0.2
            return ""

        def catalog(service, path, data=None):
            if current != service:
                raise ConnectionRefusedError
            if service == "ds4":
                return {"data": [{"id": "flash", "owned_by": "ds4.c"}]}
            if service == "unsloth":
                return {"data": [{"id": "vl", "owned_by": "unsloth-studio",
                                  "loaded": time.monotonic() >= ready_at}]}
            if path == "/prompt":
                return {"exec_info": {"queue_remaining": 0}}
            if path == "/models":
                return ["diffusion_models"]
            return ["video.safetensors"] if time.monotonic() >= ready_at else []

        def observed(active, model, data, event):
            if current != active.service or time.monotonic() < ready_at:
                premature.append(model)
            return generate(active, model, data, event)

        generate = node.jobs.generate
        monkeypatch.setattr(node.jobs, "generate", observed)
        monkeypatch.setattr(manager, "systemctl", control)
        monkeypatch.setattr(manager, "check_ports", lambda: None)
        monkeypatch.setattr(manager, "fetch", catalog)
        monitor = Thread(target=node.monitor_backends, args=(stop,), daemon=True)
        monitors.append(monitor)
        monitor.start()
        until(lambda: node.ready_backends)
        return node

    def comfy_call(self, path, timeout, tls, data=None):
        if path == "/prompt":
            assert data["prompt"]["1"]["inputs"]["text"] == "a sunset"
            return {"prompt_id": "video-job"}
        assert path == "/history/video-job"
        return {"video-job": {"status": {"completed": True}, "outputs": {"3": {"filename": "sunset.mp4"}}}}

    monkeypatch.setattr(star.Backend, "json_call", comfy_call)
    try:
        nodes = [setup(str(i)) for i in range(3)]
        api = fleet.central()
        until(lambda: len(api.tasks.snapshot) == 3)
        paths = [fleet.submit(str(i)) for i in range(10)]
        paths += [fleet.submit("read", type="vision", service="unsloth", model="vl") for _ in range(2)]
        paths.append(fleet.submit("a sunset", type="video"))
        results = [fleet.read(path, 8) for path in paths]
        assert all(r["status"] == "completed" for r in results)
        assert Counter(generated) == {"flash": 10, "vl": 2}
        assert results[-1]["output"]["outputs"]["3"]["filename"] == "sunset.mp4"
        assert not premature
        assert sorted(s for _, s in transitions) == ["comfy", "unsloth"]
        assert len({name for name, _ in transitions}) == 2
        assert all(node.jobs.busy == 0 for node in nodes)
    finally:
        stop.set()
        for monitor in monitors:
            monitor.join(timeout=3)



@pytest.mark.parametrize("service", ["ds4", "unsloth"])
def test_chat_and_usage(fleet, service):
    received = []

    class BackendHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            received.append((self.path, self.headers["Authorization"], payload))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps({
                "choices": [{"message": {"content": "56"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 2, "total_tokens": 12}
            }).encode())

    backend = fleet.start(ThreadingHTTPServer((HOST, 0), BackendHandler))
    node = fleet.node(delay=None)
    upstream = star.Backend("http", HOST, backend.server_port, "upstream")
    node.ready_backends = (star.ReadyBackend(service, upstream, ("model",)),)
    fleet.central()
    path = fleet.submit("7 * 8?", params={"temperature": 0.1})
    result = request(fleet.api, "GET", path + "?wait=5&include_raw=false", fleet.client)
    assert received == [("/v1/chat/completions", "Bearer upstream", {
        "messages": [{"role": "user", "content": "7 * 8?"}], "model": "model",
        "stream": False, "temperature": 0.1
    })]
    output = result["output"]
    assert output["text"] == "56" and output["usage"]["completion_tokens"] == 2
    assert "raw" not in output and "raw" in fleet.read(path)["output"]
    assert output["served_by"]["service"] == service
    stats = request(fleet.api, "GET", "/v1/stats", "admin")
    assert stats["totals"]["input_tokens"] == 10 and stats["totals"]["output_tokens"] == 2
    assert stats["totals"]["usage_reports"] == 1
    assert stats["users"][0]["name"] == "alpha" and stats["stars"][0]["star_id"] == "first"
    assert stats["types"][0]["avg_inference_ms"] >= 0
    assert "7 * 8?" not in json.dumps(stats)
    assert fleet.cli("stats", "--since", result["created_at"])["totals"] == stats["totals"]
    assert fleet.cli("stats", "--until", result["created_at"])["totals"]["requests"] == 0
