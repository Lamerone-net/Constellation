"""Opt-in real PostgreSQL replication tests. All clusters are temporary and loopback-only."""

import json
import hashlib
import http.client
import os
import secrets
import shutil
import socket
import ssl
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
from threading import Thread
from types import SimpleNamespace
from uuid import uuid4

import pytest

from src.polaris import polaris as p
from src.star import star as worker

pytestmark = pytest.mark.skipif(not os.environ.get("TEST_POSTGRES"), reason="requires PostgreSQL binaries")


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for(check, seconds=15):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if result := check():
            return result
        time.sleep(0.1)
    raise AssertionError("timed out waiting for PostgreSQL or scheduler")


@pytest.fixture(scope="module")
def cluster(tmp_path_factory):
    import psycopg
    root = tmp_path_factory.mktemp("replication")
    if os.name == "nt":
        binaries = Path(sys.executable).parents[1] / "Lib/site-packages/pgserver/pginstall/bin"
    else:
        binaries = Path(subprocess.check_output(["pg_config", "--bindir"], text=True).strip())
    ports = {"main": port(), "replica": port()}
    password = secrets.token_hex(24)
    pwd = root / "test-password"
    pwd.write_text(password + "\n")
    pwd.chmod(0o600)
    urls = {key: f"postgresql://postgres:{password}@127.0.0.1:{value}/postgres" for key, value in ports.items()}

    def run(program, *args):
        executable = shutil.which(program, path=str(binaries))
        assert executable
        subprocess.run([executable, *args], env={**os.environ, "PGPASSWORD": password},
                       check=True, timeout=40, stdout=subprocess.DEVNULL)

    active = set()

    def start(name):
        # Debian's default socket directory is writable only by the system PostgreSQL account.
        options = f"-p {ports[name]} -h 127.0.0.1"
        if os.name != "nt":
            options += f" -k '{root}'"
        logfile = root / (name + ".log")
        try:
            run("pg_ctl", "-D", root / name, "-o", options, "-l", logfile, "-w", "start")
        except subprocess.CalledProcessError:
            if logfile.exists():
                print(logfile.read_text(errors="replace")[-2000:].replace(password, "[redacted]"))
            raise
        active.add(name)

    def stop(name):
        run("pg_ctl", "-D", root / name, "-m", "fast", "-w", "stop")
        active.remove(name)

    run("initdb", "-D", root / "main", "-U", "postgres", "-A", "scram-sha-256",
        "--pwfile", pwd, "-E", "UTF8", "--no-locale")
    try:
        start("main")
        with psycopg.connect(urls["main"], autocommit=True) as conn:
            conn.execute("CREATE DATABASE localtest")
            conn.execute("CREATE DATABASE federationtest")
        run("pg_basebackup", "-h", "127.0.0.1", "-p", str(ports["main"]), "-U", "postgres",
            "-D", root / "replica", "-X", "stream", "-R", "-c", "fast")
        with (root / "replica/postgresql.auto.conf").open("a") as file:
            file.write(f"\nprimary_conninfo = 'host=127.0.0.1 port={ports['main']} user=postgres "
                       f"password={password} application_name=replica'\n")
        start("replica")
        with psycopg.connect(urls["main"], autocommit=True) as conn:
            conn.execute("ALTER SYSTEM SET synchronous_standby_names = 'ANY 1 (replica)'")
            conn.execute("SELECT pg_reload_conf()")
            wait_for(lambda: conn.execute("SELECT 1 FROM pg_stat_replication WHERE sync_state='quorum'").fetchone())
        yield SimpleNamespace(local=urls["main"].rsplit("/", 1)[0] + "/localtest",
                              federation=urls["main"].rsplit("/", 1)[0] + "/federationtest",
                              replica=urls["replica"].rsplit("/", 1)[0] + "/federationtest",
                              start=start, stop=stop)
    finally:
        for name in ("main", "replica"):
            if name in active:
                stop(name)


def test_sqlite_import_and_postgres_queue(cluster, tmp_path):
    path = tmp_path / "polaris.db"
    with closing(p.sqlite_database(path)) as old:
        user = p.save_user(old, {"name": "original"})
        old.execute("INSERT INTO workers(star_id, digest) VALUES('star-a', 'digest')")
        old.execute("""INSERT INTO tasks(uuid,client_id,type,status,created_at,prompt,metadata,params)
            VALUES('first',?,'llm','queued',?,'private','{}','{}')""", (user["client_id"], p.utc_now()))
        old.commit()
    result = p.migrate_database(tmp_path, cluster.local)
    assert Path(result["backup"]).is_file() and result["rows"]["tasks"] == 1
    with closing(p.open_database(path)) as db:
        assert db.execute("SELECT prompt FROM tasks").fetchone()[0] == "private"
        assert p.get_user(db, user["client_id"])["name"] == "original"
        assert p.statistics(db)["totals"]["requests"] == 1
        assert p.save_user(db, {"name": "other"})["name"] == "other"
        with db:
            db.execute("DELETE FROM tasks")
    queue = p.TaskQueue(tmp_path / "stars.json", None, 0.1, 180, 100, 2, 30, 60)
    try:
        client = queue.authenticate("Bearer " + user["api_key"])
        result = queue.submit(client["client_id"], {"prompt": "new prompt"}, "key1")
        assert queue.list_tasks(client["client_id"], {"full": "true"})["items"][0]["uuid"] == result["uuid"]
    finally:
        queue.close()


@contextmanager
def shared_queue(root):
    queue = p.TaskQueue(root / "stars.json", None, 0.1, 180, 100, 2, 30, 60, federated=True)
    try:
        yield queue
    finally:
        queue.close()


def test_federated_failover_and_isolation(cluster, tmp_path):
    import psycopg
    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()
    fid = p.register_member(a, cluster.federation, "https://a.example", name="test")
    invitation = p.federation_command(a, SimpleNamespace(action="pair"))["invitation"]
    assert p.register_member(b, cluster.federation, "https://b.example", invitation=invitation) == fid
    with closing(p.federation_db(a)) as db:
        user = p.save_user(db, {"name": "shared", "request_limit": 1})
        assert user["api_key"].startswith("fed.")
        with db:
            db.execute("INSERT INTO workers(star_id,digest) VALUES('test','token')")
        p.configure_org(db, "provider", {"sharing": "idle", "idle_seconds": 0})
        p.set_owner(db, a / "stars.json", "test", "provider", 1000, False)
    client = user["client_id"]
    payload = {"prompt": "shared test", "visibility": "federated"}
    state = {"inventory": {"status": "ready", "cleanup_ack": True, "slots_total": 1, "slots_busy": 0, "types": ["llm"],
                           "service": "mock", "models": ["mock"]}, "wait": False}
    with shared_queue(b) as second:
        wait_for(lambda: second.db.leader)
        with shared_queue(a) as first:
            first.exchange("token", state)
            with ThreadPoolExecutor(max_workers=2) as pool:
                submissions = list(pool.map(lambda q: q.submit(client, payload, "retry-key"), [first, second]))
            assert submissions[0]["uuid"] == submissions[1]["uuid"]
            task = submissions[0]["uuid"]
            with pytest.raises(p.ApiError, match="visibility_mismatch"):
                first.submit(client, {"prompt": "local secret"})
            with pytest.raises(p.ApiError, match="request_limit_exceeded"):
                first.submit(client, payload, "another")
            wait_for(lambda: first.exchange("token", state)["command"] == "execute")
            job = {"task_id": task, "job_id": str(uuid4()), "status": "accepted"}
            assert first.exchange("token", {**state, "reports": [job]})["watch"]
            assert second.detail(client, task, 0, True, False, False)["status"] == "dispatched"
    with shared_queue(a) as restarted:
        wait_for(lambda: restarted.db.leader)
        job.update(status="completed", output={"text": "answer", "usage": {"prompt_tokens": 2},
                                               "timing": {"inference_ms": 10}})
        assert restarted.exchange("token", {**state, "reports": [job]})["command"] == "purge"
        with closing(p.federation_db(b)) as reader:
            assert p.statistics(reader)["totals"]["input_tokens"] == 2
            assert p.compute_report(reader)["accounts"][1]["balance_cc"] > 0
            assert reader.execute("SELECT count(*) FROM admissions WHERE client_id=?", (client,)).fetchone()[0] == 1
        restarted.detail(client, task, 0, True, True, True)
    with psycopg.connect(cluster.replica) as replica:
        assert not replica.execute("SELECT 1 FROM tasks").fetchone()
        assert replica.execute("SELECT 1 FROM tombstones WHERE entity_id=%s", [task]).fetchone()
        assert replica.execute("SELECT 1 FROM event_log WHERE operation='DELETE'").fetchone()
    cluster.stop("replica")
    try:
        with pytest.raises(p.sqlite3.OperationalError, match="synchronous"):
            p.federation_db(a)
    finally:
        cluster.start("replica")
    # pg_ctl can return as soon as the standby accepts connections, before
    # the primary sees it streaming as a synchronous voter.
    with psycopg.connect(cluster.federation, autocommit=True) as primary:
        wait_for(lambda: primary.execute("""SELECT 1 FROM pg_stat_replication
            WHERE state='streaming' AND sync_state='quorum'""").fetchone())
    with closing(p.federation_db(a)) as resumed:
        assert resumed.execute("SELECT count(*) FROM members").fetchone()[0] == 2
        assert resumed.execute("SELECT count(*) FROM tombstones WHERE entity_id=?", (task,)).fetchone()[0] == 1
    with pytest.raises(ValueError, match="invalid or expired"):
        p.register_member(tmp_path, cluster.federation, "https://third.example", invitation=invitation)


@pytest.mark.skipif(not shutil.which("openssl"), reason="requires OpenSSL")
def test_https_backup_and_member_handoff(cluster, tmp_path):
    a, b = tmp_path / "first", tmp_path / "second"
    a.mkdir()
    b.mkdir()
    authority = p.CertificateAuthority(tmp_path)
    authority.setup_polaris("127.0.0.1")
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(tmp_path / "polaris.crt", tmp_path / "polaris.key")
    trust = ssl.create_default_context(cafile=authority.cert)
    pa, pb = port(), port()
    origins = [f"https://127.0.0.1:{pa}", f"https://127.0.0.1:{pb}"]
    import psycopg
    with psycopg.connect(cluster.local, autocommit=True) as conn:
        conn.execute("CREATE DATABASE httpfed")
    dsn = cluster.federation.rsplit("/", 1)[0] + "/httpfed"
    fid = p.register_member(a, dsn, origins[0], name="https")
    invite = p.federation_command(a, SimpleNamespace(action="pair"))["invitation"]
    p.register_member(b, dsn, origins[1], invitation=invite)
    token = secrets.token_hex(32)
    with closing(p.federation_db(a)) as db:
        key = p.save_user(db, {"name": "client"})["api_key"]
        with db:
            db.execute("INSERT INTO workers(star_id,digest) VALUES('remote',?)",
                       (hashlib.sha256(token.encode()).hexdigest(),))

    def serve(root, listener):
        server = p.PolarisServer(("127.0.0.1", listener), root / "stars.json", "admin", None, tls, None, None)
        Thread(target=server.serve_forever, args=(0.02,), daemon=True).start()
        return server

    first = serve(a, pa)
    second = serve(b, pb)
    client = worker.WorkerClient(origins[0], trust, token, federated=True, federation_id=fid, origins=origins)
    update = {"inventory": {"status": "ready", "slots_total": 1, "slots_busy": 0, "types": ["llm"],
                            "service": "mock", "models": ["mock"], "cleanup_ack": True}, "wait": False}
    try:
        wait_for(lambda: first.shared and second.shared)
        assert client.post("poll", update)["command"] == "idle"
        request = {"prompt": "private text", "visibility": "federated"}
        task = p.federated_request(origins, key, payload=request, request_key="one", tls=trust)
        p.update_registry(b / "stars.json", "local-only", p.Star("local-only", "127.0.0.1", 8450, "http"))
        for gateway, listener in ((first, pa), (second, pb)):
            with closing(http.client.HTTPSConnection("127.0.0.1", listener, context=trust, timeout=10)) as conn:
                conn.request("GET", "/v1/public/status")
                with conn.getresponse() as response:
                    assert response.status == 200
                    raw = response.read().decode()
            for secret in (fid, key, token, "remote", "local-only", "127.0.0.1", "private text", task["uuid"]):
                assert secret not in raw
            public = json.loads(raw)
            assert public["scope"] == "federation" and len(public["stars"]) == 1
            assert len(public["polaris"]) == 2 and sum(g["current"] for g in public["polaris"]) == 1
            assert sum(g["queued"] + g["active"] for g in public["polaris"]) == 1
            assert next(g for g in public["polaris"] if g["current"])["queued"] == int(gateway is first)
        first.shutdown()
        first.server_close()
        first = None
        with pytest.raises(OSError):
            client.post("poll", update)
        received = wait_for(lambda: client.post("poll", update).get("job"))
        assert received["task_id"] == task["uuid"]
        replay = p.federated_request(origins, key, payload=request, request_key="one", tls=trust)
        assert replay["uuid"] == task["uuid"]
        assert p.federated_request(origins, key, task_id=task["uuid"], tls=trust)["input"] == {"prompt": "private text"}
        assert "private text" not in json.dumps(p.federation_command(b, SimpleNamespace(action="events", after=0)),
                                                 default=str)
        assert set(second.tasks.nodes()) == {"local-only"}
    finally:
        for server in (first, second):
            if server:
                server.shutdown()
                server.server_close()
