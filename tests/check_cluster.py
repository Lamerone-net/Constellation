"""Exercise the isolated HA rehearsal on an ephemeral GitHub Actions runner."""

import os
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.polaris import polaris  # noqa: E402


def find_primary(ports, count):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        for port in ports:
            try:
                with psycopg.connect(host="127.0.0.1", port=port, dbname="postgres", user="postgres",
                                     password=os.environ["PATRONI_SUPERUSER_PASSWORD"], connect_timeout=2,
                                     target_session_attrs="read-write") as conn:
                    ready = conn.execute("""SELECT count(*), count(*) FILTER(WHERE sync_state IN ('sync','quorum'))
                        FROM pg_stat_replication WHERE state='streaming'""").fetchone()
                    if ready[0] >= count and ready[1] >= 1:
                        return port
            except psycopg.Error:
                pass
        time.sleep(2)
    raise RuntimeError("no healthy synchronous PostgreSQL primary")


def check():
    if os.getenv("GITHUB_ACTIONS") != "true":
        raise RuntimeError("run this disruptive test on an ephemeral Actions runner only")
    ports = [55431, 55432, 55433]
    primary = find_primary(ports, 2)
    service = f"pg{primary - 55430}"
    dsn = psycopg.conninfo.make_conninfo(host="127.0.0.1,127.0.0.1,127.0.0.1", port="55431,55432,55433",
                                        user="postgres", dbname="postgres",
                                        password=os.environ["PATRONI_SUPERUSER_PASSWORD"])
    with TemporaryDirectory() as directory:
        root = Path(directory)
        fid = polaris.register_member(root, dsn, "https://first.example", name="rehearsal")
        before = polaris.federation_command(root, SimpleNamespace(action="sync"))
        print("Synchronous replication verified", flush=True)
        subprocess.run(["docker", "compose", "stop", service], check=True)
        replacement = find_primary([p for p in ports if p != primary], 1)
        assert replacement != primary
        after = polaris.federation_command(root, SimpleNamespace(action="sync"))
        assert after["federation_id"] == fid and after["sequence"] > before["sequence"]
        subprocess.run(["docker", "compose", "start", service], check=True)
        find_primary(ports, 2)
        print("Failover and rejoin verified")


if __name__ == "__main__":
    check()
