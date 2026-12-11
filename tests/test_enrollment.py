"""Exercise one-time enrollment against a real Polaris HTTPS listener."""

import http.client
import json
import os
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path


PROJECT = Path(__file__).resolve().parents[1]


def available_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


@unittest.skipUnless(shutil.which("openssl"), "OpenSSL is required for certificate tests")
class EnrollmentTest(unittest.TestCase):
    def test_enrollment_and_installer(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary)
            central = path / "polaris"
            central.mkdir()
            program = shutil.copy(PROJECT / "src" / "polaris" / "polaris.py", central)
            cli = [sys.executable, program]
            subprocess.run(cli + ["tls", "--ip", "127.0.0.1"], check=True)
            ca = central / "cert.crt"
            original_ca = ca.read_bytes()
            subprocess.run(cli + ["tls", "--ip", "127.0.0.1"], check=True)
            self.assertEqual(original_ca, ca.read_bytes())
            subprocess.run(cli + ["stars", "set", "node-1", "127.0.0.1"], check=True)
            code = subprocess.check_output(cli + ["stars", "enroll", "node-1"], text=True).strip()
            port = available_port()
            process = subprocess.Popen(cli + [
                "serve", "--port", str(port), "--tls-cert", str(central / "polaris.crt"),
                "--tls-key", str(central / "polaris.key"), "--ca-bundle", str(ca), "--enroll",
            ], env={**os.environ, "POLARIS_TOKEN": "test-shared", "POLARIS_ADMIN_TOKEN": "test-admin"})
            try:
                context = ssl.create_default_context(cafile=ca)
                self.await_health(port, context)
                key = path / "node.key"
                csr = subprocess.check_output([
                    "openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes", "-keyout", str(key),
                    "-subj", "/CN=test", "-addext", "subjectAltName=IP:192.0.2.10",
                ], stderr=subprocess.DEVNULL)
                self.assertEqual(401, self.request(port, context, csr, "node-1:invalid")[0])
                request = b"-----BEGIN CERTIFICATE REQUEST-----\ninvalid\n-----END CERTIFICATE REQUEST-----\n"
                self.assertEqual(400, self.request(port, context, request, code)[0])
                status, result = self.request(port, context, csr, code)
                self.assertEqual(200, status)
                self.assertEqual("test-shared", result["polaris_token"])
                self.assertEqual(401, self.request(port, context, csr, code)[0])
                cert = path / "node.crt"
                cert.write_text(result["certificate"], encoding="ascii")
                verify = ["openssl", "verify", "-CAfile", str(ca), "-purpose", "sslserver", "-verify_ip"]
                subprocess.run(verify + ["127.0.0.1", str(cert)], check=True)
                mismatch = subprocess.run(verify + ["192.0.2.10", str(cert)], capture_output=True)
                self.assertNotEqual(0, mismatch.returncode)
                ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(cert, key)

                stale = subprocess.check_output(cli + ["stars", "enroll", "node-1"], text=True).strip()
                subprocess.run(cli + ["stars", "set", "node-1", "192.0.2.20"], check=True)
                self.assertEqual(401, self.request(port, context, csr, stale)[0])
                if sys.platform.startswith("linux"):
                    subprocess.run(cli + ["stars", "set", "node-2", "127.0.0.2"], check=True)
                    code = subprocess.check_output(cli + ["stars", "enroll", "node-2"], text=True).strip()
                    self.install_star(path, ca, port, code)
            finally:
                process.terminate()
                process.wait(timeout=10)

    def await_health(self, port: int, context: ssl.SSLContext) -> None:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            connection = http.client.HTTPSConnection("127.0.0.1", port, timeout=1, context=context)
            try:
                connection.request("GET", "/v1/health")
                with connection.getresponse() as response:
                    self.assertEqual(200, response.status)
                return
            except ConnectionRefusedError:
                time.sleep(0.1)
            finally:
                connection.close()
        self.fail("Polaris did not become ready")

    def request(self, port: int, context: ssl.SSLContext, csr: bytes, code: str) -> tuple[int, dict]:
        connection = http.client.HTTPSConnection("127.0.0.1", port, timeout=10, context=context)
        try:
            connection.request("POST", "/v1/stars/enroll", body=csr, headers={"Authorization": f"Bearer {code}"})
            with connection.getresponse() as response:
                if response.status == 200:
                    self.assertEqual("no-store", response.getheader("Cache-Control"))
                return response.status, json.load(response)
        finally:
            connection.close()

    def install_star(self, path: Path, ca: Path, port: int, code: str) -> None:
        fake_bin = path / "fake-bin"
        fake_bin.mkdir()
        systemctl = fake_bin / "systemctl"
        systemctl.write_text("#!/bin/sh\nexit 1\n", encoding="ascii")
        systemctl.chmod(0o755)
        install = path / "enrolled-star"
        config = path / "config"
        answers = f"127.0.0.2\n8450\n\n\n{ca.read_text()}https://127.0.0.1:{port}\n{code}\n\n\n"
        env = {**os.environ, "PATH": f"{fake_bin}:{os.environ['PATH']}", "XDG_CONFIG_HOME": str(config)}
        subprocess.run([
            "sh", str(PROJECT / "install.sh"), "star", "--from", str(PROJECT), "--dir", str(install),
            "--service", "--service-scope", "user",
        ], input=answers, text=True, env=env, check=True)
        self.assertEqual(ca.read_bytes(), (install / "cert.crt").read_bytes())
        self.assertIn('POLARIS_TOKEN="test-shared"', (install / "star.env").read_text())
        self.assertEqual(0o600, (install / "star.key").stat().st_mode & 0o777)
        self.assertTrue((config / "systemd" / "user" / "constellation-star.service").is_symlink())
        ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(install / "star.crt", install / "star.key")
        subprocess.run([
            "openssl", "verify", "-CAfile", str(ca), "-purpose", "sslserver", "-verify_ip", "127.0.0.2",
            str(install / "star.crt"),
        ], check=True)


if __name__ == "__main__":
    unittest.main()
