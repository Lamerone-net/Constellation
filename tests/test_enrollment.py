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
            key = central / "polaris.key"
            original_key = key.read_bytes()
            cert = central / "polaris.crt"
            original_cert = cert.read_bytes()
            subprocess.run(cli + ["tls", "--ip", "127.0.0.1", "--ip", "127.0.0.2"], check=True)
            combined_cert = cert.read_bytes()
            self.assertNotEqual(original_cert, combined_cert)
            self.assertEqual(original_ca, ca.read_bytes())
            self.assertEqual(original_key, key.read_bytes())
            for ip in ("127.0.0.1", "127.0.0.2"):
                subprocess.run(["openssl", "verify", "-CAfile", str(ca), "-verify_ip", ip, str(cert)], check=True)
            subprocess.run(cli + ["tls", "--ip", "127.0.0.2", "--ip", "127.0.0.1"], check=True)
            self.assertEqual(combined_cert, cert.read_bytes())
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
                mismatch = subprocess.run(verify + ["127.0.0.2", str(cert)], capture_output=True)
                self.assertNotEqual(0, mismatch.returncode)
                ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(cert, key)

                stale = subprocess.check_output(cli + ["stars", "enroll", "node-1"], text=True).strip()
                subprocess.run(cli + ["stars", "set", "node-1", "192.0.2.20"], check=True)
                self.assertEqual(401, self.request(port, context, csr, stale)[0])
                if sys.platform.startswith("linux"):
                    self.check_unreachable_polaris(path, ca)
                    subprocess.run(cli + ["stars", "set", "node-2", "127.0.0.2"], check=True)
                    for mode in ("fresh", "legacy", "keep"):
                        code = subprocess.check_output(cli + ["stars", "enroll", "node-2"], text=True).strip()
                        self.install_star(path, ca, port, code, mode)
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
            except (ConnectionRefusedError, TimeoutError):
                # Windows can time out on loopback before the listener has started.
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

    def check_unreachable_polaris(self, path: Path, ca: Path) -> None:
        # A bound socket without a listener gives a predictable connection refusal.
        with socket.socket() as blocked:
            blocked.bind(("127.0.0.1", 0))
            port = blocked.getsockname()[1]
            answers = f"127.0.0.2\n8450\n\n\n{ca.read_text()}https://127.0.0.1:{port}\n"
            result = subprocess.run([
                "sh", str(PROJECT / "install.sh"), "star", "--from", str(PROJECT),
                "--dir", str(path / "unreachable"), "--service", "--service-scope", "user",
            ], input=answers, text=True, capture_output=True, timeout=15)
        self.assertEqual(1, result.returncode)
        self.assertIn(f"Could not connect to Polaris at 127.0.0.1:{port}", result.stderr)
        self.assertNotIn("One-time code", result.stderr)
        log = (path / "unreachable/logs/star-install.log").read_text()
        self.assertIn("error=ConnectionRefusedError", log)
        self.assertIn("result=exit_1", log)

    def install_star(self, path: Path, ca: Path, port: int, code: str, mode: str) -> None:
        fake_bin = path / f"{mode}-bin"
        fake_bin.mkdir()
        systemctl = fake_bin / "systemctl"
        systemctl.write_text("#!/bin/sh\nexit 1\n", encoding="ascii")
        systemctl.chmod(0o755)
        install = path / f"enrolled-{mode}"
        config = path / f"{mode}-config"
        link = config / "systemd" / "user" / "constellation-star.service"
        unit = install / link.name
        if mode == "fresh":
            answers = f"127.0.0.2\n8450\n\n\n{ca.read_text()}https://127.0.0.1:{port}\n{code}\n\n\n"
        else:
            link.parent.mkdir(parents=True)
            if mode == "legacy":
                env_file = config / "constellation" / "star" / "service.env"
                service = link
            else:
                env_file = install / "star.env"
                service = unit
                link.symlink_to(unit)
            env_file.parent.mkdir(parents=True)
            env_file.write_text('POLARIS_TOKEN="old-token"\nUNSLOTH_API_KEY="test-studio"\n', encoding="ascii")
            service.write_text(
                f"[Service]\nEnvironmentFile={env_file}\n"
                f'ExecStart="{sys.executable}" "{install / "star.py"}" "--host" "127.0.0.2" "--port" "8457"\n'
                "RestartSec=42\n\n[Install]\nWantedBy=default.target\n",
                encoding="utf-8",
            )
            answers = f"\n{ca.read_text()}https://127.0.0.1:{port}\n{code}\n"
        env = {**os.environ, "PATH": f"{fake_bin}:{os.environ['PATH']}", "XDG_CONFIG_HOME": str(config)}
        command = [
            "sh", str(PROJECT / "install.sh"), "star", "--from", str(PROJECT), "--dir", str(install),
            "--service", "--service-scope", "user",
        ]
        output = subprocess.run(command, input=answers, text=True, env=env, check=True, capture_output=True)
        self.assertIn("Paste Polaris's cert.crt", output.stderr)
        self.assertLess(output.stderr.index("Checking the HTTPS connection"), output.stderr.index("One-time code"))
        self.assertIn("Requesting the Star certificate", output.stderr)
        self.assertNotIn(code, output.stderr + output.stdout)
        log = (install / "logs/star-install.log").read_text()
        self.assertIn("phase=polaris_response method=POST http=200", log)
        for value in (code, "test-shared", "test-studio", "BEGIN CERTIFICATE"):
            self.assertNotIn(value, log)
        self.assertEqual(ca.read_bytes(), (install / "cert.crt").read_bytes())
        self.assertIn('POLARIS_TOKEN="test-shared"', (install / "star.env").read_text())
        if mode != "fresh":
            self.assertIn('UNSLOTH_API_KEY="test-studio"', (install / "star.env").read_text())
            self.assertIn('"--port" "8457"', unit.read_text())
        if mode == "keep":
            self.assertIn("RestartSec=42", unit.read_text())
            reinstall = subprocess.run(command, input="\n", text=True, env=env, check=True, capture_output=True)
            self.assertNotIn("Paste Polaris's cert.crt", reinstall.stderr)
        self.assertEqual(0o600, (install / "star.key").stat().st_mode & 0o777)
        self.assertTrue(link.is_symlink())
        ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(install / "star.crt", install / "star.key")
        subprocess.run([
            "openssl", "verify", "-CAfile", str(ca), "-purpose", "sslserver", "-verify_ip", "127.0.0.2",
            str(install / "star.crt"),
        ], check=True)


if __name__ == "__main__":
    unittest.main()
