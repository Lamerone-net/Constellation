#!/bin/sh
set -eu

usage() {
    cat <<'EOF'
Usage: sh install.sh {polaris|star} [--prefix DIR] [--ref REF | --from REPO] [--service | --no-service]

  --prefix DIR   Installation directory (default: $HOME/.local)
  --ref REF      GitHub branch, tag, or commit (default: main)
  --from REPO    Install from a local repository checkout
  --service      Configure a systemd user service even without a terminal
  --no-service   Install the command only
                 With a terminal, service setup runs by default
EOF
}

fail() {
    printf 'Constellation: %s\n' "$1" >&2
    exit 1
}

case "${1:-}" in
    polaris|star) component=$1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
esac

prefix=${HOME:+$HOME/.local}
ref=main
source_repo=
ref_selected=false
service_mode=auto
while [ "$#" -gt 0 ]; do
    case "$1" in
        --prefix|--ref|--from) [ "$#" -ge 2 ] && [ -n "$2" ] || fail "missing value for $1" ;;
        --service) service_mode=yes; shift; continue ;;
        --no-service) service_mode=no; shift; continue ;;
        -h|--help) usage; exit 0 ;;
        *) fail "unknown option: $1" ;;
    esac
    case "$1" in
        --prefix) prefix=$2 ;;
        --ref) ref=$2; ref_selected=true ;;
        --from) source_repo=$2 ;;
    esac
    shift 2
done

case "$prefix" in
    /*) ;;
    *) fail 'set HOME or pass an absolute path to --prefix' ;;
esac
case "$ref" in
    ''|/*|*/|*..*|*[!A-Za-z0-9_./-]*) fail 'invalid Git reference' ;;
esac
if [ -n "$source_repo" ] && [ "$ref_selected" = true ]; then
    fail 'choose either --ref or --from'
fi
command -v python3 >/dev/null 2>&1 || fail 'Python 3.11 or later must be on PATH as python3'
python3 -c 'import sys; sys.exit(sys.version_info < (3, 11))' || fail 'Python 3.11 or later is required'

source_path="src/$component/$component.py"
if [ -n "$source_repo" ]; then
    case "$source_repo" in /*) ;; *) source_repo="./$source_repo" ;; esac
    [ -f "$source_repo/$source_path" ] || fail "missing file: $source_repo/$source_path"
fi

mkdir -p -- "$prefix"
prefix=$(cd "$prefix" && pwd -P)
app_dir="$prefix/share/constellation/$component"
program="$app_dir/$component.py"
launcher="$prefix/bin/$component"
if [ -e "$launcher" ] || [ -L "$launcher" ]; then
    if [ ! -L "$launcher" ] || [ "$(readlink "$launcher")" != "$program" ]; then
        fail "the command $launcher already exists and belongs to another installation"
    fi
fi

mkdir -p -- "$app_dir" "$prefix/bin"
stage=$(mktemp "$app_dir/.$component.XXXXXX")
trap 'rm -f -- "$stage"' 0
trap 'exit 1' HUP INT TERM

if [ -n "$source_repo" ]; then
    cp -- "$source_repo/$source_path" "$stage"
else
    url="https://raw.githubusercontent.com/Lamerone-net/Constellation/$ref/$source_path"
    if command -v curl >/dev/null 2>&1; then
        curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' --output "$stage" "$url" \
            || fail "download failed: $url"
    elif command -v wget >/dev/null 2>&1; then
        wget --https-only -q -O "$stage" "$url" || fail "download failed: $url"
    else
        fail 'curl or wget is required to download the Python file'
    fi
fi

python3 - "$stage" <<'PY'
from pathlib import Path
import sys

path = Path(sys.argv[1])
source = path.read_bytes()
if not source.startswith(b"#!/usr/bin/env python3\n"):
    raise SystemExit("Constellation: the source file is not a valid Python executable")
compile(source, str(path), "exec")
PY

chmod 755 "$stage"
[ ! -d "$program" ] || fail "invalid destination: $program"
mv -fT -- "$stage" "$program"
if [ ! -L "$launcher" ]; then
    ln -sT -- "$program" "$launcher"
fi
printf 'Installed %s\nTo get started: %s --help\n' "$component" "$launcher"

if [ "$service_mode" = yes ] || { [ "$service_mode" = auto ] && [ -t 0 ]; }; then
    python3 - "$component" "$program" 3<&0 <<'PY'
import getpass
import ipaddress
import json
import os
import secrets
import shutil
import socket
import ssl
import subprocess
import sys
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory


def ask(label: str, default: str = "", *, hidden: bool = False, fallback: str | None = None) -> str:
    hint = fallback if hidden else default
    prompt = f"{label} [{hint}]: "
    if hidden and sys.stdin.isatty():
        try:
            return getpass.getpass(prompt) or default
        except EOFError:
            return default
    print(prompt, end="", file=sys.stderr, flush=True)
    reply = sys.stdin.readline().rstrip("\r\n")
    return (reply if hidden else reply.strip()) or default


def detect_local_ip() -> str:
    if shutil.which("ip"):
        route = subprocess.run(
            ["ip", "-4", "route", "get", "1.1.1.1"], capture_output=True, text=True
        ).stdout.split()
        if "src" in route and route.index("src") + 1 < len(route):
            return route[route.index("src") + 1]
    if shutil.which("hostname"):
        addresses = subprocess.run(["hostname", "-I"], capture_output=True, text=True).stdout.split()
        candidates = []
        for value in addresses:
            address = ipaddress.ip_address(value)
            if not (address.is_loopback or address.is_link_local):
                candidates.append(address)
        if candidates:
            return str(min(candidates, key=lambda address: address.version))
    return "127.0.0.1"


def listen_address(default: str) -> str:
    value = ask("Listen address (IP or hostname)", default)
    if value == "localhost":
        return "127.0.0.1"
    try:
        return str(ipaddress.ip_address(value))
    except ValueError:
        _, _, _, _, socket_address = socket.getaddrinfo(value, None, type=socket.SOCK_STREAM)[0]
        return socket_address[0]


def listen_port(default: str) -> int:
    while True:
        try:
            port = int(ask("Listen port", default))
            if 1 <= port <= 65535:
                return port
        except ValueError:
            pass
        print("Enter a port between 1 and 65535.", file=sys.stderr)


def read_credentials(path: Path) -> dict[str, str]:
    values = {}
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            key, separator, value = line.partition("=")
            if separator and value.startswith('"'):
                decoded = json.loads(value)
                if isinstance(decoded, str):
                    values[key] = decoded
    return values


def credential(name: str, saved: dict[str, str], *, generate: bool = False) -> str:
    default = saved.get(name) or os.environ.get(name) or ""
    hint = "keep configured value" if default else "generate" if generate else "skip"
    value = ask(name, default, hidden=True, fallback=hint)
    if value and any(not 33 <= ord(char) <= 126 for char in value):
        raise ValueError(f"{name} must be an ASCII bearer token without spaces")
    return value or (secrets.token_urlsafe(32) if generate else "")


def tls_options(host: str, local_ip: str, config: Path, component: str) -> list[str]:
    if ipaddress.ip_address(host).is_loopback:
        return []
    default_cert, default_key = config / "tls.crt", config / "tls.key"
    cert = Path(ask("TLS certificate", str(default_cert))).expanduser().absolute()
    key = Path(ask("TLS private key", str(default_key))).expanduser().absolute()
    if (cert, key) == (default_cert, default_key) and not (cert.exists() or key.exists()):
        openssl = shutil.which("openssl")
        if openssl is None:
            raise ValueError("install OpenSSL to generate a certificate or provide an existing TLS certificate and key")
        certificate_ip = local_ip if ipaddress.ip_address(host).is_unspecified else host
        with TemporaryDirectory(dir=config) as directory:
            staged_cert = Path(directory) / "tls.crt"
            staged_key = Path(directory) / "tls.key"
            subprocess.run([
                openssl, "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "365",
                "-subj", f"/CN=Constellation {component}", "-addext", f"subjectAltName=IP:{certificate_ip}",
                "-out", str(staged_cert), "-keyout", str(staged_key),
            ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
            staged_key.chmod(0o600)
            staged_key.replace(key)
            staged_cert.replace(cert)
        print(f"Created a self-signed certificate for {certificate_ip} at {cert}")
    ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(cert, key)
    return ["--tls-cert", str(cert), "--tls-key", str(key)]


def write_config(path: Path, contents: str, *, mode: int = 0o600) -> None:
    with NamedTemporaryFile(dir=path.parent, mode="w", encoding="utf-8", delete=False) as temporary:
        staged = Path(temporary.name)
        try:
            temporary.write(contents)
            os.fchmod(temporary.fileno(), mode)
            temporary.close()
            staged.replace(path)
        finally:
            staged.unlink(missing_ok=True)


def unit_value(value: str) -> str:
    if any(ord(char) < 32 for char in value):
        raise ValueError("service settings cannot contain control characters")
    return value.replace("%", "%%")


def configure_service(component: str, program: Path) -> Path:
    config_home = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
    if not config_home.is_absolute():
        config_home = Path.home() / ".config"
    config_home = config_home.resolve()
    config = config_home / "constellation" / component
    env_file = config / "service.env"
    unit = config_home / "systemd" / "user" / f"constellation-{component}.service"
    if unit.is_file() and ask("Replace the existing service configuration? (yes/no)", "no") != "yes":
        print(f"Kept the existing service configuration at {unit}")
        return unit

    local_ip = detect_local_ip()
    default_host = local_ip if shutil.which("openssl") or (config / "tls.crt").is_file() else "127.0.0.1"
    if default_host != local_ip:
        print(f"Detected {local_ip}. The default is loopback until a TLS certificate is available.")
    host = listen_address(default_host)
    port = listen_port("8450" if component == "star" else "8440")
    config.mkdir(parents=True, exist_ok=True, mode=0o700)
    saved = read_credentials(env_file)
    if component == "polaris":
        star_config = config.parent / "star"
        star_token = read_credentials(star_config / "service.env").get("POLARIS_TOKEN")
        if star_token and not os.environ.get("POLARIS_TOKEN"):
            saved.setdefault("POLARIS_TOKEN", star_token)
        registry = Path(ask("Node registry", str(program.with_name("stars.json")))).expanduser().resolve()
        star_cert = star_config / "tls.crt"
        ca_bundle = ask("CA bundle for Star certificates", str(star_cert) if star_cert.is_file() else "")
        args = ["--registry", str(registry), "serve"]
        if ca_bundle:
            ca_path = Path(ca_bundle).expanduser().absolute()
            ssl.create_default_context(cafile=ca_path)
            args += ["--ca-bundle", str(ca_path)]
        keys = ("POLARIS_TOKEN", "POLARIS_ADMIN_TOKEN")
        required_token = "POLARIS_ADMIN_TOKEN"
    else:
        ds4 = ask("DwarfStar4 URL", "http://127.0.0.1:8000")
        unsloth = ask("Unsloth Studio URL", "http://127.0.0.1:8888")
        args = ["--ds4-url", ds4, "--unsloth-url", unsloth]
        keys = ("POLARIS_TOKEN", "UNSLOTH_API_KEY", "DS4_API_KEY")
        required_token = "POLARIS_TOKEN"
    args += ["--host", host, "--port", str(port), *tls_options(host, local_ip, config, component)]
    creds = {key: credential(key, saved, generate=key == required_token) for key in keys}
    command = " ".join(json.dumps(unit_value(str(arg)).replace("$", "$$"), ensure_ascii=False)
                       for arg in (sys.executable, program, *args))
    env_path = unit_value(str(env_file))
    unit.parent.mkdir(parents=True, exist_ok=True)
    write_config(env_file, "".join(f"{key}={json.dumps(value)}\n" for key, value in creds.items()))
    write_config(unit, f"""[Unit]
Description=Constellation {component.capitalize()}

[Service]
Type=exec
EnvironmentFile={env_path}
ExecStart={command}
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
""", mode=0o644)
    print(f"Created {unit}")
    print(f"Credentials are stored in {env_file}")
    if component == "polaris" and not creds["POLARIS_TOKEN"]:
        print("Set POLARIS_TOKEN to the Star's token in service.env to enable node probes.")
    return unit


def enable_service(unit: Path) -> None:
    systemctl = shutil.which("systemctl")
    if systemctl is None or subprocess.run([systemctl, "--user", "daemon-reload"]).returncode:
        print(f"The systemd user manager is unavailable. When available, run: systemctl --user enable --now {unit.name}")
        return
    active = subprocess.run([systemctl, "--user", "is-active", "--quiet", unit.name]).returncode == 0
    subprocess.run([systemctl, "--user", "enable", "--now", unit.name], check=True)
    if active:
        subprocess.run([systemctl, "--user", "restart", unit.name], check=True)
    print(f"Enabled and started {unit.name}")


sys.stdin = os.fdopen(3, encoding="utf-8")
try:
    unit = configure_service(sys.argv[1], Path(sys.argv[2]))
    enable_service(unit)
except (OSError, ValueError, subprocess.CalledProcessError) as error:
    sys.exit(f"Constellation: service setup failed: {error}")
PY
fi
