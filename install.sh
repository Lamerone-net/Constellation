#!/bin/sh
set -eu

usage() {
    cat <<'EOF'
Usage: sh install.sh {polaris|star} [--init] [--pair] [--dir DIR] [--ref REF | --from REPO] [--service | --no-service] [--service-scope SCOPE]

  --dir DIR      Installation directory (default: $HOME/constellation)
  --ref REF      GitHub branch, tag, or commit (default: main)
  --from REPO    Install from a local repository checkout
  --service              Configure a systemd service even without a terminal
  --no-service           Install the command only
  --init                 Set up Docker PostgreSQL for Polaris or run the Star engine wizard
  --pair                 Pair Star with a public Polaris HTTPS endpoint
  --service-scope SCOPE  auto, system, or user (default: auto)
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

install_dir=${HOME:+$HOME/constellation}
ref=main
source_repo=
ref_selected=false
service_mode=auto
service_scope=auto
init=false
pair=false
while [ "$#" -gt 0 ]; do
    case "$1" in
        --dir|--prefix|--ref|--from|--service-scope) [ "$#" -ge 2 ] && [ -n "$2" ] || fail "missing value for $1" ;;
        --service) service_mode=yes; shift; continue ;;
        --no-service) service_mode=no; shift; continue ;;
        --init) init=true; shift; continue ;;
        --pair) pair=true; shift; continue ;;
        -h|--help) usage; exit 0 ;;
        *) fail "unknown option: $1" ;;
    esac
    case "$1" in
        --dir|--prefix) install_dir=$2 ;;
        --ref) ref=$2; ref_selected=true ;;
        --from) source_repo=$2 ;;
        --service-scope) service_scope=$2 ;;
    esac
    shift 2
done

[ -n "$install_dir" ] || fail 'set HOME or pass --dir'
if [ "$pair" = true ] && [ "$component" != star ]; then
    fail '--pair is available for Star only'
fi
if [ "$component" = star ] && [ "$init" = true ] && [ "$service_scope" = user ]; then
    fail 'Star presets require the system service scope'
fi
case "$install_dir" in
    /*) ;;
    *) install_dir="$(pwd)/$install_dir" ;;
esac
case "$ref" in
    ''|/*|*/|*..*|*[!A-Za-z0-9_./-]*) fail 'invalid Git reference' ;;
esac
if [ -n "$source_repo" ] && [ "$ref_selected" = true ]; then
    fail 'choose either --ref or --from'
fi
case "$service_scope" in
    auto|system|user) ;;
    *) fail 'service scope must be auto, system, or user' ;;
esac
command -v python3 >/dev/null 2>&1 || fail 'Python 3.11 or later must be on PATH as python3'
python3 -c 'import sys; sys.exit(sys.version_info < (3, 11))' || fail 'Python 3.11 or later is required'

source_path="src/$component/$component.py"
if [ -n "$source_repo" ]; then
    case "$source_repo" in /*) ;; *) source_repo="./$source_repo" ;; esac
    [ -f "$source_repo/$source_path" ] || fail "missing file: $source_repo/$source_path"
fi

mkdir -p -- "$install_dir"
install_dir=$(cd "$install_dir" && pwd -P)
program="$install_dir/$component.py"
install_event() {
    python3 - "$install_dir" "$component" "$$" "$phase" "$1" <<'PY'
import logging.handlers
import os
from pathlib import Path
import sys
import time

root, component, pid, phase, result = sys.argv[1:]
os.umask(0o077)
folder = Path(root) / "logs"
folder.mkdir(mode=0o700, exist_ok=True)
path = folder / f"{component}-install.log"
if folder.is_symlink() or path.is_symlink():
    sys.exit("Refusing symbolic links for logs")
handler = logging.handlers.RotatingFileHandler(path, maxBytes=5 * 1024**2, backupCount=4, encoding="utf-8")
logging.basicConfig(handlers=[handler], level=logging.INFO, format="%(message)s")
logging.info("%s pid=%s phase=%s result=%s", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), pid, phase, result)
PY
}
phase=source
install_event started
stage=$(mktemp "$install_dir/.$component.XXXXXX")
trap 'rc=$?; rm -f -- "$stage"; install_event "exit_$rc"' 0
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

phase=validate
install_event started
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
printf 'Installed %s\nTo get started: %s --help\n' "$program" "$program"

if [ "$component" = polaris ] && [ "$init" = false ] && [ "$service_mode" != no ] && [ -t 0 ] &&
   [ ! -f "$install_dir/polaris.db" ] && [ ! -f "$install_dir/postgres.dsn" ]; then
    printf 'Configure Docker PostgreSQL for this new Polaris? (yes/no) [yes]: '
    read -r answer
    case "$answer" in ''|y|Y|yes|YES) init=true ;; esac
fi
if [ "$init" = true ]; then
    if [ "$component" = star ]; then phase=engines; else phase=database; fi
    install_event started
    "$program" --init
fi

if [ "$component" = star ] && [ "$pair" = false ] && [ "$service_mode" != no ] && [ -t 0 ] &&
   [ ! -f "$install_dir/constellation-star.service" ] && [ ! -f "$install_dir/pairing.json" ]; then
    printf 'Pair with Polaris using outbound HTTPS? (yes/no) [yes]: '
    read -r answer
    case "$answer" in ''|y|Y|yes|YES) pair=true ;; esac
fi
if [ "$pair" = true ]; then
    phase=pairing
    install_event started
    "$program" --pair
fi

if [ "$service_mode" = yes ] || { [ "$service_mode" = auto ] && [ -t 0 ]; }; then
    phase=service
    install_event started
    python3 - "$component" "$program" "$service_scope" "$$" 3<&0 <<'PY'
import getpass
import http.client
import ipaddress
import json
import logging.handlers
import os
import secrets
import shlex
import shutil
import socket
import ssl
import subprocess
import sys
import time
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from urllib.parse import urlsplit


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
            key, separator, value = line.strip().partition("=")
            if not separator or key.rstrip() not in {
                "POLARIS_TOKEN", "POLARIS_ADMIN_TOKEN", "UNSLOTH_API_KEY", "DS4_API_KEY", "OLLAMA_API_KEY", "COMFY_API_KEY"
            }:
                continue
            value = value.strip()
            if value.startswith('"'):
                value = json.loads(value)
            elif value.startswith("'") and value.endswith("'"):
                value = value[1:-1]
            values[key.rstrip()] = value
    return values


def validate_token(name: str, value: str) -> str:
    if any(not 33 <= ord(char) <= 126 for char in value):
        raise ValueError(f"{name} must be an ASCII bearer token without spaces")
    return value


def credential(name: str, saved: dict[str, str], *, generate: bool = False) -> str:
    default = saved.get(name) or os.environ.get(name) or ""
    hint = "skip"
    if default:
        hint = "keep configured value"
    elif generate:
        hint = "generate"
    elif name == "POLARIS_TOKEN":
        hint = "configure later"
    value = validate_token(name, ask(name, default, hidden=True, fallback=hint))
    return value or (secrets.token_urlsafe(32) if generate else "")


def polaris_token(directory: Path) -> str:
    return os.environ.get("POLARIS_TOKEN") or read_credentials(directory / "polaris.env").get("POLARIS_TOKEN", "")


def update_credentials(env_file: Path, updates: dict[str, str]) -> None:
    contents = env_file.read_text(encoding="utf-8") if env_file.is_file() else ""
    kept = "".join(line for line in contents.splitlines(keepends=True)
                   if line.partition("=")[0].strip() not in updates)
    separator = "\n" if kept and not kept.endswith("\n") else ""
    write_config(env_file, kept + separator + "".join(
        f"{name}={json.dumps(value)}\n" for name, value in updates.items()
    ))


def prepare_credentials(component: str, unit: Path, scope: str) -> bool:
    env_file = unit.with_name(f"{component}.env")
    saved = read_credentials(env_file)
    updates = {}
    if component == "polaris":
        for name in ("POLARIS_TOKEN", "POLARIS_ADMIN_TOKEN"):
            if not saved.get(name):
                updates[name] = validate_token(name, os.environ.get(name) or secrets.token_urlsafe(32))
        print("Use polaris.py stars pair for outbound Stars. Only legacy Stars need POLARIS_TOKEN.")
    elif (unit.parent / "pairing.json").is_file():
        return True
    elif not saved.get("POLARIS_TOKEN"):
        token = polaris_token(unit.parent)
        if not token:
            print(f"Copy POLARIS_TOKEN from Polaris's polaris.env to {env_file} before starting Star.")
            print(f"Then run: systemctl --{scope} daemon-reload && systemctl --{scope} enable --now {unit.name}")
            return False
        updates["POLARIS_TOKEN"] = validate_token("POLARIS_TOKEN", token)

    if updates:
        update_credentials(env_file, updates)
    return True


def tls_options(host: str, local_ip: str, directory: Path, component: str) -> list[str]:
    if ipaddress.ip_address(host).is_loopback:
        return []
    default_cert, default_key = directory / f"{component}.crt", directory / f"{component}.key"
    cert = Path(ask("TLS certificate", str(default_cert))).expanduser().absolute()
    key = Path(ask("TLS private key", str(default_key))).expanduser().absolute()
    if (cert, key) == (default_cert, default_key) and not (cert.exists() or key.exists()):
        openssl = shutil.which("openssl")
        if openssl is None:
            raise ValueError("install OpenSSL to generate a certificate or provide an existing TLS certificate and key")
        certificate_ip = local_ip if ipaddress.ip_address(host).is_unspecified else host
        with TemporaryDirectory(dir=directory) as staged:
            staged_cert = Path(staged) / "tls.crt"
            staged_key = Path(staged) / "tls.key"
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
    for source, destination, mode in ((cert, default_cert, 0o644), (key, default_key, 0o600)):
        if source != destination:
            write_config(destination, source.read_bytes(), mode=mode)
    return ["--tls-cert", str(default_cert), "--tls-key", str(default_key)]


def read_ca_certificate() -> str | None:
    print("Paste Polaris's cert.crt, including the BEGIN and END lines. Press Enter to skip.", file=sys.stderr)
    first = sys.stdin.readline(4096).strip()
    if not first:
        return None
    if first != "-----BEGIN CERTIFICATE-----":
        raise ValueError("cert.crt must start with -----BEGIN CERTIFICATE-----")
    lines = [first]
    for _ in range(256):
        line = sys.stdin.readline(4096).strip()
        if not line:
            break
        lines.append(line)
        if line == "-----END CERTIFICATE-----":
            return "\n".join(lines) + "\n"
    raise ValueError("cert.crt is incomplete")


def polaris_request(
    host: str, port: int, trust: ssl.SSLContext, method: str, path: str,
    *, body: bytes | None = None, headers: dict[str, str] | None = None,
) -> tuple[int, bytes]:
    endpoint = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
    connection = http.client.HTTPSConnection(host, port, timeout=8, context=trust)
    logging.info("phase=polaris_connect method=%s", method)
    try:
        try:
            connection.connect()
        except TimeoutError as error:
            raise ValueError(f"Timed out connecting to Polaris at {endpoint}. Check the address, routing, and TCP access.") from error
        except ssl.SSLCertVerificationError as error:
            raise ValueError(f"Polaris TLS verification failed at {endpoint}: {error.verify_message}") from error
        except OSError as error:
            raise ValueError(f"Could not connect to Polaris at {endpoint}: {error}") from error

        if connection.sock is not None and method == "POST":
            connection.sock.settimeout(30)
        try:
            connection.request(method, path, body=body, headers=headers or {})
            with connection.getresponse() as response:
                logging.info("phase=polaris_response method=%s http=%d", method, response.status)
                result = response.read(16_385)
                if len(result) > 16_384:
                    raise ValueError("Polaris response is too large")
                return response.status, result
        except TimeoutError as error:
            operation = "enrollment" if method == "POST" else "health check"
            raise ValueError(f"Connected to Polaris at {endpoint}, but timed out waiting for the {operation} response.") from error
    finally:
        connection.close()


def enroll_star(directory: Path, ca: str) -> str:
    url = urlsplit(ask("Polaris HTTPS URL (for example https://192.0.2.10:8440)"))
    if (url.scheme != "https" or not url.hostname or url.username is not None
            or url.path not in {"", "/"} or url.query or url.fragment):
        raise ValueError("enter a Polaris HTTPS URL with no credentials, path, query, or fragment")
    port = url.port or 8440
    trust = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    trust.load_verify_locations(cadata=ca)
    print("Checking the HTTPS connection to Polaris...", file=sys.stderr, flush=True)
    status, _ = polaris_request(url.hostname, port, trust, "GET", "/v1/health")
    if status != 200:
        raise ValueError(f"Polaris health check returned HTTP {status}. Check the HTTPS URL.")
    code = validate_token("Enrollment code", ask("One-time code from Polaris (input hidden)", hidden=True, fallback="required"))
    if not code:
        raise ValueError("create a code on Polaris with polaris.py stars enroll STAR_ID")
    openssl = shutil.which("openssl")
    if not openssl:
        raise ValueError("OpenSSL is required to enroll Star")

    print("Requesting the Star certificate from Polaris...", file=sys.stderr, flush=True)
    key = directory / "star.key"
    with TemporaryDirectory(dir=directory) as temporary:
        stage = Path(temporary)
        staged_key, staged_cert, ca_file = stage / "star.key", stage / "star.crt", stage / "cert.crt"
        key_args = ["-key", str(key)] if key.is_file() else ["-newkey", "rsa:2048", "-nodes", "-keyout", str(staged_key)]
        request = subprocess.run(
            [openssl, "req", "-new", "-subj", "/CN=Constellation Star", *key_args],
            check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        ).stdout
        status, body = polaris_request(url.hostname, port, trust, "POST", "/v1/stars/enroll", body=request, headers={
            "Authorization": f"Bearer {code}", "Content-Type": "application/pkcs10",
        })
        if status == 401:
            raise ValueError("Polaris rejected the one-time code. Issue a new code with polaris.py stars enroll STAR_ID.")
        if status == 404:
            raise ValueError("Polaris enrollment is unavailable. Check the URL and enable enrollment on Polaris.")
        if status != 200:
            raise ValueError(f"Polaris enrollment returned HTTP {status}.")
        result = json.loads(body)
        if not isinstance(result, dict) or not isinstance(result.get("certificate"), str) or not isinstance(result.get("polaris_token"), str):
            raise ValueError("invalid certificate or token in the enrollment response")
        token = validate_token("POLARIS_TOKEN", result["polaris_token"])
        if not token:
            raise ValueError("Polaris did not return a shared token")
        staged_cert.write_text(result["certificate"], encoding="ascii")
        ca_file.write_text(ca, encoding="ascii")
        subprocess.run(
            [openssl, "verify", "-purpose", "sslserver", "-no-CApath", "-CAfile", str(ca_file), str(staged_cert)],
            check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(staged_cert, key if key.is_file() else staged_key)
        if staged_key.is_file():
            write_config(key, staged_key.read_bytes())
        write_config(directory / "star.crt", staged_cert.read_bytes(), mode=0o644)
        write_config(directory / "cert.crt", ca, mode=0o644)
    print(f"Enrolled Star with the Polaris CA. Saved its certificate and {directory / 'cert.crt'}.")
    return token


def write_config(path: Path, contents: str | bytes, *, mode: int = 0o600) -> None:
    with NamedTemporaryFile(dir=path.parent, mode="wb", delete=False) as temporary:
        staged = Path(temporary.name)
        try:
            temporary.write(contents.encode("utf-8") if isinstance(contents, str) else contents)
            os.fchmod(temporary.fileno(), mode)
            temporary.close()
            staged.replace(path)
        finally:
            staged.unlink(missing_ok=True)


def unit_value(value: str) -> str:
    if any(ord(char) < 32 for char in value):
        raise ValueError("service settings cannot contain control characters")
    return value.replace("%", "%%")


def link_service(unit: Path, link: Path, *, replace_legacy: bool) -> None:
    if link.is_symlink() and link.resolve() == unit:
        return
    if (link.exists() or link.is_symlink()) and not replace_legacy:
        raise ValueError(f"{link} belongs to a different installation")
    link.parent.mkdir(parents=True, exist_ok=True)
    if replace_legacy:
        with TemporaryDirectory(dir=link.parent) as directory:
            staged = Path(directory) / unit.name
            staged.symlink_to(unit)
            staged.replace(link)
    else:
        link.symlink_to(unit)
    print(f"Linked {link} to {unit}")


def service_command(program: Path, args: list[str]) -> str:
    return "ExecStart=" + " ".join(
        json.dumps(unit_value(str(arg)).replace("$", "$$"), ensure_ascii=False)
        for arg in (sys.executable, program, *args)
    )


def write_unit(unit: Path, target: str, program: Path, args: list[str], env_file: Path) -> None:
    env_path = unit_value(str(env_file))
    write_config(unit, f"""[Unit]
Description=Constellation {program.stem.capitalize()}

[Service]
Type=exec
EnvironmentFile={env_path}
{service_command(program, args)}
Restart=on-failure
RestartSec=5

[Install]
WantedBy={target}
""", mode=0o644)
    print(f"Created {unit}")
    print(f"Credentials are stored in {env_file}")


def read_service_command(contents: str, program: Path) -> tuple[str, list[str]]:
    command = next((line for line in contents.splitlines() if line.startswith("ExecStart=")), "")
    parts = [arg.replace("%%", "%").replace("$$", "$") for arg in shlex.split(command.removeprefix("ExecStart="))]
    if len(parts) < 2 or Path(parts[1]).name != program.name:
        raise ValueError("could not read the previous service command")
    return command, parts[2:]


def offer_star_enrollment(unit: Path, program: Path, env_file: Path) -> None:
    if program.stem != "star":
        return
    contents = unit.read_text(encoding="utf-8")
    try:
        command, args = read_service_command(contents, program)
    except ValueError:
        return
    tls_paths = {}
    for index, arg in enumerate(args):
        option, equals, value = arg.partition("=")
        if option in {"--tls-cert", "--tls-key"} and (equals or index + 1 < len(args)):
            tls_paths[option] = (index, bool(equals), value if equals else args[index + 1])

    directory = program.parent
    ca_file = directory / "cert.crt"
    cert_option = tls_paths.get("--tls-cert")
    openssl = shutil.which("openssl")
    if openssl and ca_file.is_file() and cert_option and subprocess.run([
        openssl, "verify", "-purpose", "sslserver", "-no-CApath", "-CAfile", str(ca_file), cert_option[2],
    ], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
        return

    ca = read_ca_certificate()
    if ca is None:
        return
    token = enroll_star(directory, ca)
    for option, name in (("--tls-cert", "star.crt"), ("--tls-key", "star.key")):
        path = str(directory / name)
        if option not in tls_paths:
            args.extend((option, path))
        else:
            index, equals, _ = tls_paths[option]
            if equals:
                args[index] = f"{option}={path}"
            else:
                args[index + 1] = path
    update_credentials(env_file, {"POLARIS_TOKEN": token})
    write_config(unit, contents.replace(command, service_command(program, args), 1), mode=0o644)


def migrate_settings(legacy: str, program: Path, old_env: Path, env_file: Path) -> list[str]:
    _, args = read_service_command(legacy, program)
    credentials = old_env.read_bytes()
    files = {
        "--registry": ("stars.json", 0o600),
        "--tls-cert": (f"{program.stem}.crt", 0o644),
        "--tls-key": (f"{program.stem}.key", 0o600),
        "--ca-bundle": (f"{program.stem}-ca.crt", 0o644),
    }
    copies = []
    for flag, (name, mode) in files.items():
        if flag not in args:
            continue
        index = args.index(flag) + 1
        if index == len(args):
            raise ValueError(f"missing {flag} in the previous service command")
        source, destination = Path(args[index]), program.with_name(name)
        if source != destination and (flag != "--registry" or source.exists()) and not destination.exists():
            copies.append((destination, source.read_bytes(), mode))
        args[index] = str(destination)
    for destination, contents, mode in copies:
        write_config(destination, contents, mode=mode)
    if not env_file.exists():
        write_config(env_file, credentials)
    return args


def configure_service(component: str, program: Path, scope: str) -> tuple[Path, Path | None]:
    config_home = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
    if not config_home.is_absolute():
        config_home = Path.home() / ".config"
    config_home = config_home.resolve()
    directory = program.parent
    old_env = config_home / "constellation" / component / "service.env"
    env_file = directory / f"{component}.env"
    user_unit = config_home / "systemd" / "user" / f"constellation-{component}.service"
    unit = directory / user_unit.name
    link = Path("/etc/systemd/system") / unit.name if scope == "system" else user_unit
    previous_unit = user_unit if scope == "system" and user_unit.is_file() else None
    target = "multi-user.target" if scope == "system" else "default.target"
    legacy = None
    if not unit.exists() and old_env.is_file():
        candidate = link if link.is_file() and not link.is_symlink() else previous_unit
        if candidate is not None:
            previous_config = candidate.read_text(encoding="utf-8")
            if f"EnvironmentFile={unit_value(str(old_env))}\n" in previous_config:
                legacy = previous_config
    replace_legacy = legacy is not None and link.is_file() and not link.is_symlink()
    if (link.exists() or link.is_symlink()) and not (link.is_symlink() and link.resolve() == unit) and not replace_legacy:
        raise ValueError(f"{link} belongs to a different installation")

    if component == "star" and (directory / "pairing.json").is_file():
        if not env_file.exists():
            write_config(env_file, "")
        if not unit.exists():
            write_unit(unit, target, program, [], env_file)
        link_service(unit, link, replace_legacy=replace_legacy)
        print("Using outbound HTTPS. Star will not open a listening port.")
        return unit, previous_unit

    if unit.is_file():
        current = unit.read_text(encoding="utf-8")
        previous_target = "default.target" if scope == "system" else "multi-user.target"
        if (
            f"WantedBy={target}\n" in current or f"WantedBy={previous_target}\n" in current
        ):
            if ask("Replace the existing service configuration? (yes/no)", "no") != "yes":
                if f"WantedBy={previous_target}\n" in current:
                    write_config(unit, current.replace(f"WantedBy={previous_target}\n", f"WantedBy={target}\n", 1), mode=0o644)
                offer_star_enrollment(unit, program, env_file)
                link_service(unit, link, replace_legacy=False)
                print(f"Kept the existing service settings at {unit}")
                return unit, previous_unit

    if legacy is not None and ask("Reuse the existing service settings? (yes/no)", "yes") == "yes":
        args = migrate_settings(legacy, program, old_env, env_file)
        write_unit(unit, target, program, args, env_file)
        offer_star_enrollment(unit, program, env_file)
        link_service(unit, link, replace_legacy=replace_legacy)
        return unit, previous_unit

    local_ip = detect_local_ip()
    default_host = local_ip if shutil.which("openssl") or (directory / f"{component}.crt").is_file() else "127.0.0.1"
    if default_host != local_ip:
        print(f"Detected {local_ip}. The default is loopback until a TLS certificate is available.")
    host = listen_address(default_host)
    port = listen_port("8450" if component == "star" else "8440")
    saved = read_credentials(env_file)
    enrolled_token = ""
    if component == "polaris":
        managed = shutil.which("openssl") is not None and ask("Use the Polaris CA for HTTPS and Star enrollment? (yes/no)", "yes") == "yes"
        authority = directory / "cert.crt"
        if managed:
            cert_ip = local_ip if ipaddress.ip_address(host).is_unspecified else host
            print(f"Primary IP for the Polaris certificate: {cert_ip}")
            extra_ips = ask("Additional Polaris certificate IPs (comma-separated)")
            tls_command = [sys.executable, str(program), "tls", "--ip", cert_ip]
            for value in extra_ips.split(","):
                if value.strip():
                    tls_command.extend(("--ip", value.strip()))
            subprocess.run(tls_command, check=True)
            print(f"Public CA certificate for Stars: {authority}")
        star_cert = directory / "star.crt"
        polaris_ca = directory / "polaris-ca.crt"
        existing_ca = polaris_ca if polaris_ca.is_file() else star_cert
        ca_bundle = ask("Additional CA bundle for existing Stars", str(existing_ca) if existing_ca.is_file() else "")
        args = ["serve"]
        certs = authority.read_bytes().strip() if managed else b""
        if ca_bundle:
            ca_path = Path(ca_bundle).expanduser().absolute()
            ssl.create_default_context(cafile=ca_path)
            previous_certs = ca_path.read_bytes().strip()
            certs = previous_certs if not certs or certs in previous_certs else certs + b"\n" + previous_certs
        if certs:
            write_config(polaris_ca, certs + b"\n", mode=0o644)
            args += ["--ca-bundle", str(polaris_ca)]
        if managed:
            args += ["--enroll", "--tls-cert", str(directory / "polaris.crt"), "--tls-key", str(directory / "polaris.key")]
        else:
            args += tls_options(host, local_ip, directory, component)
        keys = ("POLARIS_TOKEN", "POLARIS_ADMIN_TOKEN")
    else:
        ds4 = ask("DwarfStar4 URL", "http://127.0.0.1:8000")
        unsloth = ask("Unsloth Studio URL", "http://127.0.0.1:8888")
        args = ["--ds4-url", ds4, "--unsloth-url", unsloth]
        keys = ("POLARIS_TOKEN", "UNSLOTH_API_KEY", "DS4_API_KEY")
        keys += tuple(key for key in ("OLLAMA_API_KEY", "COMFY_API_KEY") if key in saved or os.environ.get(key))
        ca = read_ca_certificate()
        if ca:
            enrolled_token = enroll_star(directory, ca)
            args += ["--tls-cert", str(directory / "star.crt"), "--tls-key", str(directory / "star.key")]
        else:
            print("Use the POLARIS_TOKEN generated by Polaris in polaris.env.", file=sys.stderr)
            if not saved.get("POLARIS_TOKEN"):
                saved["POLARIS_TOKEN"] = polaris_token(directory)
            args += tls_options(host, local_ip, directory, component)
    args += ["--host", host, "--port", str(port)]
    creds = {key: enrolled_token if key == "POLARIS_TOKEN" and enrolled_token
             else credential(key, saved, generate=component == "polaris") for key in keys}
    write_config(env_file, "".join(f"{key}={json.dumps(value)}\n" for key, value in creds.items()))
    write_unit(unit, target, program, args, env_file)
    link_service(unit, link, replace_legacy=replace_legacy)
    return unit, previous_unit


def enable_service(unit: Path, scope: str, previous_unit: Path | None) -> None:
    systemctl = shutil.which("systemctl")
    scope_option = f"--{scope}"
    if systemctl is None or subprocess.run([systemctl, scope_option, "daemon-reload"]).returncode:
        logging.warning("phase=enable error=systemd_unavailable scope=%s", scope)
        print(f"The systemd {scope} manager is unavailable. When available, run: systemctl {scope_option} enable --now {unit.name}")
        return
    if previous_unit is not None and any(
        subprocess.run([systemctl, "--user", check, "--quiet", previous_unit.name],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
        for check in ("is-active", "is-enabled")
    ):
        if ask("Stop and disable the existing user service? (yes/no)", "yes") != "yes":
            print(f"The system unit is ready at {unit}. Stop and disable the user service before enabling it.")
            return
        subprocess.run([systemctl, "--user", "disable", "--now", previous_unit.name], check=True)
    active = subprocess.run([systemctl, scope_option, "is-active", "--quiet", unit.name]).returncode == 0
    subprocess.run([systemctl, scope_option, "enable", "--now", unit.name], check=True)
    if active:
        subprocess.run([systemctl, scope_option, "restart", unit.name], check=True)
    logging.info("phase=enable status=enabled restart=%s", active)
    print(f"Enabled and started {unit.name} as a {scope} service")


sys.stdin = os.fdopen(3, encoding="utf-8")
log_path = Path(sys.argv[2]).parent / "logs" / (sys.argv[1] + "-install.log")
os.umask(0o077)
handler = logging.handlers.RotatingFileHandler(log_path, maxBytes=5 * 1024**2, backupCount=4, encoding="utf-8")
logging.Formatter.converter = time.gmtime
logging.basicConfig(handlers=[handler], level=logging.INFO, datefmt="%Y-%m-%dT%H:%M:%S",
                    format="%(asctime)sZ %(levelname)s pid=" + sys.argv[4] + " %(message)s")
try:
    scope = sys.argv[3]
    if scope == "auto":
        scope = "system" if os.geteuid() == 0 else "user"
    if scope == "system" and os.geteuid() != 0:
        raise ValueError("run the installer as root to configure a system service")
    component = sys.argv[1]
    logging.info("phase=configure scope=%s", scope)
    unit, previous_unit = configure_service(component, Path(sys.argv[2]), scope)
    if prepare_credentials(component, unit, scope):
        logging.info("phase=enable scope=%s", scope)
        enable_service(unit, scope, previous_unit)
    else:
        logging.warning("phase=credentials status=pending")
except (OSError, ValueError, http.client.HTTPException, subprocess.CalledProcessError) as error:
    cause = error.__cause__ or error
    logging.error("phase=service error=%s errno=%s exit=%s", type(cause).__name__,
                  getattr(cause, "errno", None), getattr(cause, "returncode", None))
    sys.exit(f"Constellation: service setup failed: {error}")
PY
fi
