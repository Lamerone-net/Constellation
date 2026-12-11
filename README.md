# Constellation

Constellation connects machines that run models locally. **Polaris** keeps the node registry and checks node availability. **Star** runs on each node, detects the ready backend, and forwards requests to DwarfStar4 (`ds4-server`) or Unsloth Studio. Each node runs one backend at a time to stay within its RAM budget.

Polaris and Star require **Python 3.11 or later** and use only the standard library. Direct inference through Star and the Polaris registry are available now. The task queue and scheduler are planned.

## Install on Linux

Run the matching command on each server. Each command downloads and runs the installer while leaving the terminal available for setup prompts.

```bash
# Compute node
installer=$(wget -qO- https://raw.githubusercontent.com/Lamerone-net/Constellation/main/install.sh) && sh -c "$installer" constellation-install star

# Central server
installer=$(wget -qO- https://raw.githubusercontent.com/Lamerone-net/Constellation/main/install.sh) && sh -c "$installer" constellation-install polaris
```

The installer keeps the executable Python file and all component configuration in `~/constellation`. It creates this directory if needed. Use `--dir /path` to choose another directory, or `--dir .` to install in the current directory. Use `--ref TAG_OR_COMMIT` to select a Python file version. Run the installer again to update the program while preserving the existing configuration and registry.

### Set up a systemd service

In a terminal, the installer prompts for a listen address, port, and component settings. Press Enter to accept each default. It proposes the detected LAN IP and port `8450` for Star or `8440` for Polaris. For a LAN listener, provide a matching certificate and key or press Enter to generate a self-signed certificate with OpenSSL. The address defaults to loopback when a local IP or TLS setup is unavailable.

The installation directory contains `star.env` or `polaris.env` with permissions `0600`. The installer generates `POLARIS_TOKEN` for Star and `POLARIS_ADMIN_TOKEN` for Polaris when those values are absent. When installing on separate hosts, set the same `POLARIS_TOKEN` in both services. If Star uses a self-signed certificate, copy its public `star.crt` to the Polaris host and provide its path when asked for the CA bundle. Keep `star.key` on the Star host. Set `UNSLOTH_API_KEY` if you use Unsloth Studio.

The installer writes `constellation-star.service` or `constellation-polaris.service` in the installation directory. As root, it links the file from `/etc/systemd/system` and enables it at boot. As a regular user, it links it from the systemd user unit directory. Use `--service-scope user` to explicitly choose the user manager or `--service-scope system` as root. `--no-service` installs the program only. `--service` runs setup without a terminal and uses the defaults on end of input.

```bash
systemctl status constellation-star.service
systemctl status constellation-polaris.service
```

For user services, add `--user` to the status commands. A user service starts with the user's systemd session. To run it after logout and from boot, enable lingering with `loginctl enable-linger "$USER"`.

If an older installer created a user unit under root and could not connect to the user manager, rerun the installer as root. Accept the default to copy the existing certificate, credentials, and registry to the new directory. If the previous user unit was active or enabled, the installer asks before switching it off.

To install from a local checkout, run either command from the repository root.

```bash
sh install.sh polaris --from . --no-service
sh install.sh star --from . --no-service
```

## Configuration

| Variable | Where to set it | Purpose |
| --- | --- | --- |
| `POLARIS_TOKEN` | Polaris and Star | Shared token for requests from Polaris to Star. |
| `POLARIS_ADMIN_TOKEN` | Polaris | Token for accessing `GET /v1/stars`. |
| `UNSLOTH_API_KEY` | Star with Unsloth Studio | API key issued by Studio. |
| `DS4_API_KEY` | Star with DS4, if required | API key sent to DwarfStar4. |

Pass credentials through the environment. Across hosts, use HTTPS with certificates issued by your CA. Include the IP configured in Polaris in each Star certificate's subject alternative name (SAN). See [Run on two servers over a LAN](#run-on-two-servers-over-a-lan) for commands.

### Start Star

Start `ds4-server` or Unsloth Studio and load a model. The default endpoints are `http://127.0.0.1:8000` and `http://127.0.0.1:8888`. Override them with `--ds4-url` and `--unsloth-url`.

```bash
~/constellation/star.py
# From a repository checkout on Windows or Linux
python src/star/star.py
```

Star listens on port `8450`. `GET /v1/status` reports the service and ready models. Star forwards native routes such as `GET /v1/models` and `POST /v1/chat/completions` to the ready backend.

```bash
curl -H "Authorization: Bearer $POLARIS_TOKEN" http://127.0.0.1:8450/v1/status
```

### Register nodes in Polaris

This example uses a Star running on the same host. For a LAN node, specify its IP address and use the default HTTPS scheme.

```bash
~/constellation/polaris.py stars set local 127.0.0.1 --port 8450 --scheme http
~/constellation/polaris.py stars list
~/constellation/polaris.py serve
```

From a repository checkout, run the subcommands with `python src/polaris/polaris.py`. The first `stars set` creates `stars.json` next to `polaris.py`. Pass `--registry PATH` before the subcommand to select a different file. Git ignores the local registry. The [example registry](src/polaris/stars.example.json) shows its format.

```bash
curl -H "Authorization: Bearer $POLARIS_ADMIN_TOKEN" 'http://127.0.0.1:8440/v1/stars?probe=true'
```

The response lists each configured node and its probe result. Both programs expose `GET /v1/health` without authentication so you can check whether the process is running.

### Run on two servers over a LAN

To start the programs manually instead of using the service, start the gateway on the Star node with its certificate and key.

```bash
~/constellation/star.py --host 0.0.0.0 --tls-cert ./star.crt --tls-key ./star.key
```

On the Polaris server, replace `192.0.2.10` with the Star's IP address and provide the CA that issued its certificate.

```bash
~/constellation/polaris.py stars set spark-01 192.0.2.10 --port 8450
~/constellation/polaris.py serve --ca-bundle ./ca.crt
```

These commands bind the Polaris API to loopback. To query it from another machine, start Polaris with `--host 0.0.0.0 --tls-cert ./polaris.crt --tls-key ./polaris.key` as well, then use its HTTPS URL.

## Documentation

- [Architecture and configuration](docs/architecture.md)
- [Specification and milestones](CONSTELLATION.md)
- [Architecture decisions](docs/decisions.md)
- [Instructions for agents](AGENTS.md)
