# Constellation

Constellation connects machines that run models locally. **Polaris** keeps the node registry and checks node availability. **Star** runs on each node, detects the ready backend, and forwards requests to DwarfStar4 (`ds4-server`) or Unsloth Studio. Each node runs one backend at a time to stay within its RAM budget.

Polaris and Star require **Python 3.11 or later** and use only the standard library. Direct inference through Star and the Polaris registry are available now. The task queue and scheduler are planned.

## Install on Linux

Install Polaris first. Each command downloads and runs the installer while leaving the terminal available for setup prompts.

```bash
# Central server
installer=$(wget -qO- https://raw.githubusercontent.com/Lamerone-net/Constellation/main/install.sh) && sh -c "$installer" constellation-install polaris

# Each compute node
installer=$(wget -qO- https://raw.githubusercontent.com/Lamerone-net/Constellation/main/install.sh) && sh -c "$installer" constellation-install star
```

The installer keeps the executable Python file and all component configuration in `~/constellation`. It creates this directory if needed. Use `--dir /path` to choose another directory, or `--dir .` to install in the current directory. Use `--ref TAG_OR_COMMIT` to select a Python file version. Run the installer again to update the program while preserving the existing configuration and registry.

### Enroll Stars with the shared CA

During Polaris setup, accept **Use the Polaris CA for HTTPS and Star enrollment**. With OpenSSL installed, this generates the public CA certificate `cert.crt`, its private key `cert.key`, and the HTTPS certificate for Polaris. Keep `cert.key` on Polaris. To enable enrollment on an existing Polaris installation, rerun the installer, choose to replace the service configuration, and accept the CA setup.

If clients use more than one Polaris IP, add the other addresses at **Additional Polaris certificate IPs**. To update the certificate on an existing installation, repeat `--ip` for every required address and restart Polaris. This keeps the same CA and private key.

```bash
cd ~/constellation
./polaris.py tls --ip 192.0.2.10 --ip 192.168.50.10
systemctl restart constellation-polaris.service
```

On Polaris, register the Star's IP and issue a one-time enrollment code:

```bash
cd ~/constellation
./polaris.py stars set spark-01 192.0.2.20 --port 8450
./polaris.py stars enroll spark-01
cat cert.crt
```

On the Star, run the installer. Paste the entire `cert.crt`, including its `BEGIN` and `END` lines. Enter the Polaris HTTPS URL with the IP used in its certificate. The installer checks the HTTPS connection before asking for the one-time code. The code is valid for 15 minutes and the prompt hides what you type or paste. Star creates or reuses its local private key, receives a certificate signed for the IP entered in the registry, and saves the shared `POLARIS_TOKEN` in `star.env`.

Use the same public `cert.crt` for every Star and a separate enrollment code for each one. Polaris trusts the CA, so you can add Stars without copying each node's server certificate to Polaris. When upgrading an existing Star, you can keep or reuse its service settings. The installer offers enrollment if its current certificate is still outside the shared CA.

### Set up a systemd service

In a terminal, the installer prompts for a listen address, port, and component settings. Press Enter to accept each default. It proposes the detected LAN IP and port `8450` for Star or `8440` for Polaris. If you skip managed TLS and use a LAN listener, supply a certificate and key or accept the defaults to generate a self-signed certificate with OpenSSL. The address defaults to loopback when a local IP or TLS setup is unavailable.

The Polaris installer generates `POLARIS_TOKEN` and `POLARIS_ADMIN_TOKEN` in `~/constellation/polaris.env` if they are missing. For a Star that skips enrollment, copy only `POLARIS_TOKEN` into `star.env` or enter it at the installer prompt. If both components share their installation directory, Star can read it from `polaris.env`. An existing token is kept on reinstall unless you enroll the Star with Polaris, which installs that server's shared token. Credential files use permissions `0600`.

For existing Stars with self-signed certificates, provide their public certificates in the additional CA bundle when configuring Polaris. The installer combines that bundle with the managed CA. Set `UNSLOTH_API_KEY` on each Star that uses Unsloth Studio.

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
| `POLARIS_TOKEN` | Polaris and every Star it manages | Generated by Polaris and shared with its Stars. |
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
