# Constellation

[![Checks](https://github.com/Lamerone-net/Constellation/actions/workflows/checks.yml/badge.svg?branch=main)](https://github.com/Lamerone-net/Constellation/actions/workflows/checks.yml)

Constellation gives clients one REST API for running inference across local machines. Submit a prompt, get a UUID, and use it to check progress or retrieve the result.

**Watch Constellation in action** · 3 min 40 sec · English narration and captions

https://github.com/user-attachments/assets/646e21b0-eebd-41a1-9baa-b123319f4095

> **Confidentiality and responsible use.** Operators must keep prompts, documents and results confidential. Only use Stars whose owners you trust. Administrators can modify a server to copy content. Star owners are responsible for their systems and users are responsible for selecting the service and submitting authorized data. Read the [privacy notice](PRIVACY.md) before sending any material. It is also available in summary via `GET /v1/privacy`, `./polaris.py privacy` and `./star.py --privacy`.

**Polaris** uses PostgreSQL for new interactive installations and supports existing SQLite queues. Each **Star** runs on a compute node, reports its capabilities and executes jobs. Both programs ship as single Python files for Python 3.11+. Star uses the standard library. PostgreSQL support uses Psycopg 3.

**[PostgreSQL and federation guide](docs/federation.md)** · Keep requests local by default. Share selected work through a separate replicated database with automatic scheduler handoff, client retries and optional Star failover.

**[Queue limits and compute sharing](docs/sharing.md)** · Keep your Stars private, reserve capacity for your team or lend one idle machine to a trusted partner. Polaris compares recent compute use across organizations, users and workload classes. The owner gets first choice when a Star becomes free.

[Install on Linux](#install-on-linux) · [Public status](#public-status) · [Star setup](#set-up-a-star) · [Diagnostics](#diagnose-an-installation-or-job) · [Send a prompt](#send-a-prompt-through-polaris) · [Configure engine switching](#configure-engine-switching) · [Manage users and statistics](#manage-users-and-statistics)

## How it works

Imagine three machines running DwarfStar4. Ten text prompts arrive, followed by two vision requests and one video job. As workers become free, Polaris can leave one on text generation, switch a second to Unsloth for vision and prepare a third for a ComfyUI video workflow.

```mermaid
flowchart LR
    C["Client"] -->|"Submit a prompt"| P["Polaris · Task queue"]
    P -->|"Text"| A["Star A · DwarfStar4"]
    P -->|"Vision"| B["Star B · Unsloth Studio"]
    P -->|"Video"| D["Star C · ComfyUI"]
    P -->|"Status and result by UUID"| C
```

Star checks that the current job has finished before changing engines. Polaris waits for the new model or workflow to be ready before dispatching. Each node needs enough memory for one active engine at a time. The [mixed queue integration test](tests/test_queue.py) exercises this scenario with simulated engines.

| Engine | What Star can run | How Star checks readiness |
| --- | --- | --- |
| DwarfStar4 | Text and supported vision requests | Served model IDs and input modalities |
| Unsloth Studio | Text and vision chat | Loaded generation models and configured capabilities |
| Ollama | Text and vision chat | Installed tags, models in memory and reported capabilities |
| ComfyUI | Image and video workflows | Local workflow, model catalog and queue availability |

Automatic switching uses optional local systemd profiles. ComfyUI loads weights as the workflow runs. Built-in presets transfer supported media to Polaris. Operators of custom workflows manage their own media files.

## Public status

Open **`https://polaris.example.org/status`** in a browser. Polaris serves the same read-only page at `/` and a JSON snapshot at `/v1/public/status`. All three routes work without credentials on the existing listener. The page refreshes every 15 seconds and public requests share a five-second cache. Use `serve --no-public-status` to turn off the public view. Existing installations also get the public routes when upgraded.

These screenshots use simulated data from two Polaris gateways and four Stars. In the desktop view, three tasks are running and eight are waiting.

![Desktop federation status with both gateways online and three of six slots in use](docs/images/status-desktop.png)

<details>
<summary>Mobile view when a Star goes offline</summary>

The federation reports degraded service. Star 04 stays visible, but its slot drops out of the available capacity and its old readings disappear.

<img src="docs/images/status-mobile.png" width="360" alt="Mobile status showing Star 04 offline and three of five slots in use">

</details>

```sh
curl -fsS https://polaris.example.org/v1/public/status
```

- A federation gateway displays the shared queue, every enabled Polaris and each registered, non-revoked federated Star. Each gateway's counts represent tasks submitted through it. The scheduler can assign them to any eligible Star. A disconnected gateway returns an unavailable page and HTTP 503 instead of exposing local work.
- A standalone Polaris displays its own queue, outbound Stars and legacy registered workers. Use HTTP only on loopback, for example `http://127.0.0.1:8440/status` with a local HTTP listener. Keep HTTPS for network access.
- The page shows numbered labels, connection state, slot use and CPU, memory and peak GPU utilization rounded to five percentage points. A dash means no current reading. Occupied slots include reservations and capacity withheld by an idle-sharing worker. Labels can change when membership changes. Offline, unavailable and stale readings do not add capacity.
- No addresses, real node names, credentials, clients, task identifiers, prompts, model names or results are published. Visitors can still observe fleet size and activity over time. Review the [privacy notice](PRIVACY.md) before opening access.

### Public access behind Nginx

If your virtual host restricts access by IP, keep the current rules for the API. Add [exact locations](https://nginx.org/en/docs/http/ngx_http_core_module.html#location) for the public page and JSON only. The example uses an existing HTTPS backend with a certificate for `polaris.internal.example`. Substitute your verified upstream and CA path. For a loopback-only plaintext backend on the same host, use `http://127.0.0.1:8440` and omit the upstream TLS directives.

```nginx
# Inside the existing HTTPS server block
location = /status {
    allow all;
    limit_except GET { deny all; }
    proxy_set_header Authorization "";
    proxy_ssl_verify on;
    proxy_ssl_trusted_certificate /etc/nginx/polaris-ca.crt;
    proxy_ssl_server_name on;
    proxy_pass https://polaris.internal.example:8440/status;
}
location = /v1/public/status {
    allow all;
    limit_except GET { deny all; }
    proxy_set_header Authorization "";
    proxy_ssl_verify on;
    proxy_ssl_trusted_certificate /etc/nginx/polaris-ca.crt;
    proxy_ssl_server_name on;
    proxy_pass https://polaris.internal.example:8440/v1/public/status;
}
```

Check [Nginx access rule inheritance](https://nginx.org/en/docs/http/ngx_http_access_module.html#allow). Validate with `nginx -t` before reloading. From an external network, check that `/status` loads and an anonymous `GET /v1/stars` is still denied.

## Install on Linux

Install Polaris first. You need Python 3.11+, `wget`, OpenSSL for managed certificates and systemd for service setup. Use the optional [Star wizard](#set-up-a-star) or keep your current inference services.

**Upgrading an existing installation?** Update Polaris first. Existing SQLite databases stay in place until you [migrate during a maintenance window](docs/federation.md#migrate-an-existing-polaris). Move one idle Star at a time. See [pairing and migration](#pair-a-star-behind-a-firewall).

For a new local PostgreSQL database, install Docker with Compose and Python pip. The interactive Polaris installer offers this setup by default. Use `polaris --init` as installer arguments to select it explicitly. An existing standalone database can also be supplied via a private connection file.

```bash
# Central server
installer=$(wget -qO- https://raw.githubusercontent.com/Lamerone-net/Constellation/main/install.sh) && sh -c "$installer" constellation-install polaris

# Each compute node
installer=$(wget -qO- https://raw.githubusercontent.com/Lamerone-net/Constellation/main/install.sh) && sh -c "$installer" constellation-install star
```

The installer keeps the executable Python file and all component configuration in `~/constellation`. It creates this directory if needed. Use `--dir /path` to choose another directory, or `--dir .` to install in the current directory. Use `--ref TAG_OR_COMMIT` to select a Python file version. Run the installer again to update the program while preserving the existing configuration and registry.

### Pair a Star behind a firewall

Paired Stars initiate all traffic. Only Polaris needs a reachable HTTPS endpoint. You can mix paired nodes and existing IP-based nodes. New interactive Star installations offer pairing by default. Keep the existing service settings for legacy nodes until you are ready to migrate them.

1. Update Polaris first. Run `./polaris.py stars pair` in the Polaris installation directory while the service is running. The CLI uses the same local registry directory and database as the service. It opens a three-minute window for one pairing request.
2. On Star run `./star.py --pair` or use the installer's `star --pair` option. Enter the Polaris hostname, for example `polaris.example.org`, and a unique Star name. The default HTTPS port is 443. For a private CA use `./star.py --pair --pair-ca ./cert.crt` and an origin such as `https://192.0.2.10:8440` with a matching certificate.
3. Compare the fingerprints on the two consoles. Approve only a match. Enter the eight-digit code on Star within 60 seconds. Input is hidden. Three incorrect attempts close the session.
4. The installer starts the service. If you paired an existing Star directly, restart it when idle with `systemctl restart constellation-star.service`. A successful pairing saves a private `pairing.json` next to `star.py`. Protect it like a password. Only the digest of the Star's random token is stored on Polaris.
5. Check `./polaris.py stars info worker-01` on Polaris and `./star.py --logs` on Star. Check inventory readiness separately from the connection state.

A paired Star does not listen on port 8450 or require a shared token, a local TLS server certificate or an entry in `stars.json`. Its existing backend credentials still apply. To migrate a registered ID, wait for that node to become idle, stop its service, record its old address, remove its legacy entry with `./polaris.py stars remove worker-01`, then pair it. Keep the other nodes running. Pairing never overwrites an existing ID. To roll back, revoke and remove the pairing on Polaris, move the local pairing file to secure backup, restore the old registry entry and restart the original service with its TLS settings.

```sh
./polaris.py stars list
./polaris.py stars info worker-01
./polaris.py stars disable worker-01
./polaris.py stars enable worker-01
./polaris.py stars refresh worker-01
./polaris.py stars unload worker-01
./polaris.py stars revoke worker-01
./polaris.py stars remove worker-01
```

Disable pauses new work while existing jobs finish. Unload requests a stop of managed units on an idle Star. Revoking a token permanently blocks its use. To pair the same name again, remove the old record after any assignments settle. A replacement pairing on Star does not revoke the previous credential on its old Polaris.

#### Reverse proxy

Allow outbound workers to reach only the three POST routes under `/v1/worker/` through the public HTTPS virtual host. Keep administrator and client routes under their existing access controls. A server-wide IP allowlist can also block remote workers. Configure a separate [Nginx location with its own access rules](https://nginx.org/en/docs/http/ngx_http_access_module.html) for the worker routes. Forward the Authorization header, allow a [read timeout](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_read_timeout) above 25 seconds and set [client_max_body_size](https://nginx.org/en/docs/http/ngx_http_core_module.html#client_max_body_size) to 34m for large reports. Use verified HTTPS to a network upstream or HTTP to a loopback-only Polaris listener on the same host. Rate-limit pairing attempts and keep request bodies and credentials out of proxy logs.

### Set up a Star

For a new Linux system service, run the installer as root. The optional wizard runs before pairing. Start pairing on Polaris **after** the engine downloads.

```sh
installer=$(wget -qO- https://raw.githubusercontent.com/Lamerone-net/Constellation/main/install.sh) && sh -c "$installer" constellation-install star --init
```

On an existing installation, preview the plan first. Applying presets requires Linux, a root-owned installation path, systemd system units and the default local engine ports. Stop affected engines during maintenance. Restart Star when idle to read new profiles. Existing manual services can continue using [manual profiles](#configure-engine-switching).

```sh
cd ~/constellation
./star.py --detect
./star.py --init --dry-run
./star.py --init
systemctl restart constellation-star.service
./star.py --status
./star.py --doctor
```

Choose **minimal** for a small text model, **recommended** for a selection based on memory and disk, **custom** to choose individual engines and models, or **manage** to inspect existing profiles. Review the plan before accepting. A preview never downloads models.

```sh
./star.py --init --select ollama,unsloth,comfy,ds4 --download hybrid --dry-run
./star.py --init --mode minimal --download preload --dry-run
./star.py --init --select ollama --model-set text,coding,vision --download on-demand --dry-run
```

| Engine | Model aliases | Deployment |
| --- | --- | --- |
| Ollama | `tiny`, `text`, `large`, `coding`, `vision` | [Docker](https://docs.ollama.com/docker) with a local model store |
| Unsloth Studio | `studio` | Isolated [Studio CLI](https://unsloth.ai/docs/basics/api) with Qwen3 4B GGUF and tools disabled |
| DwarfStar4 | `flash` | Native build for [DGX Spark](https://github.com/antirez/ds4/blob/main/docs/DGX_SPARK.md), [Strix Halo](https://github.com/antirez/ds4/blob/main/docs/STRIX_HALO.md) or generic CUDA. Flash Q2 weights use about 81 GiB |
| ComfyUI | `image`, `video` | Local [ComfyUI](https://github.com/Comfy-Org/ComfyUI) Docker build. SD 1.5 produces PNG files and Wan 2.1 produces short animated WebP files |

**Hybrid** downloads the first model and defers the others. **Preload** downloads every selected model. Both set an initial profile on a new installation. **On-demand** waits for Polaris to select an approved profile. Allow enough queue time for downloads or preload large weights. Review upstream licenses before deploying models.

The wizard reserves 5 GiB of disk and budgets for one active model. Model and image sizes are estimates. Check Docker storage separately if it uses another filesystem. On Strix Halo the [GPU memory mapping limit](https://rocm.docs.amd.com/en/latest/reference/system-optimization/rdna3-5.html) can constrain the selection. Install compatible GPU drivers, CUDA or HIP build tools for DS4 and the NVIDIA Container Toolkit for GPU containers as appropriate. The wizard can install missing Docker and basic build packages via apt. It leaves kernel options and GPU drivers unchanged.

Star saves `hardware.json`, `engines.json`, units, `engines/`, `models/`, `workflows/` and `outputs/` beside the program. Docker keeps images in its own storage. To recover from an interruption, repeat the same command. Star reuses installed engines and resumes partial HTTP transfers when the source supports ranges. It checks SHA-256 for downloaded Hugging Face files. Ollama manages its own downloads.

```sh
./star.py engines list
./star.py models available
./star.py models list
./star.py engines install ollama
./star.py engines update ollama
./star.py models install coding
./star.py models remove coding
```

Put global flags such as `--dry-run` or `--yes` before `models` or `engines`. Updates refresh images or rebuild the versions selected by this Star release. Removal deletes the selected preset and its local weights. It leaves engine units, outputs and manual profiles intact.

### Diagnose an installation or job

Run the relevant commands in each installation directory. The log viewers default to the last 80 lines of the current file.

```sh
./star.py --logs install
./star.py --logs setup
./star.py --logs --lines 200
./polaris.py logs install
./polaris.py logs --lines 200
```

| File in `logs/` | When to use it |
| --- | --- |
| `star-install.log`, `polaris-install.log` | File installation, TLS enrollment, HTTP status and systemd activation |
| `star-setup.log` | Hardware plan, engine builds, model transfer progress and setup errors |
| `polaris.log` | Queue, node availability, assignment, retries and final task state |
| `star.log` | Engine changes, deferred downloads, HTTP failures, job duration and backend errors |

Logs use UTC and rotate at 5 MiB with four backups per file. Runtime logs follow the database directory. Use the same `--registry` or `--db` option for nondefault locations. Match the task UUID on both hosts and check each assigned job ID.

```sh
grep -F -- "task_id=$TASK_ID" logs/polaris.log*
grep -F -- "task_id=$TASK_ID" logs/star.log*
tail -F logs/star.log
```

Request bodies, authorization headers, model replies, enrollment codes and raw process output stay out of these files. Third-party logs have their own policies. Review logs before sharing. For service startup issues also inspect `systemctl status constellation-star.service` or the relevant engine unit.

### Enroll Stars with the shared CA

This section covers legacy IP-based nodes only. Decline outbound pairing in the interactive installer to use this mode.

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

The Polaris installer generates `POLARIS_TOKEN` and `POLARIS_ADMIN_TOKEN` in `~/constellation/polaris.env` if they are missing. For a legacy Star that skips certificate enrollment, supply only `POLARIS_TOKEN` in `star.env` or enter it at the prompt. Paired Stars authenticate using their own `pairing.json`. Credential files use permissions `0600` on Linux.

For existing Stars with self-signed certificates, provide their public certificates in the additional CA bundle when configuring Polaris. The installer combines that bundle with the managed CA. Set `UNSLOTH_API_KEY` for manually managed Studio services. The Studio preset reads its own local CLI key.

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

## Send a prompt through Polaris

Check the admin probe for `slots_total` and `types` on ready nodes. Older gateways can answer health checks but cannot accept jobs.

On the Polaris server, issue one key per client. The create command prints a JSON object with `client_id` and `api_key` once. Give the client only its API key. Polaris stores its SHA-256 digest in the selected database. Key changes take effect on subsequent requests without a restart.

```bash
cd ~/constellation
./polaris.py users create --name workstation
./polaris.py users list
```

From the client, use a publicly trusted HTTPS endpoint such as a reverse proxy in front of Polaris. The following Bash example uses Python to extract the UUID.

```bash
BASE=https://polaris.example.org
read -rs -p 'Client API key: ' API_KEY
echo
TASK=$(curl -fsS "$BASE/v1/prompts" \
  -H "Authorization: Bearer $API_KEY" -H 'Content-Type: application/json' \
  -d '{"type":"llm","prompt":"What is 7 times 8? Reply with the number."}' \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["uuid"])')
echo "$TASK"
curl -fsS -H "Authorization: Bearer $API_KEY" "$BASE/v1/prompts/$TASK?wait=30&include_raw=false"
```

Submission returns HTTP 202 after the database commit. Repeat the GET while the status is `queued`, `dispatched` or `running`. Read `output.text`, `output.served_by`, `output.timing.inference_ms` and, when reported, `output.usage.prompt_tokens` and `output.usage.completion_tokens`. A client can list its own requests with `GET /v1/prompts` and cancel one with `DELETE /v1/prompts/{uuid}`. The admin token can read all tasks and inspect the registry. Submission and cancellation require a client key.

Send either a text `prompt` or a `messages` array. Use optional `service`, `model` and `target_star` constraints to narrow routing. For example, add `"service":"ds4","model":"deepseek-v4-flash"` to select a compatible DS4 worker. Put backend options such as `max_tokens` inside `params`.

Star advertises `llm` by default. For vision, send the backend's native multimodal chat messages and use a vision profile or a model that advertises vision. The `--vision` flag provides a fallback for older catalogs. ComfyUI handles `image` and `video` through local workflows. For a local simulation, start Star with `--mock-delay-ms 500` and request `"service":"mock"`. The mock accepts all five types including `sound` and echoes text for testing.

Each Star has one slot by default. Set `--slots` to match backend capacity. Polaris polls direct workers every five seconds (`serve --poll-interval`) and expires queued requests after one hour (`--queue-timeout`). Polaris schedules cleanup of terminal tasks after 30 days. Updated Stars remove content after confirmed delivery. Deduplication records and unacknowledged terminal jobs expire after seven days. A network partition can cause a second execution on another node. Polaris commits at most one result per task. Use `target_star` to restrict the task to a particular trusted machine.

### What happens if a client sends 1,000 prompts?

With an empty queue and no free Stars, a standard user gets ten accepted requests and 990 HTTP 429 responses. Other users can still submit within the organization and queue limits. The defaults are 30 accepted requests per minute per key (`serve --rate-limit`), ten waiting and two in flight per user. These defaults also apply to existing accounts after upgrade. Choose a larger profile for existing batch clients before resuming submissions.

```sh
./polaris.py users update CLIENT_ID --profile premium
./polaris.py organizations list
./polaris.py organizations report
```

Organizations start private. Existing accounts and unassigned Stars share one organization called `default`. Set up separate organizations before inviting another team. [Configure a three-Star reserve and a one-Star partner](docs/sharing.md#three-stars-and-a-partner-with-one) or [offer a local Star to the federation](docs/sharing.md#offer-a-local-star-without-moving-its-local-queue). Compute credits are simulated and have no effect on access.

## Manage users and statistics

Run these commands in the Polaris installation directory as the service operator. Each user has a stable `client_id` and an individual bearer key. Save the `api_key` printed at creation. Use the UUID from `users list` for changes. Names are display labels.

```bash
./polaris.py users create --name operator --role admin
./polaris.py users create --name lab --role user --requests 500 \
  --valid-from 2027-01-01T00:00:00Z --valid-until 2027-02-01T00:00:00Z
./polaris.py users list
./polaris.py users show CLIENT_ID
./polaris.py users update CLIENT_ID --name lab-west --requests 1000
./polaris.py users update CLIENT_ID --valid-until none --requests unlimited
./polaris.py users delete CLIENT_ID
```

New users default to role `user` with unrestricted dates and an unlimited total quota. Time boundaries require ISO 8601 with a timezone. The start is inclusive and the end exclusive. Use `none` to remove either boundary. Outside this window the key receives HTTP 403. Already accepted jobs can finish.

Each accepted prompt consumes one request, including prompts later cancelled, failed, expired or purged. Polls, rejected submissions and worker retries are free. `--requests` sets the lifetime ceiling. For example, increasing it from 500 to 600 grants 100 additional submissions. A ceiling of zero pauses new submissions while preserving read access. Exhaustion returns HTTP 429 with `request_limit_exceeded`. The per-minute limit applies separately. Deletion invalidates the key and keeps retained task history under its UUID. Earlier `keys` commands still work. Existing keys migrate to role `user` with usage initialized from retained requests.

Admins can manage users, configure Star addresses and inspect aggregate statistics. Treat admin keys as infrastructure credentials. The local CLI and the configured `POLARIS_ADMIN_TOKEN` provide administrator access even before the first named admin exists.

```bash
./polaris.py stats
./polaris.py stats --since 2027-01-01T00:00:00Z --until 2027-02-01T00:00:00Z
curl -fsS -H "Authorization: Bearer $ADMIN_KEY" "$BASE/v1/stats"
```

Reports cover retained prompts by submission time, grouped by user, Star and request type. Each group includes status counts, reported input and output tokens, the number of usage reports and average inference time in milliseconds. Unassigned requests appear under a null Star ID. Quota counters outlive task retention. See the [admin HTTP routes](CONSTELLATION.md#administration) for remote management.

## Configuration

| Variable | Where to set it | Purpose |
| --- | --- | --- |
| `POLARIS_TOKEN` | Polaris and legacy Stars | Shared credential for direct connections only. |
| `pairing.json` | One paired Star | HTTPS origin, individual token, ID and optional CA path. |
| `POLARIS_ADMIN_TOKEN` | Polaris | Bootstrap access to users, Stars, statistics and all prompt reads. |
| `API_KEY` | Client | Individual bearer key issued by `polaris.py users create`. |
| `UNSLOTH_API_KEY` | Star with Unsloth Studio | API key issued by Studio. |
| `DS4_API_KEY` | Star with DS4, if required | API key sent to DwarfStar4. |
| `OLLAMA_API_KEY`, `COMFY_API_KEY` | Star, if required | Optional bearer keys for local engine endpoints. |

Pass credentials through the environment. Across hosts, use HTTPS with certificates issued by your CA. Include the IP configured in Polaris in each Star certificate's subject alternative name (SAN). See [Run on two servers over a LAN](#run-on-two-servers-over-a-lan) for commands.

### Start Star

Start one engine with a model loaded, or configure the managed profiles below. Star checks loopback ports 8000 (DS4), 8888 (Unsloth), 11434 (Ollama) and 8188 (ComfyUI). Override them with `--ds4-url`, `--unsloth-url`, `--ollama-url` and `--comfy-url`.

```bash
~/constellation/star.py
# From a repository checkout on Windows or Linux
python src/star/star.py
```

Star listens on port `8450`. `GET /v1/status` reports the service and ready models. Star forwards native routes such as `GET /v1/models` and `POST /v1/chat/completions` to the ready backend.

```bash
curl -H "Authorization: Bearer $POLARIS_TOKEN" http://127.0.0.1:8450/v1/status
```

### Configure engine switching

Discovery works with the existing Star service. To let Polaris change engines, create `engines.json` beside `star.py` on each participating node, or use `--engines PATH`. Include only local profiles the node can run, including the engine it starts with. Replace sample units and model IDs with values from that machine.

```json
{
  "profiles": [
    {"service":"ds4","model":"deepseek-v4-flash","unit":"ds4-flash.service","types":["llm"]},
    {"service":"unsloth","model":"local-vision","unit":"unsloth-vision.service","types":["vision"]},
    {"service":"ollama","model":"llama3.2:3b","unit":"ollama.service","types":["llm"]},
    {"service":"comfy","model":"video.safetensors","unit":"comfyui.service","types":["video"],
     "folder":"diffusion_models","workflow":"video.workflow.json","prompt_node":"6"}
  ]
}
```

The units must already exist and Star must have permission to start and stop them. Use `--engine-scope user` for user units. The default is system scope. Dedicate these units to Star and configure only one to start at boot. Star tracks the work it accepts and the native ComfyUI queue. Direct requests sent to other engines outside Star bypass its slot accounting.

- **DS4 and Unsloth** — Configure a unit per model that starts the engine with its weights, such as `ds4-server -m /path/to/model.gguf` or `unsloth run --model MODEL --disable-tools`. Use the exact ID exposed by `/v1/models`. DS4 can expose multiple aliases for the same weights. [DS4 server](https://github.com/antirez/ds4/blob/main/docs/SERVER.md) · [Unsloth Studio](https://unsloth.ai/docs/basics/api)
- **Ollama** — Use an installed model tag. Star preloads it through `/api/generate` and checks residency via `/api/ps`. [Ollama model loading](https://docs.ollama.com/faq#how-can-i-preload-a-model-into-ollama-to-get-faster-response-times)
- **ComfyUI** — Export the working graph in API format and place it beside the profiles file. The graph must reference the configured model filename. Set `folder` to its ComfyUI model category and `prompt_node` to the positive prompt node containing `inputs.text`. Star checks the model catalog and submits the local graph with that text replaced. Submit a text `prompt` with `"service":"comfy"` and the configured type. Custom workflows return native output metadata and retain files under operator control. Built-in presets include `output.outputs[node].images[].data_base64` for PNG or animated WebP files up to 20 MiB in total. Star removes the temporary files it collects. [ComfyUI routes](https://docs.comfy.org/development/comfyui-server/comms_routes)

After editing the profiles, restart the Star service. Query the inventory through Polaris with an administrator key. To request a specific switch manually, send the service and model from a managed profile.

```bash
systemctl restart constellation-star.service
curl -fsS -H "Authorization: Bearer $ADMIN_KEY" "$BASE/v1/stars?probe=true"
curl -fsS -H "Authorization: Bearer $ADMIN_KEY" -H 'Content-Type: application/json' \
  -d '{"service":"unsloth","model":"local-vision"}' "$BASE/v1/stars/spark-01/activate"
```

An accepted switch returns 202. Recheck `probe.activation` and `probe.services` for confirmation. A busy Star returns 409. Unknown profiles return 422. During a switch the Star pauses admission, stops managed units, checks the engine ports and starts the requested unit. A failed switch appears in `activation.error`. Check the unit and its logs before retrying. The default readiness timeout is 180 seconds (`--switch-timeout`) and a failed target has a 60-second cooldown.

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

## Run the tests

From a checkout, use a Python 3.11+ virtual environment. The queue tests start temporary loopback servers with simulated engines. The enrollment test uses OpenSSL.

```bash
python -m pip install pytest ruff mypy
ruff check .
mypy src
python -m pytest -q
```

## Documentation

- [Architecture and configuration](docs/architecture.md)
- [Specification and milestones](CONSTELLATION.md)
- [Architecture decisions](docs/decisions.md)
- [Instructions for agents](AGENTS.md)
