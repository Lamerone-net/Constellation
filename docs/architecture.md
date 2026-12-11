# Constellation v1 architecture

This document describes the architecture defined in the [specification](../CONSTELLATION.md). Constellation gives clients a single entry point and distributes inference across NVIDIA DGX Spark and AMD Ryzen AI Max (Strix Halo) machines. Version 1 uses one Polaris and one Star per compute node. Each Star advertises its services, models, and slots.

## Polaris registry

[`src/polaris/polaris.py`](../src/polaris/polaris.py) ships as a single file and uses Python 3.11+ with the standard library. It reads `stars.json` from its own directory and creates it on the first `stars set`. Pass `--registry` before the subcommand to use another file. The [example registry](../src/polaris/stars.example.json) shows `star_id`, `ip` (IPv4 or IPv6), `port` (default `8450`), and `scheme` (default `https`). Git ignores the local registry that holds your real node addresses.

```bash
python src/polaris/polaris.py stars set spark-01 192.0.2.10 --port 8450
python src/polaris/polaris.py stars list
python src/polaris/polaris.py stars remove spark-01
```

`stars set` adds a node or updates an existing ID. Registry commands replace the JSON file atomically. Polaris rereads the registry on each list request, so updates take effect without restarting it. Network nodes require HTTPS. For a Star running over HTTP on the same host, for example during development, use `stars set local 127.0.0.1 --scheme http`.

The Polaris installer generates `POLARIS_ADMIN_TOKEN` for access to the node list and `POLARIS_TOKEN` for status checks and other Star requests. Use the same `POLARIS_TOKEN` in every `star.env` for this Polaris. For manual setup, pass both tokens to Polaris through the environment and share only `POLARIS_TOKEN` with Stars. Use `serve --ca-bundle` to provide the internal CA when needed. Use `--host`, `--tls-cert`, and `--tls-key` to expose Polaris on the LAN. Each Star certificate must be valid for the configured IP address.

With managed TLS enabled, Polaris creates `cert.crt` and keeps the CA key `cert.key` in its installation directory. `stars enroll STAR_ID` creates an expiring, single-use code tied to the Star's registered IP. The Star installer trusts the copy of `cert.crt` supplied by the operator, generates its private key locally, and submits a certificate signing request over HTTPS. Polaris signs a certificate for the registered IP and returns it with the shared Star token. Stars share the public CA certificate while keeping distinct server certificates and private keys. See [Star enrollment](../README.md#enroll-stars-with-the-shared-ca) for commands.

```bash
python src/polaris/polaris.py serve
curl -H "Authorization: Bearer $POLARIS_ADMIN_TOKEN" http://127.0.0.1:8440/v1/stars
curl -H "Authorization: Bearer $POLARIS_ADMIN_TOKEN" 'http://127.0.0.1:8440/v1/stars?probe=true'
```

`GET /v1/health` checks liveness without authentication. With `?probe=true`, Polaris calls `GET /v1/status` on the configured nodes in parallel. Each record gets a `probe` object with a `status` of `ready`, `unavailable`, or `unreachable`. For a ready node it also includes `service` and `models`. On-demand checks use the local registry. The dynamic registration and task assignment flows below describe the planned architecture.

## Star gateway

[`src/star/star.py`](../src/star/star.py) ships as a single file and uses Python 3.11+ with the standard library. Each node runs one backend, either `ds4-server` or Unsloth Studio, to stay within its RAM budget. Star forwards `/v1/...` requests to the ready backend and returns the original HTTP status and body, including native SSE streams.

Star forwards `GET /v1/models`, `GET /v1/models/{model_id}`, and POST requests to `/v1/chat/completions`, `/v1/completions`, `/v1/responses`, and `/v1/messages`. Availability depends on the backend version and model. For example, Unsloth documents `/v1/completions` for GGUF or MLX models. [DwarfStar4 API](https://github.com/antirez/ds4/blob/main/docs/SERVER.md) · [Unsloth API](https://unsloth.ai/docs/basics/api)

Start the chosen backend with a model loaded. Pass the token from `polaris.env` in Star's `POLARIS_TOKEN`, the Studio key in `UNSLOTH_API_KEY`, and a DS4 key in `DS4_API_KEY` if needed. Star uses each backend's own credentials for outgoing requests. If you use `unsloth run` to serve other users, start it with `--disable-tools` to disable host-side execution tools. [Unsloth configuration](https://unsloth.ai/docs/basics/api#enable-or-disable-server-side-tools)

```bash
python src/star/star.py --ds4-url http://127.0.0.1:8000 --unsloth-url http://127.0.0.1:8888
curl -H "Authorization: Bearer $POLARIS_TOKEN" http://127.0.0.1:8450/v1/status
curl -H "Authorization: Bearer $POLARIS_TOKEN" http://127.0.0.1:8450/v1/models
```

Star calls `GET /v1/models` at startup and after each `--probe-interval` delay, which defaults to 2 seconds. It identifies the backend from `owned_by`. DS4 lists IDs and aliases for its served model. For Studio, Star counts generation models with `loaded: true`. Use `--probe-timeout` if the catalog needs longer to respond. [DwarfStar4 implementation](https://github.com/antirez/ds4/blob/main/ds4_server.c) · [Unsloth implementation](https://github.com/unslothai/unsloth/blob/main/studio/backend/routes/inference.py)

`GET /v1/status` requires the token. It returns `200` with `status`, `service`, and `models` when exactly one backend is ready. When no backend is ready or both are ready, it returns `503` with `reason` and `ready_services`. In those states, requests to the proxy routes also receive `503`. An in-flight request stays on the backend connection selected when it was forwarded.

`GET /v1/health` checks the Star process without authentication. To listen on the LAN, set `--host` and provide a certificate and key with `--tls-cert` and `--tls-key`. The asynchronous job, persistence, and heartbeat flows below describe the planned architecture.

## Planned topology

```mermaid
flowchart LR
    C[Client] -->|HTTPS 8440 · prompts and results| P[Polaris]
    P -->|HTTPS 8450 · submit, read, and cancel jobs| S[One Star per machine]
    S -->|HTTPS 8441 · registration, heartbeats, and events| P
    P --- PD[(Polaris SQLite)]
    S --- SD[(Local Star SQLite)]
    S --> A[BackendAdapter]
    A --> B[Local backend]
```

## Components and data ownership

| Component | Responsibilities |
| --- | --- |
| `src/polaris/` | Exposes the Client API on port `8440` and the Star API on `8441`. Manages the Star registry, scheduling, attempts, and result retrieval. The Polaris SQLite database stores tasks, the registry, and retrieved results. |
| `src/star/` | Exposes the API on port `8450`, registers with Polaris, and sends heartbeats and events. The worker enforces the slot limit, runs jobs, and saves their states and results in a local SQLite database. |
| `star.py` integrations | Forward native DwarfStar4 and Unsloth Studio requests. For the planned worker, the specification defines an interface for health, models, generation, and best-effort cancellation, with `mock` for testing. |

The ports are configurable. Both programs use the standard library for HTTP servers and clients. The planned databases use SQLite in WAL mode behind a repository layer. See [section 11 of the specification](../CONSTELLATION.md#11-technology-stack-and-repository-structure) for the component layout.

## Task flow

1. The client sends `POST /v1/prompts` with a text prompt or chat messages. Polaris saves the task as `queued` and returns `202` with the `task_id`.
2. The scheduler evaluates tasks by descending priority, then in FIFO order. It selects an `online` Star with a healthy service, a compatible model or service default, and a free slot, subject to any `target_star` constraint. Tasks without candidates stay queued while the scheduler evaluates the next tasks.
3. Polaris sends `POST /v1/jobs`. The Star saves the job as `accepted` and returns the `job_id`. Polaris records the mapping, moves the task to `dispatched`, and reserves the slot locally until the next heartbeat. A repeated request with the same `task_id` on that Star returns the existing job as long as it is retained.
4. The worker moves the job to `running`, calls the adapter, and saves the outcome. Events report progress to Polaris. Polaris reads `GET /v1/jobs/{job_id}` to fetch the result, with fallback polling every 5 seconds by default.
5. Polaris saves the result and moves the task to `completed`. The client reads status and output from `GET /v1/prompts/{task_id}`, with optional long polling for up to 60 seconds. The saved result remains available in Polaris throughout the retention period even if the Star goes offline.

Polaris assigns `task_id` and Star assigns `job_id` as separate UUIDs. A task may have several jobs over multiple attempts. Terminal task states are `completed`, `failed`, `cancelled`, and `expired`. Terminal job states are `completed`, `failed`, and `cancelled`. Sections 4–6 of the [specification](../CONSTELLATION.md) give the full payload and route contracts.

## Scheduling and recovery

- A new task, a heartbeat showing free slots, a completed job, or the 1-second timer wakes the scheduler. The default `affinity_least_loaded` strategy prefers an already-loaded model, then a higher fraction of free slots, then the Star that received its last task longest ago. `first_free` and `round_robin` are also configurable.
- Stars send heartbeats every 10 seconds by default. After three missed intervals, Polaris marks a Star `offline`. It requeues active tasks with attempts remaining and marks the others `failed`. A `draining` Star finishes existing jobs and stops receiving assignments.
- A network error during dispatch can prompt an immediate attempt on another Star. A `409` response for lack of capacity keeps the task queued. Neither counts as an attempt. Recoverable job errors allow requeueing up to the configured limit (`max_attempts`, default 3). How attempts are counted when a Star goes `offline` remains an [open question](decisions.md#open-questions).
- An execution timeout (`timeout_s`, default 600) marks the task `failed` and sends a cancellation request to the Star. After `queue_timeout_s` (default 3600), a task that has never been assigned becomes `expired`. How the queue timeout applies after a retry remains open. If Polaris cannot reach a Star directly, it can send a cancellation in a heartbeat response.
- On restart, Polaris reloads nonterminal tasks and reconciles their states with the Stars. A restarted Star marks unfinished jobs `failed` with reason `star_restarted` and notifies Polaris so it can requeue them.
- Delivery is *at least once*. A network partition can cause the same task to run more than once. When a Star comes back online with jobs that Polaris already reassigned, Polaris requests their cancellation. It keeps the first valid result it retrieves and discards later results.

## Transport, access, and retention

| Channel | Authentication |
| --- | --- |
| Client → Polaris (`8440`) | Per-client bearer API key stored as a hash. The `client` role can see its own tasks. The `admin` role can see all tasks and manage Stars. |
| Star → Polaris (`8441`) | A distinct bearer token for each Star, bound to its identity. |
| Polaris → Star (`8450`) | The Polaris bearer token, configured on every Star. |

All three channels use HTTPS with certificates verified against an internal CA. The `/v1/health` liveness endpoints respond without authentication. By default, Polaris limits task creation to 60 requests per minute per API key. The default payload limit is 1 MB.

The planned TOML configuration is passed with `--config` and supports environment overrides (`POLARIS_…`, `STAR_…`). Secrets come from environment variables or files outside the repository. Structured logs correlate `task_id`, `job_id`, and `star_id` and omit prompt and result content by default. The default retention period is 30 days for Polaris tasks and 7 days for Star jobs.
