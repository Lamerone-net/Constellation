# Constellation — Project specification

> Reference for developers and AI agents implementing the system.
> Specification version 0.15 (draft), dated 2026-12-18.
> The deployed scheduler supports outbound workers and a legacy address registry. See [architecture](docs/architecture.md), [federation](docs/federation.md) and [compute sharing](docs/sharing.md).

---

## 0. Instructions for implementing the project

Read this entire document before writing code.

1. **Use documented LLM backend APIs.** Star forwards native requests to `ds4-server` and Unsloth Studio (§6.1). For the job worker, use the interface in §7 and a working `mock` adapter for tests. Mark unverified integrations with `# TODO: verify the actual API`.
2. **Work by milestone** (§14). Finish each milestone with passing tests and runnable code.
3. **Follow the API contracts** in §§5–6. Propose contract changes in the specification changelog.
4. **Use Python 3.11+ and type hints.** Keep secrets out of the code. Ship Polaris and Star as single files, `src/polaris/polaris.py` and `src/star/star.py`. PostgreSQL support in Polaris uses Psycopg 3. Star uses the standard library and forwards native payloads for validation by the backend.
5. When the specification leaves a choice open, choose the simplest option and record it as a short ADR in `docs/decisions.md`.

---

## 1. Objective

The local inference fleet includes two types of machines.

- **NVIDIA DGX Spark** (GB10, CUDA)
- **ASUS with AMD Ryzen AI Max "Strix Halo"** (ROCm / Vulkan)

Each worker advertises its own installed engines and approved model profiles.

Constellation **receives inference requests at a single address and distributes them** across available machines. Clients use one address. Constellation selects the machine for each task and handles queues, failures, and result collection.

### 1.1 Goals for v1

- A single entry point (Polaris) with an authenticated REST API.
- A dynamic registry of nodes (Stars) and the services and models each offers.
- A task queue that selects compatible workers by available capacity and load, and can prepare idle workers.
- UUID-based tracking for every task.
- Fault tolerance that preserves tasks when a node disappears.
- A plugin architecture for DS4, Unsloth, and future backends.

### 1.2 After v1 (roadmap, §15)

- Token streaming (SSE or WebSocket).
- An OpenAI-compatible endpoint.
- An authenticated administration dashboard.
- Distributed fine-tuning. Version 1 uses Unsloth only for inference.
- Multi-primary writes during a partition. The optional [federation](docs/federation.md) uses one writable database primary.

---

## 2. Glossary

| Term | Meaning |
|---|---|
| **Constellation** | The project as a whole. |
| **Polaris** | The central server. Receives client requests, maintains the Star registry, manages the queue, assigns tasks, and retains results. |
| **Star** | A worker node. Runs on each compute machine, exposes local LLM services, and executes tasks from Polaris. |
| **Client** | Any application that sends prompts to Polaris. |
| **Service** | An LLM backend offered by a Star, such as `ds4` or `unsloth`. |
| **Model** | A specific model served by a service, such as `qwen3-32b`. |
| **Task** | An inference request with a `task_id` (UUID) assigned by Polaris. |
| **Job** | The execution of a task on a Star, with a `job_id` (UUID) assigned by the Star. |
| **Slot** | A unit of Star capacity. The number of slots determines how many jobs can run concurrently. |
| **Heartbeat** | A periodic message from Star to Polaris reporting node status. |

> Polaris tracks the mapping between its `task_id` and the Star's `job_id`. Retrying a task on different nodes can give it several jobs over time.

---

## 3. Architecture

```
                  ┌──────────────────────────────┐
  Client ──HTTPS──▶│           POLARIS            │
  (API key)        │                              │
                   │  Client API   (port 8440)    │
                   │  Worker API   (port 8440)    │
                   │  Scheduler + Queue           │
                   │  DB (PostgreSQL or SQLite)   │
                   └───────┬───────────▲──────────┘
                           │           │
          dispatch / poll  │           │  register / heartbeat / events
          (Polaris → Star) │           │  (Star → Polaris)
                           ▼           │
        ┌──────────────────┴───────────┴───────────────────┐
        │                                                  │
  ┌─────┴──────┐        ┌────────────┐        ┌────────────┴┐
  │   STAR     │        │   STAR     │        │    STAR     │
  │ spark-01   │        │ spark-02   │        │  halo-01    │
  │ port 8450  │        │ port 8450  │        │  port 8450  │
  │ ┌────────┐ │        │ ┌────────┐ │        │ ┌────────┐  │
  │ │ DS4    │ │        │ │ DS4    │ │        │ │ DS4    │  │
  │ │Unsloth │ │        │ │Unsloth │ │        │ │Unsloth │  │
  │ └────────┘ │        │ └────────┘ │        │ └────────┘  │
  │ SQLite DB  │        │ SQLite DB  │        │ SQLite DB   │
  └────────────┘        └────────────┘        └─────────────┘
```

### 3.1 Communication flows

Polaris and Star communicate in both directions on separate ports.

| Direction | Purpose | Endpoint |
|---|---|---|
| Client → Polaris | Submit prompts, check status, and retrieve results | Client API, port 8440 |
| Star → Polaris | Pairing, inventory, assignments and reports | Polaris HTTPS origin, port 8440 or proxy port 443 |
| Polaris → Star | Submit jobs, request status and results, and cancel jobs | Star API, port 8450 |

The table gives the default ports. All are configurable.

### 3.2 Successful task flow

```
Client            Polaris                         Star               Local LLM
  │ POST /v1/prompts │                              │                     │
  │─────────────────▶│ save task (queued)           │                     │
  │◀── 202 task_id ──│                              │                     │
  │                  │ scheduler selects a Star     │                     │
  │                  │ POST /v1/jobs ──────────────▶│ save job (accepted) │
  │                  │◀──────────── 202 job_id ─────│                     │
  │                  │ task → dispatched            │ job → running ─────▶│
  │                  │                              │◀──── response ──────│
  │                  │                              │ save result         │
  │                  │◀── POST /v1/stars/{id}/events (job_completed) ─────│
  │                  │ GET /v1/jobs/{job_id} ──────▶│                     │
  │                  │◀──────────── result ─────────│                     │
  │                  │ save result, task → completed                      │
  │ GET /v1/prompts/{task_id}                       │                     │
  │─────────────────▶│                              │                     │
  │◀── completed + output                           │                     │
```

When a job finishes, Polaris copies the result to its own database. The result remains available if the Star goes offline. The Star retains its own copy for a configurable period.

The `job_completed` event reduces retrieval latency. Polaris also polls in-progress jobs every 5 seconds by default so it can recover missed events.

---

## 4. Data model

### 4.1 Task states (Polaris)

```
              ┌──────────── cancel ─────────────┐
              │                                 ▼
 queued ──▶ dispatched ──▶ running ──▶ completed
   │            │             │
   │            └──── error or lost node ──▶ queued (retry if attempts < max)
   │                          │
   │                          └──▶ failed (attempts exhausted or unrecoverable error)
   │
   └──▶ cancelled           (also from dispatched or running)
   └──▶ expired             (queued beyond queue_timeout)
```

| State | Meaning |
|---|---|
| `queued` | Waiting for a compatible Star with a free slot. |
| `dispatched` | Sent to a Star that accepted it. |
| `running` | The Star confirmed that execution started. |
| `completed` | Result available in Polaris. Terminal. |
| `failed` | Permanent failure. Terminal. |
| `cancelled` | Cancelled by the client. Terminal. |
| `expired` | Still unassigned when `queue_timeout` elapsed. Terminal. |

### 4.2 Job states (Star)

`accepted` → `running` → `completed` | `failed` | `cancelled`

### 4.3 Polaris entities

**Task**

| Field | Type | Notes |
|---|---|---|
| `task_id` | UUID v4 | Primary key. |
| `uuid` | UUID v4 | Alias of `task_id`, also retained by Star. |
| `prompt` | str or null | Original text, null for chat messages. |
| `type` | str | Defaults to `llm`. Also accepts `vision`, `image`, `sound` and `video` subject to worker capabilities. |
| `datetime_start`, `datetime_end` | datetime UTC or null | First observed execution start and terminal transition on Polaris. Aliases of `started_at` and `finished_at`. |
| `client_id` | str | Derived from the API key. |
| `status` | enum | §4.1 |
| `service` | str or null | Optional routing constraint. Omit for automatic selection. |
| `model` | str \| null | If null, the Star uses the service's default model. |
| `input` | JSON | Chat `messages` or a text `prompt`. |
| `params` | JSON | `temperature`, `max_tokens`, `top_p`, `stop`, `seed`… |
| `priority` | int | 0–9, default 5. Capped at the user's maximum and used within fair scheduling (§8). |
| `metadata` | JSON | Free-form data for the client. |
| `target_star` | str \| null | Optional constraint to a specific Star. |
| `attempts` | int | Number of dispatches. |
| `max_attempts` | int | Default 3. |
| `star_id` | str \| null | Current or most recent Star. |
| `job_id` | UUID \| null | Current job on the Star. |
| `output` | JSON \| null | Result (§4.5). |
| `error` | JSON \| null | `{code, message, details}`. |
| `created_at`, `dispatched_at`, `started_at`, `finished_at` | datetime UTC | ISO 8601. |
| `timeout_s` | int | Execution timeout. Default 600. |

**Star (registry)**

| Field | Type | Notes |
|---|---|---|
| `star_id` | str | Unique name, for example `spark-01`. |
| `base_url` | str | For example, `https://10.0.0.21:8450`. |
| `hardware` | JSON | `{vendor, platform, gpu, memory_gb}`, for example `{"vendor":"nvidia","platform":"dgx-spark"}`. |
| `services` | JSON | List of services and models (§4.4). |
| `slots_total` | int | Advertised capacity. |
| `slots_busy` | int | From the last heartbeat. |
| `state` | enum | `online`, `draining`, `offline`. |
| `last_heartbeat` | datetime | |
| `version` | str | Star software version. |
| `stats` | JSON | Completed and failed job counts and average duration. |

### 4.4 Service advertisement (from Star)

```json
{
  "services": [
    {
      "name": "ds4",
      "healthy": true,
      "models": [
        {"id": "qwen3-32b", "loaded": true,  "context_length": 32768},
        {"id": "llama-3.3-70b", "loaded": false, "context_length": 131072}
      ],
      "default_model": "qwen3-32b"
    },
    {
      "name": "unsloth",
      "healthy": true,
      "models": [{"id": "gemma-3-27b", "loaded": true}],
      "default_model": "gemma-3-27b"
    }
  ]
}
```

The `loaded` flag lets the scheduler prefer nodes that already have the model in memory (§8.2).

### 4.5 Result format

```json
{
  "text": "…model response…",
  "finish_reason": "stop",
  "usage": {"prompt_tokens": 120, "completion_tokens": 512, "total_tokens": 632},
  "timing": {"queue_ms": 340, "load_ms": 0, "inference_ms": 8123},
  "served_by": {"star_id": "spark-01", "service": "ds4", "model": "qwen3-32b"},
  "raw": {}
}
```

`raw` contains the original backend response for debugging. Pass `?include_raw=false` to omit it.

---

## 5. Polaris API

Base URL: `https://<polaris>:8440/v1`
Authentication uses `Authorization: Bearer <client_api_key>`.
Requests and responses use UTF-8 JSON with ISO 8601 UTC timestamps.

> The initial draft used `/v1/prompt` with a UUID parameter for cancellation and status. The canonical REST route is `/v1/prompts/{task_id}`, which can be documented directly in OpenAPI. The `/v1/prompt?id=<uuid>` compatibility alias is optional.

### 5.1 Client API

#### Public monitoring

Unauthenticated `GET /`, `GET /status` and `GET /status/` serve HTML. `GET /v1/public/status` returns the same snapshot as JSON. These routes ignore authorization, visibility headers and query parameters. `serve --no-public-status` disables them with HTTP 404. The Star API at `/v1/status` remains private.

The 200 response contains `scope` (local or federation), `status` (online or degraded), `updated_at` (UTC), `queue` (queued and active), `slots` (total and busy), and lists named `polaris` and `stars`. Gateway entries contain a numbered label, current gateway flag, online state, scheduler flag and counts by origin. Dispatched and running tasks count as active. Star entries contain a numbered label, state, slot counts and nullable CPU, RAM and peak GPU percentages rounded to five points. Disabled workers have no offered capacity. Revoked workers and removed members are omitted. Display numbers may change.

The service is degraded when a gateway is offline, no scheduler is visible, no capacity is online or a worker is offline, suspect, unknown or unavailable. Healthy busy capacity still counts. If the selected database is unavailable, the 503 JSON contains only scope, `status: unavailable` and timestamp. A configured federation never falls back to local telemetry. See [public status](README.md#public-status).

#### `GET /v1/info`
Overall system status.

```json
{
  "name": "polaris",
  "version": "0.1.0",
  "uptime_s": 86400,
  "stars": {"online": 4, "draining": 0, "offline": 1, "slots_total": 6, "slots_busy": 3},
  "queue": {"queued": 12, "dispatched": 1, "running": 3},
  "totals": {"completed": 15230, "failed": 41, "cancelled": 7, "expired": 0},
  "services": {"ds4": ["qwen3-32b", "llama-3.3-70b"], "unsloth": ["gemma-3-27b"]}
}
```

#### `POST /v1/prompts`
Creates a task and responds immediately. Execution runs asynchronously.

Request
```json
{
  "service": "ds4",
  "model": "qwen3-32b",
  "messages": [
    {"role": "system", "content": "You are a technical assistant."},
    {"role": "user", "content": "Explain what a mutex is."}
  ],
  "params": {"temperature": 0.7, "max_tokens": 1024},
  "priority": 5,
  "timeout_s": 600,
  "metadata": {"course": "concurrency-101"}
}
```
Send either `messages` or `"prompt": "text"`. One is required.

Response with `202 Accepted`
```json
{"uuid": "3f6c…", "task_id": "3f6c…", "status": "queued", "created_at": "2026-12-11T09:50:00Z"}
```

Error responses include `400` for an invalid payload, `401` for missing or invalid client authentication, `422` for a known incompatibility or missing target, and `429` for queue or rate limits. If worker capabilities are temporarily unknown, the request can wait in the queue.

#### `GET /v1/prompts`
Lists the caller's tasks. Administrators can see all tasks.

Query: `status`, `service`, `model`, `star_id`, `since`, `until`, `limit` (default 50, max 500), `cursor`.
Pass `?full=true` to include the full `input` and `output`.

```json
{"items": [ {…task…} ], "next_cursor": "…"}
```

#### `GET /v1/prompts/{task_id}`
Returns task status and the result if the task is complete.

Pass the optional `wait=<seconds>` parameter (maximum 60) to long-poll. The server responds when the task reaches a terminal state or the wait elapses, so clients can poll less frequently.

#### `DELETE /v1/prompts/{task_id}`
- A `queued` task is removed from the queue and marked `cancelled`.
- For a `dispatched` or `running` task, Polaris forwards cancellation to the Star and marks the task `cancelled`.
- A terminal task returns `409 Conflict` by default. Pass `?purge=true` to delete its database record.

#### Administration

Admin users can inspect `GET /v1/organizations` (policies and explicit Star assignments) and `GET /v1/compute` (simulated balances, supplied and received compute, runtime and anomaly counts). Configure policies with `organizations set`, `organizations assign` and the user API. The user API accepts `org_id`, `weight`, `max_pending`, `max_running`, `max_priority` and `daily_seconds`. User creation defaults to the standard profile in organization `default`. See [policy fields, limits and examples](docs/sharing.md).

These routes require the bearer key of an active `admin` user or the bootstrap `POLARIS_ADMIN_TOKEN`. Missing or revoked keys return 401. Insufficient privileges and access outside the configured window return 403.

| Route | Behavior |
|---|---|
| `GET /v1/users` | List accounts and quota counters under `users`. |
| `POST /v1/users` | Create an account and return 201 with the user and its one-time `api_key` display. |
| `GET /v1/users/{client_id}` | Return the account without credentials. |
| `PATCH /v1/users/{client_id}` | Change only the supplied fields, preserving ID, key and consumption. |
| `DELETE /v1/users/{client_id}` | Delete the user and revoke access. Retained tasks keep their owner UUID. |
| `GET /v1/stars` | Return the registry under `stars`. Use `?probe=true` for current status and slot data. |
| `PUT /v1/stars/{star_id}` | Set the address using `ip`, optional `port` and `scheme` with the same validation as the CLI. |
| `DELETE /v1/stars/{star_id}` | Remove the registered node. |
| `POST /v1/stars/{star_id}/activate` | Select a managed service and model on an idle Star using the activation contract in §6. |
| `GET /v1/stats` | Aggregate retained tasks into `totals`, `users`, `stars` and `types`. Optional `since` and `until` filter by submission time. |

Example user body

```json
{"name":"lab","role":"user","valid_from":"2027-01-01T00:00:00Z","valid_until":"2027-02-01T00:00:00Z","request_limit":500}
```

Only `name` is required at creation. Use `user` (default) or `admin`. Dates require an explicit offset. Start boundaries are inclusive and end boundaries exclusive. Null clears either time boundary or the nonnegative integer quota. The read-only `requests_used` counter increases once per accepted prompt. `requests_remaining` is null for unlimited users. Reaching the quota returns 429 on new submissions. The per-minute limit applies independently.

Statistics count each retained task once, attributed to its current or most recent Star. Each group reports `requests`, `statuses`, `input_tokens`, `output_tokens`, `usage_reports` and `avg_inference_ms`. Missing durations are excluded from the mean. Token sums cover reported values only.

#### `POST /v1/stars/{star_id}/drain` *(admin)*
Sets the Star to `draining`. The Star finishes current tasks and stops receiving new assignments. `POST /v1/stars/{star_id}/resume` sets it back to `online`.

#### `GET /v1/health`
Returns `{"status":"ok"}` without authentication for monitoring and reverse proxies.

#### `GET /v1/privacy`

Returns an unauthenticated summary of the [privacy notice](PRIVACY.md). The response contains no operational data.

### 5.2 Polaris Star API (used by Stars)

Use the Polaris HTTPS origin on the public proxy (typically 443) or directly on 8440. The worker routes use separate credentials. No additional listener is required. This replaces separate registration, heartbeat and event calls for paired workers.

#### `POST /v1/worker/pair`

The operator starts `polaris.py stars pair`. For up to 180 seconds Polaris accepts one pending device. Star sends `star_id` and `binding`, the SHA-256 digest of a locally generated random 256-bit bearer token encoded as lowercase hexadecimal. Both consoles display the first twelve hex digits of the digest for comparison. An existing ID returns 409. A closed pairing window returns 403.

#### `POST /v1/worker/confirm`

After fingerprint verification the operator issues an eight-digit one-time code. Star submits `{"code":"12345678"}` and authenticates with its new bearer token. Only a token matching the pending digest can confirm the pairing. The code expires after 60 seconds or three incorrect attempts. A successful response contains `star_id` and `status: paired`. Polaris stores the digest and Star writes its private `pairing.json`.

#### `POST /v1/worker/poll`

In optional idle sharing mode the primary worker request uses `wait: false` and `check_backlog: true`. An idle reply adds a boolean `backlog` covering untargeted work and tasks for that Star. A secondary inventory uses `lend_only: true`, `loan_timeout` in seconds and a single offered slot. Each pairing sees only its own reports. A missing or stale primary clearance stops new loans.

Authenticate using the individual Star bearer token. The request includes `inventory` in the same format as §6 status, optional `reports` with task and job IDs, and optional `ack` and `success` for a control command. Idle calls wait up to 25 seconds. Set `wait` to false for an immediate response. A worker is suspect after 30 seconds and offline after 60 seconds without contact. Each active assignment has a 90-second renewable lease, subject to the task timeout.

The response carries `command` and a `watch` list of task and job ID pairs. Commands are `idle`, `drain`, `execute` with the §6 job payload, `cancel` with task and optional job ID, `activate` with a local profile target, `refresh`, and `unload`. Star sends job acceptance and subsequent job status or results in later calls. Assignment state survives restarts. Revocation returns 401. Only the authenticated worker's own assignments can be updated.

Workers supporting delivery receipts set `inventory.cleanup_ack` to true. A `purge` command identifies a terminal job by `task_id` and `job_id`. Star clears its copy of the result and sends both identifiers with `status: purged`. Polaris retries until confirmation or receipt expiry.

#### `POST /v1/stars/enroll` (legacy)

IP-based nodes can still use the 15-minute one-time enrollment code and CSR workflow. See [legacy enrollment](README.md#enroll-stars-with-the-shared-ca).

---

## 6. Star API (used by Polaris)

This section defines the job management API. Section 6.1 describes the direct gateway.

Base URL: `https://<star>:8450/v1`
Star accepts requests from Polaris using `Authorization: Bearer <polaris_token>` (§9).

#### `GET /v1/status`
The worker extends the gateway readiness data in §6.1 with `slots_total`, `slots_busy`, `types`, `state`, `jobs`, `services`, `load` and `activation`. The inventory is included even in a 503 response. The example below shows selected fields.

```json
{
  "status": "ready", "service": "ds4", "models": ["deepseek-v4-flash"],
  "state": "idle", "slots_total": 1, "slots_busy": 0, "types": ["llm"],
  "services": [
    {"name":"ds4","online":true,"busy":false,"models":[
      {"id":"deepseek-v4-flash","types":["llm"],"managed":true,"loaded":true,"ready":true}]},
    {"name":"unsloth","online":false,"busy":false,"models":[
      {"id":"local-vision","types":["vision"],"managed":true,"loaded":null,"ready":false}]}
  ],
  "load": {"cpu_percent":22,"ram_percent":61,"temperatures_c":{},"gpus":[]},
  "jobs": [], "activation": {}
}
```
`state` is `idle`, `available`, `busy`, `switching` or `degraded`. Active jobs include task ID, job ID, type, status, model, service and start time. Linux resource samples include optional CPU, RAM, thermal and GPU readings.

#### `POST /v1/jobs/{job_id}/ack`

Polaris sends the corresponding `task_id` after committing the terminal result. Star rejects mismatched IDs and unfinished work with 409. It clears content and returns both identifiers with `status: purged`. Repeated acknowledgements are safe.

#### `POST /v1/activate`

Send exactly `{"service":"unsloth","model":"local-vision"}`. Only a profile in the Star's local `engines.json` can be selected. A ready profile returns 200. Starting or repeating the same pending switch returns 202. Busy, conflicting or cooling-down switches return 409 and unknown profiles return 422. The Star blocks new generations until the transition ends. Poll `/v1/status` for `activation.status` (`loading`, `ready`, `failed`) and current model readiness. An unavailable target stays queued under the existing queue timeout.

#### `POST /v1/jobs`
Polaris submits a job. The Star assigns a `job_id`, saves the job, and passes it to the LLM backend.

Request
```json
{
  "task_id": "3f6c…",
  "service": "ds4",
  "model": "qwen3-32b",
  "messages": [ … ],
  "params": { … },
  "timeout_s": 600
}
```
Response with `202` is `{"job_id": "a91e…", "task_id": "3f6c…", "uuid": "3f6c…", "status": "accepted"}`.
Error `409` means all slots are occupied. Polaris requeues the task without counting an attempt. Error `422` means the service or model is unavailable.

While a job exists, a repeated `POST /v1/jobs` with the same `task_id` returns its existing `job_id`. This prevents duplicate executions when the same Star receives a network retry.

#### `GET /v1/jobs/{job_id}`
Job status and result (§4.5 format).

#### `GET /v1/jobs`
Lists queued, running, and recent jobs. Filter with `status`, `since`, and `limit`.

#### `DELETE /v1/jobs/{job_id}`
Attempts to interrupt a running job if the backend supports cancellation and marks it `cancelled`.

#### `GET /v1/health`
Liveness check without authentication.

### 6.1 Direct inference gateway

Each node runs one backend at a time to stay within its RAM budget. The single-file gateway `src/star/star.py` periodically checks the native `GET /v1/models` endpoints of `ds4-server` and Unsloth Studio. It identifies the backend from `owned_by` and uses `loaded: true` to identify ready Unsloth generation models. When exactly one backend is ready, Star forwards native `/v1/...` requests with their original method, path, and payload. It returns the backend's HTTP status and body, including SSE on this direct channel. Each request stays on the backend to which it was forwarded.

The gateway exposes `GET /v1/status` with the service and ready model IDs. Status and proxy routes return `503` when no backend is ready or when both are ready. Routes require `POLARIS_TOKEN`, except the liveness endpoint `GET /v1/health`. HTTP forwarding to Unsloth requires Unsloth Studio with its external API enabled.

See the [Star gateway documentation](docs/architecture.md#star-gateway) for configuration and request examples.

---

## 7. Backend adapter (Star)

Each service uses an adapter that implements a common interface. This lets you add backends such as llama.cpp, vLLM, or Ollama independently of the rest of Star.

```python
from abc import ABC, abstractmethod
from pydantic import BaseModel

class GenerateRequest(BaseModel):
    model: str | None
    messages: list[dict] | None = None
    prompt: str | None = None
    params: dict = {}
    timeout_s: int = 600

class GenerateResult(BaseModel):
    text: str
    finish_reason: str | None
    usage: dict | None
    timing: dict | None
    raw: dict | None

class ModelInfo(BaseModel):
    id: str
    loaded: bool
    context_length: int | None = None

class BackendAdapter(ABC):
    name: str  # "ds4", "unsloth", "mock", ...

    @abstractmethod
    async def health(self) -> bool: ...

    @abstractmethod
    async def list_models(self) -> list[ModelInfo]: ...

    @abstractmethod
    async def generate(self, req: GenerateRequest) -> GenerateResult: ...

    async def cancel(self, job_id: str) -> bool:
        """Attempt cancellation if supported. The default returns False."""
        return False
```

Adapters planned for v1

| Adapter | Status | Notes |
|---|---|---|
| `mock` | **Required** | Synthetic response with a configurable delay for tests and examples. |
| `ds4` | Implemented | Non-streaming chat jobs. Verify deployed versions (§12). |
| `unsloth` | Implemented | Non-streaming chat jobs. Verify deployed versions (§12). |
| `ollama` | Implemented | Discover tags and resident models, preload a managed tag, run chat completions. |
| `comfy` | Implemented | Submit a configured image or video workflow, poll its history and return output metadata. |
| `openai_compat` | Recommended | Generic adapter for servers exposing `/v1/chat/completions`. DS4 and Unsloth adapters can build on it if their APIs are OpenAI-compatible. |

Enable and configure adapters in the Star configuration file (§10.2).

---

## 8. Scheduler (Polaris)

### 8.1 Scheduling rules

The scheduler runs in an asynchronous loop. A new task, a heartbeat with available slots, a completed job, or a 1-second timer wakes it.

Apply the [fair scheduling policy](docs/sharing.md). Try owner work first. Within each pass rank tasks by the last hour of compute divided by organization weight, then user weight within the organization, then class weight within the user. Charge active reservations before each comparison. Class weights are 50 for language, 30 for vision and image, and 20 for sound and video. Break ties with capped priority plus one point per full minute waiting, then creation time and UUID. Recompute the ranking after assigning a slot. Only the owner can initiate an engine switch.

1. Filter for **compatible** Stars. A candidate has `state == online`, offers a healthy service and the requested model (or no particular model was requested), and matches `target_star` when specified.
2. Keep Stars with **free slots** (`slots_busy < slots_total`).
3. Select a Star using the configured strategy (§8.2).
4. Persist the pending assignment, provider, rate, estimate and execution budget. Deliver the job on the next outbound poll or through direct `POST /v1/jobs`. Mark the task `dispatched` after acknowledgement.
5. When no compatible Star has a free slot, leave the task queued and continue to the next task. This prevents head-of-line blocking across services.

### 8.2 Node selection strategy

The deployed strategy prefers ready models, then ranks nodes by free slot fraction and resource pressure. It uses registry order for ties. Polaris can prepare an idle worker when a compatible model is absent or queue demand exceeds warm capacity. The original proposed `affinity_least_loaded` option uses these rules.

1. Prefer Stars with the requested model **already loaded** (`loaded: true`). Large models can take minutes to load.
2. Break ties by choosing the Star with the highest fraction of free slots.
3. If tied, choose the Star whose last assignment was earliest (round-robin).

An additional `round_robin` option is planned.

### 8.3 Failure handling

| Event | Action |
|---|---|
| Job unreachable for 30 seconds | Retry on a different eligible Star when allowed. Count each accepted assignment once. |
| `POST /v1/jobs` fails with a network error | Replay the UUID once on the same Star before trying another candidate. |
| Star returns `409` because it is full | Keep the task queued and update `slots_busy` for that Star. |
| Job `failed` with a recoverable error (out of memory or backend restart) | Requeue if `attempts < max_attempts`. |
| Job `failed` with an unrecoverable error (invalid input or unknown model) | Mark the task `failed` immediately. |
| Job exceeds `timeout_s` | Polaris requests cancellation and marks the task `failed` with code `timeout`. |
| Task stays queued beyond `queue_timeout_s` | Mark the task `expired`. |
| A Star comes back online after being marked offline | Polaris sends cancellation for any reported jobs that were already reassigned. If a job completes anyway, Polaris keeps the first valid result and discards the others. |

Delivery is *at least once*. In edge cases such as a network partition, a prompt can run twice. This is acceptable for inference and must be documented for clients.

---

## 9. Security

### 9.1 Transport

- **HTTPS is required** on all ports, including on the LAN.
- Version 1 uses certificates from an **internal CA**, for example one created with `step-ca` or `openssl`. Polaris and Star verify certificates using the bundle set in `ca_bundle`.
- Version 2 may use **mTLS** between Polaris and Star to replace the tokens in §9.2.

### 9.2 Authentication

| Channel | Mechanism |
|---|---|
| Client → Polaris | Individual bearer keys stored as SHA-256 digests. A `user` sees its own tasks. An `admin` sees all tasks and manages Stars, users and statistics. |
| Star → Polaris | Each paired Star generates its own bearer token. Polaris stores its digest. |
| Polaris → Star | Polaris `polaris_token`, configured on each Star. This token is required for Polaris requests. |

Key management commands
```
python polaris.py users create --name "training-app" --role user --requests 500
python polaris.py users list
python polaris.py users update <client_id> --requests 1000
python polaris.py users delete <client_id>
python polaris.py stats
```

### 9.3 Other measures

- Per-key admission defaults to 30 requests per minute, 10 queued and 2 in flight. Per organization the defaults are 300 per minute, 100 queued and 32 in flight. Reject excess admissions with 429 and a `Retry-After` hint. Preserve counters when the client purges a task.
- A payload size limit of 1 MB by default.
- Prompts and results can contain sensitive data. Log metadata such as IDs, sizes, and timings. An explicit debug flag can enable content logging when needed.
- Periodic cleanup of terminal Polaris tasks after 30 days. Remove Star content on confirmed delivery. Keep only the IDs, status and finish time for deduplication. Clean up remaining terminal records after seven days.

---

## 10. Configuration

The direct Star gateway and the initial Polaris registry use CLI arguments and credentials from the environment. Polaris loads `stars.json` from its own directory or from the path supplied with `--registry`. The file stores `star_id`, `ip`, `port`, and `scheme`. Use `stars set` and `stars remove` to update it. See the [Polaris registry examples](docs/architecture.md#polaris-registry).

On Linux, `install.sh` keeps the program, configuration, and `.service` file in the selected directory, which defaults to `~/constellation`. It links the file into the system unit path for root or the user unit path for other users. The shared `POLARIS_TOKEN` applies only to legacy workers. See the [installation guide](README.md#set-up-a-systemd-service).

The optional [Star wizard](README.md#set-up-a-star) provisions local system services and writes approved profiles to `engines.json`. Deferred downloads are limited to built-in presets selected locally. The activation API and task states remain unchanged. The installer and both programs keep separate rotating [diagnostic logs](README.md#diagnose-an-installation-or-job).

The TOML examples below show the planned configuration for Polaris and the job worker.

Pass the TOML file path with `--config`. Environment variables (`POLARIS_…`, `STAR_…`) can override every value. Load secrets from environment variables or from files outside the repository.

### 10.1 `polaris.toml`
```toml
[server]
client_host = "0.0.0.0"
client_port = 8440
star_host   = "0.0.0.0"
star_port   = 8441
tls_cert    = "/etc/constellation/polaris.crt"
tls_key     = "/etc/constellation/polaris.key"
ca_bundle   = "/etc/constellation/ca.crt"

[storage]
db_path        = "/var/lib/constellation/polaris.db"
retention_days = 30

[scheduler]
strategy           = "affinity_least_loaded"   # first_free | round_robin
max_queue_size     = 10000
queue_timeout_s    = 3600
default_timeout_s  = 600
max_attempts       = 3
poll_interval_s    = 5

[stars]
heartbeat_interval_s = 10
offline_after_missed = 3
polaris_token_env    = "POLARIS_TOKEN"   # Token Polaris sends to Stars

[logging]
level  = "INFO"
format = "json"
```

### 10.2 `star.toml`
```toml
[star]
star_id     = "spark-01"
host        = "0.0.0.0"
port        = 8450
public_url  = "https://10.0.0.21:8450"   # Address Polaris uses to reach the Star
slots       = 2
tls_cert    = "/etc/constellation/star.crt"
tls_key     = "/etc/constellation/star.key"
ca_bundle   = "/etc/constellation/ca.crt"

[polaris]
url            = "https://polaris.lan:8441"
star_token_env = "STAR_TOKEN"
polaris_token_env = "POLARIS_TOKEN"   # Token expected on Polaris requests

[storage]
db_path        = "/var/lib/constellation/star.db"
retention_days = 7

[hardware]
vendor    = "nvidia"      # nvidia | amd
platform  = "dgx-spark"   # dgx-spark | strix-halo
memory_gb = 128

[services.ds4]
enabled  = true
adapter  = "ds4"
endpoint = "http://127.0.0.1:8000"
default_model = "deepseek-v4-flash"   # Example. Check the ID with GET /v1/models.

[services.unsloth]
enabled  = true
adapter  = "unsloth"
endpoint = "http://127.0.0.1:8888"   # Use the actual Unsloth Studio URL
# Set default_model to the ID returned by GET /v1/models.

[services.mock]
enabled  = false
adapter  = "mock"
delay_ms = 500
```

---

## 11. Technology stack and repository structure

### 11.1 Technology stack

| Component | Choice | Rationale |
|---|---|---|
| Language | Python 3.11+ | Required for the AI ecosystem. |
| Web server | `http.server` | Polaris and Star each ship as a single Python file. |
| HTTP client | `http.client` | Calls between components and to backends. |
| Validation | Standard library types and functions | Star delegates native payload validation to the backends. |
| Database | PostgreSQL with Psycopg 3 for Polaris, SQLite for Star and legacy queues | Stores tasks, assignments, client key digests and Star jobs. |
| Configuration | `argparse`, `json` for `stars.json`, and `tomllib` for the planned TOML configuration | |
| Logging | `logging` with JSON output | |
| Metrics | `/metrics` endpoint | Open requirement for v1. |
| Tests | pytest, pytest-asyncio, respx | respx simulates HTTP calls. |
| Code quality | ruff, mypy | |
| Execution | `python polaris.py` or `python star.py` | Development tools can be configured in `pyproject.toml`. |
| Deployment | systemd units and an optional Dockerfile | |

### 11.2 Repository structure

```
constellation/
├── pyproject.toml
├── README.md
├── CONSTELLATION.md            # This specification
├── docs/
│   ├── decisions.md            # ADR
│   └── api.md                  # Generated from OpenAPI
├── src/
│   ├── polaris/
│   │   ├── polaris.py          # Polaris registry, CLI, and server
│   │   └── stars.json          # Local node addresses
│   └── star/
│       └── star.py             # Native gateway and job worker
├── deploy/
│   ├── polaris.service
│   ├── star.service
│   ├── polaris.example.toml
│   └── star.example.toml
└── tests/
    ├── unit/
    ├── integration/            # In-process Polaris and multiple Stars with mock adapters
    └── conftest.py
```

Commands
```
python src/polaris/polaris.py serve
python src/star/star.py --help
```

---

## 12. Deployment details to verify with the project owner

Confirm these details before using them to guide implementation or deployment.

1. **DwarfStar 4.** The gateway uses `ds4-server`. Check each node's version, URL, loaded models, concurrency capacity, and support for interrupting generation.
2. **Unsloth.** The gateway uses the public HTTP API of Unsloth Studio. Check that each node runs a Studio version with the external API, and confirm the URL, key, and active model capacity.
3. **Slots per node.** How many concurrent jobs can each machine run for each model? Each node uses one engine at a time.
4. **Model loading.** Verify the local systemd units, catalog IDs, supported types and any ComfyUI workflows on each node.
5. **Networking.** Are all machines on one LAN? Can Polaris reach Stars directly without NAT? Is internal DNS available?
6. **Streaming.** Do clients need streaming immediately? If so, move it forward on the roadmap.
7. **Expected traffic.** Estimate requests per day and typical prompt and response sizes to plan retention and database capacity.

---

## 13. Non-functional requirements

- **Added latency.** Polaris adds less than 50 ms to LAN dispatch, excluding inference time.
- **Robustness.** Tasks survive a Polaris restart. On startup, Polaris reloads nonterminal tasks from the database and asks the Stars for job status.
- **Star restart.** Star marks accepted but unfinished jobs `failed` with reason `star_restarted` and notifies Polaris, which requeues them.
- **Observability.** Structured logs include `task_id`, `job_id`, and `star_id` on relevant lines. `/metrics` reports queues, slots, latency, and errors by service.
- **Documentation.** Both services expose OpenAPI documentation at `/docs`.

---

## 14. Milestones

### M0 — Project skeleton

- Repository, `pyproject.toml`, directory structure, configuration, logging, and local checks (ruff, mypy, pytest).
- Shared Pydantic models.
- **Acceptance criterion.** `python src/polaris/polaris.py serve` and `python src/star/star.py` start and respond at `/v1/health`.

### M1 — Standalone Star

- Star API (§6), worker with slots, job persistence, and `mock` adapter.
- **Acceptance criterion.** Use `curl` to create a job, read its status and result, and cancel it.

### M2 — Polaris and the registry

- Registration, heartbeats, offline detection, `GET /v1/info`, and `GET /v1/stars`.
- **Acceptance criterion.** Start three mock Stars and confirm Polaris sees them online. Stop one and confirm Polaris marks it offline within 30 seconds.

### M3 — Queue and scheduler

- Complete Client API (§5.1), scheduler (§8), result retrieval, events, and long polling.
- **Acceptance criterion (integration test).** Submit 100 tasks across three mock Stars with two slots each. All tasks reach `completed`, at most six run at once, and the load is balanced.

### M4 — Reliability

- Retries, timeouts, propagated cancellation, Polaris and Star restarts, and retention.
- **Acceptance criterion.** Stop a Star midway through a workload. All tasks still reach `completed`, with the other Stars taking over its work.

### M5 — Real backends

- `openai_compat`, `ds4`, and `unsloth` adapters after confirming the details in §12.
- **Acceptance criterion.** Run a real prompt through Polaris on both a DGX Spark and a Strix Halo.

### M6 — Security and deployment

- TLS, CLI key management, rate limiting, systemd units, and an installation guide.
- **Acceptance criterion.** Set up a new node from scratch using the README alone.

---

## 15. Roadmap after v1

- **Token streaming** via SSE at `GET /v1/prompts/{id}/stream`, proxied from Star through Polaris to the client.
- **OpenAI-compatible endpoint** on Polaris (`/v1/chat/completions`) so existing clients and libraries can use Constellation without changes.
- **Client callbacks or webhooks** on task completion.
- **Extended model provisioning** beyond the built-in Star preset catalog.
- **Batch API** to submit multiple prompts in one request.
- **Authenticated administration dashboard** for making configuration changes.
- **Federation operations** with automated multi-site provisioning and disaster recovery drills.
- **Jobs beyond inference**, including embeddings, Unsloth fine-tuning, and evaluations.
- **Per-client quotas** for tokens or tasks per day.

---

## 16. Usage examples

### Submit a prompt and wait for the result
```bash
TASK=$(curl -s -X POST https://polaris.lan:8440/v1/prompts \
  -H "Authorization: Bearer $API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"service":"ds4","model":"qwen3-32b","prompt":"Write a haiku about TCP."}' \
  | jq -r .task_id)

curl -s "https://polaris.lan:8440/v1/prompts/$TASK?wait=60" \
  -H "Authorization: Bearer $API_KEY" | jq .output.text
```

### Minimal Python client
```python
import httpx

POLARIS = "https://polaris.lan:8440/v1"
HEADERS = {"Authorization": "Bearer <API_KEY>"}

with httpx.Client(base_url=POLARIS, headers=HEADERS, verify="ca.crt") as c:
    task = c.post("/prompts", json={
        "service": "ds4",
        "messages": [{"role": "user", "content": "Hello!"}],
    }).json()

    while True:
        r = c.get(f"/prompts/{task['task_id']}", params={"wait": 30}).json()
        if r["status"] in ("completed", "failed", "cancelled", "expired"):
            break

    print(r["output"]["text"] if r["status"] == "completed" else r["error"])
```

---

## Specification changelog

| Version | Date | Change |
|---|---|---|
| 0.9 | 2026-12-18 | Engine and model inventory, Linux load readings, managed profile switching, load-aware scheduling, Ollama and ComfyUI workers. |
| 0.10 | 2026-12-18 | Optional Star hardware presets, model provisioning and local installation and runtime diagnostics. |
| 0.11 | 2026-12-18 | Outbound HTTPS pairing, individual worker tokens, long polling, assignment leases and mixed legacy fleets. |
| 0.12 | 2026-12-18 | Confidentiality notice, durable delivery receipts, worker content removal and inline media for managed presets. |
| 0.13 | 2026-12-18 | PostgreSQL migration, independent local and federated visibility, member invitations, synchronous replication checks, failover and idempotent submissions. See [federation contract](docs/federation.md). |
| 0.14 | 2026-12-18 | Admission limits, weighted scheduling, organization ownership, opt-in idle sharing, privacy boundaries, measured compute and simulated credits. See [sharing contract](docs/sharing.md). |
| 0.15 | 2026-12-18 | Public HTML and JSON status for standalone and federated Polaris, numbered node labels and aggregate workload reporting. |
| 0.8 | 2026-12-18 | User management, roles, time windows, cumulative request limits, admin registry updates and usage statistics. |
| 0.7 | 2026-12-18 | Persistent queue and jobs, UUID and timestamp aliases, typed requests, automatic first-free routing, polling and individual client keys. |
| 0.6 | 2026-12-11 | Polaris-managed certificate authority and one-time HTTPS enrollment for Stars. |
| 0.5 | 2026-12-11 | Single-file Polaris with the `stars.json` registry and Star availability checks. |
| 0.4 | 2026-12-11 | One active backend per node, automatic backend discovery, and forwarding on `/v1/...`. |
| 0.3 | 2026-12-11 | Single-file Star with a gateway for the native DwarfStar4 and Unsloth Studio APIs. |
| 0.2 | 2026-12-11 | `polaris` and `star` directories directly under `src/`. |
| 0.1 | 2026-12-11 | Initial draft. |
