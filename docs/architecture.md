# Constellation v1 architecture

This document describes the architecture defined in the [specification](../CONSTELLATION.md). Constellation gives clients a single entry point and distributes inference across NVIDIA DGX Spark and AMD Ryzen AI Max (Strix Halo) machines. Version 1 uses one Polaris and one Star per compute node. Each Star advertises its services, models, and slots.

## Polaris registry

[`src/polaris/polaris.py`](../src/polaris/polaris.py) ships as a single Python 3.11+ file. PostgreSQL support uses Psycopg 3. It reads `stars.json` from its own directory and creates it on the first `stars set`. Pass `--registry` before the subcommand to use another file. The [example registry](../src/polaris/stars.example.json) shows `star_id`, `ip` (IPv4 or IPv6), `port` (default `8450`), and `scheme` (default `https`). Git ignores the local registry that holds your real node addresses.

```bash
python src/polaris/polaris.py stars set spark-01 192.0.2.10 --port 8450
python src/polaris/polaris.py stars list
python src/polaris/polaris.py stars remove spark-01
```

`stars set` adds a node or updates an existing ID. Registry commands replace the JSON file atomically. Polaris rereads the registry on each list request, so updates take effect without restarting it. Network nodes require HTTPS. For a Star running over HTTP on the same host, for example during development, use `stars set local 127.0.0.1 --scheme http`.

The Polaris installer generates `POLARIS_ADMIN_TOKEN` for administration and `POLARIS_TOKEN` for legacy IP-based requests. Each legacy Star certificate must be valid for its registered IP. Paired Stars use individual credentials and require no server certificate or address registration.

With managed TLS enabled, Polaris creates `cert.crt` and keeps the CA key `cert.key` in its installation directory. `stars enroll STAR_ID` creates an expiring, single-use code tied to the Star's registered IP. The Star installer trusts the copy of `cert.crt` supplied by the operator, generates its private key locally, and submits a certificate signing request over HTTPS. Polaris signs a certificate for the registered IP and returns it with the shared Star token. Stars share the public CA certificate while keeping distinct server certificates and private keys. See [Star enrollment](../README.md#enroll-stars-with-the-shared-ca) for commands.

```bash
python src/polaris/polaris.py serve
curl -H "Authorization: Bearer $POLARIS_ADMIN_TOKEN" http://127.0.0.1:8440/v1/stars
curl -H "Authorization: Bearer $POLARIS_ADMIN_TOKEN" 'http://127.0.0.1:8440/v1/stars?probe=true'
```

`GET /v1/health` checks liveness without authentication. With `?probe=true`, Polaris calls `GET /v1/status` on the configured nodes in parallel. Each record gets a `probe` object with a `status` of `ready`, `unavailable`, or `unreachable`. Ready workers report their service, models, request types and slot counts.

## Public monitoring

Polaris serves HTML and JSON from a single public snapshot cached per process for five seconds. The route runs before credential and scope selection. Neither headers nor query options can expand the response or change its scope. The HTML has no scripts or external resources.

For an enrolled gateway, the shared database supplies member heartbeats, scheduler role, counts by task origin, outstanding reservations and worker telemetry. Reading paired workers directly from stored inventory also works on a gateway that does not own the scheduler lock. A missing connection or failed membership check yields HTTP 503 with no local fallback. Standalone mode uses local counters and paired workers plus the existing direct probe snapshot. Public reads never probe addresses. Direct readings older than a minute are discarded.

The projection numbers nodes, validates numeric bounds, rounds hardware percentages and maps state to fixed labels. It never serializes a worker record, raw inventory, URL, credential or task. See the [operator guide](../README.md#public-status).

## Star gateway

[`src/star/star.py`](../src/star/star.py) ships as a single file and uses Python 3.11+ with the standard library. Each node runs one engine at a time to stay within its RAM budget. Star forwards native chat routes to DS4, Unsloth Studio or Ollama, including SSE streams. ComfyUI uses queued workflows.

Star forwards `GET /v1/models`, `GET /v1/models/{model_id}`, and POST requests to `/v1/chat/completions`, `/v1/completions`, `/v1/responses`, and `/v1/messages`. Availability depends on the backend version and model. For example, Unsloth documents `/v1/completions` for GGUF or MLX models. [DwarfStar4 API](https://github.com/antirez/ds4/blob/main/docs/SERVER.md) · [Unsloth API](https://unsloth.ai/docs/basics/api)

Start the chosen backend with a model loaded. Pass the token from `polaris.env` in Star's `POLARIS_TOKEN`, the Studio key in `UNSLOTH_API_KEY`, and a DS4 key in `DS4_API_KEY` if needed. Star uses each backend's own credentials for outgoing requests. If you use `unsloth run` to serve other users, start it with `--disable-tools` to disable host-side execution tools. [Unsloth configuration](https://unsloth.ai/docs/basics/api#enable-or-disable-server-side-tools)

```bash
python src/star/star.py --ds4-url http://127.0.0.1:8000 --unsloth-url http://127.0.0.1:8888
curl -H "Authorization: Bearer $POLARIS_TOKEN" http://127.0.0.1:8450/v1/status
curl -H "Authorization: Bearer $POLARIS_TOKEN" http://127.0.0.1:8450/v1/models
```

Star calls `GET /v1/models` at startup and after each `--probe-interval` delay, which defaults to 2 seconds. It identifies the backend from `owned_by`. DS4 lists IDs and aliases for its served model. For Studio, Star counts generation models with `loaded: true`. Use `--probe-timeout` if the catalog needs longer to respond. [DwarfStar4 implementation](https://github.com/antirez/ds4/blob/main/ds4_server.c) · [Unsloth implementation](https://github.com/unslothai/unsloth/blob/main/studio/backend/routes/inference.py)

`GET /v1/status` requires the token. It returns `200` with `status`, `service`, and `models` when exactly one backend is ready. During activation, or with zero or multiple ready engines, it returns `503` with `reason` and `ready_services`. The response still carries inventory, active job IDs, activation status and resource readings.

`GET /v1/health` checks the Star process without authentication. LAN listeners require a certificate and key. Star reports `types`, `slots_total` and `slots_busy` alongside the existing status fields. Direct generation and jobs share the same slot limit. Model queries and job status checks remain available when slots are full.

## Inventory and engine changes

The monitor probes all four engines concurrently. `services[].models[]` distinguishes models visible in a live catalog, local managed profiles and models ready for dispatch. Each entry has its own request types. DS4 reports image input through its architecture metadata. Unsloth requires a loaded generation model. Ollama combines installed tags, resident models and capabilities. ComfyUI checks the local API-format workflow, the selected model category and the native queue. A ComfyUI model has `loaded: null` when listed because weights load as the graph executes.

On Linux, Star samples CPU and RAM from procfs and temperatures from thermal and hwmon sensors. Optional GPU readings come from AMD sysfs or the installed NVIDIA utility. Missing readings stay null or absent. [AMD utilization](https://www.kernel.org/doc/html/latest/gpu/amdgpu/thermal.html) · [AMD memory](https://docs.kernel.org/gpu/amdgpu/driver-misc.html) · [NVIDIA SMI](https://docs.nvidia.com/deploy/nvidia-smi/index.html)

Polaris prefers already compatible workers and ranks them by free slot fraction, then by lower mean CPU, RAM, GPU utilization and temperature readings. The registry order resolves ties. This score is a scheduling heuristic. It does not impose a thermal shutdown threshold. When capacity is insufficient, Polaris can prepare an idle worker using a configured profile. A matching activation in progress suppresses redundant switches. Other task types can still use the remaining nodes.

The same lock protects engine transitions, queued job admission and direct generation slots. Star rejects switches while jobs are active. It accepts only service and model IDs, resolves the systemd unit locally, verifies that the old units are inactive and ports are closed, and checks the new model through its native API. Automatic changes and manual admin commands use the same path. A switch leaves the task queued until the next successful readiness probe. [Configuration and examples](../README.md#configure-engine-switching)

## Queue and worker

```mermaid
flowchart LR
    C[Client] -->|HTTPS · client key| P[Polaris]
    S[Paired Star] -->|HTTPS · heartbeat, long poll, results| P
    P -->|Direct HTTPS| L[Legacy Star]
    P --- PD[(Polaris database)]
    S --- SD[(star.db)]
    S -->|Chat or workflow| B[Active backend]
```

The local Polaris queue combines IP-based nodes from `stars.json` with paired workers in PostgreSQL or legacy SQLite. An optional [federation](federation.md) has its own replicated PostgreSQL database and dedicated outbound workers. Each scope has separate credentials, quota counters, assignments, results and receipts. Star stores jobs beside the program by default, configurable with `--db`.

### Outbound transport

[Pairing](../README.md#pair-a-star-behind-a-firewall) uses the regular Polaris HTTPS origin. A local operator opens a single registration window. Star generates its own 256-bit bearer token, submits its digest and displays the same fingerprint as Polaris. The operator verifies the fingerprint before issuing the temporary code. The confirmation binds the token to that worker. Revocation clears its digest.

The worker sends inventory and job reports over `POST /v1/worker/poll`. The response can deliver an assignment, cancellation or local engine request. The scheduler continues to choose the worker. A pending assignment can be delivered repeatedly until the Star returns its job ID. Polaris sends the current task and job IDs on subsequent polls so a reconnecting worker can replay results from its database. Reports renew the 90-second assignment lease. Missing reports trigger the normal timeout and retry rules. A late result cannot replace a completed task.

### Shared scheduler and direct transport

1. The client posts a prompt or chat messages to `/v1/prompts`. Polaris validates the request and commits it before returning HTTP 202. The task UUID appears as both `uuid` and `task_id`.
2. Polaris attempts owner placements before considering idle loans. It scores organization, user and workload class by recent weighted compute, then uses capped priority and waiting time. It checks type, service, model, target and capacity before ranking workers. A blocked task leaves other tasks eligible. Default limits are 10,000 waiting tasks globally, 100 per organization and ten per user. Standard users can submit 30 times per rolling minute and occupy two slots.
3. Before sending `POST /v1/jobs`, Polaris records a pending assignment. The Star returns its own `job_id` and keeps the original task UUID. A unique constraint on that UUID makes repeated submissions to the same worker idempotent while its record exists. Polaris counts each accepted assignment once, including across restarts.
4. The worker stores `accepted`, then `running`, then a terminal state. Chat jobs use non-streaming `/v1/chat/completions` and ComfyUI jobs use `/prompt` followed by `/history/{prompt_id}`. The worker records inference time and reported usage. The optional mock runs locally with a configurable delay.
5. Polaris polls `GET /v1/jobs/{job_id}` every five seconds by default. It checks both IDs and commits the result and `completed` state in one transaction. `GET /v1/prompts/{uuid}?wait=30&include_raw=false` waits up to 30 seconds for a terminal state and omits the native response. The maximum wait is 60 seconds. Client polling never triggers a new inference.

## Users and access control

The [sharing policy](sharing.md) applies independently in local and shared databases. The admission transaction records the task's organization, rolling counters and lifetime usage together. Scheduling includes pending deliveries and active assignments in concurrency and estimated cost. The terminal transaction writes one measurement per task and adjusts simulated balances together. Prompt deletion leaves separate, short-lived accounting records. Balances never affect dispatch.

A Star with an optional secondary pairing runs two authenticated outbound loops. Each filters job reads, cancellation, delivery and cleanup by pairing. The Star serializes execution admission against the same physical capacity. Only a recent empty primary backlog allows secondary work. The secondary connection has no engine control. Both connections still share one machine and one inference engine.

Polaris stores a user's role, access window, total request limit and cumulative usage next to the key digest. The local CLI and authenticated admin endpoints share the same validation and database operations. The roles are `user` and `admin`. Named administrators may submit their own prompts and inspect all tasks. The bootstrap admin token grants administration and cross-user reads. Each client can cancel its own work.

Polaris verifies the access window on authentication and again inside the task admission transaction. Quota consumption commits with the queued task. Administrators read retained task statistics through a separate database connection so reporting does not hold the scheduler lock. See [user administration](../README.md#manage-users-and-statistics).

## Local Star provisioning

The [Star wizard](../README.md#set-up-a-star) samples Linux hardware and writes a hardware snapshot, engine units and optional ComfyUI graphs. The local administrator selects model aliases. Each alias maps to a fixed engine and model ID. Star validates the complete profile list before replacing `engines.json`. The service links live under the system manager. Existing manual profiles retain their original definitions.

During activation, Star stops managed engines and checks their ports. A generated profile must still match the local configuration before Star prepares its model. A local file lock serializes setup and deferred downloads. Ollama pulls through its CLI. Other models use versioned URLs and SHA-256 verification before publication. Star starts the requested unit and checks native readiness. A task stays queued throughout this process.

## Recovery and privacy

- After a Polaris restart, pending assignments replay the same UUID and confirmed jobs resume polling. After a Star restart, unfinished jobs become `failed` with code `star_restarted`.
- A full Star returns 409. Polaris can try another candidate without consuming an attempt. A lost acknowledgement triggers a retry on the same Star. After 30 seconds without a valid job response, Polaris can reassign work to another Star. The defaults are three accepted attempts, a 600-second execution timeout and an hour of maximum queue age. See [ADR-001](decisions.md#adr-001--persistent-queue-and-first-free-routing).
- Delivery is *at least once*. A partition can cause duplicate execution. Polaris accepts a result only for the current assignment of a nonterminal task. It retries cancellation of superseded jobs with known IDs. Cancellation stops a mock immediately. A native backend can continue generating until its connection completes or times out. Star holds the slot until the worker exits and discards late results.
- The client uses its own bearer key. Polaris uses the shared internal token for Star calls. Star uses the configured backend credentials. A reverse proxy can terminate public TLS while the internal connections use the Constellation CA. Keep administrator access to the registry and all tasks restricted.
- Polaris stores inputs and results. Its hourly cleanup removes terminal tasks older than 30 days. The result transaction also creates a receipt containing identifiers only. Receipts survive a client purge and a Polaris restart. Outbound workers receive a `purge` command and respond with `purged`. Direct workers receive `POST /v1/jobs/{job_id}/ack`. Updated workers clear job content, request a WAL checkpoint and retain minimal deduplication records. Unconfirmed terminal jobs, deduplication records and pending delivery receipts expire after seven days. Client names and key digests persist until revocation. See [confidentiality and responsible use](../PRIVACY.md).
- Separate [diagnostic logs](../README.md#diagnose-an-installation-or-job) use UTC and a process ID. Follow a task UUID across machines and a job UUID within an assignment. The HTTP handlers omit request URLs and headers. Setup records explicit phases and process exit codes.
