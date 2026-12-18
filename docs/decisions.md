# Architecture decisions

Use this document to record decisions that supplement the [specification](../CONSTELLATION.md). Update the specification changelog when a contract changes. The questions below are open.

## Open questions

| Topic | Question |
| --- | --- |
| Metrics in v1 (§§11.1, 13) | Section 11.1 lists `/metrics` as an open v1 requirement. Section 13 includes it under observability. Clarify whether it is required for the v1 release. |

Section 12 of the specification lists the information to gather about DS4, Unsloth, slots, models, networking, streaming, and traffic volumes. The real backend details are needed for M5. Milestones you can verify with `mock` can proceed while these details are gathered.

## ADR-001 — Persistent queue and first-free routing

**Accepted 2026-12-18.** The current fleet uses a static registry, one active backend per node and a single public Polaris URL. Requests need a stable UUID across interruptions (§§4–8).

**Decision.** Use SQLite WAL on both sides, the first free compatible Star in registry order, one slot by default and outbound polling. Keep the task UUID stable and persist each Star job ID separately. Count an attempt when Polaris records acceptance. A retry in the queue uses the original submission time for expiry. Treat a missing service as automatic selection. Only route to workers advertising the requested type.

**Consequences.** A retry after a confirmed failure needs another eligible Star because each worker deduplicates retained task UUIDs. A pinned task fails when that worker fails. Lost replies may cause duplicate execution across Stars. Integration tests exercise assignment, restarts, cancellation and result persistence.

## ADR-002 — Individual client keys

**Accepted 2026-12-18.** Clients require independent access and revocation without distributing the internal token (§9).

**Decision.** Issue a random 256-bit bearer secret and UUID per client via the local CLI. Store the SHA-256 digest and scope each task by the authenticated client ID. Allow administrative reads across clients. Keep the two existing administrative and internal credentials separate.

**Consequences.** Revocation affects subsequent requests. Issuing a new key creates a new client identity. Tests cover ownership, administrative reads and revocation.

## ADR-003 — User access windows, request limits and reports

**Accepted 2026-12-18.** Existing client credentials need individual access windows, quotas and roles (§§5 and 9).

**Decision.** Extend each client row in place. Compare UTC timestamps using an inclusive start and exclusive end. Charge one request in the same SQLite transaction as task creation. Keep the cumulative counter independent of task cleanup. Admins can manage the registry and users and read reports. The local operator retains CLI access.

**Consequences.** Quota exhaustion blocks new prompts while allowing result retrieval during the access window. Existing keys retain their IDs and start with the number of retained submissions. Reports reflect retained tasks, including deleted users by ID. Tests cover migration, role changes, revocation and concurrent use of the final request.

## ADR-004 — Local engine profiles and load-aware assignment

**Accepted 2026-12-18.** This supersedes the first-free selection policy in ADR-001. A mixed queue can need models on engines that are currently stopped, and each machine has RAM for one active engine.

**Decision.** Combine native catalogs with an optional local profile inventory. Polaris selects a service and model. Star resolves systemd units and workflow files from its own configuration. Rank compatible workers by free slots and resource pressure, then use an idle worker to add capacity. Wait for a fresh readiness report before dispatch.

**Consequences.** Operators provision their own engine units and ComfyUI API workflows. A switch can leave a node unavailable if startup fails. ComfyUI reports graph output metadata and keeps media files locally. Tests simulate the three-node mixed queue, late model loading, busy workers and failed stops.

## ADR-005 — Local provisioning and operational logs

**Accepted 2026-12-18.** Hardware limits vary across workers. Provisioning must preserve single-file deployment and the local activation allowlist (§§7 and 10).

**Decision.** Star detects memory and disk limits and proposes a reviewable plan. Use local systemd units for Dockerized Ollama and ComfyUI, native DS4 and isolated Studio. Publish profiles after setup. Resolve deferred downloads from the local catalog. Keep separate rotating UTC logs for installation, provisioning and operation. Correlate jobs by identifiers and omit payloads and process output.

**Consequences.** Applying presets requires Linux system services and administrator access. Delayed downloads can exceed the queue timeout. Test memory limits, interrupted transfers, manual profile conflicts, log rotation and credential exclusion. Verify actual GPU loading on each hardware family before production use.

## ADR-006 — Outbound Star connections and pairing

**Accepted 2026-12-18.** Workers behind NAT need a registration path without an inbound listener (§§5 and 9).

**Decision.** Share the Polaris HTTPS origin and keep worker authentication separate. Store each paired identity and its token digest in SQLite. Bind an eight-digit one-time code to one pending token digest after local fingerprint verification. Keep legacy address registration available during migration. Reuse the scheduler and persisted task-to-job mapping for both transports.

**Consequences.** A paired Star depends on outbound HTTPS and proxy timeouts. Its last inventory can become stale. Scheduling excludes workers after 30 seconds without an update. A 90-second job lease tolerates transient loss. Verify mixed fleets, lost acknowledgements, cancellation, restart, late results, expiry and revocation.

## ADR-007 — Delete worker content after confirmed delivery

**Accepted 2026-12-18.** Job results may contain copies of sensitive inputs. Workers need to retry delivery without keeping a second long-term copy (§§5, 6 and 9).

**Decision.** Commit a receipt alongside the result. Retry delivery of the receipt on either transport. Remove worker job content after matching both IDs, and keep only IDs, status and finish time for deduplication. Use SQLite secure deletion and request WAL truncation. Transfer managed preset media to Polaris before clearing the corresponding result on Star.

**Consequences.** Both components must support receipts. Machine owners remain responsible for external engine data and backups. Test lost receipts, restart, duplicate acknowledgements, mismatched IDs, private output removal and confinement of file cleanup to one job.

## ADR-008 — Local PostgreSQL and optional strongly coordinated federation

**Accepted 2026-12-18.** Approved tasks must survive the loss of a gateway. Private inputs must stay off the replication stream. Sharing a SQLite file between hosts would violate its locking assumptions.

**Decision.** Keep one independent local database per Polaris, with an explicit SQLite migration and Psycopg 3 for PostgreSQL. Give each federation a separate PostgreSQL cluster using synchronous physical replication. Write changes, tombstones and audit events in the same transaction. Use one session advisory lock for scheduler election, a transaction lock for quota and assignment transitions, and a partial unique index on outstanding assignments. Each gateway can accept requests. Only enrolled outbound workers can pull from the shared queue.

**Consequences.** A disconnected node can serve its local queue. Federated writes depend on a fenced primary and an eligible synchronous replica. Physical replication copies the entire dedicated database cluster. Admission checks cannot replace database leader election. Test concurrent submission, replica visibility, lost connectivity, gateway handoff, deletion, restart recovery and separation of local data. See the [operator guide](federation.md).

## ADR-009 — Protect owner capacity and share idle compute by consent

**Accepted 2026-12-18.** A burst from one client could fill the queue or occupy every worker. Submission time alone also gives no protection to the member contributing most of the hardware.

**Decision.** Apply transactional admission limits, compare recent weighted compute by organization, user and workload class, and reserve pending slots. Attempt owner work first. Lend idle capacity only under an explicit policy. A second outbound pairing requires fresh local clearance and can use only a compatible running engine. Keep compute credits in simulation.

**Consequences.** A running external job can delay its owner until completion or timeout. Private queues keep their own data. Federation members still trust one another with shared payloads. Validate bursts, owner recovery, quota races, pairing isolation, cancellation, idempotent accounting and restart under [the scheduling contract](sharing.md).

## ADR-010 — Anonymous workload monitoring on the existing Polaris listener

**Accepted 2026-12-18.** Visitors need a federation-wide view without access to the administrative inventory.

**Decision.** Serve a script-free HTML page and an allowlisted JSON projection. Read shared telemetry on every federation gateway and local telemetry only on standalone installations. Use numbered labels, rounded measurements and a short shared cache. Operators may disable public status.

**Consequences.** Observers can infer activity levels. A missing federation yields 503. Check public responses for private values, query and header overrides, stale readings, concurrent refreshes and isolation between local and shared workers.

## ADR format

Use an `ADR-NNN` title for each decision and include **status and date**, **context**, **decision**, and **consequences**. Link the relevant sections of the specification and identify what to verify if the decision affects the implementation.
