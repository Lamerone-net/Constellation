# Working on Constellation

Constellation distributes local inference requests across different types of machines. Clients send prompts to Polaris, which queues tasks and assigns them to Stars. Stars run jobs through adapters for LLM backends.

## References

- [CONSTELLATION.md](CONSTELLATION.md) is the complete specification. Read it before writing code. Sections 4–7 define data, APIs, and adapters. Section 8 defines the scheduler, and section 14 covers milestones and acceptance criteria.
- [docs/architecture.md](docs/architecture.md) describes the v1 components, data ownership, and communication between Polaris and Star.
- [docs/decisions.md](docs/decisions.md) records decisions as short ADRs and lists open questions to resolve before implementing the affected behavior.
- [docs/sharing.md](docs/sharing.md) defines admission limits, fair scheduling, voluntary lending and simulated compute credits. [docs/federation.md](docs/federation.md) describes the separate replicated queue and recovery tests.

## Development and verification

- Use English for versioned documentation, code comments, user-facing messages, GitHub workflow labels, and commit messages.
- Work through milestones M0 to M6. Check the repository state and start with the first incomplete milestone. Finish each milestone with runnable code, passing tests, and verification of the section 14 acceptance criterion.
- Use Python 3.11+ and type hints. Ship Star as `src/star/star.py` and Polaris as `src/polaris/polaris.py`. Each is a single file. Star and the legacy SQLite queue use the standard library. PostgreSQL uses Psycopg 3. Star delegates validation of forwarded native payloads to the backends.
- Paired Stars send inventory and collect assignments through outbound HTTPS. Legacy workers use `src/polaris/stars.json` and `GET /v1/status`. Keep credentials outside version control.
- Follow the routes, fields, HTTP codes, and states in the specification. If a contract needs to change, propose it in the `CONSTELLATION.md` changelog. Keep code, documentation, and tests aligned when the contract changes. For choices the specification leaves open, take the simplest option and record it in a short ADR.
- Verify DS4 and Unsloth APIs against official documentation and the installed version, when available. Keep the integrations in `star.py`. The job management API calls for a `mock` adapter with a configurable delay.
- Each node runs one engine at a time. Star discovers DS4, Unsloth, Ollama and ComfyUI. Resolve switches from local profiles only. Check `GET /v1/status` for current activity, per-model capabilities, resources and confirmed readiness before dispatch.
- Once M0 tooling is set up, run `ruff check .`, `mypy src`, and `pytest` in the project environment. For distributed flows, run integration tests with Polaris and multiple Stars configured with `mock`. Check network failures, races, and restart recovery when changing scheduling, persistence, or cancellation.

## Invariants

- Keep Polaris `task_id` and Star `job_id` distinct. Preserve the task-to-job mapping, deduplicate network retries on the same Star while the job exists, and accept at most one valid result per task. Delivery is *at least once*.
- Polaris commits the result, terminal state and compute usage together. Star enforces its concurrency limit across both pairings. The scheduler skips blocked tasks, favors owner work and lends idle capacity only with explicit permission.
- Keep the three HTTPS channels and their credentials separate. Read secrets from the environment or files outside the repository. Routine logs contain IDs, durations, and metadata. Keep prompt and result contents and credentials out of these logs.
- Keep requests local by default. Keep federated credentials, databases, task content and worker reports separate. Test cross-queue isolation, concurrent admissions and scheduler failover. Compute credits remain a simulation.
