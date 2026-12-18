# Confidentiality and responsible use

**Prompts, documents, attachments and results are confidential.** Operators must use them only to fulfill authorized requests. They must not publish, sell, disclose, copy for unrelated purposes, retain for training or reuse this material without authorization. The distributed software does not send job contents to the Constellation project or its maintainers.

## Who can see a request

Polaris receives the request and selects a compatible Star. That Star and its inference engine need access to the content to perform the work. HTTPS protects network traffic. Content is readable at the endpoints. A retry can send a job to another eligible Star. Set `target_star` to a trusted worker to restrict assignment and prevent automatic reassignment to a different machine.

A server owner or administrator with privileged access can inspect memory, change Star, record network traffic at an endpoint, modify an engine or keep copies. **Pairing authenticates a node. It cannot certify what its administrator does.** Only submit sensitive material to a deployment whose operators and controls you trust.

Local and federated queues use separate Polaris databases, accounts and worker credentials. A request with `visibility: federated` and a federation key authorizes processing within the selected federation. Its members and their database administrators can access the replicated data, including prompts, attachments and results. Restricting the execution target does not restrict database replication. Use a local account for content that must stay outside the federation.

An organization may allow another team's Star to process its requests. An operator may also offer a local worker to a federation during idle periods. The two connections share hardware, engine processes and local storage. Star scopes job access to each pairing. The secondary connection sees the active backend, offered capacity and its own job reports. For strict machine isolation use dedicated Stars and disable both lending and borrowing.

## Public operational status

The public page and JSON feed are enabled by default on Polaris. They expose numbered nodes, availability, scheduler role, active and waiting task counts, offered slot usage and rounded CPU, RAM and GPU utilization. Visitors can infer activity patterns, especially on small networks. Labels are for display and can change. They do not identify a client or expose the registered hostname. Public reads do not request new telemetry from a Star.

Federated gateways show only shared work and workers. A standalone gateway shows local activity. To keep even these operational details private, configure `serve --no-public-status` or restrict access at the reverse proxy. See [public status](README.md#public-status).

## Responsibilities

- **Users** are responsible for choosing an appropriate service, having permission to submit the data, minimizing sensitive content and following applicable rules. Redact unnecessary identifiers, credentials and confidential passages before submitting a request.
- **Star owners and administrators** are responsible for the machines they control, installed software, access, logs, caches, backups and any capture, retention or disclosure on those machines. They must enforce confidentiality and remove unauthorized copies.
- **Polaris operators** are responsible for selecting trustworthy workers, restricting administrator access, protecting storage, informing users of the processing locations and retention policy, and handling deletion and incident reports. Polaris administrators can read retained prompts and results.
- **Constellation maintainers** provide the software. They do not operate or supervise independently deployed servers and cannot guarantee the conduct of their owners. Each party remains responsible for its own actions and any duties imposed by applicable law.

This notice does not override mandatory legal obligations. Where the GDPR applies, roles depend on the actual processing and decisions made by each party. See the [European Data Protection Board guidelines on controllers and processors](https://www.edpb.europa.eu/system/files/documents/2023-10/EDPB_guidelines_202007_controllerprocessor_final_en.pdf).

## Storage and deletion

| Location | Default behavior in the current software |
| --- | --- |
| Scheduling metadata | Rolling admission records retain task, organization and client IDs and time until hourly cleanup after two minutes. Compute records retain IDs, engine, workload type, a model name hash, timing, estimates, status and simulated credit amounts until hourly cleanup after 30 days. These records survive early task purge. Cumulative organization balances persist. Neither table stores prompt or result content. |
| Polaris | Stores submitted content and results in the configured database. Terminal tasks become eligible for hourly cleanup after 30 days. An authenticated owner can purge a terminal task earlier. Federated deletions replicate through PostgreSQL. Archived WAL, offline replicas, backups and legacy migration snapshots require separate retention controls. |
| Star | Does not store original prompts as separate job inputs. Its temporary result may contain input text. After Polaris commits the result and confirms delivery, Star clears job content, including raw responses. It keeps IDs, final status and finish time for deduplication. These records and any unacknowledged terminal jobs become eligible for cleanup after seven days. |
| Managed ComfyUI presets | Star copies supported media into the result, removes the temporary files it collected and requests deletion of the individual backend history entry. Interrupted workflows can leave files or backend history requiring operator cleanup. |
| Logs | Constellation records operational metadata, IDs and error categories. Application logs exclude request bodies, credentials and generated content. Proxies and inference engines have independent logging settings. |

Both Polaris and Star must support delivery receipts. A disconnected, outdated, modified or decommissioned machine may retain unconfirmed results. Reconnect it to deliver outstanding receipts or have its owner clean up the storage. The direct native gateway bypasses the queue and the receipt protocol.

Star enables SQLite secure deletion and attempts to truncate the write-ahead log after a receipt. Logical deletion cannot guarantee physical erasure from SSDs, swap, snapshots, backups, logs, third-party services or administrator copies. Operators must apply appropriate disk encryption, access controls and retention policies to the entire deployment. Review engine telemetry and caching, including custom workflows, before using real data.

## Requesting deletion or reporting an incident

Use your own API key to purge a finished task on Polaris. For an active task, first request cancellation without the query parameter. A purge does not recall copies already taken by another party.

```sh
curl -fsS -X DELETE -H "Authorization: Bearer $API_KEY" \
  "$POLARIS_URL/v1/prompts/$TASK_ID?purge=true"
```

For access, deletion or suspected disclosure, contact the operator of the Polaris service you used. Provide the task UUID and approximate time. Keep documents, prompts, access tokens and unredacted logs out of public issues.
