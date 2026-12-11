# Architecture decisions

Use this document to record decisions that supplement the [specification](../CONSTELLATION.md). Update the specification changelog when a contract changes. The questions below are open.

## Open questions

| Topic | Question |
| --- | --- |
| Attempt counting (§§4.3, 8.3) | The `attempts` field counts dispatches. The offline Star rule increments it when the task returns to the queue. Clarify whether a successful dispatch consumes the attempt immediately or whether Polaris counts it when it detects the loss of the node. |
| Queue timeout after retry (§§4.1, 8.3) | The `expired` state is defined for tasks that have never been assigned. Clarify how `queue_timeout_s` applies when a task returns to the queue after an assignment. |
| Metrics in v1 (§§11.1, 13) | Section 11.1 lists `/metrics` as an open v1 requirement. Section 13 includes it under observability. Clarify whether it is required for the v1 release. |

Section 12 of the specification lists the information to gather about DS4, Unsloth, slots, models, networking, streaming, and traffic volumes. The real backend details are needed for M5. Milestones you can verify with `mock` can proceed while these details are gathered.

## ADR format

Use an `ADR-NNN` title for each decision and include **status and date**, **context**, **decision**, and **consequences**. Link the relevant sections of the specification and identify what to verify if the decision affects the implementation.
