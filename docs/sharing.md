# Fair scheduling and voluntary compute sharing

Polaris schedules each queue independently. A local queue belongs to one installation. A [federation](federation.md) has its own queue, users, Star credentials and policies. In the shared database, **organization** identifies the group that owns a request or a machine. The gateway that accepted a request does not determine its priority. Reconnecting to another gateway preserves the same counters.

## Protect the queue

A standard account can submit 30 requests in a rolling minute, keep 10 prompts queued and occupy two slots. With no available workers, the first 10 of 1,000 valid submissions enter an empty queue. The other 990 get HTTP 429. Another user can still submit within the organization's remaining allowance.

| User profile | Weight | Queued | In flight | Maximum priority |
| --- | ---: | ---: | ---: | ---: |
| `guest` | 1 | 3 | 1 | 3 |
| `standard` | 2 | 10 | 2 | 5 |
| `premium` | 4 | 30 | 4 | 7 |
| `professional` | 8 | 100 | 8 | 9 |

```sh
./polaris.py organizations set lab --max-pending 100 --max-running 32 --requests-per-minute 300
./polaris.py users create --name researcher --org-id lab --profile premium --daily-seconds 3600
./polaris.py users update CLIENT_ID --profile standard --max-running 3
./polaris.py organizations list
```

Profiles fill in four values. Individual CLI options override them. An admin role controls permissions independently of priority. Admins can also set `org_id`, `weight`, `max_pending`, `max_running`, `max_priority` and `daily_seconds` through the user API. Move a user after their outstanding tasks finish. Existing users and unassigned Stars belong to the same `default` organization. Assign Stars to a new organization before sending it work.

- Organization defaults are 100 queued, 32 in flight, 300 submissions per rolling minute and weight 1. The default global queue limit is 10,000. Use identical `serve --rate-limit` and `--max-queue-size` settings on every gateway. Pending delivery counts toward both the queue and execution limits.
- Accepted requests count even when cancelled or purged. Replaying a retained PostgreSQL idempotency key with the same body returns the original task before quota checks. Retry transient 429 responses after the suggested delay, with jitter and a bounded retry count. A lifetime `request_limit_exceeded` needs administrator action. A daily limit resets at midnight UTC.
- Daily seconds are optional per user. Zero means unlimited. Polaris reserves an active task's timeout against the remaining budget, which can temporarily reduce concurrency. When a task finishes, its measured or bounded final attempt replaces the reservation. Time is attributed to the UTC day of completion. This is a scheduling budget, not a hardware meter. External processes and abandoned attempts can consume additional compute.
- These limits apply at API admission. Configure separate connection, body-size and request limits at the public reverse proxy as well. Keep worker polls and result retrieval available during a submission burst.

## How Polaris picks a task

1. Consider eligible tasks on the owner's machines first. Check free slots, target, type, service, model and limits. Skip blocked tasks. Owners can trigger approved engine switches. Borrowers can only use an already compatible engine.
2. Within each pass, compare normalized compute consumption over the last hour, divided by organization weight and then by user weight. Add provisional costs for outstanding work. Recalculate after each assignment.
3. Within a user, compare consumption divided by the workload weight. Interactive language jobs use 50, standard vision and image jobs 30, and batch sound and video jobs 20. These are relative weights, not percentages guaranteed under every workload. A class can use all available capacity when others have no eligible work.
4. Break ties with the capped priority plus one point per full minute of waiting, then by creation time and UUID. A client cannot claim an organization or extra weight in the prompt.
5. Rank compatible Stars by available slot fraction and resource pressure. A recently switched worker gets a minute to avoid another switch just to expand an already warm pool.

Initial estimates in seconds are 5 for language, 15 for vision, 30 for image, 60 for sound and 180 for video. After three valid completions on the same UTC day, use the average for that Star, type and requested model. An external job whose estimate exceeds its allowed timeout waits for another opportunity. The scheduler never interrupts a running loan to reclaim capacity. A timeout or cancellation can still terminate the assignment.

## Three Stars and a partner with one

First [configure a trusted federation](federation.md) and pair the four workers. On one gateway, configure its **federated** database. Omit `--federated` to configure the local queue instead.

```sh
./polaris.py --federated organizations set sparks --sharing reserved --reserved-stars 2 \
  --max-shared-stars 1 --max-borrowed-stars 1 --idle-seconds 60 --max-external-seconds 120
./polaris.py --federated organizations set partner --sharing idle --max-shared-stars 1
./polaris.py --federated organizations assign sparky-b sparks --private
./polaris.py --federated organizations assign sparky-h sparks --private
./polaris.py --federated organizations assign sparky-p sparks
./polaris.py --federated organizations assign asus partner
./polaris.py --federated users create --name team-a --org-id sparks --profile premium
./polaris.py --federated users create --name team-b --org-id partner --profile standard
./polaris.py --federated organizations list
```

This example keeps two specific machines private. A third may take a partner job after 60 idle seconds if all three are ready. If only two are ready, the reserve prevents new loans. The partner may also offer its idle machine. Four simultaneous tasks require a client with at least four permitted slots and four compatible machines. A request submitted locally never spills into the shared database.

| Sharing mode | Behavior for other organizations |
| --- | --- |
| `private` | Default. No loans. Members of the same organization can still use their own Stars. |
| `idle` | Offer idle capacity after owner placement. |
| `reserved` | Also keep at least one ready Star for the owner, or the configured reserve if higher. |
| `balanced` | Cap loans at half the ready fleet, rounded up. |
| `donation` | Offer idle capacity without moving simulated credits. |

Every lending mode respects `--reserved-stars` (default 0), `--max-shared-stars` (1), `--idle-seconds` (60) and `--max-external-seconds` (120). Loans use one idle Star per external task. Each borrowing organization also has `--max-borrowed-stars` (1). Set it to zero to disable borrowing. To stop offering new loans use `organizations set sparks --sharing private`. Reassign an idle Star without `--private` to clear the individual restriction. Each assignment replaces its rate and privacy flag.

## Offer a local Star without moving its local queue

Keep the original local outbound pairing. Update both Polaris installations and Star. Open a second pairing window with `./polaris.py --federated stars pair`. On the chosen Star run

```sh
./star.py --pair --federated --share-idle --idle-seconds 60 --max-external-seconds 120
sudo systemctl restart constellation-star.service
```

Confirm the fingerprint and approve only trusted endpoints. This creates a separate secret `sharing.json` bound to the existing `pairing.json`. Using `--pair --federated` alone replaces the primary pairing after confirmation. The local and federated administrators assign ownership independently. Pair only the machines you intend to offer. The federation's reserve counts workers visible in that queue. For example, if only one of three Stars joins the federation, set its federated reserve to zero and keep the other two local.

The two outbound loops poll about once a second when idle. The second queue can see one ready slot only after local clearance and the configured delay. Local backlog, drain or stale clearance stops new offers. Backlog includes any queued local work without a target or aimed at this Star. The Star checks admission again under its slot lock. Both the Star's delay and the federation's idle policy apply, so waits can accumulate. The secondary connection cannot switch engines, read local job IDs or retrieve, cancel or purge local results. Both queues still trust the same machine and inference engine.

To disable this pairing, drain the secondary worker, wait for results and receipts, revoke its federated credentials, move `sharing.json` to secure storage and restart Star. Replacing the primary token invalidates its secondary binding.

## Inspect compute usage

```sh
./polaris.py --federated organizations report
curl -fsS -H "Authorization: Bearer $ADMIN_KEY" "$BASE/v1/compute"
```

Use a federated admin key for the shared report. The same routes with a local admin key inspect the local queue. `GET /v1/organizations` shows policies and explicit Star assignments. Organization changes use the CLI.

One simulated credit equals 60,000 normalized milliseconds. The administrator sets the relative rate with `organizations assign STAR ORG --rate-milli 1000` (100 to 10,000). A successful cross-organization job moves equal and opposite amounts once. Missing or implausible timing and jobs exceeding five times their estimate are flagged and receive no credits. The time used for scoring is bounded by elapsed Polaris time and the assignment timeout. Reports include retained measurements by Star, engine and type, anomaly counts and normalized milliseconds provided and received including donations. Account balances are cumulative. Balances never authorize, reject or bill a job. Treat measurements as operational estimates from trusted workers.

See [data handling and retention](../PRIVACY.md) before enabling loans.
