# PostgreSQL and Polaris federation

A Polaris gateway has its own **local** queue. Joining a federation adds a second queue backed by a **separate replicated PostgreSQL cluster**. Multiple gateways accept requests and one scheduler assigns work. A disconnected gateway can continue local work. It cannot accept federated writes without the shared primary and synchronous replication.

```mermaid
flowchart TD
    C[Client with a federation key] --> A[Polaris A]
    C --> B[Polaris B]
    A --> LA[(Private DB A)]
    B --> LB[(Private DB B)]
    A --> P[(Federation primary)]
    B --> P
    P -->|WAL| R1[(Standby 1)]
    P -->|WAL| R2[(Standby 2)]
    S[Paired Star] -->|HTTPS| A
    S -->|HTTPS failover| B
```

All members of a federation belong to one trust domain. Only admit operators authorized to see the shared data. Keep the local databases on separate PostgreSQL instances outside the federation's physical replication stream. Separate schemas or databases on a replicated instance would also be copied. Read the [privacy notice](../PRIVACY.md).

## Standalone installation

Install Docker Engine with Compose v2 and Python 3.11+ with pip. From the installation directory run the following commands as the service operator.

```sh
./polaris.py --init
./polaris.py database status
```

The installer also accepts `sh install.sh polaris --init`. It generates `postgres.compose.yaml`, binds PostgreSQL 18 to loopback port 5432, mounts `./postgres` at `/var/lib/postgresql` and creates a separate application login. Override the host port with `--init --port 5540`. Psycopg 3 is installed beside the script under `polaris-packages/` if needed. Polaris itself continues running under systemd. The single database container provides persistence, with no automatic failover.

To use an empty external PostgreSQL 15+ database instead, place a libpq connection string in an owner-only file and run `./polaris.py --init --dsn-file /secure/local.dsn`. Use a login with schema creation rights on the dedicated database. Network hosts require `sslmode=verify-full`. Keep DSNs, passwords, private keys, backups and federation configuration outside version control.

## Migrate an existing Polaris

1. Install the new code while retaining existing settings. Stop the service and all other writers. Preserve the installation directory and make a separate backup.
2. Run the migration under the same account as Polaris. Supply `--dsn-file /secure/local.dsn` to use an empty external database. Without that option the command starts Docker PostgreSQL.
3. Inspect the returned row counts, database status, client list and workers. Start the service and confirm its health.

```sh
cd ~/constellation
systemctl stop constellation-polaris.service
./polaris.py database migrate
./polaris.py database status
./polaris.py users list
./polaris.py stars list
systemctl start constellation-polaris.service
```

The tool copies SQLite into a private backup, verifies integrity, migrates client key digests, tasks, assignments, paired Stars and pending delivery receipts, and compares each inserted row. Short-lived pairing challenges are excluded. The legacy direct address registry remains in `stars.json`. The DSN is activated atomically after PostgreSQL commits. A failed import leaves the original SQLite database available. To roll back **before accepting new writes**, stop Polaris and move `postgres.dsn` to secure backup. After new writes, reconcile or restore the PostgreSQL data before changing stores. A missing DSN selects SQLite, so monitor this file and restrict permissions. Protect and retire the original SQLite files and backups according to policy.

## Provision a federation

Provision a separate PostgreSQL HA cluster with one writable primary, two standby instances, durable storage and a consensus service that fences former primaries. Use separate failure domains. For example, deploy [Patroni with strict synchronous quorum mode](https://patroni.github.io/latest/replication_modes.html) and three etcd voters over a protected private network. Keep the database, etcd and Patroni administration ports off the public Internet. Use TLS and authenticated management interfaces. The [Compose rehearsal](../deploy/federation/compose.yaml) below is a single-host lab.

Each trusted gateway needs an owner-only file with a [multi-host libpq DSN](https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-MULTIPLE-HOSTS). Provision database access separately from the pairing invitation. Use private hostnames matching the certificates. The application connects to a writable primary and requires visibility into `pg_stat_replication` through appropriate monitoring grants. Give the setup role ownership of the dedicated schema. Restrict ongoing access to trusted members. Avoid transaction-pooling proxies because scheduler election uses a session lock.

```text
host=db1.internal,db2.internal,db3.internal port=5432 dbname=federation user=polaris sslmode=verify-full sslrootcert=/secure/db-ca.crt passfile=/secure/pgpass
```

Use a dedicated local PostgreSQL installation for each gateway. Keep its permanent `polaris.id` across restarts. Never clone the ID to another active gateway. On the first Polaris run

```sh
./polaris.py federation create example --url https://a.example.org --dsn-file /secure/federation.dsn
systemctl restart constellation-polaris.service
./polaris.py federation pair
```

On the second Polaris use the same federation database and its own public HTTPS origin. Paste the invitation at the hidden prompt within 60 seconds.

```sh
./polaris.py federation join --url https://b.example.org --dsn-file /secure/federation.dsn
systemctl restart constellation-polaris.service
./polaris.py federation status
```

Repeat with a fresh invitation for each gateway. Joining adds an API gateway. Adding a PostgreSQL replica is an infrastructure operation. Use Patroni to initialize or reinitialize replicas. Removing a member with `federation remove NODE_UUID` or `federation leave` disables the application identity. Revoke the departing machine's database access and rotate any credentials it held. Application membership alone cannot protect a database against a privileged administrator.

## Share only approved work

Local remains the default. Shared accounts and Star pairings are independent of local ones. On a federation gateway run

```sh
./polaris.py --federated users create --name example --requests 100
./polaris.py --federated stars pair
```

On a dedicated worker run `./star.py --pair --federated`. Verify the fingerprint and approve the list of trusted HTTPS endpoints. Restart Star. A failed connection or server-side error rotates to the next approved endpoint. Authentication failures do not trigger credential forwarding. Reconfigure the approved list after membership changes.

To keep an existing local pairing, follow the [idle lending instructions](sharing.md#offer-a-local-star-without-moving-its-local-queue) instead. Assign shared users and Stars to their respective organizations. All gateways enforce the same stored organization policies. Upgrade all gateways before enabling lending and use consistent server rate and queue limits across them.

Federated users receive keys beginning with `fed.`. Use `visibility: federated` in the JSON body. Local keys cannot submit shared tasks. Use an `Idempotency-Key` unique per logical request and repeat it for network retries. Reusing the key with a different payload returns 409. Keys are scoped by client and expire with task deletion. Keep the key and returned UUID on the client.

```sh
curl -fsS -H "Authorization: Bearer $API_KEY" -H "Idempotency-Key: $REQUEST_ID" \
  -H 'Content-Type: application/json' -d '{"visibility":"federated","prompt":"Describe Orion."}' \
  https://a.example.org/v1/prompts
curl -fsS -H "Authorization: Bearer $API_KEY" "https://b.example.org/v1/prompts/$TASK_ID"
```

The optional CLI client retries an explicit list of trusted origins over HTTPS. Store the federated client key in `API_KEY`. It reads prompts from standard input.

```sh
printf '%s' '{"visibility":"federated","prompt":"Describe Orion."}' | \
  ./polaris.py request --origin https://a.example.org --origin https://b.example.org --request-key "$REQUEST_ID"
./polaris.py request --origin https://a.example.org --origin https://b.example.org --task-id "$TASK_ID"
```

Other HTTP clients can use an HA proxy or implement retries themselves. Use `GET /v1/federation/health` for shared-queue readiness and `GET /v1/health` for local liveness. An authenticated federation client can read `GET /v1/federation` to discover configured origins. Verify destinations before sending bearer credentials. Preserve `Authorization`, `Idempotency-Key`, `X-Constellation-Visibility` and `X-Constellation-Federation` in the reverse proxy. Worker calls use the visibility header and pin the federation UUID. Bootstrap administrators can select shared routes using the visibility header.

## Replication and recovery

- **Ordering.** PostgreSQL streams committed changes through WAL. Each mutation also records a metadata event with a sequence, source node and entity ID. Inspect up to 500 records with `./polaris.py federation events --after 0`. The event list excludes payloads and high-frequency telemetry. It is an audit trail. PostgreSQL handles replay.
- **Coordination.** One gateway holds the scheduler advisory lock. Submission, quota and assignment transitions use transaction locks. A partial unique index prevents two outstanding assignments for a task. Delivery remains at least once. After a lost worker lease another worker can execute the same job. Only the current assignment can complete the task.
- **Durability.** Shared writes request [synchronous replay](https://www.postgresql.org/docs/current/warm-standby.html#SYNCHRONOUS-REPLICATION) on the configured synchronous standbys. Polaris checks that a synchronous replica is streaming. Configure the required quorum and fencing in the HA manager. A failure during commit can leave a client uncertain. Retry the same idempotency key.
- **Rejoin.** A restarting gateway reconnects to the primary. A returning replica replays missing WAL. If the required WAL is unavailable, restore a base backup and replay newer WAL or reinitialize using the HA manager. Never merge an old primary's tables into the live cluster. Task deletion writes a content-free tombstone and removes the task in the same transaction. Archived data still requires a retention policy.
- **Diagnostics.** `federation status` shows gateways and replication lag. `federation sync` commits a replay barrier for the configured synchronous set. `federation verify` checks for resurrected tasks and conflicting active assignments. Neither operation forces an offline standby to catch up. Audit events and tombstones remain until the database operator removes them under a retention policy.

## Single-host Docker rehearsal

Use an isolated test host. The Compose example runs three Patroni databases and three etcd voters on one machine. It publishes only loopback database ports 55431–55433. The internal lab network uses plaintext and the test uses bootstrap credentials. Do not expose it or use it for production data.

```sh
cd deploy/federation
export PATRONI_SUPERUSER_PASSWORD=$(openssl rand -hex 32)
export PATRONI_REPLICATION_PASSWORD=$(openssl rand -hex 32)
docker compose up -d --build
docker compose ps
```

Keep these passwords for subsequent restarts. The CI rehearsal stops the current primary, waits for another writable server, verifies a committed marker and restarts the former primary. The separate replication tests exercise PostgreSQL with two real HTTPS gateways.
