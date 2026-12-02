# Distributed Wallet & Double-Entry Ledger

A portfolio-quality demonstration of a horizontally scalable wallet API, deterministic PostgreSQL database sharding, durable double-entry accounting in integer paise (`INR`), an asynchronous cross-shard transfer coordinator (saga with reserved funds, in-transit accounts, fencing, retries, and compensation), a transactional outbox backed by Redis Streams, and automated reconciliation tooling.

> **Disclaimer:** This is a demonstration system. It does **not** connect to banks, payment networks, or real funds, and it is **not** a blockchain or production financial platform.

---

## Plain-Language Overview

In a single-database wallet service, every account and transfer sits on one PostgreSQL server. That makes atomic transfers easy, but a single primary database eventually bottlenecks write throughput.

This repository splits the system into:
- **Stateless API instances (`api-1`, `api-2`) behind Nginx**: Handle JWT authentication, wallet creation/queries, single-shard deposits/withdrawals/transfers, and cross-shard transfer initiation.
- **A Coordinator PostgreSQL database (`postgres-coord`)**: Stores user identities, global user-scoped idempotency keys, the durable cross-shard transfer saga state machine, coordinator outbox events, and idempotent event-consumer projections.
- **At least two Ledger PostgreSQL shards (`postgres-shard-0`, `postgres-shard-1`)**: Store wallets, transactions, immutable double-entry ledger rows, saga fences, and shard outbox events.
- **Redis**: Serves strictly as a short-TTL read-through balance cache, a Redis Streams transport (`wallet:events`) for the transactional outbox, and a low-latency wakeup signal for the background worker. PostgreSQL remains the source of truth for all balances and ledger entries.
- **Background Worker (`worker`)**: Advances cross-shard transfer sagas, relays pending outbox rows to Redis Streams, and runs an idempotent, reorder-safe stream consumer.

All monetary values are stored and transmitted as **integer paise** (`BIGINT` in PostgreSQL, `bigint` in TypeScript, numeric strings in JSON). Floating-point numbers are never used for money.

---

## Architecture Diagram

```mermaid
flowchart LR
    Client["Client / k6"] --> Nginx["Nginx Load Balancer (:3000)"]
    Nginx --> API1["API Instance 1 (Stateless)"]
    Nginx --> API2["API Instance 2 (Stateless)"]

    API1 --> CoordDB[("postgres-coord (:5432)\nUsers, Idempotency,\nTransferSaga, Outbox,\nProcessedEvent")]
    API2 --> CoordDB

    API1 --> Shard0[("postgres-shard-0 (:5433)\nWallets, Transactions,\nImmutable Ledger,\nSagaFence, Outbox")]
    API1 --> Shard1[("postgres-shard-1 (:5434)\nWallets, Transactions,\nImmutable Ledger,\nSagaFence, Outbox")]
    API2 --> Shard0
    API2 --> Shard1

    API1 --> Redis[("Redis (:6379)\nBalance Cache (TTL),\nStreams (wallet:events),\nSaga Wakeup")]
    API2 --> Redis

    Worker["Worker Process\n(Saga Coordinator +\nOutbox Relay + Consumer)"] --> CoordDB
    Worker --> Shard0
    Worker --> Shard1
    Worker --> Redis
```

---

## Sharding Strategy & Key Routing

- **Shard Key**: `walletId` (UUIDv4), rather than `userId`, so a single user's wallets and transfers spread across shards and exercise both same-shard and cross-shard execution paths.
- **Routing Algorithm**: Stateless **Rendezvous Hashing (Highest Random Weight / HRW)** in [`src/sharding/router.ts`](src/sharding/router.ts). For each configured shard `s`, we compute the 64-bit unsigned integer prefix of `SHA-256("${walletId}:${s}")` and route the wallet to the shard with the highest weight.
- **What Happens When the Shard Count Changes**:
  - Under HRW, adding a new shard (expanding from `N` to `N+1` shards) remaps roughly `1 / (N + 1)` of the keyspace (~33% when moving from 2 to 3 shards) instead of nearly 100% under `hash % N`.
  - **Existing rows do not migrate automatically.** Changing `SHARD_DATABASE_URLS` without migrating data first would route existing `walletId` values to the wrong shard. Scaling out shard count in a live system requires a controlled resharding workflow (dual-write or logical replication backfill for remapped wallets before switching the active shard ring).

---

## Data Flow & Transfer Execution

### 1. Deposits, Withdrawals, and Same-Shard Transfers (Single-Shard ACID)
When a deposit, withdrawal, or transfer where `route(sourceWalletId) == route(destinationWalletId)` runs:
1. API claims `(userId, idempotencyKey)` in `postgres-coord` with a `SHA-256` request hash. Reusing a key with different parameters returns `409 IdempotencyConflict`; reusing with the exact same parameters returns the cached result (`replayed: true`).
2. Inside one PostgreSQL transaction on the owning shard:
   - Affected wallets are locked in deterministic UUID order (`ORDER BY id FOR UPDATE`) to avoid deadlocks.
   - Debits validate `balance >= amount` (enforced both in SQL `WHERE balance >= amount` and by `CHECK (balance >= 0)`).
   - Balanced `LedgerEntry` rows (`SUM(DEBIT) == SUM(CREDIT)`, `>= 2` entries) and an `OutboxEvent` are inserted atomically in the same transaction.
3. Redis balance cache keys for affected wallets are invalidated (best-effort) and the API returns `201 Created`.

### 2. Cross-Shard Transfers (Durable Saga State Machine)
A transfer spanning `shard-0` and `shard-1` is **not** a single atomic SQL transaction. It is coordinated by `TransferSaga` in `postgres-coord` across three balanced local shard transactions:

```mermaid
stateDiagram-v2
    [*] --> INITIATED: Claim idempotency + create saga
    INITIATED --> DEBIT_RESERVED: Source Shard reserves funds (202 Accepted)
    INITIATED --> FAILED: Source reserve fails or stale timeout
    DEBIT_RESERVED --> CREDIT_PENDING: Worker begins destination credit
    CREDIT_PENDING --> CREDIT_CONFIRMED: Destination Shard credits wallet + SagaFence(CREDITED)
    CREDIT_PENDING --> CREDIT_CONFIRMED: Fence check discovers prior credit
    CREDIT_PENDING --> COMPENSATING: Permanent reject or max retries + SagaFence(ABORTED)
    CREDIT_CONFIRMED --> COMPLETED: Source Shard settles reserve to IN_TRANSIT_OUT
    COMPENSATING --> COMPENSATED: Source Shard refunds reserve to spendable balance
```

- **Step 1 (Synchronous Reserve on Source Shard)**: Decrements `Wallet.balance` (spendable) and increments `Wallet.reservedBalance`, recording `DEBIT WALLET:<src>` and `CREDIT RESERVE:<src>`. Returns **`202 Accepted`** with `status: "PENDING"` and `statusUrl: "/api/transactions/<id>/status"`.
- **Step 2 (Asynchronous Credit on Destination Shard)**: Checks `SagaFence` and idempotency key `saga:<id>:credit`, increments destination `Wallet.balance`, records `DEBIT IN_TRANSIT_IN` and `CREDIT WALLET:<dst>`, and sets `SagaFence(CREDITED)`.
- **Step 3 (Asynchronous Settle on Source Shard)**: Decrements `Wallet.reservedBalance`, records `DEBIT RESERVE:<src>` and `CREDIT IN_TRANSIT_OUT`, and marks the saga `COMPLETED`.
- **Compensation & Fencing**: On permanent rejection (e.g., missing destination wallet) or max-retry timeout, the coordinator first executes a **fence-before-compensate** transaction on the destination shard (`SagaFence(ABORTED)`). If the destination actually credited right before a timeout, the fence discovers it and rolls **forward** to `CREDIT_CONFIRMED`; otherwise it blocks late credits and safely refunds `Wallet.reservedBalance` back to `Wallet.balance` via a new compensating ledger transaction (`DEBIT RESERVE:<src>`, `CREDIT WALLET:<src>`).

---

## Consistency Guarantees

- **Per-Shard Ledger Integrity**: Strictly serializable per-row balance safety (`SELECT ... FOR UPDATE` + `CHECK ("balance" >= 0)` + `CHECK ("reservedBalance" >= 0)`), immutable `LedgerEntry` rows enforced by PostgreSQL `BEFORE UPDATE OR DELETE` triggers, and commit-time deferrable triggers verifying every transaction has `>= 2` entries with `SUM(DEBIT) == SUM(CREDIT)`.
- **Cross-Shard Transfers**: Eventual settlement with immediate fund reservation (`DEBIT_RESERVED`). Spendable balance is deducted atomically at initiation so concurrent debits cannot overspend. Total system conservation holds across all shards once in-flight sagas settle (`IN_TRANSIT_IN == IN_TRANSIT_OUT`).
- **Transactional Outbox & Consumer Safety**: Outbox events are committed atomically with shard/coordinator mutations and relayed at-least-once to Redis Streams (`wallet:events`) using `FOR UPDATE SKIP LOCKED`. Consumers deduplicate via `(consumerName, eventId)` in `ProcessedEvent` and ignore stale out-of-order events using monotonic sequence checks in `TransferProjection`.
- **Redis Cache**: Read-through cache on `GET /api/wallets/:id/balance` with a 15-second TTL and write invalidation. Cache misses or Redis outages degrade gracefully to PostgreSQL.

---

## API Examples

### Register & Log In
```bash
curl -s -X POST http://localhost:3000/api/auth/register \
  -H "Content-Type: application/json" \
  -d '{"email":"alice@example.com","password":"StrongPassword123!"}'

TOKEN=$(curl -s -X POST http://localhost:3000/api/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email":"alice@example.com","password":"StrongPassword123!"}' | node -e "const d=JSON.parse(require('fs').readFileSync(0,'utf8'));console.log(d.accessToken)")
```

### Create Wallets & Deposit (INR Paise)
```bash
curl -s -X POST http://localhost:3000/api/wallets \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"currency":"INR"}'

curl -s -X POST http://localhost:3000/api/transactions/deposit \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: dep-00000001" \
  -d '{"walletId":"<WALLET_ID>","amountPaise":"100000"}'
```

### Transfer (Same-Shard `201` or Cross-Shard `202`) & Check Status
```bash
curl -s -X POST http://localhost:3000/api/transactions/transfer \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: xfer-00000001" \
  -d '{"sourceWalletId":"<SRC_ID>","destinationWalletId":"<DST_ID>","amountPaise":"25000"}'

curl -s http://localhost:3000/api/transactions/<TRANSFER_ID>/status \
  -H "Authorization: Bearer $TOKEN"
```

### Run Live Reconciliation (Admin API)
```bash
curl -s http://localhost:3000/api/admin/reconciliation \
  -H "X-Admin-Key: dev-admin-reconciliation-key-32bytes"
```

---

## Environment Variables

See [`.env.example`](.env.example) for defaults:

| Variable | Description | Default / Example |
|---|---|---|
| `PORT` | API listen port | `3000` |
| `INSTANCE_ID` | Instance identifier returned in `X-Instance-Id` | `api-1` |
| `JWT_SECRET` | HS256 signing key (`>= 32` UTF-8 bytes) | Required |
| `ADMIN_API_KEY` | Secret for `GET /api/admin/reconciliation` (`>= 16` chars) | Optional |
| `CORS_ORIGIN` | Allowed CORS origins (`*` or comma-separated list) | `*` |
| `COORD_DATABASE_URL` | Coordinator PostgreSQL connection string | `postgresql://...5432/wallet_coord` |
| `SHARD_DATABASE_URLS` | Comma-separated `shardId=url` pairs (`>= 2` shards) | `shard-0=...,shard-1=...` |
| `REDIS_URL` | Redis URL for cache, Streams, and saga wakeup | `redis://localhost:6379` |
| `BALANCE_CACHE_TTL_SECONDS` | Balance cache TTL (`0` disables caching) | `15` |
| `SAGA_MAX_RETRIES` | Max destination-credit attempts before fence/compensate | `5` |
| `SAGA_POLL_INTERVAL_MS` | Worker saga poll interval | `100` |
| `OUTBOX_POLL_INTERVAL_MS` | Worker outbox relay/consumer poll interval | `150` |
| `STUCK_THRESHOLD_SECONDS` | Age threshold for reconciliation stuck-item alerts | `60` |

---

## Local Setup, Migrations, and Running

### Option A: Full Docker Compose Stack (Recommended)
Starts `postgres-coord`, `postgres-shard-0`, `postgres-shard-1`, `redis`, applies all migrations via `migrate`, and starts `api-1`, `api-2`, `worker`, and `nginx` on `http://localhost:3000`:

```bash
docker compose up -d --build
curl http://localhost:3000/health
```

### Option B: Run Databases in Docker, App/Worker Locally
```bash
cp .env.example .env
docker compose up -d postgres-coord postgres-shard-0 postgres-shard-1 redis
npm ci
npm run db:generate
npm run db:migrate
npm run dev          # Terminal 1: API
npm run dev:worker   # Terminal 2: Saga coordinator & outbox worker
```

---

## Testing & Reconciliation Commands

```bash
# TypeScript build
npm run build

# Automated Vitest suite (sharding, auth, wallets, transactions, concurrency, saga recovery, outbox, reconciliation)
# Pause the background worker container first so it does not race with step-by-step saga fault-injection tests:
docker compose stop worker
npm test
docker compose start worker

# CLI reconciliation audit (exits non-zero if any balance, transfer, or outbox anomaly is found)
npm run reconcile
```

---

## Load Testing (k6)

```bash
# Read-heavy workload (list wallets + cached balance reads)
k6 run tests/load/wallet-load.js

# Transfer workload (exercises both same-shard and cross-shard transfers)
k6 run tests/load/wallet-transfer-load.js

# Realistic mixed workload (60% reads, 15% deposits, 20% transfers + status checks, 5% withdrawals)
k6 run tests/load/mixed-workload-load.js
```

Override defaults with `-e VUS=25 -e DURATION=30s -e BASE_URL=http://localhost:3000`.

---

## Benchmark Results

### Test Environment
- **Host**: Windows (`win32 10.0.26200`), `13th Gen Intel(R) Core(TM) i5-13420H` (12 logical CPUs), `15.6 GB` RAM
- **Stack**: Docker Compose (`nginx:1.27-alpine` -> `api-1` + `api-2`, `worker`, `postgres-coord`, `postgres-shard-0`, `postgres-shard-1` on `postgres:16`, `redis:7-alpine`)
- **Load Generator**: `k6 v2.3.0` on localhost (`BASE_URL=http://localhost:3000`)

### Measured Results

| Workload | Exact Command | Throughput | Success / Error Rate | p50 | p95 | p99 |
|---|---|---|---|---|---|---|
| **Reads (Wallet List + Cached Balance)** | `k6 run -e VUS=20 -e DURATION=20s tests/load/wallet-load.js` | `523.71 req/s` (`11,126` reqs; `261.76 iter/s`) | `100.00%` success / `0.00%` failed | `35.46ms` (`27.02ms` balance) | `60.87ms` (`53.55ms` balance) | `77.97ms` (`75.99ms` balance) |
| **Transfers (Same-Shard + Cross-Shard)** | `k6 run -e VUS=16 -e DURATION=20s tests/load/wallet-transfer-load.js` | `51.20 tx/s` (`1,125` total: `698` same-shard, `427` cross-shard) | `100.00%` success / `0.00%` failed | `252.20ms` | `434.77ms` | `496.53ms` |
| **Mixed (60% Read, 15% Deposit, 20% Transfer + Status, 5% Withdraw)** | `k6 run -e VUS=20 -e DURATION=20s tests/load/mixed-workload-load.js` | `130.29 req/s` / `112.26 ops/s` (`3,036` reqs, `2,616` ops) | `100.00%` success / `0.00%` failed | `62.28ms` (`45.63ms` read, `259.05ms` write) | `418.84ms` (`87.05ms` read, `477.62ms` write) | `506.22ms` (`106.86ms` read, `535.81ms` write) |

Post-benchmark reconciliation (`npm run reconcile`) verified `0` balance mismatches across `93` wallets, `0` unbalanced transactions, `0` incomplete transfers, `0` stuck outbox events, and `IN_TRANSIT_OUT == IN_TRANSIT_IN == 1917` paise (`unexplainedDeltaPaise: "0"`).

### Local Targets (Grounded in Measured Baseline)
- **Cached/Read endpoints**: `< 100ms` p95 at `20` VUs (measured `60.87ms` read-only / `87.05ms` mixed).
- **Transfer & mixed write endpoints**: `< 500ms` p95 at `16–20` VUs with `< 1%` error rate (measured `434.77ms` transfers-only / `477.62ms` mixed writes, `0.00%` errors).
- **Correctness**: `0` negative balances and `0` reconciliation anomalies after load.

*Note: These figures reflect single-host Docker Desktop virtualization under localhost testing and are not production SLA guarantees.*

---

## Known Limitations

1. **Single Coordinator Control Plane**: Authentication, global user-scoped idempotency records, and `TransferSaga` state reside in one `postgres-coord` instance. While ledger writes scale horizontally across shards, coordinator throughput is bounded by that single database.
2. **Static Shard Topology**: Adding shards requires migrating remapped `walletId` rows before updating `SHARD_DATABASE_URLS`. Automated online resharding is not implemented.
3. **Demo Auth & No External Rails**: JWT access tokens are short-lived (`15m`) without refresh-token rotation or rate limiting, and deposits/withdrawals settle against a simulated `CLEARING_INR` account rather than real payment rails.
4. **Sequential Test Execution Against Shared Local DBs**: Integration tests run sequentially (`fileParallelism: false`) against the configured local coordinator/shard databases.
