import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  it,
} from "vitest";
import { randomUUID } from "node:crypto";
import {
  cleanupUserData,
  createTestContext,
  createWalletOnShard,
} from "./helpers/test-cluster.js";
import {
  consumeDomainEvent,
  publishPendingOutboxEvents,
} from "../src/services/outbox.service.js";
import { SagaCoordinator } from "../src/services/saga-coordinator.js";

const { cluster, redis, app } = createTestContext();
const createdUserIds: string[] = [];

describe("Transactional Outbox, Duplicate & Reordered Event Delivery", () => {
  beforeAll(async () => {
    await cluster.connectAll();
    await redis.connect().catch(() => {});
    await app.ready();
  });

  afterEach(async () => {
    await cleanupUserData(cluster, createdUserIds.splice(0));
  });

  afterAll(async () => {
    await app.close();
    await redis.disconnect();
    await cluster.disconnectAll();
  });

  it("writes outbox events atomically with transactions and publishes them via relay", async () => {
    const email = `outbox-${randomUUID()}@example.com`;
    const reg = await app.inject({
      method: "POST",
      url: "/api/auth/register",
      payload: { email, password: "WalletPass123!" },
    });
    const userId = reg.json().user.id as string;
    createdUserIds.push(userId);

    const login = await app.inject({
      method: "POST",
      url: "/api/auth/login",
      payload: { email, password: "WalletPass123!" },
    });
    const token = login.json().accessToken as string;

    const src = await createWalletOnShard(cluster, userId, "shard-0");
    const dst = await createWalletOnShard(cluster, userId, "shard-1");

    await app.inject({
      method: "POST",
      url: "/api/transactions/deposit",
      headers: {
        authorization: `Bearer ${token}`,
        "idempotency-key": `dep-${randomUUID()}`,
      },
      payload: { walletId: src, amountPaise: "5000" },
    });

    const xfer = await app.inject({
      method: "POST",
      url: "/api/transactions/transfer",
      headers: {
        authorization: `Bearer ${token}`,
        "idempotency-key": `xfer-${randomUUID()}`,
      },
      payload: {
        sourceWalletId: src,
        destinationWalletId: dst,
        amountPaise: "1000",
      },
    });
    const sagaId = xfer.json().transaction.id as string;

    const coordinator = new SagaCoordinator(cluster, redis);
    await coordinator.driveSaga(sagaId);

    // Outbox events exist on coord and shards before relay
    const pendingCoord = await cluster.coord.outboxEvent.count({
      where: { aggregateId: sagaId, status: "PENDING" },
    });
    expect(pendingCoord).toBeGreaterThanOrEqual(2);

    // If Redis is connected, verify relay publishes them
    if ((await redis.ping()) === "connected") {
      const coordPub = await publishPendingOutboxEvents(
        cluster.coord,
        "coordinator",
        redis,
        100,
      );
      expect(coordPub.published).toBeGreaterThanOrEqual(2);

      const shard0Pub = await publishPendingOutboxEvents(
        cluster.getShard("shard-0"),
        "shard-0",
        redis,
        100,
      );
      expect(shard0Pub.published).toBeGreaterThanOrEqual(1);
    }
  });

  it("handles duplicate and reordered event delivery safely without regression or double counting", async () => {
    const email = `consumer-${randomUUID()}@example.com`;
    const reg = await app.inject({
      method: "POST",
      url: "/api/auth/register",
      payload: { email, password: "WalletPass123!" },
    });
    const userId = reg.json().user.id as string;
    createdUserIds.push(userId);

    const sagaId = randomUUID();
    await cluster.coord.transferSaga.create({
      data: {
        id: sagaId,
        userId,
        idempotencyKey: `proj-${randomUUID()}`,
        requestHash: "hash",
        sourceWalletId: randomUUID(),
        destinationWalletId: randomUUID(),
        sourceShard: "shard-0",
        destinationShard: "shard-1",
        amount: 2500n,
        status: "COMPLETED",
      },
    });

    const consumerName = "test-projection-consumer";
    const eventCompletedId = randomUUID();
    const eventReserveId = randomUUID();

    // 1. Out-of-order: COMPLETED (sequence 5) arrives FIRST
    const first = await consumeDomainEvent(cluster.coord, consumerName, {
      eventId: eventCompletedId,
      aggregateType: "TransferSaga",
      aggregateId: sagaId,
      eventType: "TRANSFER_SAGA_COMPLETED",
      sequence: 5,
      payload: { sagaId, amountPaise: "2500" },
    });
    expect(first).toBe("APPLIED");

    // 2. Duplicate delivery of the exact same COMPLETED event
    const duplicate = await consumeDomainEvent(cluster.coord, consumerName, {
      eventId: eventCompletedId,
      aggregateType: "TransferSaga",
      aggregateId: sagaId,
      eventType: "TRANSFER_SAGA_COMPLETED",
      sequence: 5,
      payload: { sagaId, amountPaise: "2500" },
    });
    expect(duplicate).toBe("DUPLICATE");

    // 3. Reordered stale event: DEBIT_RESERVED (sequence 2) arrives LATE
    const reordered = await consumeDomainEvent(cluster.coord, consumerName, {
      eventId: eventReserveId,
      aggregateType: "TransferSaga",
      aggregateId: sagaId,
      eventType: "TRANSFER_RESERVE_COMMITTED",
      sequence: 2,
      payload: { sagaId, amountPaise: "2500" },
    });
    expect(reordered).toBe("REORDERED_IGNORED");

    const projection = await cluster.coord.transferProjection.findUniqueOrThrow({
      where: { sagaId },
    });
    expect(projection.lastStatus).toBe("COMPLETED");
    expect(projection.lastSequence).toBe(5);
    expect(projection.eventCount).toBe(2); // 1 applied + 1 stale counted, duplicate skipped
  });
});
