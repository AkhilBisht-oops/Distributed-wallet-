import { Redis } from "ioredis";

export interface CachedWalletBalance {
  walletId: string;
  userId: string;
  currency: string;
  balance: string;
  reservedBalance: string;
  shardId: string;
}

export interface StreamEventEnvelope {
  streamId: string;
  eventId: string;
  aggregateType: string;
  aggregateId: string;
  eventType: string;
  sequence: number;
  source: string;
  payload: Record<string, unknown>;
}

const STREAM_KEY = "wallet:events";
const WAKEUP_LIST_KEY = "wallet:saga:wakeup";

export class RedisCoordination {
  public readonly client: Redis | null;
  private readonly cacheTtlSeconds: number;

  constructor(client: Redis | null, cacheTtlSeconds = 15) {
    this.client = client;
    this.cacheTtlSeconds = cacheTtlSeconds;
  }

  static create(redisUrl?: string, cacheTtlSeconds = 15): RedisCoordination {
    if (!redisUrl) {
      return new RedisCoordination(null, cacheTtlSeconds);
    }

    const client = new Redis(redisUrl, {
      lazyConnect: true,
      maxRetriesPerRequest: 1,
      enableOfflineQueue: false,
      retryStrategy(times) {
        return Math.min(times * 200, 3000);
      },
    });

    // Prevent unhandled error event crashes on transient Redis disconnects.
    client.on("error", () => {});

    return new RedisCoordination(client, cacheTtlSeconds);
  }

  async connect(): Promise<void> {
    if (!this.client) return;
    if (this.client.status === "wait") {
      await this.client.connect();
    }
  }

  async disconnect(): Promise<void> {
    if (!this.client) return;
    try {
      await this.client.quit();
    } catch {
      this.client.disconnect();
    }
  }

  async ping(): Promise<"connected" | "disconnected" | "disabled"> {
    if (!this.client) return "disabled";
    try {
      const res = await this.client.ping();
      return res === "PONG" ? "connected" : "disconnected";
    } catch {
      return "disconnected";
    }
  }

  private balanceKey(walletId: string): string {
    return `wallet:balance:${walletId}`;
  }

  async getCachedBalance(walletId: string): Promise<CachedWalletBalance | null> {
    if (!this.client || this.cacheTtlSeconds <= 0) return null;
    try {
      const raw = await this.client.get(this.balanceKey(walletId));
      if (!raw) return null;
      return JSON.parse(raw) as CachedWalletBalance;
    } catch {
      return null;
    }
  }

  async setCachedBalance(entry: CachedWalletBalance): Promise<void> {
    if (!this.client || this.cacheTtlSeconds <= 0) return;
    try {
      await this.client.set(
        this.balanceKey(entry.walletId),
        JSON.stringify(entry),
        "EX",
        this.cacheTtlSeconds,
      );
    } catch {
      // Cache writes are best-effort; PostgreSQL is the source of truth.
    }
  }

  async invalidateWalletBalance(...walletIds: string[]): Promise<void> {
    if (!this.client || walletIds.length === 0) return;
    try {
      const keys = walletIds.map((id) => this.balanceKey(id));
      await this.client.del(...keys);
    } catch {
      // Best-effort invalidation.
    }
  }

  /**
   * Best-effort worker wakeup signal after a cross-shard saga reserves funds.
   * Workers also poll PostgreSQL so missed signals never drop a saga.
   */
  async notifySagaWakeup(sagaId: string): Promise<void> {
    if (!this.client) return;
    try {
      await this.client.lpush(WAKEUP_LIST_KEY, sagaId);
      await this.client.ltrim(WAKEUP_LIST_KEY, 0, 9999);
    } catch {
      // Fallback to DB polling.
    }
  }

  async drainSagaWakeups(maxItems = 50): Promise<string[]> {
    if (!this.client) return [];
    try {
      const results: string[] = [];
      for (let i = 0; i < maxItems; i++) {
        const item = await this.client.rpop(WAKEUP_LIST_KEY);
        if (!item) break;
        results.push(item);
      }
      return results;
    } catch {
      return [];
    }
  }

  async publishOutboxEvent(event: {
    id: string;
    aggregateType: string;
    aggregateId: string;
    eventType: string;
    sequence: number;
    source: string;
    payload: unknown;
  }): Promise<string> {
    if (!this.client) {
      throw new Error("Redis client is not configured for stream publishing");
    }

    const streamId = await this.client.xadd(
      STREAM_KEY,
      "MAXLEN",
      "~",
      "50000",
      "*",
      "eventId",
      event.id,
      "aggregateType",
      event.aggregateType,
      "aggregateId",
      event.aggregateId,
      "eventType",
      event.eventType,
      "sequence",
      String(event.sequence),
      "source",
      event.source,
      "payload",
      JSON.stringify(event.payload),
    );

    if (!streamId) {
      throw new Error("Failed to append event to Redis Stream");
    }

    return streamId;
  }

  async ensureConsumerGroup(groupName: string): Promise<void> {
    if (!this.client) return;
    try {
      await this.client.xgroup("CREATE", STREAM_KEY, groupName, "0", "MKSTREAM");
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error);
      if (!msg.includes("BUSYGROUP")) {
        throw error;
      }
    }
  }

  async readStreamGroup(
    groupName: string,
    consumerName: string,
    count = 50,
  ): Promise<StreamEventEnvelope[]> {
    if (!this.client) return [];
    const response = (await this.client.xreadgroup(
      "GROUP",
      groupName,
      consumerName,
      "COUNT",
      count,
      "STREAMS",
      STREAM_KEY,
      ">",
    )) as Array<[string, Array<[string, string[]]>]> | null;

    if (!response || response.length === 0) return [];

    const events: StreamEventEnvelope[] = [];
    for (const [, messages] of response) {
      for (const [streamId, fields] of messages) {
        const map = new Map<string, string>();
        for (let i = 0; i < fields.length; i += 2) {
          map.set(fields[i]!, fields[i + 1]!);
        }
        events.push({
          streamId,
          eventId: map.get("eventId") ?? "",
          aggregateType: map.get("aggregateType") ?? "",
          aggregateId: map.get("aggregateId") ?? "",
          eventType: map.get("eventType") ?? "",
          sequence: Number(map.get("sequence") ?? "1"),
          source: map.get("source") ?? "",
          payload: JSON.parse(map.get("payload") ?? "{}") as Record<string, unknown>,
        });
      }
    }
    return events;
  }

  async ackStreamEvents(groupName: string, streamIds: string[]): Promise<void> {
    if (!this.client || streamIds.length === 0) return;
    await this.client.xack(STREAM_KEY, groupName, ...streamIds);
  }
}
