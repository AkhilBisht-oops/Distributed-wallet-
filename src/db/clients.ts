import { PrismaClient as CoordinatorPrismaClient } from "@prisma/coordinator-client";
import { PrismaClient as ShardPrismaClient } from "@prisma/shard-client";
import type { ShardConfig } from "../config/env.js";
import { ShardRouter } from "../sharding/router.js";

export type { CoordinatorPrismaClient, ShardPrismaClient };

export class DatabaseCluster {
  public readonly coord: CoordinatorPrismaClient;
  public readonly shards: ReadonlyMap<string, ShardPrismaClient>;
  public readonly router: ShardRouter;

  constructor(
    coord: CoordinatorPrismaClient,
    shards: Map<string, ShardPrismaClient>,
    router: ShardRouter,
  ) {
    this.coord = coord;
    this.shards = shards;
    this.router = router;
  }

  static fromConfig(
    coordDatabaseUrl: string,
    shardConfigs: ShardConfig[],
  ): DatabaseCluster {
    const coord = new CoordinatorPrismaClient({
      datasources: { db: { url: coordDatabaseUrl } },
    });

    const shards = new Map<string, ShardPrismaClient>();
    for (const shard of shardConfigs) {
      shards.set(
        shard.id,
        new ShardPrismaClient({
          datasources: { db: { url: shard.url } },
        }),
      );
    }

    const router = new ShardRouter(shardConfigs.map((s) => s.id));
    return new DatabaseCluster(coord, shards, router);
  }

  getShard(shardId: string): ShardPrismaClient {
    const client = this.shards.get(shardId);
    if (!client) {
      throw new Error(`Unknown shard ID: ${shardId}`);
    }
    return client;
  }

  getShardForWallet(walletId: string): {
    shardId: string;
    client: ShardPrismaClient;
  } {
    const shardId = this.router.getShardForWallet(walletId);
    return {
      shardId,
      client: this.getShard(shardId),
    };
  }

  async connectAll(): Promise<void> {
    await this.coord.$connect();
    await Promise.all(
      Array.from(this.shards.values()).map((client) => client.$connect()),
    );
  }

  async disconnectAll(): Promise<void> {
    await Promise.all([
      this.coord.$disconnect(),
      ...Array.from(this.shards.values()).map((client) => client.$disconnect()),
    ]);
  }

  async healthCheck(): Promise<{
    healthy: boolean;
    coordinator: "connected" | "disconnected";
    shards: Record<string, "connected" | "disconnected">;
  }> {
    let coordinator: "connected" | "disconnected" = "connected";
    try {
      await this.coord.$queryRaw`SELECT 1`;
    } catch {
      coordinator = "disconnected";
    }

    const shardResults: Record<string, "connected" | "disconnected"> = {};
    await Promise.all(
      Array.from(this.shards.entries()).map(async ([shardId, client]) => {
        try {
          await client.$queryRaw`SELECT 1`;
          shardResults[shardId] = "connected";
        } catch {
          shardResults[shardId] = "disconnected";
        }
      }),
    );

    const allShardsConnected = Object.values(shardResults).every(
      (state) => state === "connected",
    );

    return {
      healthy: coordinator === "connected" && allShardsConnected,
      coordinator,
      shards: shardResults,
    };
  }
}
