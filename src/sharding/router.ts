import { createHash } from "node:crypto";

/**
 * Computes a deterministic 64-bit weight for a (walletId, shardId) pair
 * using SHA-256 for Highest Random Weight (Rendezvous) hashing.
 */
export function computeRendezvousWeight(walletId: string, shardId: string): bigint {
  const digest = createHash("sha256")
    .update(`${walletId}:${shardId}`, "utf8")
    .digest();
  return digest.readBigUInt64BE(0);
}

/**
 * Deterministic stateless shard router using Rendezvous (HRW) hashing
 * keyed on `walletId`.
 *
 * Adding a new shard under HRW remaps approximately 1/(N+1) keys rather than
 * reshuffling nearly the entire keyspace as modulo hashing does, though live
 * data migration/backfill is still required before changing active shard topology.
 */
export class ShardRouter {
  private readonly shardIds: readonly string[];

  constructor(shardIds: string[]) {
    if (shardIds.length === 0) {
      throw new Error("ShardRouter requires at least one shard ID");
    }

    const unique = new Set(shardIds);
    if (unique.size !== shardIds.length) {
      throw new Error("ShardRouter shard IDs must be unique");
    }

    this.shardIds = [...shardIds];
  }

  getShardIds(): readonly string[] {
    return this.shardIds;
  }

  getShardForWallet(walletId: string): string {
    let bestShard = this.shardIds[0]!;
    let bestWeight = computeRendezvousWeight(walletId, bestShard);

    for (let i = 1; i < this.shardIds.length; i++) {
      const candidate = this.shardIds[i]!;
      const weight = computeRendezvousWeight(walletId, candidate);

      if (
        weight > bestWeight ||
        (weight === bestWeight && candidate < bestShard)
      ) {
        bestWeight = weight;
        bestShard = candidate;
      }
    }

    return bestShard;
  }

  isSameShard(sourceWalletId: string, destinationWalletId: string): boolean {
    return (
      this.getShardForWallet(sourceWalletId) ===
      this.getShardForWallet(destinationWalletId)
    );
  }
}
