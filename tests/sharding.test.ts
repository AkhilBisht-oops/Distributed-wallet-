import { describe, expect, it } from "vitest";
import { randomUUID } from "node:crypto";
import { ShardRouter } from "../src/sharding/router.js";

describe("ShardRouter (Rendezvous / HRW Hashing)", () => {
  it("routes identically across independent instances", () => {
    const routerA = new ShardRouter(["shard-0", "shard-1"]);
    const routerB = new ShardRouter(["shard-0", "shard-1"]);

    for (let i = 0; i < 100; i++) {
      const id = randomUUID();
      expect(routerA.getShardForWallet(id)).toBe(routerB.getShardForWallet(id));
    }
  });

  it("distributes wallets roughly evenly across shards", () => {
    const router = new ShardRouter(["shard-0", "shard-1"]);
    const counts = { "shard-0": 0, "shard-1": 0 };

    for (let i = 0; i < 1000; i++) {
      const shard = router.getShardForWallet(randomUUID()) as
        | "shard-0"
        | "shard-1";
      counts[shard]++;
    }

    expect(counts["shard-0"]).toBeGreaterThan(400);
    expect(counts["shard-1"]).toBeGreaterThan(400);
  });

  it("moves approximately 1/3 of keys when scaling from 2 to 3 shards", () => {
    const router2 = new ShardRouter(["shard-0", "shard-1"]);
    const router3 = new ShardRouter(["shard-0", "shard-1", "shard-2"]);

    let moved = 0;
    const total = 1500;
    for (let i = 0; i < total; i++) {
      const id = randomUUID();
      if (router2.getShardForWallet(id) !== router3.getShardForWallet(id)) {
        moved++;
      }
    }

    const ratio = moved / total;
    expect(ratio).toBeGreaterThan(0.25);
    expect(ratio).toBeLessThan(0.42);
  });

  it("rejects empty or duplicate shard lists", () => {
    expect(() => new ShardRouter([])).toThrow();
    expect(() => new ShardRouter(["shard-0", "shard-0"])).toThrow();
  });
});
