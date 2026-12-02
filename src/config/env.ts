import { z } from "zod";

export interface ShardConfig {
  id: string;
  url: string;
}

export interface AppConfig {
  nodeEnv: "development" | "test" | "production";
  port: number;
  host: string;
  instanceId: string;
  jwtSecret: string;
  adminApiKey?: string;
  corsOrigin: string;
  coordDatabaseUrl: string;
  shards: ShardConfig[];
  redisUrl?: string;
  balanceCacheTtlSeconds: number;
  sagaMaxRetries: number;
  sagaPollIntervalMs: number;
  outboxPollIntervalMs: number;
  stuckThresholdSeconds: number;
}

const baseEnvSchema = z.object({
  NODE_ENV: z.enum(["development", "test", "production"]).default("development"),
  PORT: z.coerce.number().int().min(1).max(65535).default(3000),
  HOST: z.string().min(1).default("0.0.0.0"),
  INSTANCE_ID: z.string().min(1).optional(),
  HOSTNAME: z.string().min(1).optional(),
  JWT_SECRET: z.string().min(1),
  ADMIN_API_KEY: z.string().min(16).optional(),
  CORS_ORIGIN: z.string().min(1).default("*"),
  COORD_DATABASE_URL: z.string().url(),
  SHARD_DATABASE_URLS: z.string().optional(),
  REDIS_URL: z.string().url().optional(),
  BALANCE_CACHE_TTL_SECONDS: z.coerce.number().int().min(0).max(3600).default(15),
  SAGA_MAX_RETRIES: z.coerce.number().int().min(1).max(50).default(5),
  SAGA_POLL_INTERVAL_MS: z.coerce.number().int().min(10).max(60000).default(100),
  OUTBOX_POLL_INTERVAL_MS: z.coerce.number().int().min(10).max(60000).default(150),
  STUCK_THRESHOLD_SECONDS: z.coerce.number().int().min(1).max(86400).default(60),
});

export function parseShardConfigs(env: NodeJS.ProcessEnv): ShardConfig[] {
  if (env.SHARD_DATABASE_URLS && env.SHARD_DATABASE_URLS.trim().length > 0) {
    const entries = env.SHARD_DATABASE_URLS.split(",")
      .map((item) => item.trim())
      .filter(Boolean);

    const parsed: ShardConfig[] = [];
    for (const entry of entries) {
      const eqIdx = entry.indexOf("=");
      if (eqIdx <= 0) {
        throw new Error(
          `Invalid SHARD_DATABASE_URLS entry "${entry}". Expected format: shard-0=postgresql://...`,
        );
      }
      const id = entry.slice(0, eqIdx).trim();
      const url = entry.slice(eqIdx + 1).trim();
      z.string().url().parse(url);
      parsed.push({ id, url });
    }
    return parsed;
  }

  // Fallback: collect SHARD_<N>_DATABASE_URL in numeric order
  const shardKeys = Object.keys(env)
    .map((key) => {
      const match = /^SHARD_(\d+)_DATABASE_URL$/.exec(key);
      return match ? { key, index: Number(match[1]) } : null;
    })
    .filter((item): item is { key: string; index: number } => item !== null)
    .sort((a, b) => a.index - b.index);

  return shardKeys.map(({ key, index }) => {
    const url = env[key]!;
    z.string().url().parse(url);
    return {
      id: `shard-${index}`,
      url,
    };
  });
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): AppConfig {
  const parsed = baseEnvSchema.parse(env);

  if (Buffer.byteLength(parsed.JWT_SECRET, "utf8") < 32) {
    throw new Error("JWT_SECRET must be configured with at least 32 bytes");
  }

  const shards = parseShardConfigs(env);
  if (shards.length < 2) {
    throw new Error(
      "At least 2 PostgreSQL shards must be configured (via SHARD_DATABASE_URLS or SHARD_0_DATABASE_URL / SHARD_1_DATABASE_URL)",
    );
  }

  const uniqueIds = new Set(shards.map((s) => s.id));
  if (uniqueIds.size !== shards.length) {
    throw new Error("Configured shard IDs must be unique");
  }

  return {
    nodeEnv: parsed.NODE_ENV,
    port: parsed.PORT,
    host: parsed.HOST,
    instanceId: parsed.INSTANCE_ID ?? parsed.HOSTNAME ?? `api-${process.pid}`,
    jwtSecret: parsed.JWT_SECRET,
    adminApiKey: parsed.ADMIN_API_KEY,
    corsOrigin: parsed.CORS_ORIGIN,
    coordDatabaseUrl: parsed.COORD_DATABASE_URL,
    shards,
    redisUrl: parsed.REDIS_URL,
    balanceCacheTtlSeconds: parsed.BALANCE_CACHE_TTL_SECONDS,
    sagaMaxRetries: parsed.SAGA_MAX_RETRIES,
    sagaPollIntervalMs: parsed.SAGA_POLL_INTERVAL_MS,
    outboxPollIntervalMs: parsed.OUTBOX_POLL_INTERVAL_MS,
    stuckThresholdSeconds: parsed.STUCK_THRESHOLD_SECONDS,
  };
}
