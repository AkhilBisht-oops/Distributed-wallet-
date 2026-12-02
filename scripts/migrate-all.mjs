import "dotenv/config";
import { execFileSync } from "node:child_process";
import path from "node:path";

function parseShards(env) {
  if (env.SHARD_DATABASE_URLS && env.SHARD_DATABASE_URLS.trim().length > 0) {
    return env.SHARD_DATABASE_URLS.split(",")
      .map((s) => s.trim())
      .filter(Boolean)
      .map((entry) => {
        const idx = entry.indexOf("=");
        return {
          id: entry.slice(0, idx).trim(),
          url: entry.slice(idx + 1).trim(),
        };
      });
  }

  return Object.keys(env)
    .map((key) => {
      const m = /^SHARD_(\d+)_DATABASE_URL$/.exec(key);
      return m ? { key, index: Number(m[1]) } : null;
    })
    .filter(Boolean)
    .sort((a, b) => a.index - b.index)
    .map(({ key, index }) => ({
      id: `shard-${index}`,
      url: env[key],
    }));
}

const prismaCliEntry = path.resolve("node_modules", "prisma", "build", "index.js");

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function runPrismaMigrate(schemaPath, extraEnv, maxAttempts = 10) {
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      execFileSync(
        process.execPath,
        [prismaCliEntry, "migrate", "deploy", "--schema", schemaPath],
        {
          stdio: "inherit",
          env: {
            ...process.env,
            ...extraEnv,
          },
        },
      );
      return;
    } catch (err) {
      if (attempt === maxAttempts) {
        throw err;
      }
      console.warn(
        `[migrate] Attempt ${attempt}/${maxAttempts} failed for ${schemaPath}; retrying in 1500ms...`,
      );
      await sleep(1500);
    }
  }
}

const coordUrl = process.env.COORD_DATABASE_URL;
if (!coordUrl) {
  throw new Error("COORD_DATABASE_URL must be set");
}

console.log("[migrate] Applying coordinator migrations...");
await runPrismaMigrate("prisma/coordinator/schema.prisma", {
  COORD_DATABASE_URL: coordUrl,
});

const shards = parseShards(process.env);
if (shards.length < 2) {
  throw new Error("At least 2 shard database URLs must be configured");
}

for (const shard of shards) {
  console.log(`[migrate] Applying shard migrations to ${shard.id}...`);
  await runPrismaMigrate("prisma/shard/schema.prisma", {
    SHARD_DATABASE_URL: shard.url,
  });
}

console.log(`[migrate] Done. Migrated coordinator + ${shards.length} shards.`);
