import "dotenv/config";
import { loadConfig } from "../config/env.js";
import { DatabaseCluster } from "../db/clients.js";
import { ReconciliationService } from "../services/reconciliation.service.js";

async function main() {
  const config = loadConfig();
  const cluster = DatabaseCluster.fromConfig(
    config.coordDatabaseUrl,
    config.shards,
  );

  try {
    await cluster.connectAll();
    const service = new ReconciliationService(cluster);
    const report = await service.run(config.stuckThresholdSeconds);

    console.log(JSON.stringify(report, null, 2));
    if (!report.healthy) {
      process.exitCode = 1;
    }
  } finally {
    await cluster.disconnectAll();
  }
}

void main();
