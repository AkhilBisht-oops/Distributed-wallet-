
import "dotenv/config";
import { PrismaClient } from "@prisma/client";
import { buildApp } from "./app.js";

const prisma = new PrismaClient();

async function start() {
  const app = buildApp(prisma);

  app.addHook("onClose", async () => {
    await prisma.$disconnect();
  });

  try {
    await prisma.$connect();

    const port = Number(process.env.PORT ?? 3000);

    await app.listen({
      port,
      host: "0.0.0.0",
    });
  } catch (error) {
    app.log.error(error, "Server startup failed");
    await app.close().catch(() => {});
    process.exitCode = 1;
  }
}

void start();
