import { Pool } from "pg";
import { logger } from "./infra/logger.ts";
import { PostgresOutboxStore, runPostgresMigrations } from "./infra/postgres_store.ts";
import { RabbitMQBroker } from "./infra/rabbitmq_broker.ts";

const DATABASE_URL = process.env.DATABASE_URL;
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const POLL_INTERVAL_MS = Number(process.env.WORKER_POLL_MS ?? 500);

if (!DATABASE_URL || !RABBITMQ_URL) {
  logger.error("Worker requer DATABASE_URL e RABBITMQ_URL configuradas");
  process.exit(1);
}

const pool = new Pool({ connectionString: DATABASE_URL });
const outbox = new PostgresOutboxStore(pool);
const broker = new RabbitMQBroker(RABBITMQ_URL);

let running = true;

async function loop(): Promise<void> {
  await runPostgresMigrations(pool);
  await broker.connect();
  logger.info("Outbox Relay Worker iniciado", { pollIntervalMs: POLL_INTERVAL_MS });

  while (running) {
    try {
      const { processed, deadLettered } = await outbox.processPending(async (event) => {
        await broker.publish(event);
      });
      if (processed > 0 || deadLettered > 0) {
        logger.info("Batch Outbox processado", { processed, deadLettered });
      }
    } catch (err) {
      logger.error("Erro no ciclo do Outbox Worker", {
        error: err instanceof Error ? err.message : String(err),
      });
    }
    await new Promise((r) => setTimeout(r, POLL_INTERVAL_MS));
  }
}

async function shutdown(signal: string): Promise<void> {
  logger.info("Encerrando worker graciosamente", { signal });
  running = false;
  await broker.close();
  await pool.end();
  process.exit(0);
}

process.on("SIGINT", () => void shutdown("SIGINT"));
process.on("SIGTERM", () => void shutdown("SIGTERM"));

loop().catch((err) => {
  logger.error("Falha fatal no worker", {
    error: err instanceof Error ? err.message : String(err),
  });
  process.exit(1);
});
