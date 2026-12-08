import { Pool } from "pg";
import { logger } from "./infra/logger.ts";
import { PostgresPaymentGateway } from "./infra/payment_gateway.ts";
import {
  PostgresBilheteriaStore,
  PostgresOutboxStore,
  runPostgresMigrations,
} from "./infra/postgres_store.ts";
import { RabbitMQBroker } from "./infra/rabbitmq_broker.ts";

const DATABASE_URL = process.env.DATABASE_URL;
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const POLL_INTERVAL_MS = Number(process.env.WORKER_POLL_MS ?? 500);
const RECONCILE_STALE_MS = Number(process.env.RECONCILE_STALE_MS ?? 60_000);

if (!DATABASE_URL || !RABBITMQ_URL) {
  logger.error("Worker requer DATABASE_URL e RABBITMQ_URL configuradas");
  process.exit(1);
}

const pool = new Pool({ connectionString: DATABASE_URL });
const outbox = new PostgresOutboxStore(pool);
const broker = new RabbitMQBroker(RABBITMQ_URL);
const gateway = new PostgresPaymentGateway(pool);
const bilheteria = new PostgresBilheteriaStore({
  pool,
  gateway,
  limitePagamentoMs: 500,
});

let running = true;
let activeCycle: Promise<void> | null = null;

async function runCycle(): Promise<void> {
  // 1. Outbox Relay -> RabbitMQ com Publisher Confirms
  const { processed, deadLettered } = await outbox.processPending(async (event) => {
    await broker.publish(event);
  });
  if (processed > 0 || deadLettered > 0) {
    logger.info("Batch Outbox processado", { processed, deadLettered });
  }

  // 2. Reconciliação periódica da Saga (PAYMENT_UNKNOWN, PENDING_PAYMENT abandonado, COMPENSATION_PENDING)
  const reconciled = await bilheteria.reconcileUnknownPayments({
    pendingStaleMs: RECONCILE_STALE_MS,
  });
  if (reconciled.confirmed > 0 || reconciled.refunded > 0 || reconciled.failed > 0) {
    logger.info("Reconciliação Saga concluída", reconciled);
  }
}

async function loop(): Promise<void> {
  await runPostgresMigrations(pool);
  await broker.connect();
  logger.info("Outbox + Saga Reconciler Worker iniciado", {
    pollIntervalMs: POLL_INTERVAL_MS,
    reconcileStaleMs: RECONCILE_STALE_MS,
  });

  while (running) {
    try {
      activeCycle = runCycle();
      await activeCycle;
    } catch (err) {
      logger.error("Erro no ciclo do Worker", {
        error: err instanceof Error ? err.message : String(err),
      });
    } finally {
      activeCycle = null;
    }
    if (!running) break;
    await new Promise((r) => setTimeout(r, POLL_INTERVAL_MS));
  }
}

async function shutdown(signal: string): Promise<void> {
  if (!running) return;
  logger.info("Parando novos claims e aguardando ciclo atual do worker", { signal });
  running = false;
  if (activeCycle) {
    await activeCycle;
  }
  await broker.close();
  await pool.end();
  logger.info("Worker encerrado graciosamente");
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
