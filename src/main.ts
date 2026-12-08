import { Redis } from "ioredis";
import { Pool } from "pg";
import { criarBilheteria } from "./bilheteria.ts";
import { Evento } from "./dominio.ts";
import { logger } from "./infra/logger.ts";
import {
  PostgresBilheteriaStore,
  PostgresIdempotencyStore,
  PostgresOutboxStore,
  PostgresSeatHoldStore,
  runPostgresMigrations,
} from "./infra/postgres_store.ts";
import { RabbitMQBroker } from "./infra/rabbitmq_broker.ts";
import { RedisIdempotencyStore } from "./infra/redis_stores.ts";
import { criarPagamentoFalso } from "./pagamento.ts";
import { criarServidor } from "./servidor.ts";

const PORT = Number(process.env.PORT ?? 3000);
const APP_MODE = process.env.APP_MODE ?? (process.env.DATABASE_URL ? "distributed" : "in-memory");

const EVENTOS_SEED = [
  { id: 1, nome: "Show de Rock", preco: 100, capacidade: 100 },
  { id: 2, nome: "Peça de Teatro", preco: 80, capacidade: 60 },
  { id: 3, nome: "Stand-up Comedy", preco: 60, capacidade: 40 },
];

const pagar = criarPagamentoFalso({
  latenciaMs: Number(process.env.PAYMENT_LATENCY_MS ?? 80),
  taxaDeFalha: Number(process.env.PAYMENT_FAIL_RATE ?? 0.05),
});

async function bootstrap(): Promise<void> {
  if (APP_MODE === "distributed") {
    const DATABASE_URL = process.env.DATABASE_URL;
    const REDIS_URL = process.env.REDIS_URL;
    const RABBITMQ_URL = process.env.RABBITMQ_URL;

    // Fail-fast explícito (P1.6): nunca faz fallback silencioso para in-memory
    if (!DATABASE_URL || !REDIS_URL || !RABBITMQ_URL) {
      logger.error(
        "APP_MODE=distributed exige DATABASE_URL, REDIS_URL e RABBITMQ_URL definidas",
      );
      process.exit(1);
    }

    const pool = new Pool({ connectionString: DATABASE_URL });
    const redis = new Redis(REDIS_URL);
    const broker = new RabbitMQBroker(RABBITMQ_URL);

    await runPostgresMigrations(pool, EVENTOS_SEED);
    await broker.connect();

    const bilheteria = new PostgresBilheteriaStore({
      pool,
      pagar,
      limitePagamentoMs: 500,
    });
    const outboxStore = new PostgresOutboxStore(pool);
    // PostgreSQL (`seat_claims`) como fonte única de verdade do inventário (P0.2)
    const seatHoldStore = new PostgresSeatHoldStore(pool);
    // Redis com owner token + fallback durável em PostgreSQL (`idempotency_records`) (P0.3)
    const durableIdem = new PostgresIdempotencyStore(pool);
    const idempotencyStore = new RedisIdempotencyStore(redis, {
      durableFallback: durableIdem,
    });

    const app = criarServidor(bilheteria, {
      idempotencyStore,
      seatHoldStore,
      outboxStore,
      autoProcessOutbox: false, // Processamento delegado ao worker dedicado (src/worker.ts)
      outboxHandler: async (event) => broker.publish(event),
      readinessCheck: async () => {
        await pool.query("SELECT 1");
        await redis.ping();
      },
    });

    const server = app.listen(PORT, () => {
      logger.info("Bilheteria API iniciada em APP_MODE=distributed", { port: PORT });
    });

    const shutdown = async (signal: string) => {
      logger.info("Drenando conexões da API", { signal });
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await broker.close();
      await redis.quit();
      await pool.end();
      process.exit(0);
    };
    process.on("SIGINT", () => void shutdown("SIGINT"));
    process.on("SIGTERM", () => void shutdown("SIGTERM"));
    return;
  }

  if (APP_MODE !== "in-memory") {
    logger.error("APP_MODE inválido (use 'distributed' ou 'in-memory')", { APP_MODE });
    process.exit(1);
  }

  const eventos = EVENTOS_SEED.map(
    (e) => new Evento(e.id, e.nome, e.preco, e.capacidade),
  );
  const bilheteria = criarBilheteria({
    eventos,
    pagar,
    limitePagamentoMs: 500,
  });

  criarServidor(bilheteria).listen(PORT, () => {
    logger.warn("Bilheteria API iniciada explicitamente em APP_MODE=in-memory (dev/test)", {
      port: PORT,
    });
  });
}

bootstrap().catch((err) => {
  logger.error("Falha fatal no bootstrap da Bilheteria API", {
    error: err instanceof Error ? err.message : String(err),
  });
  process.exit(1);
});
