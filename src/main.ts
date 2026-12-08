import { Redis } from "ioredis";
import { Pool } from "pg";
import { criarBilheteria } from "./bilheteria.ts";
import { Evento } from "./dominio.ts";
import { logger } from "./infra/logger.ts";
import {
  PostgresBilheteriaStore,
  PostgresOutboxStore,
  runPostgresMigrations,
} from "./infra/postgres_store.ts";
import { RabbitMQBroker } from "./infra/rabbitmq_broker.ts";
import { RedisIdempotencyStore, RedisSeatHoldStore } from "./infra/redis_stores.ts";
import { criarPagamentoFalso } from "./pagamento.ts";
import { criarServidor } from "./servidor.ts";

const PORT = Number(process.env.PORT ?? 3000);
const DATABASE_URL = process.env.DATABASE_URL;
const REDIS_URL = process.env.REDIS_URL;
const RABBITMQ_URL = process.env.RABBITMQ_URL;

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
  if (DATABASE_URL && REDIS_URL) {
    const pool = new Pool({ connectionString: DATABASE_URL });
    const redis = new Redis(REDIS_URL);
    await runPostgresMigrations(pool, EVENTOS_SEED);

    const bilheteria = new PostgresBilheteriaStore({
      pool,
      pagar,
      limitePagamentoMs: 500,
    });
    const outboxStore = new PostgresOutboxStore(pool);
    const seatHoldStore = new RedisSeatHoldStore(redis);
    const idempotencyStore = new RedisIdempotencyStore(redis);

    let broker: RabbitMQBroker | null = null;
    if (RABBITMQ_URL) {
      broker = new RabbitMQBroker(RABBITMQ_URL);
      await broker.connect();
    }

    const app = criarServidor(bilheteria, {
      idempotencyStore,
      seatHoldStore,
      outboxStore,
      // Quando há worker separado, autoProcessOutbox pode ser desativado via env
      autoProcessOutbox: process.env.AUTO_PROCESS_OUTBOX !== "false",
      outboxHandler: broker
        ? async (event) => broker!.publish(event)
        : undefined,
    });

    const server = app.listen(PORT, () => {
      logger.info("Bilheteria API iniciada em modo distribuído (PostgreSQL + Redis + RabbitMQ)", {
        port: PORT,
        rabbitmqConnected: Boolean(broker),
      });
    });

    const shutdown = async (signal: string) => {
      logger.info("Encerrando API", { signal });
      server.close();
      await broker?.close();
      await redis.quit();
      await pool.end();
      process.exit(0);
    };
    process.on("SIGINT", () => void shutdown("SIGINT"));
    process.on("SIGTERM", () => void shutdown("SIGTERM"));
    return;
  }

  // Modo local explícito (sem Postgres/Redis configurados)
  const eventos = EVENTOS_SEED.map(
    (e) => new Evento(e.id, e.nome, e.preco, e.capacidade),
  );
  const bilheteria = criarBilheteria({
    eventos,
    pagar,
    limitePagamentoMs: 500,
  });

  criarServidor(bilheteria).listen(PORT, () => {
    logger.warn("Bilheteria API iniciada em modo IN-MEMORY (defina DATABASE_URL e REDIS_URL para modo distribuído)", {
      port: PORT,
    });
  });
}

bootstrap().catch((err) => {
  logger.error("Falha ao iniciar Bilheteria API", {
    error: err instanceof Error ? err.message : String(err),
  });
  process.exit(1);
});
