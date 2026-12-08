import assert from "node:assert/strict";
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import { Redis } from "ioredis";
import { Pool } from "pg";
import {
  PostgresBilheteriaStore,
  PostgresOutboxStore,
  runPostgresMigrations,
} from "../src/infra/postgres_store.ts";
import { QUEUE_RESERVAS, RabbitMQBroker } from "../src/infra/rabbitmq_broker.ts";
import { RedisIdempotencyStore, RedisSeatHoldStore } from "../src/infra/redis_stores.ts";
import { criarServidor } from "../src/servidor.ts";

const DATABASE_URL = process.env.DATABASE_URL ?? "";
const REDIS_URL = process.env.REDIS_URL ?? "";
const RABBITMQ_URL = process.env.RABBITMQ_URL ?? "";

if (!DATABASE_URL || !REDIS_URL || !RABBITMQ_URL) {
  console.error("Defina DATABASE_URL, REDIS_URL e RABBITMQ_URL para executar test:integration.");
  process.exit(1);
}

async function startServer(app: ReturnType<typeof criarServidor>): Promise<{
  server: Server;
  baseUrl: string;
}> {
  return new Promise((resolve) => {
    const server = app.listen(0, () => {
      const { port } = server.address() as AddressInfo;
      resolve({ server, baseUrl: `http://127.0.0.1:${port}` });
    });
  });
}

async function run(): Promise<void> {
  process.env.NODE_ENV = "test";
  const pool = new Pool({ connectionString: DATABASE_URL });
  const redis = new Redis(REDIS_URL);
  const broker = new RabbitMQBroker(RABBITMQ_URL);

  await runPostgresMigrations(pool, [
    { id: 1, nome: "Festival Distribuído", preco: 100, capacidade: 50 },
  ]);
  await pool.query("TRUNCATE reserva_ingressos, reservas, outbox_events RESTART IDENTITY CASCADE");
  await redis.flushdb();
  await broker.connect();
  await broker.channel!.purgeQueue(QUEUE_RESERVAS);

  let charges = 0;
  const pagar = async () => {
    charges++;
    await new Promise((r) => setTimeout(r, 30));
  };

  const makeReplica = (opsApiKey?: string) => {
    const store = new PostgresBilheteriaStore({ pool, pagar, limitePagamentoMs: 1000 });
    const outboxStore = new PostgresOutboxStore(pool);
    const seatHoldStore = new RedisSeatHoldStore(redis, { prefix: "itest" });
    const idempotencyStore = new RedisIdempotencyStore(redis, { prefix: "itest" });
    return criarServidor(store, {
      idempotencyStore,
      seatHoldStore,
      outboxStore,
      autoProcessOutbox: false,
      opsApiKey,
    });
  };

  const r1 = await startServer(makeReplica("secret-ops-key"));
  const r2 = await startServer(makeReplica("secret-ops-key"));

  try {
    // 1. Health reporta modo distributed
    const health = await fetch(`${r1.baseUrl}/health`).then((r) => r.json());
    assert.equal(health.mode, "distributed");

    // 2. Proteção operacional em /ops/outbox e /metrics
    const unauthOps = await fetch(`${r1.baseUrl}/ops/outbox`);
    assert.equal(unauthOps.status, 401);
    const authOps = await fetch(`${r1.baseUrl}/ops/outbox`, {
      headers: { "x-ops-key": "secret-ops-key" },
    });
    assert.equal(authOps.status, 200);

    // 3. Concorrência multi-réplica: 30 requisições simultâneas divididas entre Réplica 1 e Réplica 2
    const payload = {
      eventoId: 1,
      ingressos: [{ nome: "Ana", idade: 28, estudante: false, pcd: false, poltrona: 10 }],
    };
    const responses = await Promise.all(
      Array.from({ length: 30 }, (_, idx) => {
        const target = idx % 2 === 0 ? r1.baseUrl : r2.baseUrl;
        return fetch(`${target}/reservas`, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "idempotency-key": "multi-replica-idem-1",
          },
          body: JSON.stringify(payload),
        });
      }),
    );
    for (const res of responses) {
      assert.equal(res.status, 201);
    }
    assert.equal(charges, 1, "Apenas 1 cobrança deve ocorrer entre as 2 réplicas");

    // 4. Canonical JSON hashing: mesma carga com ordem de chaves invertida NÃO deve gerar 409
    const reorderedPayload = {
      ingressos: [{ poltrona: 10, pcd: false, estudante: false, idade: 28, nome: "Ana" }],
      eventoId: 1,
    };
    const canonicalRes = await fetch(`${r2.baseUrl}/reservas`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "idempotency-key": "multi-replica-idem-1",
      },
      body: JSON.stringify(reorderedPayload),
    });
    assert.equal(canonicalRes.status, 201);
    assert.equal(canonicalRes.headers.get("x-idempotent-replay"), "true");

    // 5. Seat Hold distribuído no Redis (criado na Réplica 1, bloqueia compra na Réplica 2)
    const holdRes = await fetch(`${r1.baseUrl}/holds`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        eventoId: 1,
        ttlMs: 5000,
        ingressos: [{ nome: "Bruno", idade: 30, estudante: false, pcd: false, poltrona: 20 }],
      }),
    });
    assert.equal(holdRes.status, 201);
    const hold = (await holdRes.json()) as { holdId: string };

    const blockedOnR2 = await fetch(`${r2.baseUrl}/reservas`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        eventoId: 1,
        ingressos: [{ nome: "Invasor", idade: 25, estudante: false, pcd: false, poltrona: 20 }],
      }),
    });
    assert.equal(blockedOnR2.status, 409, "Réplica 2 deve respeitar hold criado na Réplica 1");

    const confirmOnR2 = await fetch(`${r2.baseUrl}/holds/${hold.holdId}/confirm`, {
      method: "POST",
    });
    assert.equal(confirmOnR2.status, 201);

    // 6. Persistência após restart: encerra r1 e r2, sobe r3 nova e valida poltronas vendidas no Postgres
    r1.server.close();
    r2.server.close();
    const r3 = await startServer(makeReplica("secret-ops-key"));
    try {
      const eventosAfterRestart = (await fetch(`${r3.baseUrl}/eventos`).then((r) =>
        r.json(),
      )) as Array<{ id: number; disponivel: number }>;
      assert.equal(
        eventosAfterRestart[0].disponivel,
        48,
        "Postgres deve preservar as 2 poltronas vendidas após restart total das APIs",
      );
    } finally {
      r3.server.close();
    }

    // 7. Transactional Outbox + FOR UPDATE SKIP LOCKED (2 workers concorrentes) + RabbitMQ real
    const outboxWorkerA = new PostgresOutboxStore(pool);
    const outboxWorkerB = new PostgresOutboxStore(pool);
    const publishedIds: string[] = [];

    const [resA, resB] = await Promise.all([
      outboxWorkerA.processPending(async (ev) => {
        publishedIds.push(ev.id);
        await broker.publish(ev);
      }),
      outboxWorkerB.processPending(async (ev) => {
        publishedIds.push(ev.id);
        await broker.publish(ev);
      }),
    ]);

    assert.equal(resA.processed + resB.processed, 2, "Exatamente 2 eventos de outbox processados sem duplicação");
    assert.equal(new Set(publishedIds).size, 2, "Nenhum evento pode ser publicado duas vezes");

    // Verifica entrega real na fila RabbitMQ
    const msg1 = await broker.channel!.get(QUEUE_RESERVAS, { noAck: true });
    const msg2 = await broker.channel!.get(QUEUE_RESERVAS, { noAck: true });
    assert.ok(msg1 && msg2, "As 2 mensagens devem estar na fila RabbitMQ bilheteria.reservas");

    console.log("✔ 7/7 cenários de integração distribuída (PostgreSQL + Redis + RabbitMQ) passaram!");
  } finally {
    r1.server.close();
    r2.server.close();
    await broker.close();
    await redis.quit();
    await pool.end();
  }
}

run().catch((err) => {
  console.error("✘ Falha na integração distribuída:", err);
  process.exit(1);
});
