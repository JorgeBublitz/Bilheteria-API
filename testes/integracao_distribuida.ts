import assert from "node:assert/strict";
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import { Redis } from "ioredis";
import { Pool } from "pg";
import {
  PostgresBilheteriaStore,
  PostgresIdempotencyStore,
  PostgresInboxStore,
  PostgresOutboxStore,
  PostgresSeatHoldStore,
  runPostgresMigrations,
} from "../src/infra/postgres_store.ts";
import { QUEUE_RESERVAS, RabbitMQBroker } from "../src/infra/rabbitmq_broker.ts";
import { RedisIdempotencyStore } from "../src/infra/redis_stores.ts";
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
  await pool.query(
    "TRUNCATE seat_claims, reserva_ingressos, reservas, idempotency_records, outbox_events, inbox_events RESTART IDENTITY CASCADE",
  );
  await redis.flushdb();
  await broker.connect();
  await broker.channel!.purgeQueue(QUEUE_RESERVAS);

  let charges = 0;
  const pagar = async () => {
    charges++;
    await new Promise((r) => setTimeout(r, 25));
  };

  const makeReplica = (opsApiKey?: string) => {
    const store = new PostgresBilheteriaStore({ pool, pagar, limitePagamentoMs: 1000 });
    const outboxStore = new PostgresOutboxStore(pool);
    const seatHoldStore = new PostgresSeatHoldStore(pool);
    const durableIdem = new PostgresIdempotencyStore(pool);
    const idempotencyStore = new RedisIdempotencyStore(redis, {
      prefix: "itest",
      durableFallback: durableIdem,
    });
    return criarServidor(store, {
      idempotencyStore,
      seatHoldStore,
      outboxStore,
      autoProcessOutbox: false,
      opsApiKey,
      readinessCheck: async () => {
        await pool.query("SELECT 1");
        await redis.ping();
      },
    });
  };

  const r1 = await startServer(makeReplica("secret-ops-key"));
  const r2 = await startServer(makeReplica("secret-ops-key"));

  try {
    // 1. Liveness, Readiness e timing-safe ops auth
    const live = await fetch(`${r1.baseUrl}/health/live`).then((r) => r.json());
    assert.equal(live.mode, "distributed");
    const ready = await fetch(`${r1.baseUrl}/health/ready`);
    assert.equal(ready.status, 200);

    assert.equal((await fetch(`${r1.baseUrl}/ops/outbox`)).status, 401);
    assert.equal(
      (await fetch(`${r1.baseUrl}/ops/outbox`, {
        headers: { Authorization: "Bearer secret-ops-key" },
      })).status,
      200,
    );

    // 2. [P0.1] 100 compras simultâneas com CHAVES DIFERENTES disputando o MESMO assento (poltrona 1)
    // Garante que seat_claims reivindica ANTES do gateway: apenas 1 vence e apenas 1 cobrança ocorre!
    const chargesBefore100 = charges;
    const race100 = await Promise.all(
      Array.from({ length: 100 }, (_, idx) => {
        const target = idx % 2 === 0 ? r1.baseUrl : r2.baseUrl;
        return fetch(`${target}/reservas`, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "idempotency-key": `distinct-buyer-${idx}`,
          },
          body: JSON.stringify({
            eventoId: 1,
            ingressos: [{ nome: `Comprador ${idx}`, idade: 25, estudante: false, pcd: false, poltrona: 1 }],
          }),
        });
      }),
    );
    const ok100 = race100.filter((r) => r.status === 201);
    const conflict100 = race100.filter((r) => r.status === 409);
    assert.equal(ok100.length, 1, "Exatamente 1 comprador deve vencer o assento 1");
    assert.equal(conflict100.length, 99, "Os outros 99 devem receber 409 Conflict");
    assert.equal(
      charges - chargesBefore100,
      1,
      "Gateway de pagamento deve ser cobrado EXATAMENTE 1 vez (zero cobranças desperdiçadas!)",
    );

    // 3. [P0.2] Hold sobre assento já vendido (poltrona 1) deve falhar com 409
    const holdOnSold = await fetch(`${r1.baseUrl}/holds`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        eventoId: 1,
        ttlMs: 5000,
        ingressos: [{ nome: "Atrasado", idade: 22, estudante: false, pcd: false, poltrona: 1 }],
      }),
    });
    assert.equal(holdOnSold.status, 409, "Hold sobre assento SOLD deve retornar 409");

    // 4. [P0.2] Corrida simultânea compra x hold pelo mesmo assento (poltrona 5)
    const [buyRace, holdRace] = await Promise.all([
      fetch(`${r1.baseUrl}/reservas`, {
        method: "POST",
        headers: { "content-type": "application/json", "idempotency-key": "race-buy-5" },
        body: JSON.stringify({
          eventoId: 1,
          ingressos: [{ nome: "Buy", idade: 30, estudante: false, pcd: false, poltrona: 5 }],
        }),
      }),
      fetch(`${r2.baseUrl}/holds`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          eventoId: 1,
          ttlMs: 5000,
          ingressos: [{ nome: "Hold", idade: 30, estudante: false, pcd: false, poltrona: 5 }],
        }),
      }),
    ]);
    const winners = [buyRace.status, holdRace.status].filter((s) => s === 201);
    const losers = [buyRace.status, holdRace.status].filter((s) => s === 409);
    assert.equal(winners.length, 1, "Apenas compra OU hold pode vencer na PK seat_claims");
    assert.equal(losers.length, 1, "O perdedor da corrida compra x hold deve receber 409");

    // 5. [P0.3] Idempotência durável sobrevive à limpeza/queda do Redis + Canonical JSON
    const chargesBeforeIdem = charges;
    const idemPayload = {
      eventoId: 1,
      ingressos: [{ nome: "Ana", idade: 28, estudante: false, pcd: false, poltrona: 10 }],
    };
    const firstIdem = await fetch(`${r1.baseUrl}/reservas`, {
      method: "POST",
      headers: { "content-type": "application/json", "idempotency-key": "durable-idem-10" },
      body: JSON.stringify(idemPayload),
    });
    assert.equal(firstIdem.status, 201);
    assert.equal(charges - chargesBeforeIdem, 1);

    // Simula perda total do cache Redis (flushdb): PostgreSQL idempotency_records deve responder replay!
    await redis.flushdb();
    const reorderedPayload = {
      ingressos: [{ poltrona: 10, pcd: false, estudante: false, idade: 28, nome: "Ana" }],
      eventoId: 1,
    };
    const afterRedisFlush = await fetch(`${r2.baseUrl}/reservas`, {
      method: "POST",
      headers: { "content-type": "application/json", "idempotency-key": "durable-idem-10" },
      body: JSON.stringify(reorderedPayload),
    });
    assert.equal(afterRedisFlush.status, 201);
    assert.equal(afterRedisFlush.headers.get("x-idempotent-replay"), "true");
    assert.equal(
      charges - chargesBeforeIdem,
      1,
      "Mesmo após flush do Redis, PostgreSQL idempotency_records impede segunda cobrança",
    );

    // 6. [P1.4 & P1.5] Crash após claim Outbox -> reclaim após lease expirar + RabbitMQ Publisher Confirm
    const crashingWorker = new PostgresOutboxStore(pool, {
      workerId: "worker-crashed",
      leaseMs: 200,
    });
    const claimedThenCrashed = await crashingWorker.claimBatch(10);
    assert.ok(claimedThenCrashed.length >= 2, "Worker A deve ter reivindicado eventos da Outbox");

    // Worker B tenta antes do lease expirar -> não rouba evento ativo
    const recoveryWorker = new PostgresOutboxStore(pool, {
      workerId: "worker-recovery",
      leaseMs: 5000,
    });
    const tooEarly = await recoveryWorker.claimBatch(10);
    assert.equal(tooEarly.length, 0, "Enquanto lease estiver ativo, outro worker não pode roubar");

    // Aguarda lease de 200ms expirar -> Worker B faz reclaim e publica com Publisher Confirm real
    await new Promise((r) => setTimeout(r, 260));
    const recovered = await recoveryWorker.processPending(async (ev) => {
      await broker.publish(ev);
    });
    assert.equal(
      recovered.processed,
      claimedThenCrashed.length,
      "Worker de recuperação deve reprocessar todos os eventos órfãos após expiração do lease",
    );

    // Valida entrega real na fila RabbitMQ + [P1.5] Inbox idempotente em redelivery
    const msg = await broker.channel!.get(QUEUE_RESERVAS, { noAck: true });
    assert.ok(msg, "Mensagem confirmada deve estar presente na fila RabbitMQ");
    const parsedEvent = JSON.parse(msg.content.toString("utf8")) as { id: string };

    const inbox = new PostgresInboxStore(pool);
    let businessSideEffects = 0;
    const firstConsume = await inbox.processIdempotently(
      parsedEvent.id,
      "billing-consumer",
      async () => {
        businessSideEffects++;
      },
    );
    const duplicateRedelivery = await inbox.processIdempotently(
      parsedEvent.id,
      "billing-consumer",
      async () => {
        businessSideEffects++;
      },
    );
    assert.equal(firstConsume.executed, true);
    assert.equal(duplicateRedelivery.executed, false);
    assert.equal(businessSideEffects, 1, "Inbox deve impedir efeito duplicado em redelivery");

    console.log("✔ Todos os cenários da Matriz 5.1 (P0 + P1: 100x race, seat_claims, durable idempotency, lease reclaim, Publisher Confirm & Inbox) passaram!");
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
