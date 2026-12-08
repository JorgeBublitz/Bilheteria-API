import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import { Redis } from "ioredis";
import { Pool } from "pg";
import { PostgresPaymentGateway } from "../src/infra/payment_gateway.ts";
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
    "TRUNCATE seat_claims, reserva_ingressos, reservas, idempotency_records, outbox_events, inbox_events, payment_transactions RESTART IDENTITY CASCADE",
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
        await Promise.all([pool.query("SELECT 1"), redis.ping(), broker.ping()]);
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

    // 7. [Saga Timeout + Reconciliação] Gateway dá timeout mas aprova depois -> PAYMENT_UNKNOWN -> CONFIRMED sem 2ª cobrança
    const gatewayStatuses = new Map<string, "APPROVED" | "DECLINED" | "PENDING" | "REFUNDED">();
    let gwChargeCalls = 0;
    let gwRefundCalls = 0;
    const flakyGateway = {
      async charge(paymentKey: string) {
        gwChargeCalls++;
        // Simula aprovação lenta que excede o timeout HTTP de 50ms
        await new Promise((r) => setTimeout(r, 120));
        gatewayStatuses.set(paymentKey, "APPROVED");
      },
      async getStatus(paymentKey: string) {
        return gatewayStatuses.get(paymentKey) ?? "DECLINED";
      },
      async refund(paymentKey: string) {
        gwRefundCalls++;
        gatewayStatuses.set(paymentKey, "REFUNDED");
      },
    };
    const sagaStore = new PostgresBilheteriaStore({
      pool,
      gateway: flakyGateway,
      limitePagamentoMs: 50,
      reservationTtlMs: 60_000,
    });
    await assert.rejects(
      () =>
        sagaStore.reservar({
          eventoId: 1,
          ingressos: [{ nome: "Timeout Buyer", idade: 27, estudante: false, pcd: false, poltrona: 30 }],
        }),
      /estado incerto/i,
    );
    // Aguarda gateway concluir em background e roda reconciliação
    await new Promise((r) => setTimeout(r, 130));
    const reconciled = await sagaStore.reconcileUnknownPayments();
    assert.equal(reconciled.confirmed, 1, "Reconciliação deve confirmar reserva após aprovação tardia");
    assert.equal(gwChargeCalls, 1, "Nenhuma segunda cobrança deve ocorrer na reconciliação");

    // 8. [Saga Compensação / Refund] Reserva em PAYMENT_UNKNOWN já expirada mas cobrada -> refund() + REFUNDED + assento liberado
    const expiredSagaStore = new PostgresBilheteriaStore({
      pool,
      gateway: flakyGateway,
      limitePagamentoMs: 50,
      reservationTtlMs: 80,
    });
    await assert.rejects(
      () =>
        expiredSagaStore.reservar({
          eventoId: 1,
          ingressos: [{ nome: "Expired Buyer", idade: 29, estudante: false, pcd: false, poltrona: 31 }],
        }),
      /estado incerto/i,
    );
    await new Promise((r) => setTimeout(r, 150));
    const compensated = await expiredSagaStore.reconcileUnknownPayments();
    assert.equal(compensated.refunded, 1, "Reserva expirada e cobrada deve ser estornada (REFUNDED)");
    assert.equal(gwRefundCalls, 1, "Gateway refund() deve ser acionado exatamente 1 vez");

    // 9. [Idempotency Lease Reclaim] Registro preso em PROCESSING com lease expirado é recuperado com segurança
    const idemLeaseStore = new PostgresIdempotencyStore(pool, {
      scope: "lease-test",
      leaseMs: 150,
    });
    await pool.query(
      `INSERT INTO idempotency_records (scope, idempotency_key, payload_hash, status, locked_by, locked_until, expires_at)
       VALUES ('lease-test', 'abandoned-key', $1, 'PROCESSING', 'dead-pod', NOW() - INTERVAL '1 second', NOW() + INTERVAL '10 minutes')`,
      [(await import("../src/engine/canonical_hash.ts")).canonicalHash({ seat: 40 })],
    );
    const recoveredIdem = await idemLeaseStore.execute("abandoned-key", { seat: 40 }, async () => ({
      status: 201,
      body: { ok: true },
    }));
    assert.equal(recoveredIdem.status, 201);
    assert.equal(recoveredIdem.replayed, false);

    // 10. Histograma Prometheus de latência (buckets +Inf para p95/p99)
    const metricsRes = await fetch(`${r1.baseUrl}/metrics`, {
      headers: { Authorization: "Bearer secret-ops-key" },
    });
    assert.equal(metricsRes.status, 200);
    const metricsText = await metricsRes.text();
    assert.ok(metricsText.includes('bilheteria_http_request_duration_ms_bucket{le="50"}'));
    assert.ok(metricsText.includes('bilheteria_http_request_duration_ms_bucket{le="+Inf"}'));

    // 11. [P1] Idempotency-Key obrigatória em operações financeiras no modo distributed
    const missingIdem = await fetch(`${r1.baseUrl}/reservas`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        eventoId: 1,
        ingressos: [{ nome: "Sem Chave", idade: 25, estudante: false, pcd: false, poltrona: 41 }],
      }),
    });
    assert.equal(missingIdem.status, 400, "POST /reservas sem Idempotency-Key deve retornar 400");

    // 12. [P0] Recuperação de PENDING_PAYMENT abandonado e COMPENSATION_PENDING com PostgresPaymentGateway persistente
    const persistentGw = new PostgresPaymentGateway(pool);
    await persistentGw.charge("pay_abandoned_42", 10500);
    await persistentGw.charge("pay_comp_43", 10500);

    const insAbandoned = await pool.query<{ id: number }>(
      `INSERT INTO reservas (evento_id, total, status, payment_key, pending_ingressos, expires_at, updated_at)
       VALUES (1, 105, 'PENDING_PAYMENT', 'pay_abandoned_42', $1::jsonb, NOW() + INTERVAL '5 minutes', NOW() - INTERVAL '5 minutes')
       RETURNING id`,
      [JSON.stringify([{ nome: "Crash API", poltrona: 42, tipo: "inteira", valor: 100 }])],
    );
    await pool.query(
      "INSERT INTO seat_claims (evento_id, poltrona, status, reserva_id) VALUES (1, 42, 'PENDING_PAYMENT', $1)",
      [insAbandoned.rows[0].id],
    );

    const insComp = await pool.query<{ id: number }>(
      `INSERT INTO reservas (evento_id, total, status, payment_key, pending_ingressos, expires_at)
       VALUES (1, 105, 'COMPENSATION_PENDING', 'pay_comp_43', $1::jsonb, NOW() - INTERVAL '1 minute')
       RETURNING id`,
      [JSON.stringify([{ nome: "Crash Refund", poltrona: 43, tipo: "inteira", valor: 100 }])],
    );
    await pool.query(
      "INSERT INTO seat_claims (evento_id, poltrona, status, reserva_id) VALUES (1, 43, 'PENDING_PAYMENT', $1)",
      [insComp.rows[0].id],
    );

    const reconcilerA = new PostgresBilheteriaStore({ pool, gateway: persistentGw, limitePagamentoMs: 500 });
    const reconcilerB = new PostgresBilheteriaStore({ pool, gateway: persistentGw, limitePagamentoMs: 500 });
    const [recA, recB] = await Promise.all([
      reconcilerA.reconcileUnknownPayments({ workerId: "rec-A", pendingStaleMs: 60_000 }),
      reconcilerB.reconcileUnknownPayments({ workerId: "rec-B", pendingStaleMs: 60_000 }),
    ]);
    assert.equal(recA.confirmed + recB.confirmed, 1, "PENDING_PAYMENT abandonado mas aprovado deve ser confirmado");
    assert.equal(recA.refunded + recB.refunded, 1, "COMPENSATION_PENDING deve concluir refund e virar REFUNDED");
    assert.equal(await persistentGw.getStatus("pay_comp_43"), "REFUNDED");

    // 13. [P2] Concorrência real entre 2 processos Node.js independentes (spawn src/main.ts)
    const spawnReplica = (port: number): ChildProcess =>
      spawn(process.execPath, ["--import", "tsx", "src/main.ts"], {
        env: {
          ...process.env,
          APP_MODE: "distributed",
          PORT: String(port),
          DATABASE_URL,
          REDIS_URL,
          RABBITMQ_URL,
          PAYMENT_LATENCY_MS: "20",
          PAYMENT_FAIL_RATE: "0",
        },
        stdio: "ignore",
      });

    const waitReady = async (port: number) => {
      const deadline = Date.now() + 15_000;
      while (Date.now() < deadline) {
        try {
          const r = await fetch(`http://127.0.0.1:${port}/health/ready`);
          if (r.status === 200) return;
        } catch {
          // aguarda processo subir
        }
        await new Promise((r) => setTimeout(r, 150));
      }
      throw new Error(`Replica na porta ${port} não ficou ready a tempo`);
    };

    const proc1 = spawnReplica(4101);
    const proc2 = spawnReplica(4102);
    try {
      await Promise.all([waitReady(4101), waitReady(4102)]);
      const multiProcRace = await Promise.all(
        Array.from({ length: 20 }, (_, i) => {
          const port = i % 2 === 0 ? 4101 : 4102;
          return fetch(`http://127.0.0.1:${port}/reservas`, {
            method: "POST",
            headers: {
              "content-type": "application/json",
              "idempotency-key": `multiproc-seat45-${i}`,
            },
            body: JSON.stringify({
              eventoId: 1,
              ingressos: [{ nome: `User ${i}`, idade: 24, estudante: false, pcd: false, poltrona: 45 }],
            }),
          });
        }),
      );
      const mpWinners = multiProcRace.filter((r) => r.status === 201);
      const mpConflicts = multiProcRace.filter((r) => r.status === 409);
      assert.equal(mpWinners.length, 1, "Apenas 1 requisição entre os 2 processos independentes pode vencer a poltrona 45");
      assert.equal(mpConflicts.length, 19, "As outras 19 devem receber 409 Conflict");
    } finally {
      proc1.kill("SIGTERM");
      proc2.kill("SIGTERM");
    }

    // 14. [P0] Concorrência no PostgresPaymentGateway: 20x charge concorrente + 10x refund concorrente na mesma paymentKey
    let extChargeCalls = 0;
    let extRefundCalls = 0;
    const extProvider = {
      async charge(_paymentKey: string, _amountCents: number) {
        extChargeCalls++;
        await new Promise((r) => setTimeout(r, 40));
      },
      async refund(_paymentKey: string) {
        extRefundCalls++;
        await new Promise((r) => setTimeout(r, 40));
      },
    };
    const concurrentGw = new PostgresPaymentGateway(pool, extProvider);
    await Promise.all(
      Array.from({ length: 20 }, () => concurrentGw.charge("pay_concurrent_gw_key", 15000)),
    );
    assert.equal(extChargeCalls, 1, "Provedor externo deve ser cobrado EXATAMENTE 1 vez sob 20 chamadas concorrentes");

    await Promise.all(
      Array.from({ length: 10 }, () => concurrentGw.refund("pay_concurrent_gw_key")),
    );
    assert.equal(extRefundCalls, 1, "Provedor externo deve ser estornado EXATAMENTE 1 vez sob 10 chamadas concorrentes");
    assert.equal(await concurrentGw.getStatus("pay_concurrent_gw_key"), "REFUNDED");

    console.log("✔ Todos os 14 cenários P0+P1+P2 (incluindo concorrência 20x charge / 10x refund no gateway persistente e 2 processos Node independentes) passaram!");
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
