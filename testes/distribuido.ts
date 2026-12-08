// Suíte de testes do Distributed Ticketing Engine:
// 1. Idempotência concorrente (50 requisições paralelas + conflito 409 de payload)
// 2. Seat Hold com TTL + expiração automática + liberação de estoque
// 3. Hold -> Confirm -> Transactional Outbox -> Worker assíncrono
// 4. Retry + Exponential Backoff + Dead Letter Queue (DLQ) + Reprocessamento
// 5. Observabilidade (/health e /metrics formato Prometheus)
import assert from "node:assert/strict";
import type { AddressInfo } from "node:net";
import { criarBilheteria } from "../src/bilheteria.ts";
import { Evento } from "../src/dominio.ts";
import { criarServidor } from "../src/servidor.ts";

async function withServer(
  run: (baseUrl: string, app: ReturnType<typeof criarServidor>) => Promise<void>,
  options?: {
    holdTtlMs?: number;
    pagamentoCalls?: { count: number };
    autoProcessOutbox?: boolean;
  },
) {
  const pagamentoCalls = options?.pagamentoCalls ?? { count: 0 };
  const bilheteria = criarBilheteria({
    eventos: [new Evento(1, "Festival Distribuído", 100, 10)],
    pagar: async () => {
      pagamentoCalls.count++;
      await new Promise((r) => setTimeout(r, 15));
    },
    limitePagamentoMs: 500,
  });

  const app = criarServidor(bilheteria, {
    holdTtlMs: options?.holdTtlMs ?? 120,
    autoProcessOutbox: options?.autoProcessOutbox ?? false,
  });

  const server = app.listen(0);
  const { port } = server.address() as AddressInfo;
  const baseUrl = `http://127.0.0.1:${port}`;
  try {
    await run(baseUrl, app);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

async function testIdempotencyConcurrency() {
  const pagamentoCalls = { count: 0 };
  await withServer(async (baseUrl) => {
    const body = {
      eventoId: 1,
      ingressos: [{ nome: "Ana", poltrona: 1, idade: 20, estudante: true, pcd: false }],
    };

    const responses = await Promise.all(
      Array.from({ length: 50 }, () =>
        fetch(`${baseUrl}/reservas`, {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            "Idempotency-Key": "order-abc-123",
          },
          body: JSON.stringify(body),
        }),
      ),
    );

    assert.equal(pagamentoCalls.count, 1, "Deve cobrar o pagamento exatamente 1 vez");
    for (const r of responses) {
      assert.equal(r.status, 201);
    }

    const conflictRes = await fetch(`${baseUrl}/reservas`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Idempotency-Key": "order-abc-123",
      },
      body: JSON.stringify({
        eventoId: 1,
        ingressos: [{ nome: "Ana", poltrona: 2, idade: 20, estudante: true, pcd: false }],
      }),
    });
    assert.equal(conflictRes.status, 409);
  }, { pagamentoCalls });
  console.log("✔ [1/5] Idempotência concorrente (50x in-flight + 409 payload divergente)");
}

async function testHoldTtlAndExpiration() {
  await withServer(async (baseUrl) => {
    const holdRes = await fetch(`${baseUrl}/holds`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        eventoId: 1,
        ttlMs: 120,
        ingressos: [{ nome: "Bia", poltrona: 2, idade: 30, estudante: false, pcd: false }],
      }),
    });
    assert.equal(holdRes.status, 201);

    const blockedRes = await fetch(`${baseUrl}/reservas`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        eventoId: 1,
        ingressos: [{ nome: "Caio", poltrona: 2, idade: 25, estudante: false, pcd: false }],
      }),
    });
    assert.equal(blockedRes.status, 409);

    await new Promise((r) => setTimeout(r, 160));

    const okRes = await fetch(`${baseUrl}/reservas`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        eventoId: 1,
        ingressos: [{ nome: "Caio", poltrona: 2, idade: 25, estudante: false, pcd: false }],
      }),
    });
    assert.equal(okRes.status, 201);
  }, { holdTtlMs: 120 });
  console.log("✔ [2/5] Seat Hold com TTL e expiração automática de estoque");
}

async function testHoldConfirmAndOutboxDlqReprocess() {
  await withServer(async (baseUrl, app) => {
    const holdRes = await fetch(`${baseUrl}/holds`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        eventoId: 1,
        ttlMs: 5000,
        ingressos: [{ nome: "Dani", poltrona: 3, idade: 28, estudante: false, pcd: false }],
      }),
    });
    const hold = (await holdRes.json()) as { holdId: string };
    assert.equal(holdRes.status, 201);

    const confirmRes = await fetch(`${baseUrl}/holds/${hold.holdId}/confirm`, {
      method: "POST",
      headers: { "Idempotency-Key": "confirm-key-3" },
    });
    assert.equal(confirmRes.status, 201);

    const { outbox } = app.locals.engine;
    const dlqRun = await outbox.processPending(async () => {
      throw new Error("SMTP indisponível");
    });
    assert.equal(dlqRun.deadLettered, 1);
    assert.equal(outbox.dlqCount, 1);

    const dlqEvents = outbox.listByStatus("DEAD_LETTER");
    app.locals.engine.setOutboxHandler(async () => Promise.resolve());
    const reprocessRes = await fetch(
      `${baseUrl}/ops/dlq/${dlqEvents[0].id}/reprocess`,
      { method: "POST" },
    );
    assert.equal(reprocessRes.status, 200);
    assert.equal(outbox.dlqCount, 0);
    assert.equal(outbox.processedCount, 1);
  });
  console.log("✔ [3/5] Hold -> Confirm -> Transactional Outbox -> Retry/Backoff -> DLQ -> Reprocess");
}

async function testObservabilityAndSecurityHeaders() {
  await withServer(async (baseUrl) => {
    const health = await fetch(`${baseUrl}/health`);
    assert.equal(health.status, 200);
    assert.equal(health.headers.get("x-content-type-options"), "nosniff");
    assert.equal(health.headers.get("x-frame-options"), "DENY");
    assert.equal(health.headers.get("cache-control"), "no-store");
    assert.ok(health.headers.get("x-request-id"));

    const metricsRes = await fetch(`${baseUrl}/metrics`);
    assert.equal(metricsRes.status, 200);
    const body = await metricsRes.text();
    assert.ok(body.includes("bilheteria_http_requests_total"));
    assert.ok(body.includes("bilheteria_active_holds"));
    assert.ok(body.includes("bilheteria_dlq_size"));
  });
  console.log("✔ [4/5] Observabilidade (/health, /metrics Prometheus, X-Request-Id e headers de segurança)");
}

async function testHoldManualRelease() {
  await withServer(async (baseUrl) => {
    const holdRes = await fetch(`${baseUrl}/holds`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        eventoId: 1,
        ttlMs: 10000,
        ingressos: [{ nome: "Edu", poltrona: 4, idade: 19, estudante: true, pcd: false }],
      }),
    });
    const hold = (await holdRes.json()) as { holdId: string };
    const delRes = await fetch(`${baseUrl}/holds/${hold.holdId}`, {
      method: "DELETE",
    });
    assert.equal(delRes.status, 200);

    const res = await fetch(`${baseUrl}/reservas`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        eventoId: 1,
        ingressos: [{ nome: "Edu", poltrona: 4, idade: 19, estudante: true, pcd: false }],
      }),
    });
    assert.equal(res.status, 201);
  });
  console.log("✔ [5/5] Liberação explícita de Hold (DELETE /holds/:holdId)");
}

await testIdempotencyConcurrency();
await testHoldTtlAndExpiration();
await testHoldConfirmAndOutboxDlqReprocess();
await testObservabilityAndSecurityHeaders();
await testHoldManualRelease();
console.log("\n✅ Todos os 5 testes do Distributed Ticketing Engine passaram!");
