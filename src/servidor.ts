// Camada HTTP com Express 5: rotas de bilheteria, holds com TTL, idempotência,
// Transactional Outbox + DLQ, validação Zod, tracing (X-Request-Id) e métricas Prometheus.
import { randomUUID, timingSafeEqual } from "node:crypto";
import express from "express";
import type { NextFunction, Request, Response } from "express";
import { ZodError } from "zod";
import {
  DadosInvalidosErro,
  ErroDeNegocio,
  NaoEncontradoErro,
  PoltronaOcupadaErro,
} from "./dominio.ts";
import type {
  BilheteriaBackend,
  IdempotencyBackend,
  OutboxBackend,
  SeatHoldBackend,
} from "./engine/contracts.ts";
import { IdempotencyStore } from "./engine/idempotency.ts";
import { MetricsRegistry } from "./engine/metrics.ts";
import { TransactionalOutbox, type OutboxHandler } from "./engine/outbox_queue.ts";
import { SeatHoldManager } from "./engine/seat_hold.ts";
import { logger } from "./infra/logger.ts";
import { createHoldSchema, pedidoSchema } from "./schemas.ts";
import type { Pedido } from "./tipos.ts";

const SAFE_HEADER_ID = /^[A-Za-z0-9._:-]{1,128}$/;

function safeEqual(a: string, b: string): boolean {
  const bufA = Buffer.from(a);
  const bufB = Buffer.from(b);
  if (bufA.length !== bufB.length) return false;
  return timingSafeEqual(bufA, bufB);
}

export interface OpcoesServidor {
  holdTtlMs?: number;
  idempotencyTtlMs?: number;
  outboxHandler?: OutboxHandler;
  autoProcessOutbox?: boolean;
  idempotencyStore?: IdempotencyBackend;
  seatHoldStore?: SeatHoldBackend;
  outboxStore?: OutboxBackend;
  opsApiKey?: string;
  readinessCheck?: () => Promise<void>;
}

export function criarServidor(
  bilheteria: BilheteriaBackend,
  opcoes: OpcoesServidor = {},
) {
  const app = express();
  app.disable("x-powered-by");
  app.use(express.json({ limit: "100kb" }));

  const idempotency: IdempotencyBackend =
    opcoes.idempotencyStore ?? new IdempotencyStore(opcoes.idempotencyTtlMs);
  const holds: SeatHoldBackend =
    opcoes.seatHoldStore ?? new SeatHoldManager(opcoes.holdTtlMs ?? 5 * 60 * 1000);
  const outbox: OutboxBackend = opcoes.outboxStore ?? new TransactionalOutbox();
  const metrics = new MetricsRegistry();
  const autoProcess = opcoes.autoProcessOutbox ?? bilheteria.mode === "in-memory";
  const opsApiKey = opcoes.opsApiKey ?? process.env.OPS_API_KEY;
  let currentHandler: OutboxHandler =
    opcoes.outboxHandler ?? (async () => Promise.resolve());

  const requireOpsAuth = (req: Request, res: Response, next: NextFunction) => {
    if (!opsApiKey) {
      next();
      return;
    }
    const headerKey = (req.headers["x-ops-key"] as string | undefined)?.trim();
    const bearer = (req.headers.authorization ?? "").startsWith("Bearer ")
      ? req.headers.authorization!.slice(7).trim()
      : undefined;
    const provided = headerKey || bearer || "";
    if (!provided || !safeEqual(provided, opsApiKey)) {
      res.status(401).json({ mensagem: "credencial operacional inválida (x-ops-key)" });
      return;
    }
    next();
  };

  // Headers de segurança, Request Tracing validado (X-Request-Id), logs JSON e Prometheus
  app.use((req: Request, res: Response, next: NextFunction) => {
    const start = performance.now();
    const rawReqId = (req.headers["x-request-id"] as string | undefined)?.trim();
    const requestId =
      rawReqId && SAFE_HEADER_ID.test(rawReqId) ? rawReqId : randomUUID();

    res.setHeader("X-Request-Id", requestId);
    res.setHeader("X-Content-Type-Options", "nosniff");
    res.setHeader("X-Frame-Options", "DENY");
    res.setHeader("Cache-Control", "no-store");

    res.on("finish", () => {
      const durationMs = performance.now() - start;
      // Evita cardinalidade ilimitada no Prometheus usando template de rota ou "unmatched"
      const route = req.route?.path ? String(req.route.path) : "unmatched";
      metrics.recordHttp(req.method, route, res.statusCode, durationMs);
      logger.info("http_request", {
        requestId,
        method: req.method,
        route,
        status: res.statusCode,
        durationMs: Number(durationMs.toFixed(2)),
      });
    });
    next();
  });

  // Liveness puro (sem I/O externo)
  app.get("/health/live", (_req, res) => {
    res.json({
      status: "ok",
      mode: bilheteria.mode,
      uptimeSec: Math.round(process.uptime()),
    });
  });

  // Readiness real (valida conectividade das dependências)
  app.get("/health/ready", async (_req, res) => {
    try {
      if (opcoes.readinessCheck) {
        await opcoes.readinessCheck();
      } else {
        await bilheteria.listarEventos();
      }
      res.json({ status: "ready", mode: bilheteria.mode });
    } catch (err) {
      logger.error("readiness_failed", {
        error: err instanceof Error ? err.message : String(err),
      });
      res.status(503).json({ status: "not_ready", mode: bilheteria.mode });
    }
  });

  app.get("/health", async (_req, res) => {
    await holds.sweepExpired?.();
    const [activeHolds, outboxCounts] = await Promise.all([
      holds.getActiveCount(),
      outbox.getCounts(),
    ]);
    res.json({
      status: "ok",
      mode: bilheteria.mode,
      uptimeSec: Math.round(process.uptime()),
      activeHolds,
      outbox: outboxCounts,
    });
  });

  app.get("/metrics", requireOpsAuth, async (_req, res) => {
    await holds.sweepExpired?.();
    const [activeHolds, outboxCounts] = await Promise.all([
      holds.getActiveCount(),
      outbox.getCounts(),
    ]);
    res.setHeader("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
    res.send(
      metrics.renderPrometheus({
        activeHolds,
        outboxPending: outboxCounts.pending,
        outboxProcessed: outboxCounts.processed,
        dlqSize: outboxCounts.dlq,
      }),
    );
  });

  app.get("/eventos", async (_req, res) => {
    const eventos = await bilheteria.listarEventos();
    res.json(eventos);
  });

  const executarReservaComOutbox = async (
    pedido: Pedido,
    holdId?: string,
  ) => {
    if (!holdId && !bilheteria.enforcesSeatClaimsInDb && pedido && Array.isArray(pedido.ingressos)) {
      for (const item of pedido.ingressos) {
        if (await holds.isSeatHeld(pedido.eventoId, item.poltrona)) {
          throw new PoltronaOcupadaErro(
            `poltrona ${item.poltrona} está em reserva temporária (hold)`,
          );
        }
      }
    }
    try {
      const comprovante = await bilheteria.reservar(pedido, holdId ? { holdId } : undefined);
      metrics.incReservationConfirmed();
      if (!bilheteria.writesOutboxAtomically) {
        await outbox.enqueue("RESERVA_CONFIRMADA", {
          reservaId: comprovante.reservaId,
          eventoId: comprovante.eventoId,
          total: comprovante.total,
          poltronas: comprovante.ingressos.map((i) => i.poltrona),
        });
      }
      if (autoProcess) {
        void outbox.processPending(currentHandler).catch((err) => {
          logger.error("outbox_background_error", {
            error: err instanceof Error ? err.message : String(err),
          });
        });
      }
      return comprovante;
    } catch (err) {
      metrics.incReservationFailed();
      throw err;
    }
  };

  app.post("/reservas", async (req, res) => {
    const parsed = pedidoSchema.safeParse(req.body);
    if (!parsed.success) {
      throw new DadosInvalidosErro(parsed.error.issues[0]?.message ?? "pedido inválido");
    }
    const pedido = parsed.data;
    const rawIdemKey = (req.headers["idempotency-key"] as string | undefined)?.trim();

    if (rawIdemKey && !SAFE_HEADER_ID.test(rawIdemKey)) {
      throw new DadosInvalidosErro("Idempotency-Key inválida (máx. 128 chars alfanuméricos)");
    }

    if (!rawIdemKey) {
      if (bilheteria.mode === "distributed") {
        throw new DadosInvalidosErro("Header Idempotency-Key é obrigatório em operações financeiras");
      }
      const comprovante = await executarReservaComOutbox(pedido);
      res.status(201).json(comprovante);
      return;
    }

    const result = await idempotency.execute(rawIdemKey, pedido, async () => {
      const comprovante = await executarReservaComOutbox(pedido);
      return { status: 201, body: comprovante };
    });

    if (result.replayed) {
      metrics.incIdempotencyReplay();
      res.setHeader("X-Idempotent-Replay", "true");
    }
    res.status(result.status).json(result.body);
  });

  app.post("/holds", async (req, res) => {
    const parsed = createHoldSchema.safeParse(req.body);
    if (!parsed.success) {
      throw new DadosInvalidosErro(parsed.error.issues[0]?.message ?? "dados de hold inválidos");
    }
    const { eventoId, ingressos, ttlMs } = parsed.data;
    const eventos = await bilheteria.listarEventos();
    const evento = eventos.find((e) => e.id === eventoId);
    if (!evento) {
      throw new NaoEncontradoErro(`evento ${eventoId} não encontrado`);
    }
    const hold = await holds.createHold(eventoId, ingressos, ttlMs);
    res.status(201).json(hold);
  });

  app.post("/holds/:holdId/confirm", async (req, res) => {
    const holdId = String(req.params.holdId);
    const rawIdemKey = (req.headers["idempotency-key"] as string | undefined)?.trim();
    if (rawIdemKey && !SAFE_HEADER_ID.test(rawIdemKey)) {
      throw new DadosInvalidosErro("Idempotency-Key inválida");
    }
    const idemKey = rawIdemKey || `confirm::${holdId}`;

    const result = await idempotency.execute(idemKey, { holdId }, async () => {
      const hold = await holds.getActiveHold(holdId);
      const comprovante = await executarReservaComOutbox(
        { eventoId: hold.eventoId, ingressos: hold.ingressos },
        holdId,
      );
      await holds.markConfirmed(holdId);
      return { status: 201, body: { ...comprovante, holdId } };
    });

    if (result.replayed) {
      metrics.incIdempotencyReplay();
      res.setHeader("X-Idempotent-Replay", "true");
    }
    res.status(result.status).json(result.body);
  });

  app.delete("/holds/:holdId", async (req, res) => {
    const released = await holds.releaseHold(String(req.params.holdId));
    res.json(released);
  });

  app.get("/ops/outbox", requireOpsAuth, async (_req, res) => {
    const [pending, processed, dlq] = await Promise.all([
      outbox.listByStatus("PENDING"),
      outbox.listByStatus("PROCESSED"),
      outbox.listByStatus("DEAD_LETTER"),
    ]);
    res.json({ pending, processed, dlq });
  });

  app.post("/ops/dlq/:eventId/reprocess", requireOpsAuth, async (req, res) => {
    const eventId = String(req.params.eventId);
    const requeued = await outbox.requeueFromDlq(eventId);
    if (!requeued) {
      throw new NaoEncontradoErro(`evento ${eventId} não encontrado na DLQ`);
    }
    const summary = await outbox.processPending(currentHandler);
    res.json({ requeued: eventId, ...summary });
  });

  app.locals.engine = {
    holds,
    outbox,
    idempotency,
    metrics,
    setOutboxHandler(fn: OutboxHandler) {
      currentHandler = fn;
    },
  };

  app.use((erro: Error, _req: Request, res: Response, _next: NextFunction) => {
    if (erro instanceof ErroDeNegocio) {
      res.status(erro.status).json({ mensagem: erro.message });
    } else if (erro instanceof ZodError) {
      res.status(400).json({ mensagem: erro.issues[0]?.message ?? "dados inválidos" });
    } else if (erro instanceof SyntaxError) {
      res.status(400).json({ mensagem: "JSON inválido" });
    } else {
      logger.error("unhandled_error", { error: erro.message });
      res.status(500).json({ mensagem: "erro interno" });
    }
  });

  return app;
}
