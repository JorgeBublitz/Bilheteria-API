import { randomUUID } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { Pool, type PoolClient } from "pg";
import {
  DadosInvalidosErro,
  NaoEncontradoErro,
  PagamentoErro,
  PoltronaOcupadaErro,
} from "../dominio.ts";
import { canonicalHash } from "../engine/canonical_hash.ts";
import type {
  BilheteriaBackend,
  IdempotencyBackend,
  OutboxBackend,
  OutboxCounts,
  SeatHoldBackend,
} from "../engine/contracts.ts";
import { IdempotencyConflictErro } from "../engine/idempotency.ts";
import type {
  OutboxEvent,
  OutboxEventStatus,
  OutboxHandler,
} from "../engine/outbox_queue.ts";
import type { SeatHold } from "../engine/seat_hold.ts";
import type { Pagamento } from "../pagamento.ts";
import { calcularTotal, montarIngressos } from "../preco.ts";
import { direitoAMeia } from "../regras.ts";
import type { Comprovante, EventoInfo, Ingresso, Pedido, Pessoa } from "../tipos.ts";
import {
  adaptLegacyPagamento,
  PagamentoIncertoErro,
  PaymentTimeoutInternalError,
  type IdempotentPaymentGateway,
} from "./payment_gateway.ts";

const __dirname = path.dirname(fileURLToPath(import.meta.url));

function comTempoLimite<T>(promessa: Promise<T>, ms: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const limite = new Promise<never>((_, rejeitar) => {
    timer = setTimeout(() => rejeitar(new PaymentTimeoutInternalError()), ms);
  });
  return Promise.race([promessa, limite]).finally(() => clearTimeout(timer));
}

export interface EventoSeed {
  id: number;
  nome: string;
  preco: number;
  capacidade: number;
}

const MIGRATION_ADVISORY_LOCK_KEY = 884210;

export async function runPostgresMigrations(
  pool: Pool,
  seeds: EventoSeed[] = [],
): Promise<void> {
  const client = await pool.connect();
  try {
    // Advisory lock impede corrida de migração quando múltiplas réplicas sobem juntas
    await client.query("SELECT pg_advisory_lock($1)", [MIGRATION_ADVISORY_LOCK_KEY]);
    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        version TEXT PRIMARY KEY,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    const migrationsDir = path.resolve(__dirname, "../../infra/migrations");
    const files = (await readdir(migrationsDir))
      .filter((f) => f.endsWith(".sql"))
      .sort();

    for (const file of files) {
      const already = await client.query(
        "SELECT 1 FROM schema_migrations WHERE version = $1",
        [file],
      );
      if (already.rows.length > 0) continue;

      const ddl = await readFile(path.join(migrationsDir, file), "utf8");
      await client.query("BEGIN");
      try {
        await client.query(ddl);
        await client.query(
          "INSERT INTO schema_migrations (version) VALUES ($1)",
          [file],
        );
        await client.query("COMMIT");
      } catch (err) {
        await client.query("ROLLBACK");
        throw err;
      }
    }

    for (const ev of seeds) {
      await client.query(
        `INSERT INTO eventos (id, nome, preco, capacidade)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (id) DO NOTHING`,
        [ev.id, ev.nome, ev.preco, ev.capacidade],
      );
    }
  } finally {
    await client.query("SELECT pg_advisory_unlock($1)", [MIGRATION_ADVISORY_LOCK_KEY]).catch(() => {});
    client.release();
  }
}

/**
 * Backend distribuído em PostgreSQL com fonte única de verdade (`seat_claims`):
 * 1. Reivindica assentos em transação SQL curta (`PENDING_PAYMENT`) ANTES de cobrar (P0.1/P0.2).
 * 2. Executa pagamento fora da transação SQL (apenas o único vencedor chama o gateway).
 * 3. Promove para `SOLD` + grava `RESERVA_CONFIRMADA` na Outbox na mesma transação ACID;
 *    em caso de recusa, libera `seat_claims` e marca reserva `FAILED`.
 */
export class PostgresBilheteriaStore implements BilheteriaBackend {
  readonly mode = "distributed" as const;
  readonly writesOutboxAtomically = true;
  readonly enforcesSeatClaimsInDb = true;
  readonly #pool: Pool;
  readonly #gateway: IdempotentPaymentGateway;
  readonly #limitePagamentoMs: number;
  readonly #maxRetries: number;
  readonly #reservationTtlMs: number;

  constructor(options: {
    pool: Pool;
    pagar?: Pagamento;
    gateway?: IdempotentPaymentGateway;
    limitePagamentoMs: number;
    maxRetries?: number;
    reservationTtlMs?: number;
  }) {
    this.#pool = options.pool;
    this.#gateway =
      options.gateway ??
      adaptLegacyPagamento(options.pagar ?? (async () => Promise.resolve()));
    this.#limitePagamentoMs = options.limitePagamentoMs;
    this.#maxRetries = options.maxRetries ?? 3;
    this.#reservationTtlMs = options.reservationTtlMs ?? 5 * 60 * 1000;
  }

  async listarEventos(): Promise<EventoInfo[]> {
    const { rows } = await this.#pool.query<{
      id: number;
      nome: string;
      preco: string;
      capacidade: number;
      ocupadas: string;
    }>(`
      SELECT e.id, e.nome, e.preco, e.capacidade,
             COUNT(sc.poltrona) FILTER (
               WHERE sc.status IN ('SOLD', 'PENDING_PAYMENT')
                  OR (sc.status = 'HELD' AND sc.expires_at > NOW())
             )::text AS ocupadas
      FROM eventos e
      LEFT JOIN seat_claims sc ON sc.evento_id = e.id
      GROUP BY e.id
      ORDER BY e.id ASC
    `);

    return rows.map((r) => ({
      id: r.id,
      nome: r.nome,
      preco: Number(r.preco),
      capacidade: r.capacidade,
      disponivel: r.capacidade - Number(r.ocupadas),
    }));
  }

  async reservar(
    pedido: Pedido,
    options?: { holdId?: string },
  ): Promise<Comprovante> {
    if (!pedido || !Array.isArray(pedido.ingressos) || pedido.ingressos.length === 0) {
      throw new DadosInvalidosErro("pedido sem ingressos");
    }

    const poltronas = pedido.ingressos.map((p) => p.poltrona);
    if (new Set(poltronas).size !== poltronas.length) {
      throw new DadosInvalidosErro("poltrona repetida no pedido");
    }

    const evRes = await this.#pool.query<{
      id: number;
      preco: string;
      capacidade: number;
    }>("SELECT id, preco, capacidade FROM eventos WHERE id = $1", [pedido.eventoId]);

    const evento = evRes.rows[0];
    if (!evento) {
      throw new NaoEncontradoErro(`evento ${pedido.eventoId} não encontrado`);
    }

    for (const p of poltronas) {
      if (!Number.isInteger(p) || p < 1 || p > evento.capacidade) {
        throw new DadosInvalidosErro(`poltrona ${p} inválida`);
      }
    }

    const ingressos = montarIngressos(Number(evento.preco), pedido.ingressos, direitoAMeia);
    const total = calcularTotal(ingressos);
    const paymentKey = `pay_${randomUUID()}`;

    // ETAPA 1 (Transação SQL curta): reivindica assentos ANTES de qualquer chamada de pagamento
    let reservaId: number;
    const claimClient = await this.#pool.connect();
    try {
      await claimClient.query("BEGIN");

      // Limpa holds expirados para as poltronas disputadas dentro da transação
      await claimClient.query(
        `DELETE FROM seat_claims
         WHERE evento_id = $1 AND poltrona = ANY($2::int[])
           AND status = 'HELD' AND expires_at <= NOW()`,
        [evento.id, poltronas],
      );

      const expiresAt = new Date(Date.now() + this.#reservationTtlMs).toISOString();
      const resInsert = await claimClient.query<{ id: number }>(
        `INSERT INTO reservas (evento_id, total, status, payment_key, pending_ingressos, expires_at)
         VALUES ($1, $2, 'PENDING_PAYMENT', $3, $4::jsonb, $5)
         RETURNING id`,
        [evento.id, total, paymentKey, JSON.stringify(ingressos), expiresAt],
      );
      reservaId = resInsert.rows[0].id;

      if (options?.holdId) {
        // Confirmação de hold: promove atomicamente somente se o hold ainda estiver ativo
        const updated = await claimClient.query(
          `UPDATE seat_claims
           SET status = 'PENDING_PAYMENT', reserva_id = $1, updated_at = NOW()
           WHERE evento_id = $2
             AND poltrona = ANY($3::int[])
             AND hold_id = $4
             AND status = 'HELD'
             AND expires_at > NOW()`,
          [reservaId, evento.id, poltronas, options.holdId],
        );
        if (updated.rowCount !== poltronas.length) {
          throw new PoltronaOcupadaErro(`hold ${options.holdId} expirou ou já foi consumido`);
        }
      } else {
        // Compra direta: PK (evento_id, poltrona) decide o único vencedor entre N réplicas
        for (const p of poltronas) {
          await claimClient.query(
            `INSERT INTO seat_claims (evento_id, poltrona, status, reserva_id)
             VALUES ($1, $2, 'PENDING_PAYMENT', $3)`,
            [evento.id, p, reservaId],
          );
        }
      }

      await claimClient.query("COMMIT");
    } catch (err: unknown) {
      await claimClient.query("ROLLBACK");
      const pgCode = (err as { code?: string })?.code;
      if (pgCode === "23505") {
        throw new PoltronaOcupadaErro("poltrona já reivindicada ou vendida");
      }
      throw err;
    } finally {
      claimClient.release();
    }

    // ETAPA 2 (Fora da transação SQL): apenas o vencedor chama o gateway com paymentKey estável
    const amountCents = Math.round(total * 100);
    try {
      await comTempoLimite(
        this.#gateway.charge(paymentKey, amountCents),
        this.#limitePagamentoMs,
      );
    } catch (err) {
      // Timeout HTTP NÃO significa falha do pagamento! Persiste PAYMENT_UNKNOWN e mantém assento retido para reconciliação.
      if (err instanceof PaymentTimeoutInternalError) {
        await this.#pool.query(
          "UPDATE reservas SET status = 'PAYMENT_UNKNOWN', updated_at = NOW() WHERE id = $1",
          [reservaId],
        );
        throw new PagamentoIncertoErro(reservaId, paymentKey);
      }

      // Recusa definitiva do gateway: compensa liberando os assentos e marcando PAYMENT_FAILED
      const compClient = await this.#pool.connect();
      try {
        await compClient.query("BEGIN");
        await compClient.query(
          "UPDATE reservas SET status = 'PAYMENT_FAILED', updated_at = NOW() WHERE id = $1",
          [reservaId],
        );
        await compClient.query(
          "DELETE FROM seat_claims WHERE reserva_id = $1 AND status = 'PENDING_PAYMENT'",
          [reservaId],
        );
        await compClient.query("COMMIT");
      } finally {
        compClient.release();
      }
      throw new PagamentoErro("pagamento recusado pela operadora");
    }

    // ETAPA 3 (Transação SQL ACID): confirma SOLD + ingressos + Outbox atomicamente
    await this.#finalizeConfirmedReservation(reservaId, evento.id, total, paymentKey, ingressos);
    return {
      reservaId,
      eventoId: evento.id,
      ingressos,
      total,
    };
  }

  async #finalizeConfirmedReservation(
    reservaId: number,
    eventoId: number,
    total: number,
    paymentKey: string,
    ingressos: Ingresso[],
  ): Promise<void> {
    const confirmClient = await this.#pool.connect();
    try {
      await confirmClient.query("BEGIN");

      await confirmClient.query(
        "UPDATE reservas SET status = 'CONFIRMED', updated_at = NOW() WHERE id = $1",
        [reservaId],
      );

      await confirmClient.query(
        `UPDATE seat_claims
         SET status = 'SOLD', hold_id = NULL, expires_at = NULL, updated_at = NOW()
         WHERE reserva_id = $1 AND status = 'PENDING_PAYMENT'`,
        [reservaId],
      );

      for (const ing of ingressos) {
        await confirmClient.query(
          `INSERT INTO reserva_ingressos (reserva_id, evento_id, poltrona, nome, tipo, valor)
           VALUES ($1, $2, $3, $4, $5, $6)
           ON CONFLICT (evento_id, poltrona) DO NOTHING`,
          [reservaId, eventoId, ing.poltrona, ing.nome, ing.tipo, ing.valor],
        );
      }

      const eventId = `evt_${randomUUID()}`;
      await confirmClient.query(
        `INSERT INTO outbox_events (id, type, payload, status, attempts, max_retries)
         VALUES ($1, $2, $3::jsonb, 'PENDING', 0, $4)`,
        [
          eventId,
          "RESERVA_CONFIRMADA",
          JSON.stringify({
            reservaId,
            eventoId,
            total,
            paymentKey,
            poltronas: ingressos.map((i) => i.poltrona),
          }),
          this.#maxRetries,
        ],
      );

      await confirmClient.query("COMMIT");
    } catch (err) {
      await confirmClient.query("ROLLBACK");
      throw err;
    } finally {
      confirmClient.release();
    }
  }

  /**
   * Reconciliação periódica da Saga com lease e `FOR UPDATE SKIP LOCKED` (P0):
   * - Recupera `PAYMENT_UNKNOWN` (timeout HTTP)
   * - Recupera `PENDING_PAYMENT` abandonado (crash da API antes de concluir pagamento)
   * - Recupera `COMPENSATION_PENDING` (crash durante refund)
   */
  async reconcileUnknownPayments(options?: {
    workerId?: string;
    leaseMs?: number;
    pendingStaleMs?: number;
  }): Promise<{
    confirmed: number;
    refunded: number;
    failed: number;
  }> {
    let confirmed = 0;
    let refunded = 0;
    let failed = 0;

    const workerId = options?.workerId ?? `reconciler_${randomUUID()}`;
    const leaseMs = options?.leaseMs ?? 30_000;
    const pendingStaleMs = options?.pendingStaleMs ?? 60_000;

    // Claim atômico com lease para evitar que 2 workers reconciliem a mesma reserva
    const claimClient = await this.#pool.connect();
    let rows: Array<{
      id: number;
      evento_id: number;
      total: string;
      status: string;
      payment_key: string;
      pending_ingressos: Ingresso[];
      expired: boolean;
    }> = [];
    try {
      await claimClient.query("BEGIN");
      const res = await claimClient.query<{
        id: number;
        evento_id: number;
        total: string;
        status: string;
        payment_key: string;
        pending_ingressos: Ingresso[];
        expired: boolean;
      }>(
        `WITH target AS (
           SELECT id
           FROM reservas
           WHERE (reconcile_locked_until IS NULL OR reconcile_locked_until <= NOW())
             AND (
               status IN ('PAYMENT_UNKNOWN', 'COMPENSATION_PENDING')
               OR (status = 'PENDING_PAYMENT' AND updated_at <= NOW() - ($3 || ' milliseconds')::interval)
             )
           ORDER BY created_at ASC
           FOR UPDATE SKIP LOCKED
           LIMIT 50
         )
         UPDATE reservas r
         SET reconcile_locked_by = $1,
             reconcile_locked_until = NOW() + ($2 || ' milliseconds')::interval
         FROM target t
         WHERE r.id = t.id
         RETURNING r.id, r.evento_id, r.total, r.status, r.payment_key, r.pending_ingressos,
                   (r.expires_at IS NOT NULL AND r.expires_at <= NOW()) AS expired`,
        [workerId, String(leaseMs), String(pendingStaleMs)],
      );
      await claimClient.query("COMMIT");
      rows = res.rows;
    } catch (err) {
      await claimClient.query("ROLLBACK");
      throw err;
    } finally {
      claimClient.release();
    }

    for (const row of rows) {
      // Caso 1: Recuperação de COMPENSATION_PENDING (crash no meio do estorno)
      if (row.status === "COMPENSATION_PENDING") {
        await this.#gateway.refund(row.payment_key);
        const compClient = await this.#pool.connect();
        try {
          await compClient.query("BEGIN");
          const upd = await compClient.query(
            `UPDATE reservas
             SET status = 'REFUNDED', reconcile_locked_by = NULL, reconcile_locked_until = NULL, updated_at = NOW()
             WHERE id = $1 AND reconcile_locked_by = $2`,
            [row.id, workerId],
          );
          if ((upd.rowCount ?? 0) > 0) {
            await compClient.query(
              "DELETE FROM seat_claims WHERE reserva_id = $1 AND status = 'PENDING_PAYMENT'",
              [row.id],
            );
            refunded++;
          }
          await compClient.query("COMMIT");
        } finally {
          compClient.release();
        }
        continue;
      }

      // Caso 2: PAYMENT_UNKNOWN ou PENDING_PAYMENT abandonado -> consulta gateway
      const gwStatus = await this.#gateway.getStatus(row.payment_key);
      if (gwStatus === "PENDING") {
        await this.#pool.query(
          "UPDATE reservas SET reconcile_locked_by = NULL, reconcile_locked_until = NULL WHERE id = $1 AND reconcile_locked_by = $2",
          [row.id, workerId],
        );
        continue;
      }

      if (gwStatus === "APPROVED" && !row.expired) {
        await this.#finalizeConfirmedReservation(
          row.id,
          row.evento_id,
          Number(row.total),
          row.payment_key,
          row.pending_ingressos ?? [],
        );
        await this.#pool.query(
          "UPDATE reservas SET reconcile_locked_by = NULL, reconcile_locked_until = NULL WHERE id = $1 AND reconcile_locked_by = $2",
          [row.id, workerId],
        );
        confirmed++;
      } else if (gwStatus === "APPROVED" && row.expired) {
        await this.#pool.query(
          "UPDATE reservas SET status = 'COMPENSATION_PENDING', updated_at = NOW() WHERE id = $1 AND reconcile_locked_by = $2",
          [row.id, workerId],
        );
        await this.#gateway.refund(row.payment_key);
        const compClient = await this.#pool.connect();
        try {
          await compClient.query("BEGIN");
          const upd = await compClient.query(
            `UPDATE reservas
             SET status = 'REFUNDED', reconcile_locked_by = NULL, reconcile_locked_until = NULL, updated_at = NOW()
             WHERE id = $1 AND reconcile_locked_by = $2`,
            [row.id, workerId],
          );
          if ((upd.rowCount ?? 0) > 0) {
            await compClient.query(
              "DELETE FROM seat_claims WHERE reserva_id = $1 AND status = 'PENDING_PAYMENT'",
              [row.id],
            );
            refunded++;
          }
          await compClient.query("COMMIT");
        } finally {
          compClient.release();
        }
      } else {
        const failClient = await this.#pool.connect();
        try {
          await failClient.query("BEGIN");
          const upd = await failClient.query(
            `UPDATE reservas
             SET status = 'PAYMENT_FAILED', reconcile_locked_by = NULL, reconcile_locked_until = NULL, updated_at = NOW()
             WHERE id = $1 AND reconcile_locked_by = $2`,
            [row.id, workerId],
          );
          if ((upd.rowCount ?? 0) > 0) {
            await failClient.query(
              "DELETE FROM seat_claims WHERE reserva_id = $1 AND status = 'PENDING_PAYMENT'",
              [row.id],
            );
            failed++;
          }
          await failClient.query("COMMIT");
        } finally {
          failClient.release();
        }
      }
    }

    return { confirmed, refunded, failed };
  }
}

/**
 * Gerenciador de Holds com PostgreSQL (`seat_claims`) como fonte única de verdade (P0.2).
 * Impede hold sobre assento já vendido e resolve corridas compra x hold via PK do banco.
 */
export class PostgresSeatHoldStore implements SeatHoldBackend {
  readonly #pool: Pool;
  readonly #defaultTtlMs: number;

  constructor(pool: Pool, options?: { defaultTtlMs?: number }) {
    this.#pool = pool;
    this.#defaultTtlMs = options?.defaultTtlMs ?? 5 * 60 * 1000;
  }

  async sweepExpired(): Promise<number> {
    const res = await this.#pool.query(
      "DELETE FROM seat_claims WHERE status = 'HELD' AND expires_at <= NOW()",
    );
    return res.rowCount ?? 0;
  }

  async createHold(
    eventoId: number,
    ingressos: Pessoa[],
    ttlMs = this.#defaultTtlMs,
  ): Promise<SeatHold> {
    if (!Array.isArray(ingressos) || ingressos.length === 0) {
      throw new DadosInvalidosErro("hold exige ao menos um ingresso");
    }
    const poltronas = ingressos.map((i) => i.poltrona);
    if (new Set(poltronas).size !== poltronas.length) {
      throw new DadosInvalidosErro("poltronas duplicadas no hold");
    }

    const now = Date.now();
    const safeTtl = Math.max(50, Math.min(ttlMs, 15 * 60 * 1000));
    const holdId = `hold_${randomUUID()}`;
    const expiresAt = new Date(now + safeTtl);

    const hold: SeatHold = {
      holdId,
      eventoId,
      ingressos: ingressos.map((i) => ({ ...i })),
      poltronas,
      status: "ACTIVE",
      createdAt: new Date(now).toISOString(),
      expiresAt: expiresAt.toISOString(),
      expiresAtMs: now + safeTtl,
    };

    const client = await this.#pool.connect();
    try {
      await client.query("BEGIN");

      await client.query(
        `DELETE FROM seat_claims
         WHERE evento_id = $1 AND poltrona = ANY($2::int[])
           AND status = 'HELD' AND expires_at <= NOW()`,
        [eventoId, poltronas],
      );

      for (const p of poltronas) {
        await client.query(
          `INSERT INTO seat_claims (evento_id, poltrona, status, hold_id, hold_payload, expires_at)
           VALUES ($1, $2, 'HELD', $3, $4::jsonb, $5)`,
          [eventoId, p, holdId, JSON.stringify(hold), expiresAt.toISOString()],
        );
      }

      await client.query("COMMIT");
      return hold;
    } catch (err: unknown) {
      await client.query("ROLLBACK");
      const pgCode = (err as { code?: string })?.code;
      if (pgCode === "23505") {
        throw new PoltronaOcupadaErro("poltrona já ocupada, em hold ou vendida");
      }
      throw err;
    } finally {
      client.release();
    }
  }

  async getActiveHold(holdId: string): Promise<SeatHold> {
    const { rows } = await this.#pool.query<{ hold_payload: SeatHold; status: string; expired: boolean }>(
      `SELECT hold_payload, status, (expires_at <= NOW()) AS expired
       FROM seat_claims
       WHERE hold_id = $1
       LIMIT 1`,
      [holdId],
    );
    const row = rows[0];
    if (!row) {
      throw new NaoEncontradoErro(`hold ${holdId} não encontrado ou já finalizado`);
    }
    if (row.expired || row.status !== "HELD") {
      throw new PoltronaOcupadaErro(`hold ${holdId} expirou ou não está ativo`);
    }
    return row.hold_payload;
  }

  async markConfirmed(_holdId: string): Promise<void> {
    // Promovido atomicamente para SOLD dentro de PostgresBilheteriaStore.reservar()
  }

  async releaseHold(holdId: string): Promise<SeatHold> {
    const hold = await this.getActiveHold(holdId);
    await this.#pool.query(
      "DELETE FROM seat_claims WHERE hold_id = $1 AND status = 'HELD'",
      [holdId],
    );
    return { ...hold, status: "RELEASED" };
  }

  async isSeatHeld(eventoId: number, poltrona: number): Promise<boolean> {
    const { rows } = await this.#pool.query(
      `SELECT 1 FROM seat_claims
       WHERE evento_id = $1 AND poltrona = $2
         AND status = 'HELD' AND expires_at > NOW()
       LIMIT 1`,
      [eventoId, poltrona],
    );
    return rows.length > 0;
  }

  async getActiveCount(): Promise<number> {
    const { rows } = await this.#pool.query<{ total: string }>(
      `SELECT COUNT(DISTINCT hold_id)::text AS total
       FROM seat_claims
       WHERE status = 'HELD' AND expires_at > NOW()`,
    );
    return Number(rows[0]?.total ?? 0);
  }
}

/**
 * Idempotência durável em PostgreSQL (`idempotency_records`) (P0.3).
 * Garante persistência mesmo se Redis reiniciar ou expirar cache.
 */
export class PostgresIdempotencyStore implements IdempotencyBackend {
  readonly #pool: Pool;
  readonly #scope: string;
  readonly #ttlMs: number;
  readonly #leaseMs: number;

  constructor(
    pool: Pool,
    options?: { scope?: string; ttlMs?: number; leaseMs?: number },
  ) {
    this.#pool = pool;
    this.#scope = options?.scope ?? "reservas";
    this.#ttlMs = options?.ttlMs ?? 10 * 60 * 1000;
    this.#leaseMs = options?.leaseMs ?? 30_000;
  }

  async execute<T>(
    key: string,
    payload: unknown,
    operation: () => Promise<{ status: number; body: T }>,
  ): Promise<{ status: number; body: T; replayed: boolean }> {
    const payloadHash = canonicalHash(payload);
    const expiresAt = new Date(Date.now() + this.#ttlMs).toISOString();
    const owner = `idem_${randomUUID()}`;
    const lockedUntil = new Date(Date.now() + this.#leaseMs).toISOString();

    const insertRes = await this.#pool.query(
      `INSERT INTO idempotency_records
         (scope, idempotency_key, payload_hash, status, locked_by, locked_until, expires_at)
       VALUES ($1, $2, $3, 'PROCESSING', $4, $5, $6)
       ON CONFLICT (scope, idempotency_key) DO NOTHING`,
      [this.#scope, key, payloadHash, owner, lockedUntil, expiresAt],
    );

    if (insertRes.rowCount === 0) {
      const deadline = Date.now() + 10_000;
      while (Date.now() < deadline) {
        const { rows } = await this.#pool.query<{
          payload_hash: string;
          status: string;
          response_status: number | null;
          response_body: unknown;
          lease_expired: boolean;
        }>(
          `SELECT payload_hash, status, response_status, response_body,
                  (locked_until IS NOT NULL AND locked_until <= NOW()) AS lease_expired
           FROM idempotency_records
           WHERE scope = $1 AND idempotency_key = $2`,
          [this.#scope, key],
        );

        const rec = rows[0];
        if (!rec) break;
        if (rec.payload_hash !== payloadHash) {
          throw new IdempotencyConflictErro();
        }
        if (rec.status === "COMPLETED" && rec.response_status !== null) {
          return {
            status: rec.response_status,
            body: rec.response_body as T,
            replayed: true,
          };
        }
        if (rec.status === "FAILED") {
          await this.#pool.query(
            "DELETE FROM idempotency_records WHERE scope = $1 AND idempotency_key = $2 AND status = 'FAILED'",
            [this.#scope, key],
          );
          return this.execute(key, payload, operation);
        }
        // Recuperação segura de PROCESSING abandonado após crash quando o lease expira
        if (rec.status === "PROCESSING" && rec.lease_expired) {
          const reclaimed = await this.#pool.query(
            `UPDATE idempotency_records
             SET locked_by = $3, locked_until = $4, updated_at = NOW()
             WHERE scope = $1 AND idempotency_key = $2
               AND status = 'PROCESSING' AND locked_until <= NOW()`,
            [this.#scope, key, owner, new Date(Date.now() + this.#leaseMs).toISOString()],
          );
          if ((reclaimed.rowCount ?? 0) > 0) {
            return this.#runAndCommit(key, owner, operation);
          }
        }
        await new Promise((r) => setTimeout(r, 25));
      }
      throw new PoltronaOcupadaErro("requisição idempotente ainda em processamento");
    }

    return this.#runAndCommit(key, owner, operation);
  }

  async #runAndCommit<T>(
    key: string,
    owner: string,
    operation: () => Promise<{ status: number; body: T }>,
  ): Promise<{ status: number; body: T; replayed: boolean }> {
    try {
      const result = await operation();
      await this.#pool.query(
        `UPDATE idempotency_records
         SET status = 'COMPLETED',
             response_status = $3,
             response_body = $4::jsonb,
             locked_by = NULL,
             locked_until = NULL,
             updated_at = NOW()
         WHERE scope = $1 AND idempotency_key = $2 AND locked_by = $5`,
        [this.#scope, key, result.status, JSON.stringify(result.body), owner],
      );
      return { ...result, replayed: false };
    } catch (err) {
      await this.#pool.query(
        `UPDATE idempotency_records
         SET status = 'FAILED', locked_by = NULL, locked_until = NULL, updated_at = NOW()
         WHERE scope = $1 AND idempotency_key = $2 AND locked_by = $3`,
        [this.#scope, key, owner],
      );
      throw err;
    }
  }
}

/**
 * Transactional Outbox persistido em PostgreSQL com lease (`locked_by` + `locked_until`)
 * e reclaim automático de eventos `PROCESSING` expirados após crash do worker (P1.4).
 */
export class PostgresOutboxStore implements OutboxBackend {
  readonly #pool: Pool;
  readonly #maxRetries: number;
  readonly #baseBackoffMs: number;
  readonly #leaseMs: number;
  readonly #workerId: string;

  constructor(
    pool: Pool,
    options?: {
      maxRetries?: number;
      baseBackoffMs?: number;
      leaseMs?: number;
      workerId?: string;
    },
  ) {
    this.#pool = pool;
    this.#maxRetries = options?.maxRetries ?? 3;
    this.#baseBackoffMs = options?.baseBackoffMs ?? 100;
    this.#leaseMs = options?.leaseMs ?? 30_000;
    this.#workerId = options?.workerId ?? `worker_${randomUUID()}`;
  }

  #mapRow(row: Record<string, unknown>): OutboxEvent {
    return {
      id: String(row.id),
      type: row.type as OutboxEvent["type"],
      payload: (row.payload ?? {}) as Record<string, unknown>,
      status: row.status as OutboxEventStatus,
      attempts: Number(row.attempts),
      maxRetries: Number(row.max_retries),
      lastError: row.last_error ? String(row.last_error) : undefined,
      createdAt: new Date(String(row.created_at)).toISOString(),
      processedAt: row.processed_at
        ? new Date(String(row.processed_at)).toISOString()
        : undefined,
    };
  }

  async enqueue(
    type: OutboxEvent["type"],
    payload: Record<string, unknown>,
  ): Promise<OutboxEvent> {
    const id = `evt_${randomUUID()}`;
    const { rows } = await this.#pool.query(
      `INSERT INTO outbox_events (id, type, payload, status, attempts, max_retries)
       VALUES ($1, $2, $3::jsonb, 'PENDING', 0, $4)
       RETURNING *`,
      [id, type, JSON.stringify(payload), this.#maxRetries],
    );
    return this.#mapRow(rows[0]);
  }

  /**
   * Claim atômico com lease (`locked_by`, `locked_until`).
   * Recupera tanto eventos `PENDING` quanto eventos `PROCESSING` cujo lease expirou.
   */
  async claimBatch(limit = 20): Promise<OutboxEvent[]> {
    const client = await this.#pool.connect();
    try {
      await client.query("BEGIN");
      const { rows } = await client.query(
        `WITH claimed AS (
           SELECT id
           FROM outbox_events
           WHERE (status = 'PENDING' AND next_attempt_at <= NOW())
              OR (status = 'PROCESSING' AND locked_until <= NOW())
           ORDER BY created_at ASC
           FOR UPDATE SKIP LOCKED
           LIMIT $1
         )
         UPDATE outbox_events o
         SET status = 'PROCESSING',
             attempts = o.attempts + 1,
             locked_by = $2,
             locked_until = NOW() + ($3 || ' milliseconds')::interval
         FROM claimed c
         WHERE o.id = c.id
         RETURNING o.*`,
        [limit, this.#workerId, String(this.#leaseMs)],
      );
      await client.query("COMMIT");
      return rows.map((r) => this.#mapRow(r));
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
  }

  async processPending(
    handler: OutboxHandler,
  ): Promise<{ processed: number; deadLettered: number }> {
    let processed = 0;
    let deadLettered = 0;

    const batch = await this.claimBatch(50);
    for (const event of batch) {
      try {
        await handler(event);
        // Só conclui se este worker ainda detiver o lease (proteção contra worker lento pós-reclaim)
        const done = await this.#pool.query(
          `UPDATE outbox_events
           SET status = 'PROCESSED',
               processed_at = NOW(),
               last_error = NULL,
               locked_by = NULL,
               locked_until = NULL
           WHERE id = $1 AND locked_by = $2`,
          [event.id, this.#workerId],
        );
        if ((done.rowCount ?? 0) > 0) {
          processed++;
        }
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        if (event.attempts >= event.maxRetries) {
          await this.#pool.query(
            `UPDATE outbox_events
             SET status = 'DEAD_LETTER', last_error = $2, locked_by = NULL, locked_until = NULL
             WHERE id = $1 AND locked_by = $3`,
            [event.id, msg, this.#workerId],
          );
          deadLettered++;
        } else {
          const delayMs = this.#baseBackoffMs * 2 ** (event.attempts - 1);
          await this.#pool.query(
            `UPDATE outbox_events
             SET status = 'PENDING',
                 last_error = $2,
                 locked_by = NULL,
                 locked_until = NULL,
                 next_attempt_at = NOW() + ($3 || ' milliseconds')::interval
             WHERE id = $1 AND locked_by = $4`,
            [event.id, msg, String(delayMs), this.#workerId],
          );
        }
      }
    }

    return { processed, deadLettered };
  }

  async requeueFromDlq(eventId: string): Promise<OutboxEvent | null> {
    const { rows } = await this.#pool.query(
      `UPDATE outbox_events
       SET status = 'PENDING', attempts = 0, last_error = NULL,
           locked_by = NULL, locked_until = NULL, next_attempt_at = NOW()
       WHERE id = $1 AND status = 'DEAD_LETTER'
       RETURNING *`,
      [eventId],
    );
    return rows[0] ? this.#mapRow(rows[0]) : null;
  }

  async listByStatus(status: OutboxEventStatus): Promise<OutboxEvent[]> {
    const { rows } = await this.#pool.query(
      "SELECT * FROM outbox_events WHERE status = $1 ORDER BY created_at DESC LIMIT 200",
      [status],
    );
    return rows.map((r) => this.#mapRow(r));
  }

  async getCounts(): Promise<OutboxCounts> {
    const { rows } = await this.#pool.query<{ status: string; total: string }>(
      "SELECT status, COUNT(*)::text AS total FROM outbox_events GROUP BY status",
    );
    const map = new Map(rows.map((r) => [r.status, Number(r.total)]));
    return {
      pending: (map.get("PENDING") ?? 0) + (map.get("PROCESSING") ?? 0),
      processed: map.get("PROCESSED") ?? 0,
      dlq: map.get("DEAD_LETTER") ?? 0,
    };
  }
}

/**
 * Inbox idempotente em PostgreSQL (`inbox_events`) (P1.5).
 * Garante que redelivery at-least-once do RabbitMQ nunca duplique efeito de negócio.
 */
export class PostgresInboxStore {
  readonly #pool: Pool;

  constructor(pool: Pool) {
    this.#pool = pool;
  }

  async processIdempotently(
    eventId: string,
    consumer: string,
    effect: (client: PoolClient) => Promise<void>,
  ): Promise<{ executed: boolean }> {
    const client = await this.#pool.connect();
    try {
      await client.query("BEGIN");
      const ins = await client.query(
        `INSERT INTO inbox_events (event_id, consumer)
         VALUES ($1, $2)
         ON CONFLICT (event_id) DO NOTHING`,
        [eventId, consumer],
      );
      if ((ins.rowCount ?? 0) === 0) {
        await client.query("ROLLBACK");
        return { executed: false };
      }
      await effect(client);
      await client.query("COMMIT");
      return { executed: true };
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
  }
}
