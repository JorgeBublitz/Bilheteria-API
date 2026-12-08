import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { Pool } from "pg";
import {
  DadosInvalidosErro,
  NaoEncontradoErro,
  PagamentoErro,
  PoltronaOcupadaErro,
} from "../dominio.ts";
import type {
  BilheteriaBackend,
  OutboxBackend,
  OutboxCounts,
} from "../engine/contracts.ts";
import type {
  OutboxEvent,
  OutboxEventStatus,
  OutboxHandler,
} from "../engine/outbox_queue.ts";
import type { Pagamento } from "../pagamento.ts";
import { calcularTotal, montarIngressos } from "../preco.ts";
import { direitoAMeia } from "../regras.ts";
import type { Comprovante, EventoInfo, Pedido } from "../tipos.ts";

const __dirname = path.dirname(fileURLToPath(import.meta.url));

function comTempoLimite<T>(promessa: Promise<T>, ms: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const limite = new Promise<never>((_, rejeitar) => {
    timer = setTimeout(() => rejeitar(new Error("tempo esgotado")), ms);
  });
  return Promise.race([promessa, limite]).finally(() => clearTimeout(timer));
}

export interface EventoSeed {
  id: number;
  nome: string;
  preco: number;
  capacidade: number;
}

export async function runPostgresMigrations(
  pool: Pool,
  seeds: EventoSeed[] = [],
): Promise<void> {
  const sqlPath = path.resolve(__dirname, "../../infra/init.sql");
  const ddl = await readFile(sqlPath, "utf8");
  await pool.query(ddl);

  for (const ev of seeds) {
    await pool.query(
      `INSERT INTO eventos (id, nome, preco, capacidade)
       VALUES ($1, $2, $3, $4)
       ON CONFLICT (id) DO NOTHING`,
      [ev.id, ev.nome, ev.preco, ev.capacidade],
    );
  }
}

/**
 * Backend distribuído em PostgreSQL:
 * - Anti-overselling garantido por constraint UNIQUE (evento_id, poltrona)
 * - Transactional Outbox gravado na MESMA transação ACID da reserva
 */
export class PostgresBilheteriaStore implements BilheteriaBackend {
  readonly mode = "distributed" as const;
  readonly writesOutboxAtomically = true;
  readonly #pool: Pool;
  readonly #pagar: Pagamento;
  readonly #limitePagamentoMs: number;
  readonly #maxRetries: number;

  constructor(options: {
    pool: Pool;
    pagar: Pagamento;
    limitePagamentoMs: number;
    maxRetries?: number;
  }) {
    this.#pool = options.pool;
    this.#pagar = options.pagar;
    this.#limitePagamentoMs = options.limitePagamentoMs;
    this.#maxRetries = options.maxRetries ?? 3;
  }

  async listarEventos(): Promise<EventoInfo[]> {
    const { rows } = await this.#pool.query<{
      id: number;
      nome: string;
      preco: string;
      capacidade: number;
      vendidas: string;
    }>(`
      SELECT e.id, e.nome, e.preco, e.capacidade,
             COUNT(ri.id)::text AS vendidas
      FROM eventos e
      LEFT JOIN reserva_ingressos ri ON ri.evento_id = e.id
      GROUP BY e.id
      ORDER BY e.id ASC
    `);

    return rows.map((r) => ({
      id: r.id,
      nome: r.nome,
      preco: Number(r.preco),
      capacidade: r.capacidade,
      disponivel: r.capacidade - Number(r.vendidas),
    }));
  }

  async reservar(pedido: Pedido): Promise<Comprovante> {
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

    const ocupadasRes = await this.#pool.query<{ poltrona: number }>(
      "SELECT poltrona FROM reserva_ingressos WHERE evento_id = $1 AND poltrona = ANY($2::int[])",
      [evento.id, poltronas],
    );
    if (ocupadasRes.rows.length > 0) {
      throw new PoltronaOcupadaErro(
        `poltrona ${ocupadasRes.rows[0].poltrona} já vendida`,
      );
    }

    const ingressos = montarIngressos(Number(evento.preco), pedido.ingressos, direitoAMeia);
    const total = calcularTotal(ingressos);

    try {
      await comTempoLimite(this.#pagar(total), this.#limitePagamentoMs);
    } catch {
      throw new PagamentoErro("pagamento recusado ou tempo esgotado");
    }

    const client = await this.#pool.connect();
    try {
      await client.query("BEGIN");

      const resInsert = await client.query<{ id: number }>(
        "INSERT INTO reservas (evento_id, total) VALUES ($1, $2) RETURNING id",
        [evento.id, total],
      );
      const reservaId = resInsert.rows[0].id;

      for (const ing of ingressos) {
        await client.query(
          `INSERT INTO reserva_ingressos (reserva_id, evento_id, poltrona, nome, tipo, valor)
           VALUES ($1, $2, $3, $4, $5, $6)`,
          [reservaId, evento.id, ing.poltrona, ing.nome, ing.tipo, ing.valor],
        );
      }

      const eventId = `evt_${randomUUID()}`;
      await client.query(
        `INSERT INTO outbox_events (id, type, payload, status, attempts, max_retries)
         VALUES ($1, $2, $3::jsonb, 'PENDING', 0, $4)`,
        [
          eventId,
          "RESERVA_CONFIRMADA",
          JSON.stringify({
            reservaId,
            eventoId: evento.id,
            total,
            poltronas: ingressos.map((i) => i.poltrona),
          }),
          this.#maxRetries,
        ],
      );

      await client.query("COMMIT");

      return {
        reservaId,
        eventoId: evento.id,
        ingressos,
        total,
      };
    } catch (err: unknown) {
      await client.query("ROLLBACK");
      const pgCode = (err as { code?: string })?.code;
      if (pgCode === "23505") {
        throw new PoltronaOcupadaErro("poltrona já vendida em transação concorrente");
      }
      throw err;
    } finally {
      client.release();
    }
  }
}

/**
 * Transactional Outbox persistido em PostgreSQL com lock pessimista
 * SELECT ... FOR UPDATE SKIP LOCKED para múltiplos workers concorrentes.
 */
export class PostgresOutboxStore implements OutboxBackend {
  readonly #pool: Pool;
  readonly #maxRetries: number;
  readonly #baseBackoffMs: number;

  constructor(
    pool: Pool,
    options?: { maxRetries?: number; baseBackoffMs?: number },
  ) {
    this.#pool = pool;
    this.#maxRetries = options?.maxRetries ?? 3;
    this.#baseBackoffMs = options?.baseBackoffMs ?? 100;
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
   * Claim atômico seguro para concorrência multi-worker usando FOR UPDATE SKIP LOCKED.
   */
  async claimBatch(limit = 20): Promise<OutboxEvent[]> {
    const client = await this.#pool.connect();
    try {
      await client.query("BEGIN");
      const { rows } = await client.query(
        `WITH claimed AS (
           SELECT id
           FROM outbox_events
           WHERE status = 'PENDING' AND next_attempt_at <= NOW()
           ORDER BY created_at ASC
           FOR UPDATE SKIP LOCKED
           LIMIT $1
         )
         UPDATE outbox_events o
         SET status = 'PROCESSING', attempts = o.attempts + 1
         FROM claimed c
         WHERE o.id = c.id
         RETURNING o.*`,
        [limit],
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
        await this.#pool.query(
          `UPDATE outbox_events
           SET status = 'PROCESSED', processed_at = NOW(), last_error = NULL
           WHERE id = $1`,
          [event.id],
        );
        processed++;
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        if (event.attempts >= event.maxRetries) {
          await this.#pool.query(
            `UPDATE outbox_events
             SET status = 'DEAD_LETTER', last_error = $2
             WHERE id = $1`,
            [event.id, msg],
          );
          deadLettered++;
        } else {
          const delayMs = this.#baseBackoffMs * 2 ** (event.attempts - 1);
          await this.#pool.query(
            `UPDATE outbox_events
             SET status = 'PENDING',
                 last_error = $2,
                 next_attempt_at = NOW() + ($3 || ' milliseconds')::interval
             WHERE id = $1`,
            [event.id, msg, String(delayMs)],
          );
        }
      }
    }

    return { processed, deadLettered };
  }

  async requeueFromDlq(eventId: string): Promise<OutboxEvent | null> {
    const { rows } = await this.#pool.query(
      `UPDATE outbox_events
       SET status = 'PENDING', attempts = 0, last_error = NULL, next_attempt_at = NOW()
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
