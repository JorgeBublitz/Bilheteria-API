import { randomUUID } from "node:crypto";
import type { OutboxBackend, OutboxCounts } from "./contracts.ts";

export type OutboxEventStatus =
  | "PENDING"
  | "PROCESSING"
  | "PROCESSED"
  | "DEAD_LETTER";

export interface OutboxEvent {
  id: string;
  type: "RESERVA_CONFIRMADA" | "HOLD_EXPIRADO";
  payload: Record<string, unknown>;
  status: OutboxEventStatus;
  attempts: number;
  maxRetries: number;
  lastError?: string;
  createdAt: string;
  processedAt?: string;
}

export type OutboxHandler = (event: OutboxEvent) => Promise<void>;

/**
 * Outbox em memória (usado em testes unitários / modo local sem Postgres).
 * Possui transição atômica PENDING -> PROCESSING para impedir despacho duplicado
 * em chamadas concorrentes e poda de histórico de eventos já processados.
 */
export class TransactionalOutbox implements OutboxBackend {
  readonly #events = new Map<string, OutboxEvent>();
  readonly #maxRetries: number;
  readonly #baseBackoffMs: number;
  readonly #maxHistory: number;

  constructor(options?: {
    maxRetries?: number;
    baseBackoffMs?: number;
    maxHistory?: number;
  }) {
    this.#maxRetries = options?.maxRetries ?? 3;
    this.#baseBackoffMs = options?.baseBackoffMs ?? 25;
    this.#maxHistory = options?.maxHistory ?? 5_000;
  }

  #pruneProcessed(): void {
    if (this.#events.size <= this.#maxHistory) return;
    for (const [id, ev] of this.#events.entries()) {
      if (ev.status === "PROCESSED") {
        this.#events.delete(id);
        if (this.#events.size <= this.#maxHistory) break;
      }
    }
  }

  enqueue(
    type: OutboxEvent["type"],
    payload: Record<string, unknown>,
  ): OutboxEvent {
    const event: OutboxEvent = {
      id: `evt_${randomUUID()}`,
      type,
      payload: { ...payload },
      status: "PENDING",
      attempts: 0,
      maxRetries: this.#maxRetries,
      createdAt: new Date().toISOString(),
    };
    this.#events.set(event.id, event);
    this.#pruneProcessed();
    return { ...event };
  }

  async processPending(handler: OutboxHandler): Promise<{
    processed: number;
    deadLettered: number;
  }> {
    let processed = 0;
    let deadLettered = 0;

    // Claim síncrono antes do primeiro await: impede que dois workers concorrentes
    // processem o mesmo evento simultaneamente.
    const claimed: OutboxEvent[] = [];
    for (const event of this.#events.values()) {
      if (event.status === "PENDING") {
        event.status = "PROCESSING";
        claimed.push(event);
      }
    }

    for (const event of claimed) {
      while (event.attempts < event.maxRetries) {
        event.attempts++;
        try {
          await handler({ ...event });
          event.status = "PROCESSED";
          event.processedAt = new Date().toISOString();
          event.lastError = undefined;
          processed++;
          break;
        } catch (err) {
          event.lastError = err instanceof Error ? err.message : String(err);
          if (event.attempts >= event.maxRetries) {
            event.status = "DEAD_LETTER";
            deadLettered++;
            break;
          }
          const delay = this.#baseBackoffMs * 2 ** (event.attempts - 1);
          await new Promise((r) => setTimeout(r, delay));
        }
      }
    }

    this.#pruneProcessed();
    return { processed, deadLettered };
  }

  requeueFromDlq(eventId: string): OutboxEvent | null {
    const event = this.#events.get(eventId);
    if (!event || event.status !== "DEAD_LETTER") return null;
    event.status = "PENDING";
    event.attempts = 0;
    event.lastError = undefined;
    return { ...event };
  }

  listByStatus(status: OutboxEventStatus): OutboxEvent[] {
    return Array.from(this.#events.values())
      .filter((e) => e.status === status)
      .map((e) => ({ ...e }));
  }

  getCounts(): OutboxCounts {
    let pending = 0;
    let processed = 0;
    let dlq = 0;
    for (const ev of this.#events.values()) {
      if (ev.status === "PENDING" || ev.status === "PROCESSING") pending++;
      else if (ev.status === "PROCESSED") processed++;
      else if (ev.status === "DEAD_LETTER") dlq++;
    }
    return { pending, processed, dlq };
  }

  get pendingCount(): number {
    return this.getCounts().pending;
  }

  get processedCount(): number {
    return this.getCounts().processed;
  }

  get dlqCount(): number {
    return this.getCounts().dlq;
  }
}
