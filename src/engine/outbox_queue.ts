import { randomUUID } from "node:crypto";

export type OutboxEventStatus = "PENDING" | "PROCESSED" | "DEAD_LETTER";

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
 * Implementação do padrão Transactional Outbox + Async Worker com
 * Retry, Exponential Backoff e Dead Letter Queue (DLQ) reprocessável.
 */
export class TransactionalOutbox {
  readonly #events = new Map<string, OutboxEvent>();
  readonly #maxRetries: number;
  readonly #baseBackoffMs: number;

  constructor(options?: { maxRetries?: number; baseBackoffMs?: number }) {
    this.#maxRetries = options?.maxRetries ?? 3;
    this.#baseBackoffMs = options?.baseBackoffMs ?? 25;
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
    return { ...event };
  }

  async processPending(handler: OutboxHandler): Promise<{
    processed: number;
    deadLettered: number;
  }> {
    let processed = 0;
    let deadLettered = 0;

    for (const event of this.#events.values()) {
      if (event.status !== "PENDING") continue;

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

  get pendingCount(): number {
    return this.listByStatus("PENDING").length;
  }

  get processedCount(): number {
    return this.listByStatus("PROCESSED").length;
  }

  get dlqCount(): number {
    return this.listByStatus("DEAD_LETTER").length;
  }
}
