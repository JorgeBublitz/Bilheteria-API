import type { Comprovante, EventoInfo, Pedido, Pessoa } from "../tipos.ts";
import type { OutboxEvent, OutboxEventStatus, OutboxHandler } from "./outbox_queue.ts";
import type { SeatHold } from "./seat_hold.ts";

export interface IdempotencyBackend {
  execute<T>(
    key: string,
    payload: unknown,
    operation: () => Promise<{ status: number; body: T }>,
  ): Promise<{ status: number; body: T; replayed: boolean }>;
}

export interface SeatHoldBackend {
  createHold(eventoId: number, ingressos: Pessoa[], ttlMs?: number): Promise<SeatHold> | SeatHold;
  getActiveHold(holdId: string): Promise<SeatHold> | SeatHold;
  markConfirmed(holdId: string): Promise<void> | void;
  releaseHold(holdId: string): Promise<SeatHold> | SeatHold;
  isSeatHeld(eventoId: number, poltrona: number): Promise<boolean> | boolean;
  sweepExpired?(): Promise<number> | number;
  getActiveCount(): Promise<number> | number;
}

export interface OutboxCounts {
  pending: number;
  processed: number;
  dlq: number;
}

export interface OutboxBackend {
  enqueue(
    type: OutboxEvent["type"],
    payload: Record<string, unknown>,
  ): Promise<OutboxEvent> | OutboxEvent;
  processPending(
    handler: OutboxHandler,
  ): Promise<{ processed: number; deadLettered: number }>;
  requeueFromDlq(eventId: string): Promise<OutboxEvent | null> | OutboxEvent | null;
  listByStatus(status: OutboxEventStatus): Promise<OutboxEvent[]> | OutboxEvent[];
  getCounts(): Promise<OutboxCounts> | OutboxCounts;
}

export interface BilheteriaBackend {
  readonly mode: "in-memory" | "distributed";
  listarEventos(): Promise<EventoInfo[]> | EventoInfo[];
  reservar(pedido: Pedido, options?: { holdId?: string }): Promise<Comprovante>;
  /**
   * Quando true, reservar() já grava o evento na tabela outbox dentro da mesma
   * transação ACID do banco, dispensando outbox.enqueue() separado.
   */
  readonly writesOutboxAtomically?: boolean;
  /**
   * Quando true, seat_claims no banco já decide compra x hold atomicamente.
   */
  readonly enforcesSeatClaimsInDb?: boolean;
}
