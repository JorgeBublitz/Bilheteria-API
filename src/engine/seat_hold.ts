import { randomUUID } from "node:crypto";
import {
  DadosInvalidosErro,
  NaoEncontradoErro,
  PoltronaOcupadaErro,
} from "../dominio.ts";
import type { Pessoa } from "../tipos.ts";

export type HoldStatus = "ACTIVE" | "CONFIRMED" | "EXPIRED" | "RELEASED";

export interface SeatHold {
  holdId: string;
  eventoId: number;
  ingressos: Pessoa[];
  poltronas: number[];
  status: HoldStatus;
  createdAt: string;
  expiresAt: string;
  expiresAtMs: number;
}

/**
 * Gerenciador de reservas temporárias (Hold) com TTL e expiração automática.
 * Espelha o padrão Redis SET NX PX para evitar overselling durante o checkout.
 */
export class SeatHoldManager {
  readonly #holds = new Map<string, SeatHold>();
  readonly #seatLocks = new Map<string, string>(); // "eventoId::poltrona" -> holdId
  readonly #defaultTtlMs: number;

  constructor(defaultTtlMs = 5 * 60 * 1000) {
    this.#defaultTtlMs = defaultTtlMs;
  }

  #seatKey(eventoId: number, poltrona: number): string {
    return `${eventoId}::${poltrona}`;
  }

  /** Expira holds vencidos e libera as poltronas automaticamente. */
  sweepExpired(now = Date.now()): number {
    let expiredCount = 0;
    for (const hold of this.#holds.values()) {
      if (hold.status === "ACTIVE" && hold.expiresAtMs <= now) {
        hold.status = "EXPIRED";
        for (const p of hold.poltronas) {
          const key = this.#seatKey(hold.eventoId, p);
          if (this.#seatLocks.get(key) === hold.holdId) {
            this.#seatLocks.delete(key);
          }
        }
        expiredCount++;
      }
    }
    return expiredCount;
  }

  createHold(
    eventoId: number,
    ingressos: Pessoa[],
    ttlMs = this.#defaultTtlMs,
  ): SeatHold {
    if (!Array.isArray(ingressos) || ingressos.length === 0) {
      throw new DadosInvalidosErro("hold exige ao menos um ingresso");
    }
    const now = Date.now();
    this.sweepExpired(now);

    const poltronas = ingressos.map((i) => i.poltrona);
    const unicas = new Set(poltronas);
    if (unicas.size !== poltronas.length) {
      throw new DadosInvalidosErro("poltronas duplicadas no hold");
    }

    for (const p of poltronas) {
      if (this.#seatLocks.has(this.#seatKey(eventoId, p))) {
        throw new PoltronaOcupadaErro(
          `poltrona ${p} já está em reserva temporária (hold)`,
        );
      }
    }

    const holdId = `hold_${randomUUID()}`;
    const safeTtl = Math.max(50, Math.min(ttlMs, 15 * 60 * 1000));
    const hold: SeatHold = {
      holdId,
      eventoId,
      ingressos: ingressos.map((i) => ({ ...i })),
      poltronas,
      status: "ACTIVE",
      createdAt: new Date(now).toISOString(),
      expiresAt: new Date(now + safeTtl).toISOString(),
      expiresAtMs: now + safeTtl,
    };

    for (const p of poltronas) {
      this.#seatLocks.set(this.#seatKey(eventoId, p), holdId);
    }
    this.#holds.set(holdId, hold);
    return { ...hold };
  }

  getActiveHold(holdId: string): SeatHold {
    this.sweepExpired();
    const hold = this.#holds.get(holdId);
    if (!hold) {
      throw new NaoEncontradoErro(`hold ${holdId} não encontrado`);
    }
    if (hold.status === "EXPIRED") {
      throw new PoltronaOcupadaErro(`hold ${holdId} expirou`);
    }
    if (hold.status !== "ACTIVE") {
      throw new PoltronaOcupadaErro(
        `hold ${holdId} já foi finalizado (${hold.status})`,
      );
    }
    return { ...hold };
  }

  markConfirmed(holdId: string): void {
    const hold = this.#holds.get(holdId);
    if (!hold) return;
    hold.status = "CONFIRMED";
    for (const p of hold.poltronas) {
      const key = this.#seatKey(hold.eventoId, p);
      if (this.#seatLocks.get(key) === hold.holdId) {
        this.#seatLocks.delete(key);
      }
    }
  }

  releaseHold(holdId: string): SeatHold {
    this.sweepExpired();
    const hold = this.#holds.get(holdId);
    if (!hold) {
      throw new NaoEncontradoErro(`hold ${holdId} não encontrado`);
    }
    if (hold.status === "ACTIVE") {
      hold.status = "RELEASED";
      for (const p of hold.poltronas) {
        const key = this.#seatKey(hold.eventoId, p);
        if (this.#seatLocks.get(key) === hold.holdId) {
          this.#seatLocks.delete(key);
        }
      }
    }
    return { ...hold };
  }

  isSeatHeld(eventoId: number, poltrona: number): boolean {
    this.sweepExpired();
    return this.#seatLocks.has(this.#seatKey(eventoId, poltrona));
  }

  get activeCount(): number {
    this.sweepExpired();
    let count = 0;
    for (const h of this.#holds.values()) {
      if (h.status === "ACTIVE") count++;
    }
    return count;
  }
}
