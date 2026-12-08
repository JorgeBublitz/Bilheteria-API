import { randomUUID } from "node:crypto";
import {
  DadosInvalidosErro,
  NaoEncontradoErro,
  PoltronaOcupadaErro,
} from "../dominio.ts";
import type { Pessoa } from "../tipos.ts";
import type { SeatHoldBackend } from "./contracts.ts";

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
 * Gerenciador de reservas temporárias (Hold) em memória (testes unitários / modo local).
 * Em produção/Docker Compose, utilize RedisSeatHoldStore (SET NX PX + script Lua).
 */
export class SeatHoldManager implements SeatHoldBackend {
  readonly #holds = new Map<string, SeatHold>();
  readonly #seatLocks = new Map<string, string>(); // "eventoId::poltrona" -> holdId
  readonly #defaultTtlMs: number;
  readonly #maxHistory: number;

  constructor(defaultTtlMs = 5 * 60 * 1000, maxHistory = 5_000) {
    this.#defaultTtlMs = defaultTtlMs;
    this.#maxHistory = maxHistory;
  }

  #seatKey(eventoId: number, poltrona: number): string {
    return `${eventoId}::${poltrona}`;
  }

  #pruneTerminalHolds(): void {
    if (this.#holds.size <= this.#maxHistory) return;
    for (const [id, hold] of this.#holds.entries()) {
      if (hold.status !== "ACTIVE") {
        this.#holds.delete(id);
        if (this.#holds.size <= this.#maxHistory) break;
      }
    }
  }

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
    this.#pruneTerminalHolds();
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
    this.#pruneTerminalHolds();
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
    this.#pruneTerminalHolds();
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

  getActiveCount(): number {
    return this.activeCount;
  }
}
