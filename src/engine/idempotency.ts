import { createHash } from "node:crypto";
import { ErroDeNegocio } from "../dominio.ts";

export interface IdempotentRecord<T> {
  key: string;
  payloadHash: string;
  status: number;
  body: T;
  expiresAt: number;
}

export class IdempotencyConflictErro extends ErroDeNegocio {
  constructor(mensagem = "Idempotency-Key reutilizada com payload diferente") {
    super(mensagem, 409);
  }
}

/**
 * Store de Idempotência com deduplicação de requisições concorrentes em voo (in-flight)
 * e expiração por TTL. Evita cobranças e reservas duplicadas em retries de rede.
 */
export class IdempotencyStore {
  readonly #records = new Map<string, IdempotentRecord<unknown>>();
  readonly #inFlight = new Map<
    string,
    { payloadHash: string; promise: Promise<{ status: number; body: unknown }> }
  >();
  readonly #ttlMs: number;

  constructor(ttlMs = 10 * 60 * 1000) {
    this.#ttlMs = ttlMs;
  }

  static hashPayload(payload: unknown): string {
    return createHash("sha256")
      .update(JSON.stringify(payload ?? null))
      .digest("hex");
  }

  #purgeExpired(now = Date.now()): void {
    for (const [key, rec] of this.#records.entries()) {
      if (rec.expiresAt <= now) {
        this.#records.delete(key);
      }
    }
  }

  async execute<T>(
    key: string,
    payload: unknown,
    operation: () => Promise<{ status: number; body: T }>,
  ): Promise<{ status: number; body: T; replayed: boolean }> {
    const now = Date.now();
    this.#purgeExpired(now);
    const payloadHash = IdempotencyStore.hashPayload(payload);

    const existing = this.#records.get(key);
    if (existing) {
      if (existing.payloadHash !== payloadHash) {
        throw new IdempotencyConflictErro();
      }
      return {
        status: existing.status,
        body: existing.body as T,
        replayed: true,
      };
    }

    const running = this.#inFlight.get(key);
    if (running) {
      if (running.payloadHash !== payloadHash) {
        throw new IdempotencyConflictErro();
      }
      const res = await running.promise;
      return {
        status: res.status,
        body: res.body as T,
        replayed: true,
      };
    }

    const promise = operation();
    this.#inFlight.set(key, { payloadHash, promise });
    try {
      const result = await promise;
      this.#records.set(key, {
        key,
        payloadHash,
        status: result.status,
        body: result.body,
        expiresAt: Date.now() + this.#ttlMs,
      });
      return { ...result, replayed: false };
    } finally {
      this.#inFlight.delete(key);
    }
  }

  get size(): number {
    this.#purgeExpired();
    return this.#records.size;
  }
}
