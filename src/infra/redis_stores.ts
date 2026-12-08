import { randomUUID } from "node:crypto";
import type { Redis } from "ioredis";
import {
  DadosInvalidosErro,
  NaoEncontradoErro,
  PoltronaOcupadaErro,
} from "../dominio.ts";
import { canonicalHash } from "../engine/canonical_hash.ts";
import type { IdempotencyBackend, SeatHoldBackend } from "../engine/contracts.ts";
import { IdempotencyConflictErro } from "../engine/idempotency.ts";
import type { SeatHold } from "../engine/seat_hold.ts";
import type { Pessoa } from "../tipos.ts";

const ACQUIRE_SEATS_LUA = `
local holdId = ARGV[1]
local ttlMs = tonumber(ARGV[2])
local metaKey = ARGV[3]
local metaJson = ARGV[4]

for i = 1, #KEYS do
  if redis.call("EXISTS", KEYS[i]) == 1 then
    return {0, KEYS[i]}
  end
end

for i = 1, #KEYS do
  redis.call("SET", KEYS[i], holdId, "PX", ttlMs)
end

redis.call("SET", metaKey, metaJson, "PX", ttlMs)
return {1, holdId}
`;

const RELEASE_SEATS_LUA = `
local holdId = ARGV[1]
local released = 0
for i = 1, #KEYS do
  if redis.call("GET", KEYS[i]) == holdId then
    redis.call("DEL", KEYS[i])
    released = released + 1
  end
end
return released
`;

/**
 * Script Lua atômico para liberar lock de idempotência APENAS se o valor armazenado
 * corresponder ao ownerToken único desta aquisição (P0.3).
 */
const RELEASE_IDEM_LOCK_LUA = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
end
return 0
`;

export class RedisSeatHoldStore implements SeatHoldBackend {
  readonly #redis: Redis;
  readonly #defaultTtlMs: number;
  readonly #prefix: string;

  constructor(redis: Redis, options?: { defaultTtlMs?: number; prefix?: string }) {
    this.#redis = redis;
    this.#defaultTtlMs = options?.defaultTtlMs ?? 5 * 60 * 1000;
    this.#prefix = options?.prefix ?? "bilheteria";
  }

  #seatKey(eventoId: number, poltrona: number): string {
    return `${this.#prefix}:hold:seat:${eventoId}:${poltrona}`;
  }

  #metaKey(holdId: string): string {
    return `${this.#prefix}:hold:meta:${holdId}`;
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

    const seatKeys = poltronas.map((p) => this.#seatKey(eventoId, p));
    const result = (await this.#redis.eval(
      ACQUIRE_SEATS_LUA,
      seatKeys.length,
      ...seatKeys,
      holdId,
      String(safeTtl),
      this.#metaKey(holdId),
      JSON.stringify(hold),
    )) as [number, string];

    if (result[0] !== 1) {
      throw new PoltronaOcupadaErro(
        `poltrona já está em reserva temporária distribuída (${result[1]})`,
      );
    }

    return hold;
  }

  async getActiveHold(holdId: string): Promise<SeatHold> {
    const raw = await this.#redis.get(this.#metaKey(holdId));
    if (!raw) {
      throw new NaoEncontradoErro(`hold ${holdId} não encontrado ou expirado`);
    }
    const hold = JSON.parse(raw) as SeatHold;
    if (hold.status !== "ACTIVE") {
      throw new PoltronaOcupadaErro(`hold ${holdId} já foi finalizado (${hold.status})`);
    }
    return hold;
  }

  async markConfirmed(holdId: string): Promise<void> {
    const raw = await this.#redis.get(this.#metaKey(holdId));
    if (!raw) return;
    const hold = JSON.parse(raw) as SeatHold;
    const seatKeys = hold.poltronas.map((p) => this.#seatKey(hold.eventoId, p));
    if (seatKeys.length > 0) {
      await this.#redis.eval(RELEASE_SEATS_LUA, seatKeys.length, ...seatKeys, holdId);
    }
    await this.#redis.del(this.#metaKey(holdId));
  }

  async releaseHold(holdId: string): Promise<SeatHold> {
    const raw = await this.#redis.get(this.#metaKey(holdId));
    if (!raw) {
      throw new NaoEncontradoErro(`hold ${holdId} não encontrado ou expirado`);
    }
    const hold = JSON.parse(raw) as SeatHold;
    const seatKeys = hold.poltronas.map((p) => this.#seatKey(hold.eventoId, p));
    if (seatKeys.length > 0) {
      await this.#redis.eval(RELEASE_SEATS_LUA, seatKeys.length, ...seatKeys, holdId);
    }
    await this.#redis.del(this.#metaKey(holdId));
    return { ...hold, status: "RELEASED" };
  }

  async isSeatHeld(eventoId: number, poltrona: number): Promise<boolean> {
    const exists = await this.#redis.exists(this.#seatKey(eventoId, poltrona));
    return exists === 1;
  }

  async getActiveCount(): Promise<number> {
    let cursor = "0";
    let total = 0;
    const pattern = `${this.#prefix}:hold:meta:*`;
    do {
      const [next, keys] = await this.#redis.scan(cursor, "MATCH", pattern, "COUNT", 200);
      cursor = next;
      total += keys.length;
    } while (cursor !== "0");
    return total;
  }
}

interface StoredIdempotentResponse {
  payloadHash: string;
  status: number;
  body: unknown;
}

/**
 * Store de Idempotência com coordenação rápida em Redis (ownerToken único + Lua DEL)
 * e persistência durável opcional em PostgreSQL (`durableFallback`) (P0.3).
 */
export class RedisIdempotencyStore implements IdempotencyBackend {
  readonly #redis: Redis;
  readonly #durableFallback?: IdempotencyBackend;
  readonly #ttlMs: number;
  readonly #lockTtlMs: number;
  readonly #prefix: string;

  constructor(
    redis: Redis,
    options?: {
      ttlMs?: number;
      lockTtlMs?: number;
      prefix?: string;
      durableFallback?: IdempotencyBackend;
    },
  ) {
    this.#redis = redis;
    this.#durableFallback = options?.durableFallback;
    this.#ttlMs = options?.ttlMs ?? 10 * 60 * 1000;
    this.#lockTtlMs = options?.lockTtlMs ?? 30_000;
    this.#prefix = options?.prefix ?? "bilheteria";
  }

  #resKey(key: string): string {
    return `${this.#prefix}:idem:res:${key}`;
  }

  #lockKey(key: string): string {
    return `${this.#prefix}:idem:lock:${key}`;
  }

  async execute<T>(
    key: string,
    payload: unknown,
    operation: () => Promise<{ status: number; body: T }>,
  ): Promise<{ status: number; body: T; replayed: boolean }> {
    const payloadHash = canonicalHash(payload);
    const resKey = this.#resKey(key);
    const lockKey = this.#lockKey(key);

    // 1. Fast-path: cache em Redis
    const cached = await this.#redis.get(resKey);
    if (cached) {
      const parsed = JSON.parse(cached) as StoredIdempotentResponse;
      if (parsed.payloadHash !== payloadHash) {
        throw new IdempotencyConflictErro();
      }
      return { status: parsed.status, body: parsed.body as T, replayed: true };
    }

    // 2. Lock distribuído com ownerToken único (nunca apaga lock de outra requisição)
    const ownerToken = `${randomUUID()}::${payloadHash}`;
    const acquired = await this.#redis.set(lockKey, ownerToken, "PX", this.#lockTtlMs, "NX");
    if (acquired !== "OK") {
      const lockVal = await this.#redis.get(lockKey);
      const lockHash = lockVal?.split("::")[1];
      if (lockHash && lockHash !== payloadHash) {
        throw new IdempotencyConflictErro();
      }
      const deadline = Date.now() + 10_000;
      while (Date.now() < deadline) {
        const done = await this.#redis.get(resKey);
        if (done) {
          const parsed = JSON.parse(done) as StoredIdempotentResponse;
          if (parsed.payloadHash !== payloadHash) {
            throw new IdempotencyConflictErro();
          }
          return { status: parsed.status, body: parsed.body as T, replayed: true };
        }
        await new Promise((r) => setTimeout(r, 25));
      }
      throw new PoltronaOcupadaErro("requisição idempotente ainda em processamento");
    }

    try {
      const result = this.#durableFallback
        ? await this.#durableFallback.execute(key, payload, operation)
        : { ...(await operation()), replayed: false };

      const record: StoredIdempotentResponse = {
        payloadHash,
        status: result.status,
        body: result.body,
      };
      await this.#redis.set(resKey, JSON.stringify(record), "PX", this.#ttlMs);
      return result;
    } finally {
      await this.#redis.eval(RELEASE_IDEM_LOCK_LUA, 1, lockKey, ownerToken);
    }
  }
}
