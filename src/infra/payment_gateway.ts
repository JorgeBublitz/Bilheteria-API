import type { Pool } from "pg";
import { ErroDeNegocio } from "../dominio.ts";
import type { Pagamento } from "../pagamento.ts";

export type GatewayPaymentStatus =
  | "APPROVED"
  | "DECLINED"
  | "PENDING"
  | "REFUNDING"
  | "REFUNDED";

export class PagamentoIncertoErro extends ErroDeNegocio {
  readonly paymentKey: string;
  readonly reservaId: number;

  constructor(reservaId: number, paymentKey: string) {
    super(
      `pagamento em estado incerto (timeout); reconciliação pendente para reserva ${reservaId}`,
      504,
    );
    this.reservaId = reservaId;
    this.paymentKey = paymentKey;
  }
}

export class PaymentTimeoutInternalError extends Error {
  constructor() {
    super("gateway timeout");
    this.name = "PaymentTimeoutInternalError";
  }
}

/**
 * Contrato de provedor externo de pagamento que recebe `paymentKey` idempotente
 * tanto na cobrança quanto no estorno real (`refund`).
 */
export interface ExternalPaymentProvider {
  charge(paymentKey: string, amountCents: number): Promise<void>;
  refund(paymentKey: string): Promise<void>;
}

/**
 * Contrato de Gateway de Pagamento idempotente para Saga com reconciliação e compensação.
 */
export interface IdempotentPaymentGateway {
  charge(paymentKey: string, amountCents: number): Promise<void>;
  getStatus(paymentKey: string): Promise<GatewayPaymentStatus>;
  refund(paymentKey: string): Promise<void>;
}

/**
 * Adapter persistente em PostgreSQL (`payment_transactions`) seguro contra concorrência:
 * - `INSERT ... ON CONFLICT (payment_key) DO NOTHING` decide atomicamente o único caller
 *   autorizado a chamar `provider.charge(paymentKey, amountCents)` (zero dupla cobrança).
 * - Callers concorrentes com a mesma `paymentKey` aguardam o resultado persistido.
 * - `refund(paymentKey)` faz claim atômico `APPROVED -> REFUNDING` antes de acionar
 *   `provider.refund(paymentKey)` (estorno real exatamente-uma-vez).
 */
export class PostgresPaymentGateway implements IdempotentPaymentGateway {
  readonly #pool: Pool;
  readonly #provider?: ExternalPaymentProvider;

  constructor(pool: Pool, providerOrLegacyFn?: ExternalPaymentProvider | Pagamento) {
    this.#pool = pool;
    if (typeof providerOrLegacyFn === "function") {
      this.#provider = {
        charge: async (_key, amountCents) => providerOrLegacyFn(amountCents / 100),
        refund: async () => Promise.resolve(),
      };
    } else {
      this.#provider = providerOrLegacyFn;
    }
  }

  async charge(paymentKey: string, amountCents: number): Promise<void> {
    // 1. Claim atômico por PK (payment_key): apenas 1 caller obtém rowCount === 1
    const inserted = await this.#pool.query(
      `INSERT INTO payment_transactions (payment_key, amount_cents, status)
       VALUES ($1, $2, 'PENDING')
       ON CONFLICT (payment_key) DO NOTHING`,
      [paymentKey, amountCents],
    );

    if ((inserted.rowCount ?? 0) === 0) {
      // Outro caller já reivindicou ou finalizou esta paymentKey -> aguarda convergência
      const deadline = Date.now() + 10_000;
      while (Date.now() < deadline) {
        const { rows } = await this.#pool.query<{ status: GatewayPaymentStatus }>(
          "SELECT status FROM payment_transactions WHERE payment_key = $1",
          [paymentKey],
        );
        const st = rows[0]?.status;
        if (st === "APPROVED" || st === "REFUNDED") return;
        if (st === "DECLINED") {
          throw new Error("pagamento recusado (cached)");
        }
        await new Promise((r) => setTimeout(r, 20));
      }
      throw new PaymentTimeoutInternalError();
    }

    // 2. Somente o vencedor do INSERT aciona o provedor externo (enviando paymentKey idempotente)
    try {
      if (this.#provider) {
        await this.#provider.charge(paymentKey, amountCents);
      }
      await this.#pool.query(
        "UPDATE payment_transactions SET status = 'APPROVED', updated_at = NOW() WHERE payment_key = $1",
        [paymentKey],
      );
    } catch (err) {
      await this.#pool.query(
        "UPDATE payment_transactions SET status = 'DECLINED', updated_at = NOW() WHERE payment_key = $1",
        [paymentKey],
      );
      throw err;
    }
  }

  async getStatus(paymentKey: string): Promise<GatewayPaymentStatus> {
    const { rows } = await this.#pool.query<{ status: GatewayPaymentStatus }>(
      "SELECT status FROM payment_transactions WHERE payment_key = $1",
      [paymentKey],
    );
    return rows[0]?.status ?? "DECLINED";
  }

  async refund(paymentKey: string): Promise<void> {
    // Claim atômico APPROVED -> REFUNDING garante que provider.refund() só rode 1 vez mesmo sob concorrência
    const claimed = await this.#pool.query(
      `UPDATE payment_transactions
       SET status = 'REFUNDING', updated_at = NOW()
       WHERE payment_key = $1 AND status = 'APPROVED'`,
      [paymentKey],
    );

    if ((claimed.rowCount ?? 0) === 0) {
      // Já estornado ou em andamento por outro worker -> aguarda se REFUNDING
      const deadline = Date.now() + 10_000;
      while (Date.now() < deadline) {
        const st = await this.getStatus(paymentKey);
        if (st !== "REFUNDING") return;
        await new Promise((r) => setTimeout(r, 20));
      }
      return;
    }

    try {
      if (this.#provider) {
        await this.#provider.refund(paymentKey);
      }
      await this.#pool.query(
        "UPDATE payment_transactions SET status = 'REFUNDED', updated_at = NOW() WHERE payment_key = $1",
        [paymentKey],
      );
    } catch (err) {
      // Reverte para APPROVED para permitir retry seguro pelo worker de reconciliação
      await this.#pool.query(
        "UPDATE payment_transactions SET status = 'APPROVED', updated_at = NOW() WHERE payment_key = $1 AND status = 'REFUNDING'",
        [paymentKey],
      );
      throw err;
    }
  }
}

export function adaptLegacyPagamento(pagar: Pagamento): IdempotentPaymentGateway {
  const statusMap = new Map<string, GatewayPaymentStatus>();
  return {
    async charge(paymentKey: string, amountCents: number): Promise<void> {
      try {
        await pagar(amountCents / 100);
        statusMap.set(paymentKey, "APPROVED");
      } catch (err) {
        statusMap.set(paymentKey, "DECLINED");
        throw err;
      }
    },
    async getStatus(paymentKey: string): Promise<GatewayPaymentStatus> {
      return statusMap.get(paymentKey) ?? "DECLINED";
    },
    async refund(paymentKey: string): Promise<void> {
      statusMap.set(paymentKey, "REFUNDED");
    },
  };
}
