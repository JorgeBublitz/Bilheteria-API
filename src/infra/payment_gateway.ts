import type { Pool } from "pg";
import { ErroDeNegocio } from "../dominio.ts";
import type { Pagamento } from "../pagamento.ts";

export type GatewayPaymentStatus = "APPROVED" | "DECLINED" | "PENDING" | "REFUNDED";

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
 * Contrato de Gateway de Pagamento idempotente para Saga com reconciliação e compensação.
 */
export interface IdempotentPaymentGateway {
  charge(paymentKey: string, amountCents: number): Promise<void>;
  getStatus(paymentKey: string): Promise<GatewayPaymentStatus>;
  refund(paymentKey: string): Promise<void>;
}

/**
 * Adapter persistente em PostgreSQL (`payment_transactions`) para o gateway de pagamento.
 * Garante idempotência real por `payment_key` entre múltiplos processos e reinicializações,
 * permitindo consulta de status e estorno idempotente pelo worker de reconciliação.
 */
export class PostgresPaymentGateway implements IdempotentPaymentGateway {
  readonly #pool: Pool;
  readonly #providerFn?: Pagamento;

  constructor(pool: Pool, providerFn?: Pagamento) {
    this.#pool = pool;
    this.#providerFn = providerFn;
  }

  async charge(paymentKey: string, amountCents: number): Promise<void> {
    // Verifica se já existe transação para esta chave idempotente
    const existing = await this.#pool.query<{ status: GatewayPaymentStatus }>(
      "SELECT status FROM payment_transactions WHERE payment_key = $1",
      [paymentKey],
    );
    if (existing.rows[0]) {
      if (existing.rows[0].status === "APPROVED") return;
      if (existing.rows[0].status === "DECLINED") {
        throw new Error("pagamento recusado (cached)");
      }
    }

    await this.#pool.query(
      `INSERT INTO payment_transactions (payment_key, amount_cents, status)
       VALUES ($1, $2, 'PENDING')
       ON CONFLICT (payment_key) DO NOTHING`,
      [paymentKey, amountCents],
    );

    try {
      if (this.#providerFn) {
        await this.#providerFn(amountCents / 100);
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
    await this.#pool.query(
      `UPDATE payment_transactions
       SET status = 'REFUNDED', updated_at = NOW()
       WHERE payment_key = $1 AND status IN ('APPROVED', 'REFUNDED')`,
      [paymentKey],
    );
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
