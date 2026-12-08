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
 * - charge() recebe paymentKey estável derivada da reserva e valor em centavos inteiros.
 * - getStatus() permite reconciliar timeouts sem presumir falha.
 * - refund() executa compensação idempotente caso uma cobrança ocorra após expiração.
 */
export interface IdempotentPaymentGateway {
  charge(paymentKey: string, amountCents: number): Promise<void>;
  getStatus(paymentKey: string): Promise<GatewayPaymentStatus>;
  refund(paymentKey: string): Promise<void>;
}

/**
 * Adapter de retrocompatibilidade para a função simples `Pagamento` (testes legados).
 */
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
