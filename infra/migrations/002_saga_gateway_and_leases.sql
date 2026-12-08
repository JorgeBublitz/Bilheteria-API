-- Migration 002: Gateway idempotente persistente + leases de reconciliação na tabela reservas

ALTER TABLE reservas
  ADD COLUMN IF NOT EXISTS reconcile_locked_by TEXT,
  ADD COLUMN IF NOT EXISTS reconcile_locked_until TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_reservas_reconcile
  ON reservas (status, updated_at, reconcile_locked_until)
  WHERE status IN ('PENDING_PAYMENT', 'PAYMENT_UNKNOWN', 'COMPENSATION_PENDING');

-- Ledger persistente do gateway idempotente (sobrevive a restarts e múltiplos processos)
CREATE TABLE IF NOT EXISTS payment_transactions (
  payment_key TEXT PRIMARY KEY,
  amount_cents INTEGER NOT NULL CHECK (amount_cents >= 0),
  status TEXT NOT NULL CHECK (status IN ('APPROVED', 'DECLINED', 'PENDING', 'REFUNDED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
