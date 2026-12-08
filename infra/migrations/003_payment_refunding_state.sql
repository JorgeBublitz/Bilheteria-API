-- Migration 003: Adiciona estado intermediário REFUNDING para estorno atômico sem corrida

ALTER TABLE payment_transactions
  DROP CONSTRAINT IF EXISTS payment_transactions_status_check;

ALTER TABLE payment_transactions
  ADD CONSTRAINT payment_transactions_status_check
  CHECK (status IN ('APPROVED', 'DECLINED', 'PENDING', 'REFUNDING', 'REFUNDED'));
