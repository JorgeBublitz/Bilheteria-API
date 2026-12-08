CREATE TABLE IF NOT EXISTS eventos (
  id INTEGER PRIMARY KEY,
  nome TEXT NOT NULL,
  preco NUMERIC(10, 2) NOT NULL CHECK (preco >= 0),
  capacidade INTEGER NOT NULL CHECK (capacidade > 0)
);

CREATE TABLE IF NOT EXISTS reservas (
  id SERIAL PRIMARY KEY,
  evento_id INTEGER NOT NULL REFERENCES eventos(id),
  total NUMERIC(10, 2) NOT NULL CHECK (total >= 0),
  status TEXT NOT NULL DEFAULT 'PENDING_PAYMENT'
    CHECK (status IN (
      'PENDING_PAYMENT',
      'PAYMENT_UNKNOWN',
      'CONFIRMED',
      'PAYMENT_FAILED',
      'COMPENSATION_PENDING',
      'REFUNDED'
    )),
  payment_key TEXT UNIQUE,
  pending_ingressos JSONB,
  expires_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Fonte única de verdade do inventário de assentos (P0.1 & P0.2):
CREATE TABLE IF NOT EXISTS seat_claims (
  evento_id INTEGER NOT NULL REFERENCES eventos(id),
  poltrona INTEGER NOT NULL CHECK (poltrona > 0),
  status TEXT NOT NULL CHECK (status IN ('HELD', 'PENDING_PAYMENT', 'SOLD')),
  hold_id TEXT,
  reserva_id INTEGER REFERENCES reservas(id) ON DELETE SET NULL,
  hold_payload JSONB,
  expires_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (evento_id, poltrona)
);

CREATE INDEX IF NOT EXISTS idx_seat_claims_hold_id ON seat_claims (hold_id) WHERE hold_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_seat_claims_expires ON seat_claims (expires_at) WHERE status = 'HELD';

CREATE TABLE IF NOT EXISTS reserva_ingressos (
  id SERIAL PRIMARY KEY,
  reserva_id INTEGER NOT NULL REFERENCES reservas(id) ON DELETE CASCADE,
  evento_id INTEGER NOT NULL REFERENCES eventos(id),
  poltrona INTEGER NOT NULL CHECK (poltrona > 0),
  nome TEXT NOT NULL,
  tipo TEXT NOT NULL CHECK (tipo IN ('inteira', 'meia')),
  valor NUMERIC(10, 2) NOT NULL CHECK (valor >= 0),
  UNIQUE (evento_id, poltrona)
);

-- Persistência durável de idempotência com lease para recuperar PROCESSING abandonado
CREATE TABLE IF NOT EXISTS idempotency_records (
  scope TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  payload_hash TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('PROCESSING', 'COMPLETED', 'FAILED')),
  locked_by TEXT,
  locked_until TIMESTAMPTZ,
  response_status INTEGER,
  response_body JSONB,
  expires_at TIMESTAMPTZ NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (scope, idempotency_key)
);

-- Transactional Outbox com lease (locked_by / locked_until) para reclaim após crash
CREATE TABLE IF NOT EXISTS outbox_events (
  id TEXT PRIMARY KEY,
  type TEXT NOT NULL,
  payload JSONB NOT NULL,
  status TEXT NOT NULL DEFAULT 'PENDING'
    CHECK (status IN ('PENDING', 'PROCESSING', 'PROCESSED', 'DEAD_LETTER')),
  attempts INTEGER NOT NULL DEFAULT 0,
  max_retries INTEGER NOT NULL DEFAULT 3,
  last_error TEXT,
  locked_by TEXT,
  locked_until TIMESTAMPTZ,
  next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  processed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_claimable
  ON outbox_events (status, next_attempt_at, locked_until, created_at)
  WHERE status IN ('PENDING', 'PROCESSING');

-- Inbox idempotente para consumidores at-least-once
CREATE TABLE IF NOT EXISTS inbox_events (
  event_id TEXT PRIMARY KEY,
  consumer TEXT NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
