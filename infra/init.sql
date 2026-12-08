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
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Invariante de integridade no banco: impede overselling mesmo sob N réplicas concorrentes.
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

CREATE TABLE IF NOT EXISTS outbox_events (
  id TEXT PRIMARY KEY,
  type TEXT NOT NULL,
  payload JSONB NOT NULL,
  status TEXT NOT NULL DEFAULT 'PENDING'
    CHECK (status IN ('PENDING', 'PROCESSING', 'PROCESSED', 'DEAD_LETTER')),
  attempts INTEGER NOT NULL DEFAULT 0,
  max_retries INTEGER NOT NULL DEFAULT 3,
  last_error TEXT,
  next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  processed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending
  ON outbox_events (status, next_attempt_at, created_at)
  WHERE status = 'PENDING';
