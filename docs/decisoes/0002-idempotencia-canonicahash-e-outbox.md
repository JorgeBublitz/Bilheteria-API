# ADR 0002 — Idempotência com Canonical JSON SHA-256 e Transactional Outbox + DLQ

- **Status:** Aceita
- **Contexto:** Em picos de compra (*flash sales*), retentativas de rede e múltiplos cliques disparam requisições simultâneas com a mesma `Idempotency-Key`. Além disso, confirmar uma reserva e publicar o evento no RabbitMQ em duas operações separadas pode perder eventos se o processo cair entre o commit do banco e o `publish`.
- **Decisão:**
  - **Idempotência concorrente (`src/engine/idempotency.ts` e `src/infra/redis_stores.ts`):** deduplicar requisições já concluídas e também requisições **em voo (`#inFlight` / `SET NX PX`)**, comparando o payload por **Canonical JSON SHA-256** (`src/engine/canonical_hash.ts`, insensível à ordem das chaves) e retornando `409 Conflict` (`IdempotencyConflictErro`) se a mesma chave for reutilizada com corpo diferente.
  - **Anti-overselling + Outbox atômico (`infra/init.sql`, `src/infra/postgres_store.ts`):** usar constraint `UNIQUE (evento_id, poltrona)` em `reserva_ingressos` e gravar `outbox_events` na **mesma transação SQL** da reserva, com worker assíncrono, backoff exponencial e encaminhamento para DLQ (`bilheteria.reservas.dlq`) reprocessável via `POST /ops/dlq/:eventId/reprocess`.
- **Consequências:**
  - 50 requisições paralelas com a mesma chave geram apenas 1 cobrança e 49 replays (`X-Idempotent-Replay: true`).
  - Falhas transitórias de broker não perdem eventos confirmados e não exigem 2PC distribuído.
