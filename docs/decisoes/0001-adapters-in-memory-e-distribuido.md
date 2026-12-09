# ADR 0001 — Adapters intercambiáveis (`in-memory` vs `distributed`)

- **Status:** Aceita
- **Contexto:** Um motor de reservas distribuído precisa validar concorrência real em PostgreSQL 17, Redis 7 e RabbitMQ 3, mas acoplar todo o domínio diretamente aos clientes de infraestrutura torna os testes unitários lentos e inviabiliza rodar a API rapidamente sem Docker.
- **Decisão:** Definir contratos explícitos em `src/engine/contracts.ts` (`BilheteriaBackend`, `IdempotencyBackend`, `SeatHoldBackend`, `OutboxBackend`) e selecionar o modo em `GET /health` conforme `DATABASE_URL` + `REDIS_URL`:
  - **`mode: "distributed"`:** `PostgresBilheteriaStore` (`src/infra/postgres_store.ts`), `Redis` com script Lua atômico (`src/infra/redis_stores.ts`) e worker RabbitMQ dedicado (`src/worker.ts`) com `SELECT ... FOR UPDATE SKIP LOCKED`.
  - **`mode: "in-memory"`:** implementações em memória (`IdempotencyStore`, `SeatHoldManager`, `TransactionalOutbox`) com as mesmas semânticas de conflito e rollback.
- **Alternativas descartadas:**
  - *Mocks ad-hoc apenas em testes:* criaria divergência entre o código testado e o código executado em produção.
- **Consequências:**
  - `npm test` (16 testes) e `npm run test:distributed` (5 cenários) rodam em segundos localmente, enquanto `npm run test:integration` (7 cenários no CI) valida PostgreSQL 17, Redis 7 e RabbitMQ 3 reais.
