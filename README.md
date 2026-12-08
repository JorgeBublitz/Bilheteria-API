<div align="center">

<h1>🎟️ Bilheteria-API — Distributed Ticketing Engine</h1>

<p>
  <strong>Motor de reserva concorrente de ingressos em TypeScript &amp; Express 5 com Idempotência, Seat Hold com TTL, Transactional Outbox, Retry/Backoff + DLQ, Métricas Prometheus e teste de carga k6</strong>
</p>

<p>
  <img src="https://img.shields.io/badge/TypeScript-3178C6?style=flat-square&logo=typescript&logoColor=white" />
  <img src="https://img.shields.io/badge/Node.js%2022-339933?style=flat-square&logo=node.js&logoColor=white" />
  <img src="https://img.shields.io/badge/Express%205-000000?style=flat-square&logo=express&logoColor=white" />
  <img src="https://img.shields.io/badge/Prometheus-E6522C?style=flat-square&logo=prometheus&logoColor=white" />
  <img src="https://img.shields.io/badge/Docker%20Compose-2496ED?style=flat-square&logo=docker&logoColor=white" />
  <img src="https://img.shields.io/badge/k6%20Load%20Test-7D64FF?style=flat-square&logo=k6&logoColor=white" />
  <a href="https://github.com/JorgeBublitz/Bilheteria-API/actions/workflows/ci.yml"><img src="https://github.com/JorgeBublitz/Bilheteria-API/actions/workflows/ci.yml/badge.svg" /></a>
</p>

<p>
  <a href="#visão-geral">Visão Geral</a> ·
  <a href="#arquitetura-distribuída">Arquitetura</a> ·
  <a href="#principais-endpoints">Endpoints</a> ·
  <a href="#padrões-de-engenharia">Engenharia</a> ·
  <a href="#como-rodar">Como Rodar</a> ·
  <a href="#testes-e-carga-k6">Testes &amp; k6</a>
</p>

</div>

---

## Visão Geral

A **Bilheteria-API** evoluiu de uma API de reserva concorrente para um **Distributed Ticketing Engine** projetado para resolver os problemas reais de vendas de ingressos em alta concorrência (*flash sales*): **zero overselling**, **zero cobranças duplicadas**, **expiração automática de reservas temporárias**, **processamento assíncrono resiliente com DLQ** e **observabilidade pronta para Prometheus & Grafana**.

---

## Arquitetura Distribuída

```mermaid
flowchart LR
  Client["Clientes / k6 (200+ VUs)"] --> API["Express 5 API + X-Request-Id + Security Headers"]
  API --> Idem["IdempotencyStore (SHA-256 + In-Flight Dedup)"]
  API --> Hold["SeatHoldManager (Lock Atômico + TTL Sweeper)"]
  API --> Domain["Bilheteria & Evento (#vendidas + Timeout 500ms + Rollback)"]
  Domain --> Outbox["TransactionalOutbox (PENDING -> PROCESSED / DLQ)"]
  Outbox --> Worker["Async Worker (Retry + Exponential Backoff)"]
  Worker -->|Falha Persistente| DLQ["Dead Letter Queue (/ops/dlq/:id/reprocess)"]
  API --> Metrics["Prometheus /metrics -> Grafana"]
```

### Infraestrutura no `docker-compose.yml`
O stack completo sobe com um único comando (`docker compose up -d`):
- **`api`** (`:3000`) — Bilheteria API (Node 22 + TypeScript)
- **`postgres`** (`:5432`) — PostgreSQL 17
- **`redis`** (`:6379`) — Redis 7
- **`rabbitmq`** (`:5672` / UI `:15672`) — RabbitMQ 3 Management
- **`prometheus`** (`:9090`) — Scrape automático de `GET /metrics` a cada 5s
- **`grafana`** (`:3001`) — Painéis de observabilidade *(credenciais exclusivas de desenvolvimento local no `docker-compose.yml`)*

---

## Principais Endpoints

| Método | Rota | Descrição |
| :---: | :--- | :--- |
| `GET` | `/eventos` | Lista eventos com poltronas disponíveis e vendidas |
| `POST` | `/reservas` | Reserva direta com validação de meia-entrada, taxa de 10%, timeout `500ms` com rollback (`502`) e suporte a `Idempotency-Key` |
| `POST` | `/holds` | Cria reserva temporária (Seat Hold) com TTL e bloqueio atômico de poltronas (`409` em conflito) |
| `POST` | `/holds/:holdId/confirm` | Confirma hold ativo de forma idempotente, cobra e grava evento `RESERVA_CONFIRMADA` no Outbox |
| `DELETE` | `/holds/:holdId` | Libera hold manualmente devolvendo as poltronas ao estoque |
| `GET` | `/ops/outbox` | Inspeciona filas `pending`, `processed` e `dlq` |
| `POST` | `/ops/dlq/:eventId/reprocess` | Reenfileira e reprocessa evento da Dead Letter Queue |
| `GET` | `/health` | Healthcheck com uptime, holds ativos e contadores do Outbox/DLQ |
| `GET` | `/metrics` | Exposição no formato **Prometheus Text Exposition (`0.0.4`)** |

---

## Padrões de Engenharia

- **Idempotência Concorrente (`src/engine/idempotency.ts`):** deduplicação inclusive para requisições **em voo (`in-flight`)** com a mesma `Idempotency-Key` (50 requisições paralelas geram **1 cobrança** + 49 replays com `X-Idempotent-Replay: true`) e retorno `409 Conflict` se a chave for reutilizada com payload divergente (SHA-256).
- **Seat Hold com TTL (`src/engine/seat_hold.ts`):** trava poltronas temporariamente durante o checkout; holds expirados são varridos automaticamente devolvendo o estoque sem vazamento.
- **Transactional Outbox + Retry/Backoff + DLQ (`src/engine/outbox_queue.ts`):** garante emissão assíncrona com retentativas exponenciais e encaminhamento para Dead Letter Queue com reprocessamento operacional.
- **Segurança & Observabilidade (`src/engine/metrics.ts`):** `X-Request-Id`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Cache-Control: no-store`, limite JSON de `100kb` e métricas Prometheus.

---

## Como Rodar

### Localmente
```bash
npm ci
npm run start
```

### Stack Completa (Docker Compose)
```bash
docker compose up -d
# API: http://localhost:3000/health
# Métricas Prometheus: http://localhost:3000/metrics
# Prometheus UI: http://localhost:9090
# Grafana: http://localhost:3001
# RabbitMQ UI: http://localhost:15672
```

---

## Testes e Carga (k6)

```bash
npm run typecheck         # Checagem estrita TypeScript
npm test                  # Suíte de domínio, concorrência e rollback (200 reqs)
npm run test:distributed  # Suíte distribuída: Idempotência 50x, Hold TTL, Outbox, DLQ e Prometheus
npm run bench             # Benchmark de concorrência local
k6 run load-tests/k6-reservations.js  # Teste de carga flash-sale (100 VUs / 200 iterações)
```

---

<div align="center">
  Desenvolvido por <a href="https://github.com/JorgeBublitz"><strong>Jorge Bublitz</strong></a>
</div>
