<div align="center">

# Bilheteria API

**API REST de venda e reserva de ingressos em TypeScript + Express 5 com modelagem multiparadigma, cálculo funcional de tarifas, concorrência segura e rollback automático de pagamento.**

[![CI](https://github.com/JorgeBublitz/bilheteria-api/actions/workflows/ci.yml/badge.svg)](https://github.com/JorgeBublitz/bilheteria-api/actions/workflows/ci.yml)
[![TypeScript](https://img.shields.io/badge/TypeScript-7.0-3178C6?style=flat-square&logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![Node.js](https://img.shields.io/badge/Node.js-22-339933?style=flat-square&logo=node.js&logoColor=white)](https://nodejs.org/)
[![Express](https://img.shields.io/badge/Express-5.3-000000?style=flat-square&logo=express&logoColor=white)](https://expressjs.com/)
[![Docker](https://img.shields.io/badge/Docker-Node_22_Alpine-2496ED?style=flat-square&logo=docker&logoColor=white)](https://www.docker.com/)

[Visão Geral](#visão-geral) · [Funcionalidades](#funcionalidades) · [Arquitetura](#arquitetura) · [Endpoints](#principais-endpoints) · [Segurança](#segurança--qualidade) · [Como Rodar](#como-rodar)

</div>

---

## Visão Geral

A **Bilheteria API** é um serviço HTTP em TypeScript (ESM) e Express 5 que implementa a listagem de eventos e a reserva concorrente de poltronas com cobrança assíncrona. O projeto aplica conceitos de múltiplos paradigmas — orientação a objetos no domínio (`Evento`, `Bilheteria`, hierarquia de `ErroDeNegocio`), funções puras e currying no cálculo de preços (`preco.ts` e `regras.ts`) e programação assíncrona com controle de timeout (`Promise.race`) e compensação automática em falhas de pagamento.

## Funcionalidades

- **Catálogo de Eventos em Memória:** exposição de eventos com preço base, capacidade total e contagem em tempo real de poltronas disponíveis (pré-carregado com *Show de Rock*, *Peça de Teatro* e *Stand-up Comedy* no `main.ts`).
- **Reserva Atômica de Poltronas:** bloqueio síncrono das poltronas solicitadas antes da chamada assíncrona de pagamento, impedindo dupla venda sob alta concorrência (`409 Conflict`).
- **Cálculo Funcional de Ingressos:** aplicação de regra de meia-entrada (estudante, PCD ou idade `>= 60` anos), arredondamento em centavos e acréscimo de taxa de serviço de `10%` via funções puras e currying.
- **Timeout e Rollback de Pagamento:** cobrança executada com tempo limite (`500 ms` no `main.ts`); em caso de recusa da operadora ou timeout, as poltronas são liberadas automaticamente e a API responde `502 Bad Gateway`.
- **Benchmark de Concorrência:** script `npm run bench` que dispara centenas de requisições simultâneas para validar throughput e ausência de overselling.

## Arquitetura

```mermaid
flowchart LR
    Client["Cliente HTTP / Bench"] --> Server["Express 5\n(servidor.ts)"]
    Server --> Service["Bilheteria\n(bilheteria.ts)"]
    Service --> Domain["Domínio OO\n(Evento · ErroDeNegocio)"]
    Service --> Pricing["Cálculo Funcional\n(preco.ts · regras.ts)"]
    Service --> Payment["Operadora Assíncrona\n(pagamento.ts + timeout)"]
```

```text
bilheteria-api/
├── .github/workflows/ci.yml      # Pipeline CI (Node 22, typecheck, test)
├── src/
│   ├── main.ts                   # Bootstrap com 3 eventos, operadora simulada e porta 3000
│   ├── servidor.ts               # Camada HTTP Express 5 e tratamento centralizado de erros
│   ├── bilheteria.ts             # Orquestração da reserva, timeout (Promise.race) e rollback
│   ├── dominio.ts                # Classe Evento (estado privado #vendidas) e erros de negócio
│   ├── preco.ts                  # Funções puras: valorDoIngresso, aplicarTaxa, montarIngressos, calcularTotal
│   ├── regras.ts                 # Regra de meia-entrada (estudante, PCD ou idade >= 60)
│   ├── pagamento.ts              # Operadora de pagamento simulada (latência e taxa de falha configuráveis)
│   ├── tipos.ts                  # Contratos TypeScript (Pedido, Ingresso, Comprovante, EventoInfo)
│   └── bench.ts                  # Teste de carga concorrente
├── testes/
│   ├── executar.ts               # Runner de testes automatizados
│   └── projeto.ts                # Suíte de testes funcionais, de concorrência e regras de negócio
└── Dockerfile                    # Container Node 22 Alpine (porta 3000)
```

## Principais Endpoints

| Método | Rota | Status de Sucesso | Descrição |
| :--- | :--- | :---: | :--- |
| `GET` | `/eventos` | `200 OK` | Lista todos os eventos com `id`, `nome`, `preco`, `capacidade` e `disponivel` |
| `POST` | `/reservas` | `201 Created` | Reserva poltronas, calcula meia-entrada + taxa de 10%, processa pagamento e retorna o comprovante (`reservaId`, `eventoId`, `ingressos`, `total`) |

## Segurança & Qualidade

- **Encapsulamento Forte de Estado:** campos privados nativos (`#vendidas`, `#eventos`, `#pagar`, `#limitePagamentoMs`, `#proximoReservaId`) protegem invariantes contra mutação externa.
- **Validação Estrita de Domínio:** rejeição de pedidos sem ingressos, poltronas duplicadas no mesmo pedido, poltronas fora da faixa `1..capacidade` ou não inteiras (`400`), evento inexistente (`404`), poltrona já ocupada (`409`) e JSON malformado (`400`).
- **Resiliência a Falhas de Pagamento:** `Promise.race` com limpeza de timer (`clearTimeout` no `finally`) e liberação garantida das poltronas (`evento.liberar`) se o pagamento falhar ou exceder o limite (`502`).
- **Testes Automatizados, Benchmark e CI:** suíte de testes (`npm test`), verificação de tipos (`npm run typecheck`), benchmark de concorrência (`npm run bench`) e CI no GitHub Actions com Node 22.

## Como Rodar

### Com Docker

```bash
docker build -t bilheteria-api .
docker run --rm -p 3000:3000 bilheteria-api
```

### Execução Local

```bash
npm install
npm start
```

A API ficará disponível em `http://localhost:3000`.

### Scripts úteis

| Comando | Descrição |
| :--- | :--- |
| `npm start` | Inicia o servidor HTTP na porta `3000` (`tsx src/main.ts`) |
| `npm test` | Executa a suíte de testes (`tsx testes/executar.ts testes/projeto.ts src --legivel`) |
| `npm run typecheck` | Verifica tipos TypeScript (`tsc --noEmit`) |
| `npm run bench` | Executa teste de carga concorrente (ex.: `npm run bench -- 500 2`) |

---

Desenvolvido por Jorge Bublitz
