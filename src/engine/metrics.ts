const LATENCY_BUCKETS_MS = [5, 10, 25, 50, 100, 250, 500, 1000] as const;

/**
 * Registro de métricas compatível com Prometheus Text Exposition Format (0.0.4).
 * Inclui histogramas de latência HTTP (buckets para p95/p99), contadores de domínio e gauges.
 */
export class MetricsRegistry {
  readonly #httpRequests = new Map<string, number>();
  readonly #bucketCounts = new Array<number>(LATENCY_BUCKETS_MS.length).fill(0);
  #httpDurationSumMs = 0;
  #httpDurationCount = 0;
  #reservationsConfirmed = 0;
  #reservationsFailed = 0;
  #idempotencyReplays = 0;

  recordHttp(method: string, route: string, status: number, durationMs: number): void {
    const key = `${method}|${route}|${status}`;
    this.#httpRequests.set(key, (this.#httpRequests.get(key) ?? 0) + 1);
    this.#httpDurationSumMs += durationMs;
    this.#httpDurationCount++;
    for (let i = 0; i < LATENCY_BUCKETS_MS.length; i++) {
      if (durationMs <= LATENCY_BUCKETS_MS[i]) {
        this.#bucketCounts[i]++;
      }
    }
  }

  incReservationConfirmed(): void {
    this.#reservationsConfirmed++;
  }

  incReservationFailed(): void {
    this.#reservationsFailed++;
  }

  incIdempotencyReplay(): void {
    this.#idempotencyReplays++;
  }

  renderPrometheus(gauges: {
    activeHolds: number;
    outboxPending: number;
    outboxProcessed: number;
    dlqSize: number;
  }): string {
    const lines: string[] = [
      "# HELP bilheteria_http_requests_total Total de requisições HTTP por método, rota e status",
      "# TYPE bilheteria_http_requests_total counter",
    ];

    for (const [key, value] of this.#httpRequests.entries()) {
      const [method, route, status] = key.split("|");
      lines.push(
        `bilheteria_http_requests_total{method="${method}",route="${route}",status="${status}"} ${value}`,
      );
    }

    lines.push(
      "# HELP bilheteria_http_request_duration_ms Histograma de latência HTTP em ms (para p95/p99)",
      "# TYPE bilheteria_http_request_duration_ms histogram",
    );
    for (let i = 0; i < LATENCY_BUCKETS_MS.length; i++) {
      lines.push(
        `bilheteria_http_request_duration_ms_bucket{le="${LATENCY_BUCKETS_MS[i]}"} ${this.#bucketCounts[i]}`,
      );
    }
    lines.push(
      `bilheteria_http_request_duration_ms_bucket{le="+Inf"} ${this.#httpDurationCount}`,
      `bilheteria_http_request_duration_ms_sum ${this.#httpDurationSumMs.toFixed(2)}`,
      `bilheteria_http_request_duration_ms_count ${this.#httpDurationCount}`,
      "# HELP bilheteria_reservations_confirmed_total Total de reservas confirmadas",
      "# TYPE bilheteria_reservations_confirmed_total counter",
      `bilheteria_reservations_confirmed_total ${this.#reservationsConfirmed}`,
      "# HELP bilheteria_reservations_failed_total Total de reservas falhas",
      "# TYPE bilheteria_reservations_failed_total counter",
      `bilheteria_reservations_failed_total ${this.#reservationsFailed}`,
      "# HELP bilheteria_idempotency_replays_total Replays atendidos por Idempotency-Key",
      "# TYPE bilheteria_idempotency_replays_total counter",
      `bilheteria_idempotency_replays_total ${this.#idempotencyReplays}`,
      "# HELP bilheteria_active_holds Reservas temporárias (holds) ativas no momento",
      "# TYPE bilheteria_active_holds gauge",
      `bilheteria_active_holds ${gauges.activeHolds}`,
      "# HELP bilheteria_outbox_pending Eventos pendentes no Transactional Outbox",
      "# TYPE bilheteria_outbox_pending gauge",
      `bilheteria_outbox_pending ${gauges.outboxPending}`,
      "# HELP bilheteria_outbox_processed_total Eventos processados pelo worker assíncrono",
      "# TYPE bilheteria_outbox_processed_total counter",
      `bilheteria_outbox_processed_total ${gauges.outboxProcessed}`,
      "# HELP bilheteria_dlq_size Eventos atualmente na Dead Letter Queue (DLQ)",
      "# TYPE bilheteria_dlq_size gauge",
      `bilheteria_dlq_size ${gauges.dlqSize}`,
    );

    return `${lines.join("\n")}\n`;
  }
}
