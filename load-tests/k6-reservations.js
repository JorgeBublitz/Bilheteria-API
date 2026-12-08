// Script de teste de carga k6 para a Bilheteria API (Distributed Ticketing Engine)
// Execução: k6 run load-tests/k6-reservations.js
import http from "k6/http";
import { check, sleep } from "k6";
import { Counter } from "k6/metrics";

const confirmed = new Counter("reservations_confirmed");
const conflicts = new Counter("reservations_conflicts");

export const options = {
  scenarios: {
    flash_sale_burst: {
      executor: "shared-iterations",
      vus: 100,
      iterations: 200,
      maxDuration: "30s",
    },
  },
  thresholds: {
    http_req_duration: ["p(95)<250"],
  },
};

const BASE_URL = __ENV.BASE_URL || "http://localhost:3000";

export default function () {
  const seatNumber = (__ITER % 10) + 1;
  const payload = JSON.stringify({
    eventoId: 1,
    ingressos: [
      {
        nome: `User-${__VU}`,
        poltrona: seatNumber,
        idade: 22,
        estudante: true,
        pcd: false,
      },
    ],
  });

  const res = http.post(`${BASE_URL}/reservas`, payload, {
    headers: {
      "Content-Type": "application/json",
      "Idempotency-Key": `k6-vu-${__VU}-iter-${__ITER}`,
    },
  });

  if (res.status === 201) confirmed.add(1);
  if (res.status === 409) conflicts.add(1);

  check(res, {
    "status valido (201, 409 ou 502)": (r) =>
      r.status === 201 || r.status === 409 || r.status === 502,
    "possui X-Request-Id": (r) => Boolean(r.headers["X-Request-Id"]),
  });

  sleep(0.02);
}
