import http from 'k6/http';
import { check } from 'k6';

export const options = {
  discardResponseBodies: true,
  scenarios: {
    order_ingress: {
      executor: 'constant-arrival-rate',
      duration: '60s',
      rate: 10000,
      timeUnit: '1s',
      preAllocatedVUs: 200,
      maxVUs: 2000,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.001'],
    http_req_duration: ['p(95)<20', 'p(99)<50'],
  },
};

function body(i) {
  return JSON.stringify({
    client_batch_id: `b-${__VU}-${i}`,
    commands: [{
      kind: 'submit',
      account_id: (__VU % 1000) + 1,
      order_id: (__ITER * 100000) + i,
      symbol: 'BTCUSDT',
      side: i % 2 === 0 ? 'BUY' : 'SELL',
      tif: 'GTC',
      price_ticks: 6800000000 + (i % 5),
      qty_lots: 100,
    }]
  });
}

export default function () {
  const res = http.post(
    'http://127.0.0.1:8080/v1/orders/batch',
    body(__ITER),
    { headers: { 'Content-Type': 'application/json' } }
  );

  check(res, {
    'status is 200': (r) => r.status === 200,
  });
}
