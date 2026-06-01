import http from "k6/http";
import { check } from "k6";

const BATCH = parseInt(__ENV.BATCH || "10");
const RPS = parseInt(__ENV.RPS || "1000");
const VUS = parseInt(__ENV.VUS || "50");

export const options = {
  discardResponseBodies: true,
  scenarios: {
    main: {
      executor: "constant-arrival-rate",
      duration: "10s",
      rate: RPS,
      timeUnit: "1s",
      preAllocatedVUs: VUS,
      maxVUs: VUS * 4,
    },
  },
};

function makeCommands(vu, iter) {
  const cmds = [];
  for (let j = 0; j < BATCH; j++) {
    cmds.push({
      kind: "submit",
      account_id: (vu % 1000) + 1,
      order_id: iter * 100000 + j,
      symbol: "BTCUSDT",
      side: j % 2 === 0 ? "BUY" : "SELL",
      tif: "IOC",
      price_ticks: 6800000000 + (j % 10),
      qty_lots: 100,
    });
  }
  return cmds;
}

export default function () {
  const i = __ITER;
  const res = http.post(
    "http://127.0.0.1:8080/v1/orders/batch",
    JSON.stringify({
      client_batch_id: `b-${__VU}-${i}`,
      commands: makeCommands(__VU, i),
    }),
    { headers: { "Content-Type": "application/json" } },
  );
  check(res, { 200: (r) => r.status === 200 });
}
