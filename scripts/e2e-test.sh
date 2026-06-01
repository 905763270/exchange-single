#!/usr/bin/env bash
# =============================================================================
# exchange-single end-to-end test
#
# Flow:
#   curl -> api-ingress HTTP -> engine-single UDS -> Sequencer -> MatchingCore
# =============================================================================
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
E2E_SYMBOL="BTCUSDT"
SOCKET_PREFIX="${ENGINE_SOCKET_PREFIX:-/tmp/exchange-single-e2e-}"
SOCKET_PATH="${SOCKET_PREFIX}${E2E_SYMBOL}.sock"
INGRESS_ADDR="${API_INGRESS_ADDR:-127.0.0.1:18080}"

ENGINE_PID=""
INGRESS_PID=""
JOURNAL_DIR="$(mktemp -d -t exchange-journal.XXXXXX)"
ENGINE_LOG="$(mktemp -t exchange-engine.XXXXXX.log)"
INGRESS_LOG="$(mktemp -t exchange-ingress.XXXXXX.log)"
REPLAY_LOG="$(mktemp -t exchange-replay.XXXXXX.log)"
LAST_BODY_FILE="$(mktemp -t exchange-body.XXXXXX.json)"
LAST_CODE_FILE="$(mktemp -t exchange-code.XXXXXX.txt)"

cleanup() {
    local status=$?
    if [ "$status" -ne 0 ]; then
        echo ""
        echo "=== engine-single log ==="
        cat "$ENGINE_LOG" 2>/dev/null || true
        echo ""
        echo "=== api-ingress log ==="
        cat "$INGRESS_LOG" 2>/dev/null || true
        echo ""
        echo "=== journal-replay log ==="
        cat "$REPLAY_LOG" 2>/dev/null || true
    fi

    [ -n "$INGRESS_PID" ] && kill "$INGRESS_PID" 2>/dev/null || true
    [ -n "$ENGINE_PID" ] && kill "$ENGINE_PID" 2>/dev/null || true
    wait 2>/dev/null || true
    rm -rf "$JOURNAL_DIR"
    rm -f "$SOCKET_PATH" "$ENGINE_LOG" "$INGRESS_LOG" "$REPLAY_LOG" "$LAST_BODY_FILE" "$LAST_CODE_FILE"
}
trap cleanup EXIT INT TERM

cd "$PROJECT_DIR"

# macOS: tokio UDS requires this cfg for blocking sockets
export RUSTFLAGS="${RUSTFLAGS:-} --cfg tokio_allow_from_blocking_fd"

echo "=== build ==="
cargo build -p engine-single -p api-ingress -p journal-replay

echo ""
echo "=== start engine-single ==="
rm -f "$SOCKET_PATH"
ENGINE_SOCKET_PATH="$SOCKET_PATH" ENGINE_SYMBOL="$E2E_SYMBOL" ENGINE_JOURNAL_DIR="$JOURNAL_DIR" \
    TEST_SEED_ACCOUNTS="1:0:100,2:100000:0" \
    target/debug/engine-single >"$ENGINE_LOG" 2>&1 &
ENGINE_PID=$!

for _ in $(seq 1 50); do
    if [ -S "$SOCKET_PATH" ]; then
        echo "engine socket ready: $SOCKET_PATH"
        break
    fi
    sleep 0.1
done

if [ ! -S "$SOCKET_PATH" ]; then
    echo "engine-single did not create socket within 5s"
    exit 1
fi

echo ""
echo "=== start api-ingress ==="
ENGINE_SOCKET_PREFIX="$SOCKET_PREFIX" API_INGRESS_ADDR="$INGRESS_ADDR" ENGINE_SYMBOLS="$E2E_SYMBOL" \
    target/debug/api-ingress >"$INGRESS_LOG" 2>&1 &
INGRESS_PID=$!

for _ in $(seq 1 50); do
    code="$(curl -sS -o /dev/null -w '%{http_code}' \
        -X POST "http://$INGRESS_ADDR/v1/orders/batch" \
        -H 'Content-Type: application/json' \
        -d '{"commands":[]}' 2>/dev/null || true)"
    if [ "$code" != "000" ]; then
        echo "api-ingress ready: $INGRESS_ADDR"
        break
    fi
    sleep 0.1
done

if [ "$code" = "000" ]; then
    echo "api-ingress did not accept HTTP connections within 5s"
    exit 1
fi

post_json() {
    local payload="$1"
    local response
    response="$(curl -sS -w '\n%{http_code}' \
        -X POST "http://$INGRESS_ADDR/v1/orders/batch" \
        -H 'Content-Type: application/json' \
        -d "$payload")"
    printf '%s\n' "$response" | sed '$d' >"$LAST_BODY_FILE"
    printf '%s\n' "$response" | tail -1 >"$LAST_CODE_FILE"
}

assert_http_code() {
    local expected="$1"
    local actual
    actual="$(cat "$LAST_CODE_FILE")"
    if [ "$actual" != "$expected" ]; then
        echo "expected HTTP $expected, got $actual"
        echo "response body:"
        cat "$LAST_BODY_FILE"
        exit 1
    fi
}

assert_json() {
    local script="$1"
    python3 - "$LAST_BODY_FILE" "$script" <<'PY'
import json
import sys

body_path, check = sys.argv[1], sys.argv[2]
with open(body_path, "r", encoding="utf-8") as f:
    data = json.load(f)

env = {"data": data}
try:
    exec(check, env)
except AssertionError as exc:
    print("JSON assertion failed:", exc)
    print(json.dumps(data, ensure_ascii=False, indent=2))
    raise SystemExit(1)
PY
}

echo ""
echo "=== test 1: resting sell + crossing buy ==="
post_json '{
  "client_batch_id": "test-batch-001",
  "commands": [
    {
      "kind": "submit",
      "account_id": 1,
      "order_id": 100,
      "symbol": "BTCUSDT",
      "side": "SELL",
      "tif": "GTC",
      "price_ticks": 100,
      "qty_lots": 5
    },
    {
      "kind": "submit",
      "account_id": 2,
      "order_id": 200,
      "symbol": "BTCUSDT",
      "side": "BUY",
      "tif": "GTC",
      "price_ticks": 110,
      "qty_lots": 5
    }
  ]
}'
assert_http_code 200
assert_json '
assert data["status"] == "applied"
assert data["client_batch_id"] == "test-batch-001"
assert data["command_count"] == 2
assert data["event_batches"][0][0]["Accepted"]["order_id"] == 100
assert data["event_batches"][0][1]["Open"]["remaining"] == 5
trade = data["event_batches"][1][1]["Trade"]
assert trade["maker_order_id"] == 100
assert trade["taker_order_id"] == 200
assert trade["price_ticks"] == 100
assert trade["qty_lots"] == 5
'

echo "ok"

echo ""
echo "=== test 2: reject empty commands ==="
post_json '{
  "client_batch_id": "test-batch-002",
  "commands": []
}'
assert_http_code 400
assert_json '
assert data["status"] == "error"
assert data["code"] == "invalid_batch"
assert data["message"] == "commands_required"
'

echo "ok"

echo ""
echo "=== test 3: reject invalid quantity ==="
post_json '{
  "client_batch_id": "test-batch-003",
  "commands": [
    {
      "kind": "submit",
      "account_id": 1,
      "order_id": 300,
      "symbol": "BTCUSDT",
      "side": "BUY",
      "tif": "GTC",
      "price_ticks": 100,
      "qty_lots": 0
    }
  ]
}'
assert_http_code 400
assert_json '
assert data["status"] == "error"
assert data["code"] == "invalid_batch"
assert data["message"] == "qty_lots_must_be_positive"
'

echo "ok"

echo ""
echo "=== test 4: missing cancel target returns engine rejection ==="
post_json '{
  "client_batch_id": "test-batch-004",
  "commands": [
    {
      "kind": "cancel",
      "account_id": 1,
      "order_id": 99999,
      "symbol": "BTCUSDT"
    }
  ]
}'
assert_http_code 200
assert_json '
assert data["status"] == "applied"
assert data["command_count"] == 1
rejected = data["event_batches"][0][0]["Rejected"]
assert rejected["order_id"] == 99999
assert rejected["reason"] == "order_not_found"
'

echo "ok"

echo ""
echo "=== replay protobuf journals ==="
target/debug/journal-replay \
    --command "$JOURNAL_DIR/command-000001.log" \
    --event "$JOURNAL_DIR/event-000001.log" \
    --strict-seq >"$REPLAY_LOG"
grep -q '^  records: 3$' "$REPLAY_LOG"
grep -q '^  records: 5$' "$REPLAY_LOG"
grep -q '^validation: ok$' "$REPLAY_LOG"
echo "ok"

echo ""
echo "=== e2e passed ==="
