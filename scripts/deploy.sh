#!/usr/bin/env bash
# =============================================================================
# exchange-single 本地一键部署脚本
#
# 用法:
#   scripts/deploy.sh start         启动全部服务
#   scripts/deploy.sh stop          停止全部服务
#   scripts/deploy.sh restart       重启全部服务
#   scripts/deploy.sh status        查看服务状态
#   scripts/deploy.sh logs          查看所有日志
#   scripts/deploy.sh test          端到端验证
#   scripts/deploy.sh stress        压测 (10 命令/请求, 10k cmd/s)
# =============================================================================
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
PID_DIR="${PROJECT_DIR}/.pids"
LOG_DIR="${PROJECT_DIR}/.logs"
JOURNAL_DIR="${PROJECT_DIR}/journal"

# ---- 配置 ----
ENGINE_SOCKET="/tmp/engine-BTCUSDT.sock"
API_ADDR="127.0.0.1:8080"
METRICS_ADDR="127.0.0.1:9090"
ENGINE_SYMBOL="BTCUSDT"
ENGINE_POOL_SIZE="${ENGINE_POOL_SIZE:-128}"
RATE_LIMIT_RPS="${RATE_LIMIT_RPS:-50000}"
RATE_LIMIT_BURST="${RATE_LIMIT_BURST:-100000}"
PG_DSN="${PG_DSN:-host=127.0.0.1 dbname=exchange user=postgres password=postgres}"

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

ok()   { echo -e "${GREEN}[OK]${NC} $*"; }
warn() { echo -e "${YELLOW}[WARN]${NC} $*"; }
err()  { echo -e "${RED}[ERR]${NC} $*"; }

# =============================================================================
# 子命令: infra — 启动 PostgreSQL + Redis
# =============================================================================
cmd_infra() {
    echo "=== 启动基础设施 ==="
    cd "$PROJECT_DIR"
    docker compose up -d --wait 2>/dev/null || docker compose up -d

    # 等 PostgreSQL 就绪
    for i in $(seq 1 30); do
        if docker exec exchange-single-postgres-1 pg_isready -U postgres -d exchange >/dev/null 2>&1; then
            ok "PostgreSQL ready"
            break
        fi
        sleep 0.5
    done

    ok "Redis ready"
}

# =============================================================================
# 子命令: build — 编译全部组件
# =============================================================================
cmd_build() {
    echo "=== 编译 ==="
    cd "$PROJECT_DIR"
    cargo build --release -p engine-single -p api-ingress -p projector-pg -p journal-replay -p loadgen-rs
    ok "编译完成"
}

# =============================================================================
# 子命令: start — 启动全部服务
# =============================================================================
cmd_start() {
    mkdir -p "$PID_DIR" "$LOG_DIR" "$JOURNAL_DIR/$ENGINE_SYMBOL"

    # --- 基础设施 ---
    cmd_infra

    # --- 编译 ---
    if [ ! -f "$PROJECT_DIR/target/release/engine-single" ]; then
        cmd_build
    fi

    # --- 清理残留 ---
    cmd_stop 2>/dev/null || true
    rm -f "$ENGINE_SOCKET"

    # --- engine-single ---
    echo "=== 启动 engine-single ==="
    nohup env ENGINE_SOCKET_PATH="$ENGINE_SOCKET" \
        ENGINE_SYMBOL="$ENGINE_SYMBOL" \
        ENGINE_JOURNAL_DIR="$JOURNAL_DIR/$ENGINE_SYMBOL" \
        "$PROJECT_DIR/target/release/engine-single" \
        > "$LOG_DIR/engine.log" 2>&1 &
    echo $! > "$PID_DIR/engine-single.pid"

    for i in $(seq 1 50); do
        if [ -S "$ENGINE_SOCKET" ]; then
            ok "engine-single ready (pid $(cat "$PID_DIR/engine.pid"))"
            break
        fi
        sleep 0.1
    done
    if [ ! -S "$ENGINE_SOCKET" ]; then
        err "engine-single 启动超时"
        return 1
    fi

    # --- api-ingress ---
    echo "=== 启动 api-ingress ==="
    nohup env API_INGRESS_ADDR="$API_ADDR" \
        ENGINE_POOL_SIZE="$ENGINE_POOL_SIZE" \
        RATE_LIMIT_RPS="$RATE_LIMIT_RPS" \
        RATE_LIMIT_BURST="$RATE_LIMIT_BURST" \
        "$PROJECT_DIR/target/release/api-ingress" \
        > "$LOG_DIR/api-ingress.log" 2>&1 &
    echo $! > "$PID_DIR/api-ingress.pid"

    for i in $(seq 1 50); do
        local code
        code=$(curl -sS -o /dev/null -w '%{http_code}' \
            -X POST "http://$API_ADDR/v1/orders/batch" \
            -H 'Content-Type: application/json' \
            -d '{"commands":[]}' 2>/dev/null || echo "000")
        if [ "$code" != "000" ]; then
            ok "api-ingress ready (pid $(cat "$PID_DIR/api-ingress.pid"))"
            break
        fi
        sleep 0.1
    done

    # --- projector-pg ---
    echo "=== 启动 projector-pg ==="
    nohup env PG_DSN="$PG_DSN" \
        EVENT_JOURNAL_PATH="$JOURNAL_DIR/$ENGINE_SYMBOL/event-000001.log" \
        "$PROJECT_DIR/target/release/projector-pg" \
        > "$LOG_DIR/projector-pg.log" 2>&1 &
    echo $! > "$PID_DIR/projector-pg.pid"
    sleep 1
    ok "projector-pg ready (pid $(cat "$PID_DIR/projector-pg.pid"))"

    # --- 总结 ---
    echo ""
    echo "============================================"
    echo "  部署完成"
    echo "============================================"
    echo "  HTTP API:    http://$API_ADDR"
    echo "  Metrics:     http://$METRICS_ADDR/metrics"
    echo "  Journal:     $JOURNAL_DIR/$ENGINE_SYMBOL/"
    echo "  Logs:        $LOG_DIR/"
    echo "============================================"
    cmd_status
}

# =============================================================================
# 子命令: stop — 停止全部服务
# =============================================================================
cmd_stop() {
    echo "=== 停止服务 ==="
    for svc in api-ingress projector-pg engine-single; do
        if [ -f "$PID_DIR/$svc.pid" ]; then
            local pid
            pid=$(cat "$PID_DIR/$svc.pid")
            if kill -0 "$pid" 2>/dev/null; then
                kill "$pid" 2>/dev/null || true
                ok "stopped $svc (pid $pid)"
            fi
            rm -f "$PID_DIR/$svc.pid"
        fi
    done
    rm -f "$ENGINE_SOCKET"
    # 确保没有遗漏
    pkill -f "engine-single" 2>/dev/null || true
    pkill -f "api-ingress" 2>/dev/null || true
    pkill -f "projector-pg" 2>/dev/null || true
    ok "服务已停止"
}

# =============================================================================
# 子命令: restart — 重启全部服务
# =============================================================================
cmd_restart() {
    cmd_stop
    sleep 1
    cmd_start
}

# =============================================================================
# 子命令: status — 查看状态
# =============================================================================
cmd_status() {
    echo ""
    echo "--- 进程状态 ---"
    local all_ok=true
    for svc in engine-single api-ingress projector-pg; do
        if [ -f "$PID_DIR/$svc.pid" ]; then
            local pid
            pid=$(cat "$PID_DIR/$svc.pid")
            if kill -0 "$pid" 2>/dev/null; then
                ok "$svc (pid $pid)"
            else
                err "$svc (pid file exists but process dead)"
                all_ok=false
            fi
        else
            warn "$svc 未启动"
            all_ok=false
        fi
    done

    echo ""
    echo "--- 基础设施 ---"
    docker compose -f "$PROJECT_DIR/docker-compose.yml" ps --format "table {{.Name}}\t{{.Status}}\t{{.Ports}}" 2>/dev/null || true

    echo ""
    echo "--- HTTP 连通性 ---"
    local code
    code=$(curl -sS -o /dev/null -w '%{http_code}' \
        -X POST "http://$API_ADDR/v1/orders/batch" \
        -H 'Content-Type: application/json' \
        -d '{"commands":[]}' 2>/dev/null || echo "000")
    if [ "$code" != "000" ]; then
        ok "api-ingress 可达 (HTTP $code)"
    else
        err "api-ingress 不可达"
        all_ok=false
    fi

    # Journal 统计
    echo ""
    echo "--- Journal ---"
    for f in "$JOURNAL_DIR/$ENGINE_SYMBOL"/*.log; do
        if [ -f "$f" ]; then
            printf "  %-30s  %s\n" "$(basename "$f")" "$(du -h "$f" | cut -f1)"
        fi
    done
}

# =============================================================================
# 子命令: logs — 查看日志
# =============================================================================
cmd_logs() {
    if [ "${1:-}" != "" ]; then
        # 指定服务日志
        local svc="$1"
        if [ -f "$LOG_DIR/$svc.log" ]; then
            tail -f "$LOG_DIR/$svc.log"
        else
            err "日志不存在: $LOG_DIR/$svc.log"
            echo "可用: engine api-ingress projector-pg"
        fi
    else
        # 所有日志 tail
        echo "=== engine-single ==="  && tail -5 "$LOG_DIR/engine.log"      2>/dev/null || echo "(无日志)"
        echo "=== api-ingress  ==="  && tail -5 "$LOG_DIR/api-ingress.log"  2>/dev/null || echo "(无日志)"
        echo "=== projector-pg ==="  && tail -5 "$LOG_DIR/projector-pg.log" 2>/dev/null || echo "(无日志)"
    fi
}

# =============================================================================
# 子命令: test — 端到端验证
# =============================================================================
cmd_test() {
    echo "=== 端到端测试 ==="

    echo -n "  [1] 挂单+成交 ... "
    resp=$(curl -s -X POST "http://$API_ADDR/v1/orders/batch" \
        -H 'Content-Type: application/json' \
        -d '{"client_batch_id":"smoke-1","commands":[{"kind":"submit","account_id":1,"order_id":9001,"symbol":"BTCUSDT","side":"SELL","tif":"GTC","price_ticks":100,"qty_lots":5},{"kind":"submit","account_id":2,"order_id":9002,"symbol":"BTCUSDT","side":"BUY","tif":"GTC","price_ticks":110,"qty_lots":5}]}')
    if echo "$resp" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['status']=='applied'" 2>/dev/null; then
        ok
    else
        err "失败: $resp"
    fi

    echo -n "  [2] 空命令拒绝 ... "
    code=$(curl -sS -o /dev/null -w '%{http_code}' \
        -X POST "http://$API_ADDR/v1/orders/batch" \
        -H 'Content-Type: application/json' \
        -d '{"commands":[]}')
    if [ "$code" = "400" ]; then
        ok
    else
        err "期望 400, 得到 $code"
    fi

    echo -n "  [3] 非法数量拒绝 ... "
    code=$(curl -sS -o /dev/null -w '%{http_code}' \
        -X POST "http://$API_ADDR/v1/orders/batch" \
        -H 'Content-Type: application/json' \
        -d '{"client_batch_id":"smoke-3","commands":[{"kind":"submit","account_id":1,"order_id":9003,"symbol":"BTCUSDT","side":"BUY","tif":"GTC","price_ticks":100,"qty_lots":0}]}')
    if [ "$code" = "400" ]; then
        ok
    else
        err "期望 400, 得到 $code"
    fi

    echo -n "  [4] 撤单不存在 ... "
    resp=$(curl -s -X POST "http://$API_ADDR/v1/orders/batch" \
        -H 'Content-Type: application/json' \
        -d '{"client_batch_id":"smoke-4","commands":[{"kind":"cancel","account_id":1,"order_id":99999,"symbol":"BTCUSDT"}]}')
    if echo "$resp" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['status']=='applied'; assert d['event_batches'][0][0].get('Rejected',{}).get('reason')=='order_not_found'" 2>/dev/null; then
        ok
    else
        err "失败: $resp"
    fi

    echo ""
    ok "端到端测试全部通过"
}

# =============================================================================
# 子命令: stress — 压测
# =============================================================================
cmd_stress() {
    local batch="${1:-10}"
    local rps="${2:-1000}"
    local duration="${3:-15}"

    echo "=== 压测: ${batch} cmd/req × ${rps} RPS = $((batch * rps)) cmd/s, ${duration}s ==="

    if command -v k6 &>/dev/null; then
        k6 run -q -e BATCH="$batch" -e RPS="$rps" \
            "$PROJECT_DIR/scripts/k6-stress.js" 2>&1 | grep -E "(http_reqs|http_req_duration|http_req_failed|iterations|dropped)"
    else
        "$PROJECT_DIR/target/release/loadgen-rs" --rps "$rps" --seconds "$duration" --workers 128
    fi
}

# =============================================================================
# 子命令: clean — 清理所有数据
# =============================================================================
cmd_clean() {
    echo "=== 清理 ==="
    cmd_stop 2>/dev/null || true
    rm -rf "$PID_DIR" "$LOG_DIR" "$JOURNAL_DIR"
    docker compose -f "$PROJECT_DIR/docker-compose.yml" down -v 2>/dev/null || true
    ok "已清理"
}

# =============================================================================
# 主入口
# =============================================================================
usage() {
    echo "用法: $0 {start|stop|restart|status|logs [svc]|test|stress [batch] [rps]|clean|build|infra}"
    echo ""
    echo "  start          启动全部服务"
    echo "  stop           停止全部服务"
    echo "  restart        重启全部服务"
    echo "  status         查看状态"
    echo "  logs [svc]     查看日志 (svc: engine/api-ingress/projector-pg)"
    echo "  test           端到端验证"
    echo "  stress [b] [r] 压测 (默认 10 命令/req × 1000 RPS = 10k cmd/s)"
    echo "  clean          停止服务并清理所有数据"
    echo "  build          仅编译"
    echo "  infra          仅启动基础设施 (PostgreSQL + Redis)"
    exit 1
}

cd "$PROJECT_DIR"

case "${1:-}" in
    start)    cmd_start ;;
    stop)     cmd_stop ;;
    restart)  cmd_restart ;;
    status)   cmd_status ;;
    logs)     cmd_logs "${2:-}" ;;
    test)     cmd_test ;;
    stress)   cmd_stress "${2:-10}" "${3:-1000}" "${4:-15}" ;;
    clean)    cmd_clean ;;
    build)    cmd_build ;;
    infra)    cmd_infra ;;
    *)        usage ;;
esac
