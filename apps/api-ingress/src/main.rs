//! # api-ingress — HTTP/JSON 批量下单入口（连接池版）
//!
//! ## 定位
//!
//! API Ingress 是交易所对外的北向接口。通过 UDS 连接池复用与 engine 的连接，
//! 消除 per-request connect 开销，在 JSON 协议下最大化吞吐。
//!
//! ## 连接池
//!
//! 启动时预建 N 个到 engine 的 UDS 长连接，请求到达时 round-robin 选一条复用。
//! 每条连接由 `tokio::sync::Mutex` 保护，保证同一时刻只有一个请求使用。
//! 默认 8 条连接，可通过 `ENGINE_POOL_SIZE` 环境变量调整。

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::http::HeaderMap;
use axum::{Json, Router, extract::State, http::StatusCode, routing::{get, post}};
use domain::{
    CancelOrder, Command, EngineBatchRequest, EngineBatchResponse, PriceTicks, QtyLots, Side,
    SubmitOrder, TimeInForce,
};
use protocol::{MAX_FRAME_BYTES, decode_engine_batch_response, encode_engine_batch_request};
use serde::Deserialize;
use std::collections::HashMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::Mutex;

// ---------------------------------------------------------------------------
// SymbolRouter — 多 engine 符号路由
// ---------------------------------------------------------------------------

/// 按 symbol 路由到不同 engine 的连接池。
///
/// 延迟创建：首次访问某 symbol 时自动建立连接池。
/// 线程安全（Mutex），可在 axum 多 worker 间共享。
#[derive(Clone)]
struct SymbolRouter {
    pools: Arc<Mutex<HashMap<String, EnginePool>>>,
    pool_size: usize,
    socket_prefix: Arc<String>,
}

impl SymbolRouter {
    fn new(pool_size: usize) -> Self {
        Self {
            pools: Arc::new(Mutex::new(HashMap::new())),
            pool_size,
            socket_prefix: Arc::new(engine_socket_prefix()),
        }
    }

    /// 预热：提前为指定 symbol 列表创建连接池，避免首请求冷启动。
    async fn warmup(&self, symbols: &[String]) -> anyhow::Result<()> {
        for symbol in symbols {
            let socket_path = format!("{}{symbol}.sock", self.socket_prefix);
            let pool = EnginePool::new(&socket_path, self.pool_size).await?;
            self.pools.lock().await.insert(symbol.clone(), pool);
        }
        Ok(())
    }

    /// 获取指定 symbol 的 engine 连接池（不存在则创建）。
    async fn get_or_create(&self, symbol: &str) -> anyhow::Result<EnginePool> {
        let mut pools = self.pools.lock().await;
        if let Some(pool) = pools.get(symbol) {
            return Ok(pool.clone());
        }
        let socket_path = format!("{}{symbol}.sock", self.socket_prefix);
        let pool = EnginePool::new(&socket_path, self.pool_size).await?;
        pools.insert(symbol.to_string(), pool.clone());
        Ok(pool)
    }
}

// ---------------------------------------------------------------------------
// EnginePool — UDS 连接池
// ---------------------------------------------------------------------------

/// 到 engine 进程的 UDS 连接池。
///
/// 每条连接是一个 `Mutex<UnixStream>`，保证同一时刻只有一个请求使用该连接。
/// 使用 `AtomicUsize` 做无锁 round-robin 分发。
/// 当连接因 engine 端关闭而失效时，自动重连。
#[derive(Clone)]
struct EnginePool {
    socket_path: Arc<String>,
    connections: Arc<Vec<Mutex<UnixStream>>>,
    next: Arc<AtomicUsize>,
}

impl EnginePool {
    /// 创建连接池，预建立 `size` 条到 engine 的 UDS 长连接。
    async fn new(socket_path: &str, size: usize) -> anyhow::Result<Self> {
        let mut connections = Vec::with_capacity(size);
        for _ in 0..size {
            let stream = UnixStream::connect(socket_path).await?;
            connections.push(Mutex::new(stream));
        }
        Ok(Self {
            socket_path: Arc::new(socket_path.to_string()),
            connections: Arc::new(connections),
            next: Arc::new(AtomicUsize::new(0)),
        })
    }

    /// 通过连接池发送请求并等待响应。
    ///
    /// Round-robin 选择一条空闲连接，加锁后写入请求帧、读取响应帧。
    /// 如果连接已断开（engine 端关闭），自动重连并重试一次。
    async fn send(&self, req: &EngineBatchRequest) -> anyhow::Result<EngineBatchResponse> {
        let idx = self.next.fetch_add(1, Ordering::Relaxed) % self.connections.len();
        let mut guard = self.connections[idx].lock().await;

        // 尝试在当前连接上发送
        match self.send_on(&mut *guard, req).await {
            Ok(resp) => return Ok(resp),
            Err(_) => {
                // 连接已断开，重连后重试一次
                match UnixStream::connect(self.socket_path.as_str()).await {
                    Ok(new_stream) => {
                        *guard = new_stream;
                        self.send_on(&mut *guard, req).await
                    }
                    Err(e) => anyhow::bail!("engine reconnect failed: {e}"),
                }
            }
        }
    }

    /// 在指定连接上发送一个请求（不处理断连重试）。
    async fn send_on(
        &self,
        stream: &mut UnixStream,
        req: &EngineBatchRequest,
    ) -> anyhow::Result<EngineBatchResponse> {
        write_frame(stream, &encode_engine_batch_request(req)).await?;
        let response = read_frame(stream).await?;
        Ok(decode_engine_batch_response(&response)?)
    }
}

// ---------------------------------------------------------------------------
// RateLimiter — Token Bucket 限流
// ---------------------------------------------------------------------------

/// Token Bucket 限流器。
///
/// 控制每秒最大请求数（rate）和突发容量（burst）。
/// 线程安全（Mutex），可在 axum 多 worker 间共享。
#[derive(Clone)]
struct RateLimiter {
    inner: Arc<std::sync::Mutex<RateLimiterInner>>,
}

struct RateLimiterInner {
    tokens: f64,
    max_tokens: f64,
    rate: f64, // tokens per second
    last_refill: std::time::Instant,
}

impl RateLimiter {
    fn new(rate: f64, burst: f64) -> Self {
        Self {
            inner: Arc::new(std::sync::Mutex::new(RateLimiterInner {
                tokens: burst,
                max_tokens: burst,
                rate,
                last_refill: std::time::Instant::now(),
            })),
        }
    }

    /// 尝试获取一个 token。成功返回 true，被限流返回 false。
    ///
    /// 使用 std::sync::Mutex 而非 tokio::sync::Mutex：
    /// 临界区仅数十纳秒（算术运算），不会阻塞 tokio worker 线程。
    fn try_acquire(&self) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let now = std::time::Instant::now();
        let elapsed = now.duration_since(inner.last_refill).as_secs_f64();
        inner.last_refill = now;
        inner.tokens = (inner.tokens + elapsed * inner.rate).min(inner.max_tokens);
        if inner.tokens >= 1.0 {
            inner.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

// ---------------------------------------------------------------------------
// Auth — API Key 认证
// ---------------------------------------------------------------------------

/// API Key 集合。
///
/// 从环境变量 `API_KEYS`（逗号分隔）加载，空则跳过认证。
#[derive(Clone)]
struct ApiKeys {
    keys: Arc<Vec<String>>,
}

impl ApiKeys {
    fn from_env() -> Self {
        let keys: Vec<String> = std::env::var("API_KEYS")
            .unwrap_or_default()
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        Self {
            keys: Arc::new(keys),
        }
    }

    fn is_valid(&self, key: &str) -> bool {
        if self.keys.is_empty() {
            return true; // 未配置则跳过认证
        }
        self.keys.iter().any(|k| k == key)
    }
}

// ---------------------------------------------------------------------------
// HTTP 类型
// ---------------------------------------------------------------------------

type ApiError = (StatusCode, Json<serde_json::Value>);

#[derive(Debug, Deserialize)]
struct BatchRequest {
    #[serde(default)]
    client_batch_id: String,
    commands: Vec<ApiCommand>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind")]
enum ApiCommand {
    #[serde(rename = "submit", alias = "Submit", alias = "SUBMIT")]
    Submit {
        account_id: u64,
        order_id: u64,
        symbol: String,
        side: String,
        tif: String,
        price_ticks: PriceTicks,
        qty_lots: QtyLots,
    },
    #[serde(rename = "cancel", alias = "Cancel", alias = "CANCEL")]
    Cancel {
        account_id: u64,
        order_id: u64,
        symbol: String,
    },
    #[serde(rename = "amend", alias = "Amend", alias = "AMEND")]
    Amend {
        cancel_account_id: u64,
        cancel_order_id: u64,
        symbol: String,
        /// 新订单参数
        submit_account_id: u64,
        submit_order_id: u64,
        side: String,
        tif: String,
        price_ticks: PriceTicks,
        qty_lots: QtyLots,
    },
}

// ---------------------------------------------------------------------------
// Handler
// ---------------------------------------------------------------------------

async fn handle_batch(
    State((router, limiter, api_keys)): State<(SymbolRouter, RateLimiter, ApiKeys)>,
    headers: HeaderMap,
    Json(req): Json<BatchRequest>,
) -> Result<Json<EngineBatchResponse>, ApiError> {
    // Step 0: API Key 认证
    let api_key = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !api_keys.is_valid(api_key) {
        metrics::counter!("ingress_unauthorized_total").increment(1);
        return Err(error_response(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "invalid or missing API key".into(),
        ));
    }
    if !limiter.try_acquire() {
        metrics::counter!("ingress_rate_limited_total").increment(1);
        return Err(error_response(
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limited",
            "too many requests".into(),
        ));
    }

    // Step 1: JSON 命令解析 + 基本校验
    let commands = parse_commands(req.commands).map_err(|reason| {
        metrics::counter!("ingress_rejected_total", "reason" => reason).increment(1);
        error_response(StatusCode::BAD_REQUEST, "invalid_batch", reason.to_string())
    })?;

    // Step 2: 提取 symbol，验证同批次所有命令同 symbol
    let symbol = batch_symbol(&commands).ok_or_else(|| {
        error_response(
            StatusCode::BAD_REQUEST,
            "mixed_symbols",
            "all commands must have same symbol".into(),
        )
    })?;

    // Step 3: 路由到对应 engine
    let pool = router.get_or_create(&symbol).await.map_err(|err| {
        error_response(
            StatusCode::BAD_GATEWAY,
            "engine_unavailable",
            err.to_string(),
        )
    })?;
    let engine_req = EngineBatchRequest {
        client_batch_id: req.client_batch_id,
        commands,
    };
    let response = pool.send(&engine_req).await.map_err(|err| {
        error_response(
            StatusCode::BAD_GATEWAY,
            "engine_unavailable",
            err.to_string(),
        )
    })?;

    metrics::counter!("ingress_requests_total").increment(1);
    Ok(Json(response))
}

/// 从命令列表中提取 symbol（所有命令必须同 symbol）。
fn batch_symbol(commands: &[Command]) -> Option<String> {
    let first = match commands.first()? {
        Command::Submit(s) => s.symbol.clone(),
        Command::Cancel(c) => c.symbol.clone(),
        Command::Amend { cancel: c, .. } => c.symbol.clone(),
    };
    for cmd in commands {
        let sym = match cmd {
            Command::Submit(s) => &s.symbol,
            Command::Cancel(c) => &c.symbol,
            Command::Amend { cancel, .. } => &cancel.symbol,
        };
        if sym != &first {
            return None;
        }
    }
    Some(first)
}

// ---------------------------------------------------------------------------
// 命令解析
// ---------------------------------------------------------------------------

fn parse_commands(commands: Vec<ApiCommand>) -> Result<Vec<Command>, &'static str> {
    if commands.is_empty() {
        return Err("commands_required");
    }
    commands
        .into_iter()
        .map(|cmd| match cmd {
            ApiCommand::Submit {
                account_id,
                order_id,
                symbol,
                side,
                tif,
                price_ticks,
                qty_lots,
            } => {
                validate_common(account_id, order_id, &symbol)?;
                if qty_lots <= 0 {
                    return Err("qty_lots_must_be_positive");
                }
                Ok(Command::Submit(SubmitOrder {
                    account_id,
                    order_id,
                    symbol,
                    side: parse_side(&side)?,
                    tif: parse_tif(&tif)?,
                    price_ticks,
                    qty_lots,
                }))
            }
            ApiCommand::Cancel {
                account_id,
                order_id,
                symbol,
            } => {
                validate_common(account_id, order_id, &symbol)?;
                Ok(Command::Cancel(CancelOrder {
                    account_id,
                    order_id,
                    symbol,
                }))
            }
            ApiCommand::Amend {
                cancel_account_id,
                cancel_order_id,
                symbol,
                submit_account_id,
                submit_order_id,
                side,
                tif,
                price_ticks,
                qty_lots,
            } => {
                validate_common(cancel_account_id, cancel_order_id, &symbol)?;
                validate_common(submit_account_id, submit_order_id, &symbol)?;
                if qty_lots <= 0 {
                    return Err("qty_lots_must_be_positive");
                }
                Ok(Command::Amend {
                    cancel: CancelOrder { account_id: cancel_account_id, order_id: cancel_order_id, symbol: symbol.clone() },
                    submit: SubmitOrder { account_id: submit_account_id, order_id: submit_order_id, symbol, side: parse_side(&side)?, tif: parse_tif(&tif)?, price_ticks, qty_lots },
                })
            }
        })
        .collect()
}

fn validate_common(account_id: u64, order_id: u64, symbol: &str) -> Result<(), &'static str> {
    if account_id == 0 {
        return Err("account_id_must_be_positive");
    }
    if order_id == 0 {
        return Err("order_id_must_be_positive");
    }
    if symbol.trim().is_empty() {
        return Err("symbol_required");
    }
    Ok(())
}

fn parse_side(side: &str) -> Result<Side, &'static str> {
    match side.to_ascii_uppercase().as_str() {
        "BUY" => Ok(Side::Buy),
        "SELL" => Ok(Side::Sell),
        _ => Err("invalid_side"),
    }
}

fn parse_tif(tif: &str) -> Result<TimeInForce, &'static str> {
    match tif.to_ascii_uppercase().as_str() {
        "GTC" => Ok(TimeInForce::Gtc),
        "IOC" => Ok(TimeInForce::Ioc),
        "FOK" => Ok(TimeInForce::Fok),
        "POST_ONLY" => Ok(TimeInForce::PostOnly),
        _ => Err("invalid_tif"),
    }
}

// ---------------------------------------------------------------------------
// UDS 帧 I/O
// ---------------------------------------------------------------------------

async fn write_frame(stream: &mut UnixStream, payload: &[u8]) -> anyhow::Result<()> {
    if payload.len() > MAX_FRAME_BYTES {
        anyhow::bail!("frame_too_large");
    }
    stream
        .write_all(&(payload.len() as u32).to_le_bytes())
        .await?;
    stream.write_all(payload).await?;
    stream.flush().await?;
    Ok(())
}

async fn read_frame(stream: &mut UnixStream) -> anyhow::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > MAX_FRAME_BYTES {
        anyhow::bail!("frame_too_large");
    }
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await?;
    Ok(payload)
}

fn error_response(status: StatusCode, code: &'static str, message: String) -> ApiError {
    (
        status,
        Json(serde_json::json!({
            "status": "error",
            "code": code,
            "message": message
        })),
    )
}

// ---------------------------------------------------------------------------
// 配置
// ---------------------------------------------------------------------------

fn engine_socket_prefix() -> String {
    std::env::var("ENGINE_SOCKET_PREFIX").unwrap_or_else(|_| "/tmp/engine-".to_string())
}

fn engine_symbols() -> Vec<String> {
    std::env::var("ENGINE_SYMBOLS")
        .unwrap_or_else(|_| "BTCUSDT".to_string())
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

fn api_ingress_addr() -> String {
    std::env::var("API_INGRESS_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_string())
}

fn engine_pool_size() -> usize {
    std::env::var("ENGINE_POOL_SIZE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8)
}

fn rate_limit_rps() -> f64 {
    std::env::var("RATE_LIMIT_RPS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5000.0)
}

fn rate_limit_burst() -> f64 {
    std::env::var("RATE_LIMIT_BURST")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10000.0)
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let pool_size = engine_pool_size();
    let router = SymbolRouter::new(pool_size);
    let limiter = RateLimiter::new(rate_limit_rps(), rate_limit_burst());
    let api_keys = ApiKeys::from_env();
    let symbols = engine_symbols();
    println!(
        "api-ingress: pool_per_symbol={pool_size} rate_limit={}rps burst={} auth={} symbols={:?} listening on {}",
        rate_limit_rps(),
        rate_limit_burst(),
        if api_keys.keys.is_empty() {
            "off"
        } else {
            "on"
        },
        symbols,
        api_ingress_addr()
    );

    // 预热 engine 连接池，消除冷启动丢请求
    router.warmup(&symbols).await?;
    println!("api-ingress: engine pools warmed up for {:?}", symbols);

    let app = Router::new()
        .route("/health", get(health_check))
        .route("/v1/orders/batch", post(handle_batch))
        .with_state((router, limiter, api_keys));

    // 用 socket2 绑定并设置较大 backlog，避免压测初始突发丢连接
    let addr = api_ingress_addr();
    let sock = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    sock.set_reuse_address(true)?;
    sock.bind(&addr.parse::<std::net::SocketAddr>()?.into())?;
    sock.listen(2048)?;
    let listener = tokio::net::TcpListener::from_std(sock.into())?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn health_check() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok"}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_submit_and_cancel_commands() {
        let commands = parse_commands(vec![
            ApiCommand::Submit {
                account_id: 1,
                order_id: 10,
                symbol: "BTCUSDT".into(),
                side: "BUY".into(),
                tif: "GTC".into(),
                price_ticks: 100,
                qty_lots: 5,
            },
            ApiCommand::Cancel {
                account_id: 1,
                order_id: 10,
                symbol: "BTCUSDT".into(),
            },
        ])
        .expect("should parse");
        assert!(matches!(commands[0], Command::Submit(_)));
        assert!(matches!(commands[1], Command::Cancel(_)));
    }

    #[test]
    fn rejects_invalid_submit_quantity() {
        let err = parse_commands(vec![ApiCommand::Submit {
            account_id: 1,
            order_id: 10,
            symbol: "BTCUSDT".into(),
            side: "BUY".into(),
            tif: "GTC".into(),
            price_ticks: 100,
            qty_lots: 0,
        }])
        .expect_err("should reject");
        assert_eq!(err, "qty_lots_must_be_positive");
    }
}
