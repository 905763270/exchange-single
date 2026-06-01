//! # observability — 可观测性 crate
//!
//! ## 定位
//!
//! 集中管理系统所有的埋点（tracing）、指标（metrics）和日志导出。
//! 避免热路径中到处散落字符串常量和指标定义。
//!
//! ## 组件
//!
//! | 组件       | 用途                                     | 关键 crate             |
//! |------------|------------------------------------------|------------------------|
//! | Tracing    | 结构化日志、span 追踪、request 链路      | `tracing` + `tracing-subscriber` |
//! | Metrics    | 计数器/仪表/直方图，业务指标收集         | `metrics`              |
//! | Prometheus | 暴露 `/metrics` HTTP endpoint 供抓取     | `metrics-exporter-prometheus` |
//!
//! ## 使用方式
//!
//! 在 `main()` 早期调用 `init_tracing()` 和 `init_metrics()`，
//! 然后在各 crate 中通过 `tracing::info!()` 和 `metrics::counter!()` 等宏埋点。
//!
//! ## 生产环境建议
//!
//! - JSON 格式日志（方便 ELK/Loki 采集）：使用 `.json()` 初始化
//! - 通过 `RUST_LOG` 环境变量动态控制日志级别
//! - 单独端口暴露 metrics（避免与 API 流量混合）

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tracing_subscriber::EnvFilter;

/// 初始化 tracing subscriber。
///
/// ## 特性
/// - **JSON 输出**：适合生产环境日志采集（Elasticsearch、Loki 等）
/// - **环境变量过滤**：通过 `RUST_LOG=info,exchange=debug` 控制日志级别
/// - **全局 subscriber**：`tracing` 的宏（`info!`、`error!` 等）在 subscriber 初始化后才工作
///
/// ## 注意
/// 此函数只能调用一次（`tracing_subscriber::fmt().init()` 是全局 set）。
pub fn init_tracing() {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .json()
        .init();
}

/// 安装 Prometheus metrics 全局 recorder 并返回 handle。
///
/// ## 返回值
/// 返回 `PrometheusHandle`，可用于渲染 metrics 文本或启动 HTTP server。
///
/// ## 使用示例
/// ```ignore
/// let handle = observability::install_metrics();
/// // 用一个简单的 axum router 暴露 /metrics
/// ```
pub fn install_metrics() -> PrometheusHandle {
    PrometheusBuilder::new()
        .install_recorder()
        .expect("failed to install Prometheus metrics recorder")
}

/// 启动 Prometheus metrics HTTP server。
///
/// ## 参数
/// - `handle`: `install_metrics()` 返回的 handle
/// - `addr`: 监听地址，如 `"127.0.0.1:9090"`，默认从环境变量 `METRICS_ADDR` 读取
///
/// ## 行为
/// 在 `addr` 上启动一个 axum HTTP server，暴露 `/metrics` endpoint。
/// 此函数会阻塞当前任务（用 `tokio::spawn` 包装后在后台运行）。
///
/// ## 使用示例
/// ```ignore
/// let handle = observability::install_metrics();
/// tokio::spawn(async move {
///     observability::serve_metrics(handle, "127.0.0.1:9090").await;
/// });
/// ```
pub async fn serve_metrics(handle: PrometheusHandle, addr: &str) {
    use axum::{Router, routing::get};
    use std::net::SocketAddr;

    // 创建 axum router，将 /metrics 映射到 handle 的渲染函数
    let app = Router::new().route("/metrics", get(move || std::future::ready(handle.render())));

    let addr: SocketAddr = addr.parse().expect("invalid metrics bind address");
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind metrics server");

    println!("observability: metrics server listening on http://{addr}/metrics");
    axum::serve(listener, app)
        .await
        .expect("metrics server error");
}

/// 从环境变量 `METRICS_ADDR` 读取 metrics 监听地址，默认 `127.0.0.1:9090`。
pub fn metrics_addr() -> String {
    std::env::var("METRICS_ADDR").unwrap_or_else(|_| "127.0.0.1:9090".to_string())
}
