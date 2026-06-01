//! # loadgen-rs — Rust 压测工具（含延迟统计）
//!
//! ## 定位
//!
//! Load Generator 是交易所系统的内部压测工具，用于：
//!
//! 1. **固定速率压测**：以指定 RPS（Requests Per Second）向 API Ingress 发送批量下单请求
//! 2. **多 Worker 并发**：通过 Tokio 任务并行发送，模拟真实客户端
//! 3. **延迟统计**：实时收集 p50/p90/p99/p99.9 等分位延迟，覆盖 HTTP+protobuf 全链路
//! 4. **可配置参数**：URL、RPS、持续时间、Worker 数量、报告间隔均可通过 CLI 配置
//!
//! ## 使用示例
//!
//! ```bash
//! # 默认参数：10000 RPS，持续 30 秒，每 5 秒报告一次
//! cargo run -p loadgen-rs
//!
//! # 自定义参数
//! cargo run -p loadgen-rs -- --rps 5000 --seconds 120 --workers 32 \
//!     --report-interval 10 \
//!     --url http://127.0.0.1:8080/v1/orders/batch
//! ```
//!
//! ## 延迟测量范围
//!
//! 全链路延迟：客户端 HTTP 请求发送 → API Ingress JSON 解析 → UDS protobuf 转发
//! → Sequencer 序号分配 → Journal 写盘 → MatchingCore 撮合 → 响应原路返回。
//!
//! 即 loadgen-rs 测得的延迟 = HTTP + protobuf + matching + journal 的端到端时间。

use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use clap::Parser;
use domain::{Command, EngineBatchRequest, Side, SubmitOrder, TimeInForce};
use protocol::{MAX_FRAME_BYTES, decode_engine_batch_response, encode_engine_batch_request};
use reqwest::Client;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

// ---------------------------------------------------------------------------
// CLI 参数
// ---------------------------------------------------------------------------

/// CLI 参数定义。
#[derive(Parser, Debug, Clone)]
struct Args {
    /// 协议：http（经 api-ingress）或 uds（直连 engine protobuf）
    #[arg(long, default_value = "http")]
    protocol: String,

    /// API Ingress 的批量下单地址（仅 http 协议）
    #[arg(long, default_value = "http://127.0.0.1:8080/v1/orders/batch")]
    url: String,

    /// Engine UDS socket 路径（仅 uds 协议）
    #[arg(long, default_value = "/tmp/exchange-single-engine.sock")]
    engine_socket: String,

    /// 交易对列表（逗号分隔，如 "BTCUSDT,ETHUSDT"），用于多 engine 分片压测
    #[arg(long, default_value = "BTCUSDT")]
    symbols: String,

    /// 订单方向：buy / sell / mixed（混合）
    #[arg(long, default_value = "buy")]
    side: String,

    /// 每请求命令批大小，减少协议开销（默认 1）
    #[arg(long, default_value_t = 1)]
    batch_size: usize,

    /// 目标每秒请求数（Requests Per Second）
    #[arg(long, default_value_t = 10000)]
    rps: u64,

    /// 压测持续时间（秒）
    #[arg(long, default_value_t = 30)]
    seconds: u64,

    /// 并发 Worker 数量
    #[arg(long, default_value_t = 64)]
    workers: usize,

    /// 延迟统计报告间隔（秒），0 表示仅压测结束时报告一次
    #[arg(long, default_value_t = 5)]
    report_interval: u64,
}

// ---------------------------------------------------------------------------
// 延迟样本
// ---------------------------------------------------------------------------

/// 单次请求的延迟样本，由 worker 发送给统计收集器。
#[derive(Debug, Clone, Copy)]
struct LatencySample {
    /// 请求延迟（纳秒）
    latency_ns: u64,
    /// 请求是否成功（HTTP 200 且 response body 不含错误）
    success: bool,
}

// ---------------------------------------------------------------------------
// 统计报告
// ---------------------------------------------------------------------------

/// 一段统计窗口的延迟摘要。
struct StatsReport {
    /// 窗口内总请求数
    total: u64,
    /// 成功请求数
    success: u64,
    /// 失败请求数（HTTP 非 200 或响应错误）
    errors: u64,
    /// 最小延迟（纳秒）
    min_ns: u64,
    /// 最大延迟（纳秒）
    max_ns: u64,
    /// 平均延迟（纳秒）
    mean_ns: f64,
    /// 中位数延迟 p50（纳秒）
    p50_ns: u64,
    /// p90 分位延迟（纳秒）
    p90_ns: u64,
    /// p99 分位延迟（纳秒）
    p99_ns: u64,
    /// p99.9 分位延迟（纳秒）
    p999_ns: u64,
    /// 实际 RPS（基于窗口时间计算）
    actual_rps: f64,
    /// 窗口持续时间（秒）
    window_secs: f64,
}

/// 根据已排序的延迟样本计算各分位数。
///
/// ## 参数
/// - `sorted`: 已按升序排列的延迟数组（纳秒），借用避免所有权转移
///
/// ## 分位数计算
/// p50 = sorted[n/2], p90 = sorted[n*90/100], p99 = sorted[n*99/100], p99.9 = sorted[n*999/1000]
///
/// 注意：分位数为 0 基索引，边界情况由 `.min()` 处理防止越界。
fn compute_report(
    sorted: &[u64],
    total: u64,
    success: u64,
    errors: u64,
    window_secs: f64,
) -> StatsReport {
    let n = sorted.len();
    if n == 0 {
        return StatsReport {
            total,
            success,
            errors,
            min_ns: 0,
            max_ns: 0,
            mean_ns: 0.0,
            p50_ns: 0,
            p90_ns: 0,
            p99_ns: 0,
            p999_ns: 0,
            actual_rps: 0.0,
            window_secs,
        };
    }

    // 最小值、最大值、均值
    let min_ns = sorted[0];
    let max_ns = sorted[n - 1];
    let sum: u64 = sorted.iter().sum();
    let mean_ns = sum as f64 / n as f64;

    // 分位数：用 min 避免索引溢出（n 很小时 p99.9 可能 < 1 个样本）
    let p50_ns = sorted[n * 50 / 100];
    let p90_ns = sorted[(n * 90 / 100).min(n - 1)];
    let p99_ns = sorted[(n * 99 / 100).min(n - 1)];
    let p999_ns = sorted[(n * 999 / 1000).min(n - 1)];

    // 实际 RPS
    let actual_rps = if window_secs > 0.0 {
        total as f64 / window_secs
    } else {
        0.0
    };

    StatsReport {
        total,
        success,
        errors,
        min_ns,
        max_ns,
        mean_ns,
        p50_ns,
        p90_ns,
        p99_ns,
        p999_ns,
        actual_rps,
        window_secs,
    }
}

/// 格式化纳秒为人类可读的延迟字符串。
///
/// 自动选择合适单位：
/// - < 1µs: 纳秒
/// - < 1ms: 微秒
/// - < 1s: 毫秒
/// - >= 1s: 秒
fn fmt_latency(ns: u64) -> String {
    if ns < 1_000 {
        format!("{ns}ns")
    } else if ns < 1_000_000 {
        format!("{:.1}µs", ns as f64 / 1_000.0)
    } else if ns < 1_000_000_000 {
        format!("{:.1}ms", ns as f64 / 1_000_000.0)
    } else {
        format!("{:.2}s", ns as f64 / 1_000_000_000.0)
    }
}

/// 打印统计报告到 stdout。
fn print_report(report: &StatsReport, label: &str) {
    let error_rate = if report.total > 0 {
        report.errors as f64 / report.total as f64 * 100.0
    } else {
        0.0
    };

    println!(
        "\n=== {label} ===\n\
         window:      {window_s:.1}s\n\
         requests:    {total} (ok={success}, err={errors}, err_rate={err_rate:.2}%)\n\
         rps:         {rps:.0}\n\
         latency min: {min}  mean: {mean}\n\
         latency p50: {p50}  p90: {p90}  p99: {p99}  p99.9: {p999}\n\
         latency max: {max}",
        window_s = report.window_secs,
        total = report.total,
        success = report.success,
        errors = report.errors,
        err_rate = error_rate,
        rps = report.actual_rps,
        min = fmt_latency(report.min_ns),
        mean = fmt_latency(report.mean_ns as u64),
        p50 = fmt_latency(report.p50_ns),
        p90 = fmt_latency(report.p90_ns),
        p99 = fmt_latency(report.p99_ns),
        p999 = fmt_latency(report.p999_ns),
        max = fmt_latency(report.max_ns),
    );
}

// ---------------------------------------------------------------------------
// 统计收集器
// ---------------------------------------------------------------------------

/// 延迟样本统计收集器。
///
/// 运行在独立的 Tokio 任务中，通过 mpsc channel 接收 worker 发来的延迟样本。
/// 按 `report_interval` 周期性地计算并打印统计报告。
///
/// ## 共享状态
/// 使用 `Arc<Mutex<Vec<u64>>>` 存储全量延迟数据，供最终报告使用。
/// 每个报告窗口的样本从 channel 批量取出后独立计算，窗口间不累积。
struct StatsCollector {
    /// 接收 worker 发来的延迟样本
    rx: mpsc::UnboundedReceiver<LatencySample>,
    /// 全量延迟数据（仅存储成功请求的延迟用于最终报告）
    all_latencies: Arc<Mutex<Vec<u64>>>,
    /// 压测开始时间
    start: Instant,
    /// 累计请求数
    total_requests: u64,
    /// 累计成功数
    total_success: u64,
    /// 累计错误数
    total_errors: u64,
    /// 上一次报告时的请求数（用于计算窗口 RPS）
    last_report_total: u64,
    /// 上一次报告的时间
    last_report_time: Instant,
}

impl StatsCollector {
    /// 运行统计收集主循环。
    ///
    /// 持续从 channel 接收样本，按 `report_interval` 周期性输出报告。
    /// 当所有 worker 退出且 channel 关闭后，输出最终报告。
    async fn run(mut self, mut report_ticker: tokio::time::Interval) -> (Vec<u64>, u64, u64, u64) {
        // 当前窗口的延迟样本缓冲
        let mut window_latencies: Vec<LatencySample> = Vec::new();

        loop {
            tokio::select! {
                // 接收延迟样本
                sample = self.rx.recv() => {
                    match sample {
                        Some(s) => {
                            self.total_requests += 1;
                            if s.success {
                                self.total_success += 1;
                            } else {
                                self.total_errors += 1;
                            }
                            window_latencies.push(s);
                        }
                        // channel 已关闭（所有 sender 已 drop），输出最终报告
                        None => {
                            self.print_window_report(&window_latencies, "[final window]");
                            break;
                        }
                    }
                }
                // 定时报告
                _ = report_ticker.tick() => {
                    if !window_latencies.is_empty() {
                        self.print_window_report(&window_latencies, "interim");
                        window_latencies.clear();
                    }
                }
            }
        }

        // 返回全量延迟数据供最终报告
        let all = self.all_latencies.lock().unwrap().clone();
        (
            all,
            self.total_requests,
            self.total_success,
            self.total_errors,
        )
    }

    /// 打印当前窗口的统计报告，并将延迟数据追加到全量存储。
    fn print_window_report(&mut self, samples: &[LatencySample], label: &str) {
        let now = Instant::now();
        let window_secs = (now - self.last_report_time).as_secs_f64();
        let window_total = samples.len() as u64;
        let window_success = samples.iter().filter(|s| s.success).count() as u64;
        let window_errors = window_total - window_success;

        // 提取成功请求的延迟用于分位数计算
        let mut latencies: Vec<u64> = samples
            .iter()
            .filter(|s| s.success)
            .map(|s| s.latency_ns)
            .collect();
        latencies.sort_unstable();

        // 追加到全量存储（用于最终报告）
        {
            let mut all = self.all_latencies.lock().unwrap();
            all.extend(&latencies);
        }

        let report = compute_report(
            &latencies,
            window_total,
            window_success,
            window_errors,
            window_secs,
        );
        print_report(
            &report,
            &format!(
                "{label} [elapsed {:.0}s]",
                now.duration_since(self.start).as_secs_f64()
            ),
        );

        self.last_report_time = now;
        self.last_report_total = self.total_requests;
    }
}

// ---------------------------------------------------------------------------
// Worker 逻辑
// ---------------------------------------------------------------------------

/// HTTP Worker：通过 HTTP POST 发送 JSON 请求。
/// 支持 --side (buy/sell/mixed) 和 --batch-size（多命令单请求）。
async fn run_worker_http(
    worker_id: usize,
    args: Arc<Args>,
    client: Arc<Client>,
    per_worker_rps: u64,
    deadline: Instant,
    tx: mpsc::UnboundedSender<LatencySample>,
) {
    let interval_ns = 1_000_000_000u64 / per_worker_rps;
    let mut i = 0u64;
    let side_mode = args.side.clone();
    let batch_size = args.batch_size.max(1);
    let mut next_send = tokio::time::Instant::now();

    while Instant::now() < deadline {
        let order_id_base = worker_id as u64 * 1_000_000_000 + i * batch_size as u64;

        // 构造 batch_size 个命令的 JSON
        let mut commands_json = String::new();
        for j in 0..batch_size {
            if j > 0 {
                commands_json.push(',');
            }
            let order_id = order_id_base + j as u64;
            let side_str = match side_mode.as_str() {
                "sell" => "SELL",
                "mixed" if (i * batch_size as u64 + j as u64) % 2 == 0 => "BUY",
                "mixed" => "SELL",
                _ => "BUY",
            };
            commands_json.push_str(&format!(
                r#"{{"kind":"submit","account_id":1,"order_id":{order_id},"symbol":"BTCUSDT","side":"{side_str}","tif":"GTC","price_ticks":6800000000,"qty_lots":100}}"#
            ));
        }

        let body =
            format!(r#"{{"client_batch_id":"w-{worker_id}-{i}","commands":[{commands_json}]}}"#);

        let t0 = Instant::now();

        let result = client
            .post(&args.url)
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await;

        let latency_ns = t0.elapsed().as_nanos() as u64;

        // 判断请求是否成功：HTTP 2xx 且 body 包含 "status":"applied"
        let success = match result {
            Ok(resp) => {
                if !resp.status().is_success() {
                    false
                } else {
                    match resp.text().await {
                        Ok(body) => body.contains("\"status\":\"applied\""),
                        Err(_) => false,
                    }
                }
            }
            Err(_) => false,
        };

        let _ = tx.send(LatencySample {
            latency_ns,
            success,
        });

        i += 1;

        // 使用 sleep_until 精确控制速率，减少漂移
        next_send += Duration::from_nanos(interval_ns);
        tokio::time::sleep_until(next_send).await;
    }
}

/// UDS Worker：直连 engine，protobuf 帧协议。
/// 连接复用：connect 一次，循环 send→recv→send 直到出错或 deadline。
/// 支持 --side (buy/sell/mixed) 和 --batch-size（多命令单帧）。
async fn run_worker_uds(
    worker_id: usize,
    args: Arc<Args>,
    per_worker_rps: u64,
    deadline: Instant,
    tx: mpsc::UnboundedSender<LatencySample>,
    symbol: String,
) {
    let interval_ns = 1_000_000_000u64 / per_worker_rps;
    let socket_path = format!("/tmp/engine-{symbol}.sock");
    let mut i = 0u64;
    let side_mode = args.side.clone();
    let batch_size = args.batch_size.max(1);

    // 连接一次，失败时重试直到成功
    let mut stream = loop {
        match UnixStream::connect(&socket_path).await {
            Ok(s) => break s,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    };

    let mut next_send = tokio::time::Instant::now();

    while Instant::now() < deadline {
        let order_id_base = worker_id as u64 * 1_000_000_000 + i * batch_size as u64;

        let commands: Vec<Command> = (0..batch_size)
            .map(|j| {
                let order_id = order_id_base + j as u64;
                let side = match side_mode.as_str() {
                    "sell" => Side::Sell,
                    "mixed" if (i * batch_size as u64 + j as u64) % 2 == 0 => Side::Buy,
                    "mixed" => Side::Sell,
                    _ => Side::Buy,
                };
                Command::Submit(SubmitOrder {
                    account_id: 1,
                    order_id,
                    symbol: symbol.clone(),
                    side,
                    tif: TimeInForce::Gtc,
                    price_ticks: 6_800_000_000,
                    qty_lots: 100,
                })
            })
            .collect();

        let request = EngineBatchRequest {
            client_batch_id: format!("w-{worker_id}-{i}"),
            commands,
        };
        let payload = encode_engine_batch_request(&request);

        let t0 = Instant::now();

        // 在同一连接上 send → recv，检查 protobuf 响应的 status 字段
        let ok = match uds_write_frame(&mut stream, &payload).await {
            Ok(()) => match uds_read_frame(&mut stream).await {
                Ok(resp_bytes) => match decode_engine_batch_response(&resp_bytes) {
                    Ok(resp) => resp.status == "applied",
                    Err(_) => false,
                },
                Err(_) => false,
            },
            Err(_) => false,
        };

        // 连接断开则重连
        if !ok {
            if let Ok(new_stream) = UnixStream::connect(&socket_path).await {
                stream = new_stream;
            }
        }

        let _ = tx.send(LatencySample {
            latency_ns: t0.elapsed().as_nanos() as u64,
            success: ok,
        });

        i += 1;

        // 使用 sleep_until 精确控制速率，减少漂移
        next_send += Duration::from_nanos(interval_ns);
        tokio::time::sleep_until(next_send).await;
    }
}

/// UDS 帧写入（u32_le 长度前缀 + protobuf payload）。
async fn uds_write_frame(stream: &mut UnixStream, payload: &[u8]) -> anyhow::Result<()> {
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

/// UDS 帧读取（u32_le 长度前缀 + protobuf payload）。
async fn uds_read_frame(stream: &mut UnixStream) -> anyhow::Result<Vec<u8>> {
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

// ---------------------------------------------------------------------------
// 主函数
// ---------------------------------------------------------------------------

/// 启动负载生成器。
///
/// ## 执行流程
/// 1. 解析 CLI 参数（URL、RPS、持续时间、Worker 数量、报告间隔）
/// 2. 创建 HTTP 客户端和 mpsc channel
/// 3. 启动 stats collector 任务
/// 4. 启动 workers 个 Tokio 任务，在 deadline 前以固定速率发送请求
/// 5. 等待所有 worker 完成后，输出最终统计报告
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Arc::new(Args::parse());
    let is_uds = args.protocol == "uds";

    println!(
        "loadgen-rs: protocol={} target={}rps duration={}s workers={}",
        args.protocol, args.rps, args.seconds, args.workers
    );

    // 每个 worker 的请求速率 = 总 RPS / worker 数（至少 1）
    let per_worker_rps = (args.rps / args.workers as u64).max(1);
    let deadline = Instant::now() + Duration::from_secs(args.seconds);

    // 创建 mpsc channel：worker -> stats collector
    let (tx, rx) = mpsc::unbounded_channel();
    let all_latencies = Arc::new(Mutex::new(Vec::new()));

    let collector = StatsCollector {
        rx,
        all_latencies: all_latencies.clone(),
        start: Instant::now(),
        total_requests: 0,
        total_success: 0,
        total_errors: 0,
        last_report_total: 0,
        last_report_time: Instant::now(),
    };
    let report_ticker = tokio::time::interval(Duration::from_secs(args.report_interval));
    let report_ticker = {
        let mut t = report_ticker;
        t.reset();
        t
    };
    let collector_handle = tokio::spawn(async move { collector.run(report_ticker).await });

    // 启动 workers（根据协议选择不同的 worker 实现）
    let mut set = JoinSet::new();
    if is_uds {
        let symbols: Vec<String> = args
            .symbols
            .split(',')
            .map(|s| s.trim().to_string())
            .collect();
        for w in 0..args.workers {
            let args = args.clone();
            let tx = tx.clone();
            let symbol = symbols[w % symbols.len()].clone();
            set.spawn(run_worker_uds(
                w,
                args,
                per_worker_rps,
                deadline,
                tx,
                symbol,
            ));
        }
    } else {
        let client = Arc::new(Client::new());
        for w in 0..args.workers {
            let args = args.clone();
            let client = client.clone();
            let tx = tx.clone();
            set.spawn(run_worker_http(
                w,
                args,
                client,
                per_worker_rps,
                deadline,
                tx,
            ));
        }
    }

    // 等待所有 worker 完成
    while set.join_next().await.is_some() {}

    // 关闭 channel（drop 所有 sender），通知 collector 所有数据已发送完毕
    drop(tx);

    // 等待 collector 输出最终报告
    let (all_latencies_vec, total, success, errors) = collector_handle.await?;

    // =====================================================================
    // 最终报告
    // =====================================================================
    let total_secs = args.seconds as f64;
    let mut sorted = all_latencies_vec;
    sorted.sort_unstable();

    let final_report = compute_report(&sorted, total, success, errors, total_secs);
    print_report(&final_report, "FINAL SUMMARY");

    // 打印全链路延迟分布概览
    if !sorted.is_empty() {
        println!("\n--- Latency Distribution ---");
        println!(
            "  <1ms:     {:>6}  ({:.1}%)",
            sorted.iter().filter(|&&l| l < 1_000_000).count(),
            sorted.iter().filter(|&&l| l < 1_000_000).count() as f64 / sorted.len() as f64 * 100.0
        );
        println!(
            "  1-5ms:    {:>6}  ({:.1}%)",
            sorted
                .iter()
                .filter(|&&l| l >= 1_000_000 && l < 5_000_000)
                .count(),
            sorted
                .iter()
                .filter(|&&l| l >= 1_000_000 && l < 5_000_000)
                .count() as f64
                / sorted.len() as f64
                * 100.0
        );
        println!(
            "  5-10ms:   {:>6}  ({:.1}%)",
            sorted
                .iter()
                .filter(|&&l| l >= 5_000_000 && l < 10_000_000)
                .count(),
            sorted
                .iter()
                .filter(|&&l| l >= 5_000_000 && l < 10_000_000)
                .count() as f64
                / sorted.len() as f64
                * 100.0
        );
        println!(
            "  10-50ms:  {:>6}  ({:.1}%)",
            sorted
                .iter()
                .filter(|&&l| l >= 10_000_000 && l < 50_000_000)
                .count(),
            sorted
                .iter()
                .filter(|&&l| l >= 10_000_000 && l < 50_000_000)
                .count() as f64
                / sorted.len() as f64
                * 100.0
        );
        println!(
            "  50-100ms: {:>6}  ({:.1}%)",
            sorted
                .iter()
                .filter(|&&l| l >= 50_000_000 && l < 100_000_000)
                .count(),
            sorted
                .iter()
                .filter(|&&l| l >= 50_000_000 && l < 100_000_000)
                .count() as f64
                / sorted.len() as f64
                * 100.0
        );
        println!(
            "  >100ms:   {:>6}  ({:.1}%)",
            sorted.iter().filter(|&&l| l >= 100_000_000).count(),
            sorted.iter().filter(|&&l| l >= 100_000_000).count() as f64 / sorted.len() as f64
                * 100.0
        );
    }

    println!("\nloadgen-rs: done.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fmt_latency_chooses_correct_unit() {
        assert_eq!(fmt_latency(500), "500ns");
        assert_eq!(fmt_latency(1_500), "1.5µs");
        assert_eq!(fmt_latency(1_500_000), "1.5ms");
        assert_eq!(fmt_latency(1_500_000_000), "1.50s");
    }

    #[test]
    fn compute_percentiles_with_even_distribution() {
        // 1..=100 的延迟（纳秒）
        let sorted: Vec<u64> = (1..=100).collect();
        let report = compute_report(&sorted, 100, 100, 0, 10.0);

        assert_eq!(report.total, 100);
        assert_eq!(report.min_ns, 1);
        assert_eq!(report.max_ns, 100);
        // p50 = sorted[50] = 51 (0-based index: sorted[100*50/100]=sorted[50])
        assert_eq!(report.p50_ns, 51);
        // p90 = sorted[90] = 91
        assert_eq!(report.p90_ns, 91);
        // p99 = sorted[99] = 100
        assert_eq!(report.p99_ns, 100);
    }

    #[test]
    fn empty_samples_produces_zero_report() {
        let report = compute_report(&[], 0, 0, 0, 5.0);
        assert_eq!(report.total, 0);
        assert_eq!(report.min_ns, 0);
        assert_eq!(report.max_ns, 0);
    }

    #[test]
    fn single_sample_uses_same_value_for_all_percentiles() {
        let report = compute_report(&[1000], 1, 1, 0, 1.0);
        assert_eq!(report.p50_ns, 1000);
        assert_eq!(report.p99_ns, 1000);
        assert_eq!(report.p999_ns, 1000);
    }
}
