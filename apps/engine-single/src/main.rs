//! # engine-single — 单交易对撮合引擎主进程（流水线模式）
//!
//! ## 定位
//!
//! Engine 是整个交易所系统的核心进程。本版本采用**流水线（pipeline）架构**：
//! 接受连接、派发命令、接收事件、持久化响应 被拆分为独立线程，实现并发处理。
//!
//! ## 线程模型
//!
//! | 线程              | 职责                                       |
//! |-------------------|--------------------------------------------|
//! | Main (accept)     | 接受 UDS 连接、读取请求、派发命令到 Sequencer |
//! | Sequencer         | 全局序号 + 命令日志写入                      |
//! | MatchingCore      | 撮合状态机                                   |
//! | Response Handler  | 接收事件、持久化事件日志、写回客户端响应       |
//!
//! ## 数据流
//!
//! ```text
//! API Ingress ──UDS──→ [Accept] ──cmd_tx──→ Sequencer ──sequenced_tx──→ MatchingCore
//!                         │                                                  │
//!                         │               ┌──────────────────────────────────┘
//!                         │               ▼ event_tx
//!                         │          [Response Handler] ──UDS──→ API Ingress
//!                         │               │
//!                         └─ pending_tx ──┘ (in-flight tracking)
//! ```

mod replica;

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use account::AccountShards;
use account::FreezeToken;
use anyhow::{Context, anyhow};
use bytes::Bytes;
use domain::{Command, EngineBatchResponse, Event, Side, TimeInForce};
use journal::read_segments;
use journal::{SegmentJournal, SyncMode};
use matching_core::MatchingCore;
use matching_core::{load_latest_snapshot_full, save_snapshot};
use protocol::decode_sequenced_command;
use protocol::{
    MAX_FRAME_BYTES, decode_engine_batch_request, encode_engine_batch_response, encode_event,
};
use redis::Commands;
use sequencer::Sequencer;
use serde_json::json;

// ---------------------------------------------------------------------------
// IdempotencyStore — 共享幂等缓存（跨 accept 线程 + response handler）
// ---------------------------------------------------------------------------

/// 幂等缓存，由 accept 线程和 response handler 共享。
///
/// - `cache`: client_batch_id → 已处理的事件批次（用于直接返回缓存响应）
/// - `in_flight`: 正在处理中的 client_batch_id（用于拒绝重复请求）
/// - `order`: 插入顺序（LRU 淘汰用）
struct IdempotencyStore {
    cache: HashMap<String, Vec<Vec<Event>>>,
    in_flight: HashSet<String>,
    order: VecDeque<String>,
}

/// 幂等缓存最大条目数（LRU 淘汰阈值）。
const IDEMPOTENCY_MAX: usize = 100_000;

// ---------------------------------------------------------------------------
// InFlight  — 正在处理中的请求
// ---------------------------------------------------------------------------

/// 一个正在等待撮合结果的请求。
///
/// accept 线程将其推入 pending 队列，response handler 线程消费队列。
/// 由于 Sequencer → MatchingCore → 事件输出的顺序与命令输入顺序一致，
/// 使用 FIFO 队列即可正确路由事件，无需按 seq 查找。
struct InFlight {
    /// 响应发送通道（accept 线程阻塞等待此通道上的响应）
    response_tx: crossbeam_channel::Sender<EngineBatchResponse>,
    /// 客户端批次幂等键
    client_batch_id: String,
    /// 该批次包含的命令数（决定需要接收多少个事件批次）
    command_count: usize,
    /// 已收到的事件批次数
    events_received: usize,
    /// 已收集的事件批次
    event_batches: Vec<Vec<Event>>,
    /// 预冻结凭证（按命令顺序），用于撤单/拒单时 rollback
    freeze_tokens: Vec<(u64, FreezeToken)>, // (order_id, token)
}

// ---------------------------------------------------------------------------
// main — 组装并启动流水线
// ---------------------------------------------------------------------------

fn main() -> anyhow::Result<()> {
    // 初始化可观测性：tracing + Prometheus metrics server
    observability::init_tracing();
    let metrics_handle = observability::install_metrics();
    let metrics_addr = observability::metrics_addr();
    let handle = metrics_handle.clone();
    let addr = metrics_addr.clone();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build metrics tokio runtime");
        rt.block_on(observability::serve_metrics(handle, &addr));
    });

    println!("engine-single: starting up (pipeline mode)...");

    // 创建 journal 目录
    let journal_dir = engine_journal_dir();
    fs::create_dir_all(&journal_dir).context("create journal directory")?;

    // 打开日志文件（Balanced 模式：生产默认，每 8 批刷盘一次）
    let sync_mode = SyncMode::Balanced;
    let max_segment_bytes: u64 = std::env::var("JOURNAL_SEGMENT_MB")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(256u64)
        * 1024
        * 1024;
    let keep_segments: usize = std::env::var("JOURNAL_KEEP_SEGMENTS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8);
    let mut cmd_journal = SegmentJournal::open(
        &journal_dir,
        "command",
        sync_mode,
        max_segment_bytes,
        keep_segments,
    )
    .context("open command journal")?;
    let event_journal = SegmentJournal::open(
        &journal_dir,
        "event",
        sync_mode,
        max_segment_bytes,
        keep_segments,
    )
    .context("open event journal")?;

    // 异步 event journal：bounded channel 连接 response handler → journal writer
    let (journal_tx, journal_rx) = crossbeam_channel::bounded::<(Vec<Bytes>, bool)>(1024);

    // 创建流水线通道（bounded 环形缓冲区，背压防 OOM）
    let (cmd_tx, cmd_rx) = crossbeam_channel::bounded::<Command>(4096);
    let (sequenced_tx, sequenced_rx) = crossbeam_channel::bounded(262144);
    let sequenced_tx_replica = sequenced_tx.clone();
    let (event_tx, event_rx) = crossbeam_channel::bounded(262144);
    // pending_tx：accept 线程 → response handler 线程
    let (pending_tx, pending_rx) = crossbeam_channel::bounded::<InFlight>(1024);

    // 共享幂等缓存
    let idempotency_store = Arc::new(Mutex::new(IdempotencyStore {
        cache: HashMap::with_capacity(1024),
        in_flight: HashSet::with_capacity(1024),
        order: VecDeque::with_capacity(1024),
    }));

    // 复制通道（leader→follower 命令流）
    let replica_port: Option<u16> = std::env::var("REPLICA_PORT")
        .ok()
        .and_then(|s| s.parse().ok());
    let replica_leader = std::env::var("REPLICA_LEADER").ok();
    let (replica_tx, replica_rx) = crossbeam_channel::bounded::<domain::Sequenced<Command>>(65536);

    // 启动 Sequencer 线程
    let skip_journal = matches!(sync_mode, SyncMode::Unsafe);
    let snapshot_dir = journal_dir.join("snapshot");
    fs::create_dir_all(&snapshot_dir).ok();

    // 尝试从快照恢复
    let (start_seq, restored_orders) =
        if let Some((seq, snap)) = load_latest_snapshot_full(&snapshot_dir) {
            println!(
                "engine-single: recovered from snapshot, seq={seq}, orders={} accounts={}",
                snap.orders.len(),
                snap.accounts.len()
            );
            (seq, snap.orders.len())
        } else {
            (0, 0)
        };
    println!("engine-single: start_seq={start_seq}, restored_orders={restored_orders}");

    // --- 账户分片初始化 ---
    let shard_count: usize = std::env::var("ACCOUNT_SHARDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8);
    let account_shards = Arc::new(AccountShards::new(shard_count));

    // 从快照恢复账户状态
    if let Some((_, snap)) = load_latest_snapshot_full(&snapshot_dir) {
        if !snap.accounts.is_empty() {
            account_shards.restore_from_snapshot(&snap.accounts);
            println!(
                "engine-single: restored {} accounts from snapshot",
                snap.accounts.len()
            );
        }
    }

    // 测试种子账户（环境变量 TEST_SEED_ACCOUNTS）
    if let Ok(val) = std::env::var("TEST_SEED_ACCOUNTS") {
        for pair in val.split(',') {
            let parts: Vec<&str> = pair.split(':').collect();
            if parts.len() >= 2 {
                let id: u64 = parts[0].trim().parse().unwrap_or(0);
                let cash: i128 = parts
                    .get(1)
                    .and_then(|s| s.trim().parse().ok())
                    .unwrap_or(0);
                let base: i128 = parts
                    .get(2)
                    .and_then(|s| s.trim().parse().ok())
                    .unwrap_or(0);
                let mut shard = account_shards.route(id).lock();
                let acct = shard.accounts.entry(id).or_default();
                acct.cash_free = cash;
                acct.base_free = base;
            }
        }
        println!(
            "engine-single: {} shards, test accounts seeded",
            shard_count
        );
    }

    let sequencer_thread = thread::spawn(move || {
        pin_current_thread("sequencer", 1);
        let seq = Sequencer::new(start_seq, 256, Duration::from_micros(500))
            .with_skip_journal(skip_journal);
        let seq_out = sequenced_tx.clone();
        seq.run_with_replica(cmd_rx, seq_out, replica_tx, &mut cmd_journal)
    });

    // 准备 MatchingCore：从快照恢复 + 命令日志回放
    let symbol = engine_symbol();
    let core = if let Some((seq, snap)) = load_latest_snapshot_full(&snapshot_dir) {
        let mut c = MatchingCore::from_snapshot(&symbol, &snap, 100_000);
        // 回放快照之后的命令日志，重建崩溃前状态
        if let Ok(frames) = read_segments(&journal_dir, "command") {
            let mut replayed = 0u64;
            for frame in &frames {
                if let Ok(cmd) = decode_sequenced_command(&frame.payload) {
                    if cmd.seq >= seq {
                        c.apply(cmd);
                        replayed += 1;
                    }
                }
            }
            if replayed > 0 {
                println!("engine-single: replayed {replayed} commands from command journal");
            }
        }
        c
    } else {
        MatchingCore::new(&symbol, 100_000)
    };

    let matching_rx = sequenced_rx;
    let snapshot_dir_clone = snapshot_dir.clone();
    let matching_thread = thread::spawn(move || {
        pin_current_thread("matching", 2);
        core.run_with_events(matching_rx, event_tx, Some(snapshot_dir_clone));
    });

    // 启动 Response Handler 线程（消费事件、持久化、结算、写回客户端）
    let response_shards = account_shards.clone();
    let response_tx = journal_tx.clone();
    let response_idempotency = idempotency_store.clone();
    let response_thread = thread::spawn(move || {
        pin_current_thread("response", 3);
        run_response_handler(
            event_rx,
            pending_rx,
            response_tx,
            response_shards,
            response_idempotency,
        )
    });

    // 启动 Journal Writer 线程
    let journal_thread = thread::spawn(move || journal_writer_thread(journal_rx, event_journal));

    // 跨机房复制
    if let Some(port) = replica_port {
        thread::spawn(move || replica::start_replica_sender(replica_rx, port));
        println!("engine-single: replica sender on port {port}");
    }
    if let Some(ref leader) = replica_leader {
        println!("engine-single: replica receiver following {leader}");
        let f_tx = sequenced_tx_replica;
        let addr = leader.clone();
        thread::spawn(move || replica::start_replica_receiver(f_tx, &addr));
    }

    // 绑定 UDS socket
    let socket_path = engine_socket_path();
    let listener = bind_engine_socket(&socket_path)?;
    // 设为非阻塞，配合 shutdown flag 实现优雅关闭
    listener.set_nonblocking(true)?;
    println!("engine-single: listening on {socket_path}");

    // 优雅关闭：Ctrl+C 设置 shutdown flag，触发 drain 流程
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_flag = shutdown.clone();
    ctrlc::set_handler(move || {
        println!("\nengine-single: received SIGINT, shutting down gracefully...");
        shutdown_flag.store(true, Ordering::SeqCst);
    })
    .context("set ctrlc handler")?;

    // =====================================================================
    // Accept 循环：每连接 spawn 线程，shutdown 时退出
    // =====================================================================
    loop {
        if shutdown.load(Ordering::SeqCst) {
            println!("engine-single: drain started, stopping accept...");
            break;
        }
        match listener.accept() {
            Ok((stream, _)) => {
                let tx = cmd_tx.clone();
                let px = pending_tx.clone();
                let acct = account_shards.clone();
                let idem = idempotency_store.clone();
                thread::spawn(move || {
                    if let Err(err) = accept_and_dispatch(stream, &tx, &px, &acct, &idem) {
                        eprintln!("engine-single: dispatch failed: {err:#}");
                    }
                });
            }
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                // 非阻塞模式无连接，短暂休眠避免忙等
                thread::sleep(Duration::from_millis(10));
                continue;
            }
            Err(err) => {
                eprintln!("engine-single: accept failed: {err}");
                break;
            }
        }
    }

    // 关闭命令发送端，触发 Sequencer 和 Response Handler 退出
    println!("engine-single: draining pipeline...");
    drop(cmd_tx);
    drop(pending_tx);

    // 等待所有线程退出
    sequencer_thread
        .join()
        .map_err(|_| anyhow!("sequencer thread panicked"))?
        .context("sequencer failed")?;
    matching_thread
        .join()
        .map_err(|_| anyhow!("matching thread panicked"))?;
    response_thread
        .join()
        .map_err(|_| anyhow!("response handler panicked"))?
        .context("response handler failed")?;
    journal_thread
        .join()
        .map_err(|_| anyhow!("journal writer panicked"))?
        .context("journal writer failed")?;

    // --- 关闭前保存完整快照（含账户状态） ---
    // MatchingCore::run_with_events 已保存仅含订单簿的快照；此处加载后补充账户并覆写。
    if let Some((_, snap)) = load_latest_snapshot_full(&snapshot_dir) {
        let core = MatchingCore::from_snapshot(&symbol, &snap, 100_000);
        let accounts_snap = account_shards.to_snapshot();
        let _ = save_snapshot(
            &core.book,
            snap.last_seq,
            &snapshot_dir,
            Some(&accounts_snap),
        );
        println!(
            "engine-single: final snapshot with {} accounts saved at seq {}",
            accounts_snap.len(),
            snap.last_seq
        );
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// accept_and_dispatch — 读请求、幂等检查、跨分片预冻结、派发命令、入队 pending
// ---------------------------------------------------------------------------

/// 在单个 UDS 连接上循环读取多个请求。
///
/// 每个请求：
/// 1. 幂等检查（共享 IdempotencyStore）
/// 2. 跨分片预冻结（按分片索引排序加锁，避免死锁）
/// 3. 派发到 Sequencer
/// 4. 入队 pending（含 response_tx 通道）
/// 5. 阻塞等待 response handler 的响应，写回客户端
///
/// 连接关闭或读错误时退出循环。
fn accept_and_dispatch(
    mut stream: UnixStream,
    cmd_tx: &crossbeam_channel::Sender<Command>,
    pending_tx: &crossbeam_channel::Sender<InFlight>,
    account_shards: &AccountShards,
    idempotency_store: &Arc<Mutex<IdempotencyStore>>,
) -> anyhow::Result<()> {
    stream.set_nonblocking(false)?;

    loop {
        // --- 读取请求帧 ---
        let frame = match read_frame(&mut stream) {
            Ok(f) => f,
            Err(_) => break, // 连接关闭或读错误
        };
        let request = match decode_engine_batch_request(&frame) {
            Ok(r) => r,
            Err(_) => break,
        };
        let command_count = request.commands.len();

        // --- 幂等检查（P0: 在预冻结之前检查，防止重复请求改变状态） ---
        if !request.client_batch_id.is_empty() {
            let mut store = idempotency_store.lock().unwrap();
            // 检查是否已有缓存响应
            if let Some(cached) = store.cache.get(&request.client_batch_id) {
                let response = EngineBatchResponse {
                    status: "applied".to_string(),
                    client_batch_id: request.client_batch_id.clone(),
                    command_count,
                    event_batches: cached.clone(),
                };
                let _ = write_frame(&mut stream, &encode_engine_batch_response(&response));
                metrics::counter!("ingress_requests_total").increment(1);
                continue; // 继续处理同一连接上的下一个请求
            }
            // 检查是否正在处理中
            if store.in_flight.contains(&request.client_batch_id) {
                let response = EngineBatchResponse {
                    status: "error".to_string(),
                    client_batch_id: request.client_batch_id.clone(),
                    command_count,
                    event_batches: vec![vec![Event::Rejected {
                        seq: None,
                        order_id: None,
                        reason: "duplicate batch in flight".to_string(),
                    }]],
                };
                let _ = write_frame(&mut stream, &encode_engine_batch_response(&response));
                continue;
            }
            // 标记为处理中
            store.in_flight.insert(request.client_batch_id.clone());
        }

        // --- 跨分片预冻结（P1: 按分片索引排序加锁，避免死锁） ---
        let mut freeze_tokens = Vec::with_capacity(command_count);

        // 将订单按所属分片分组
        let mut shard_orders: HashMap<usize, Vec<&domain::SubmitOrder>> = HashMap::new();
        for cmd in &request.commands {
            let order = match cmd {
                Command::Submit(o) => Some(o),
                Command::Amend { submit: o, .. } => Some(o),
                Command::Cancel(_) => None,
            };
            if let Some(o) = order {
                let shard_idx = account_shards.route_idx(o.account_id);
                shard_orders.entry(shard_idx).or_default().push(o);
            }
        }

        // 按分片索引升序遍历，逐个加锁并预冻结（分片内批量处理）
        let mut shard_indices: Vec<usize> = shard_orders.keys().copied().collect();
        shard_indices.sort_unstable();

        let mut freeze_failed = false;
        let mut freeze_error: Option<(u64, String)> = None;

        for shard_idx in shard_indices {
            let orders = &shard_orders[&shard_idx];
            let mut shard = account_shards.shard_by_idx(shard_idx).lock();
            for order in orders {
                match shard.try_pre_freeze(order) {
                    Ok(token) => freeze_tokens.push((order.order_id, token)),
                    Err(reason) => {
                        freeze_failed = true;
                        freeze_error = Some((order.order_id, reason.to_string()));
                        break;
                    }
                }
            }
            if freeze_failed {
                break;
            }
        }

        if freeze_failed {
            // 回滚已成功的冻结
            for (_, token) in &freeze_tokens {
                account_shards
                    .route(token.account_id)
                    .lock()
                    .rollback(token);
            }

            // 从 in_flight 中移除
            if !request.client_batch_id.is_empty() {
                idempotency_store
                    .lock()
                    .unwrap()
                    .in_flight
                    .remove(&request.client_batch_id);
            }

            let (oid, reason) = freeze_error.unwrap();
            let response = EngineBatchResponse {
                status: "error".to_string(),
                client_batch_id: request.client_batch_id.clone(),
                command_count,
                event_batches: vec![vec![Event::Rejected {
                    seq: None,
                    order_id: Some(oid),
                    reason,
                }]],
            };
            let _ = write_frame(&mut stream, &encode_engine_batch_response(&response));
            continue;
        }

        // --- 派发命令到 Sequencer ---
        for cmd in request.commands {
            cmd_tx
                .send(cmd)
                .map_err(|_| anyhow!("sequencer input channel closed"))?;
        }

        // --- 创建响应通道并入队 pending ---
        let (response_tx, response_rx) = crossbeam_channel::bounded(1);
        pending_tx
            .send(InFlight {
                response_tx,
                client_batch_id: request.client_batch_id,
                command_count,
                events_received: 0,
                event_batches: Vec::with_capacity(command_count),
                freeze_tokens,
            })
            .map_err(|_| anyhow!("response handler channel closed"))?;

        // --- 阻塞等待响应 ---
        let response = match response_rx.recv() {
            Ok(r) => r,
            Err(_) => {
                // response handler 已关闭
                break;
            }
        };

        write_frame(&mut stream, &encode_engine_batch_response(&response))?;
        // 继续循环，处理同一连接上的下一个请求
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// run_response_handler — 事件消费者 + 持久化 + 响应
// ---------------------------------------------------------------------------

/// Response Handler 主循环。
///
/// 独占事件日志（event_journal），负责：
/// 1. 从 event_rx 接收撮合事件批次
/// 2. 按 FIFO 顺序路由到对应的 InFlight 请求
/// 3. 当请求完成后，持久化事件并通过 response_tx 通道发回响应
/// 4. IOC/FOK 部分成交后按比例释放冻结资金
fn run_response_handler(
    event_rx: crossbeam_channel::Receiver<Vec<Event>>,
    pending_rx: crossbeam_channel::Receiver<InFlight>,
    journal_tx: crossbeam_channel::Sender<(Vec<Bytes>, bool)>,
    account_shards: Arc<AccountShards>,
    idempotency_store: Arc<Mutex<IdempotencyStore>>,
) -> anyhow::Result<()> {
    let mut pending: VecDeque<InFlight> = VecDeque::new();
    let mut response_count: u64 = 0;
    let export_path: Option<String> = std::env::var("EVENT_EXPORT_PATH").ok();

    // 跨批次冻结注册表：order_id → FreezeToken（用于 Canceled 时 rollback / 部分释放）
    let mut freeze_registry: HashMap<u64, FreezeToken> = HashMap::with_capacity(1024);

    // 连接 Redis 行情推送（失败不阻塞）
    let mut redis_conn = redis::Client::open(
        std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379/".into()),
    )
    .map_err(|e| eprintln!("engine-single: redis client failed: {e}"))
    .ok()
    .and_then(|c| {
        c.get_connection()
            .map_err(|e| eprintln!("engine-single: redis connect failed: {e}"))
            .ok()
    });
    if redis_conn.is_some() {
        println!("engine-single: market data publishing to Redis enabled");
    }

    loop {
        // 批量 drain pending 队列
        let mut drained = 0;
        while drained < 256 {
            match pending_rx.try_recv() {
                Ok(req) => {
                    pending.push_back(req);
                    drained += 1;
                }
                Err(_) => break,
            }
        }

        if pending.is_empty() {
            match pending_rx.recv() {
                Ok(req) => pending.push_back(req),
                Err(_) => break,
            }
            continue;
        }

        let events = match event_rx.recv() {
            Ok(e) => e,
            Err(_) => break,
        };

        metrics::histogram!("event_batch_size").record(events.len() as f64);

        let req = &mut pending[0];
        req.events_received += 1;
        req.event_batches.push(events);

        if req.events_received == req.command_count {
            let req = pending.pop_front().unwrap();
            let client_batch_id = req.client_batch_id.clone();

            // 成交结算：遍历所有事件，对 Trade 事件执行资金划转
            for batch in &req.event_batches {
                for event in batch {
                    if let Event::Trade {
                        maker_account_id,
                        taker_account_id,
                        maker_side,
                        price_ticks,
                        qty_lots,
                        ..
                    } = event
                    {
                        account_shards.settle_trade(
                            *maker_account_id,
                            *taker_account_id,
                            *maker_side,
                            *price_ticks,
                            *qty_lots,
                        );
                    }
                }
            }

            // 冻结释放
            // - Rejected 事件：同批次 rollback（全额回滚）
            // - Canceled 事件：跨批次处理
            //   - GTC：全额 rollback
            //   - IOC/FOK：部分释放（按撤销数量比例释放冻结资金）
            for batch in &req.event_batches {
                for event in batch {
                    match event {
                        Event::Rejected {
                            order_id: Some(oid),
                            ..
                        } => {
                            for (f_oid, token) in &req.freeze_tokens {
                                if f_oid == oid {
                                    account_shards
                                        .route(token.account_id)
                                        .lock()
                                        .rollback(token);
                                    break;
                                }
                            }
                        }
                        Event::Canceled {
                            order_id, canceled, ..
                        } => {
                            if let Some(token) = freeze_registry.remove(order_id) {
                                match token.tif {
                                    TimeInForce::Ioc | TimeInForce::Fok => {
                                        // IOC/FOK：按比例释放未成交部分的冻结
                                        let (cash_release, base_release) = match token.side {
                                            Side::Buy => {
                                                (token.price_ticks as i128 * *canceled as i128, 0)
                                            }
                                            Side::Sell => (0, *canceled as i128),
                                        };
                                        account_shards
                                            .route(token.account_id)
                                            .lock()
                                            .release_partial(
                                                token.account_id,
                                                cash_release,
                                                base_release,
                                            );
                                    }
                                    _ => {
                                        // GTC / PostOnly：全额回滚
                                        account_shards
                                            .route(token.account_id)
                                            .lock()
                                            .rollback(&token);
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }

            // 行情推送：Trade 事件 → Redis Pub/Sub
            if let Some(ref mut conn) = redis_conn {
                for batch in &req.event_batches {
                    for event in batch {
                        if let Event::Trade {
                            seq,
                            maker_order_id,
                            taker_order_id,
                            price_ticks,
                            qty_lots,
                            maker_side,
                            ..
                        } = event
                        {
                            let msg = json!({
                                "seq": seq,
                                "symbol": "BTCUSDT",
                                "maker_order_id": maker_order_id,
                                "taker_order_id": taker_order_id,
                                "maker_side": format!("{maker_side:?}"),
                                "price_ticks": price_ticks,
                                "qty_lots": qty_lots,
                            })
                            .to_string();
                            let _: Result<(), _> = conn.publish("trades:BTCUSDT", &msg);
                            metrics::counter!("market_data_trades_published").increment(1);
                        }
                    }
                }
            }

            response_count += 1;

            // 异步持久化：编码事件并通过 channel 发送给 journal writer 线程
            {
                let encoded: Vec<Bytes> = req
                    .event_batches
                    .iter()
                    .flat_map(|events| events.iter().map(|e| Bytes::from(encode_event(e))))
                    .collect();
                if !encoded.is_empty() {
                    let force_sync = response_count % 8 == 0;
                    // 非阻塞 send，channel 满时反压
                    journal_tx
                        .send((encoded, force_sync))
                        .map_err(|_| anyhow!("event journal channel closed"))?;
                }
            }

            // 事件导出：EVENT_EXPORT_PATH 环境变量指定 JSON Lines 文件路径
            if let Some(ref path) = export_path {
                if let Ok(mut file) = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                {
                    use std::io::Write;
                    for batch in &req.event_batches {
                        for event in batch {
                            let _ = serde_json::to_writer(&mut file, event);
                            let _ = file.write_all(b"\n");
                        }
                    }
                }
            }

            if std::env::var("VERBOSE_EVENTS").as_deref() == Ok("1") {
                for batch in &req.event_batches {
                    for event in batch {
                        println!("event: {event:?}");
                    }
                }
            }

            metrics::gauge!("response_pending_depth").set(pending.len() as f64);

            let response = EngineBatchResponse {
                status: "applied".to_string(),
                client_batch_id: client_batch_id.clone(),
                command_count: req.command_count,
                event_batches: req.event_batches.clone(),
            };

            // 通过 channel 发回响应给 accept 线程
            let _ = req.response_tx.send(response);

            // 更新共享幂等缓存（LRU 淘汰）
            if !client_batch_id.is_empty() {
                let mut store = idempotency_store.lock().unwrap();
                // LRU 淘汰：超出容量时移除最旧条目
                if store.cache.len() >= IDEMPOTENCY_MAX {
                    if let Some(oldest) = store.order.pop_front() {
                        store.cache.remove(&oldest);
                    }
                }
                store.order.push_back(client_batch_id.clone());
                store
                    .cache
                    .insert(client_batch_id.clone(), req.event_batches.clone());
                // 从 in_flight 中移除
                store.in_flight.remove(&client_batch_id);
            }

            metrics::counter!("ingress_requests_total").increment(1);

            // 注册冻结凭证：Accepted 事件 → freeze_registry
            for batch in req.event_batches.iter() {
                for event in batch {
                    if let Event::Accepted { order_id, .. } = event {
                        // 查找此命令对应的 freeze token
                        for (oid, token) in &req.freeze_tokens {
                            if *oid == *order_id {
                                freeze_registry.insert(*order_id, token.clone());
                                break;
                            }
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// journal_writer_thread — 异步事件日志持久化
// ---------------------------------------------------------------------------

/// 独立线程，从 channel 接收已编码的事件批次并写入 event journal。
///
/// 与 response handler 解耦：响应不再等待 fdatasync 完成。
/// Bounded channel (1024) 提供背压——journal 跟不上时反压 response handler。
fn journal_writer_thread(
    rx: crossbeam_channel::Receiver<(Vec<Bytes>, bool)>,
    mut journal: SegmentJournal,
) -> anyhow::Result<()> {
    pin_current_thread("journal_writer", 6);
    loop {
        match rx.recv() {
            Ok((encoded, force_sync)) => {
                let t0 = std::time::Instant::now();
                journal
                    .append_batch(&encoded, force_sync)
                    .context("event journal append")?;
                metrics::histogram!("event_journal_sync_seconds")
                    .record(t0.elapsed().as_secs_f64());
            }
            Err(_) => break, // channel closed, shutdown
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// I/O helpers
// ---------------------------------------------------------------------------

fn bind_engine_socket(path: &str) -> anyhow::Result<UnixListener> {
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(err).with_context(|| format!("remove stale socket {path}")),
    }
    UnixListener::bind(path).with_context(|| format!("bind engine socket {path}"))
}

fn write_frame(stream: &mut UnixStream, payload: &[u8]) -> anyhow::Result<()> {
    if payload.len() > MAX_FRAME_BYTES {
        anyhow::bail!("frame_too_large");
    }
    stream.write_all(&(payload.len() as u32).to_le_bytes())?;
    stream.write_all(payload)?;
    stream.flush()?;
    Ok(())
}

fn read_frame(stream: &mut UnixStream) -> anyhow::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > MAX_FRAME_BYTES {
        anyhow::bail!("frame_too_large");
    }
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload)?;
    Ok(payload)
}

fn engine_socket_path() -> String {
    std::env::var("ENGINE_SOCKET_PATH")
        .unwrap_or_else(|_| format!("/tmp/engine-{}.sock", engine_symbol()))
}

fn engine_symbol() -> String {
    std::env::var("ENGINE_SYMBOL").unwrap_or_else(|_| "BTCUSDT".to_string())
}

/// 将当前线程绑定到指定 CPU 核心。
///
/// 优先读环境变量 `ENGINE_{NAME}_CORE`（大写），否则用 `default_core`。
/// macOS 上 `core_affinity` 设置 QoS hint，Linux 上做硬绑定。
fn pin_current_thread(name: &str, default_core: usize) {
    let env_key = format!("ENGINE_{}_CORE", name.to_uppercase());
    let core_id: usize = std::env::var(&env_key)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default_core);

    let core_ids = core_affinity::get_core_ids().unwrap_or_default();
    if let Some(core) = core_ids.get(core_id % core_ids.len().max(1)) {
        if core_affinity::set_for_current(*core) {
            println!("engine-single: {name} thread pinned to core {core_id}");
        }
    }
}

fn engine_journal_dir() -> PathBuf {
    std::env::var("ENGINE_JOURNAL_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(format!("journal/{}", engine_symbol())))
}
