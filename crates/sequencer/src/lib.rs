//! # sequencer — 全局序号分配与批量提交
//!
//! ## 定位
//!
//! Sequencer 是整个系统的**顺序性守卫**。它负责：
//!
//! 1. **全局唯一递增序号分配**：每个通过风控的命令获得一个严格单调递增的 `Seq`
//! 2. **批量聚合**：将短时间内到达的命令聚合成一批，减少 journal 写入次数
//! 3. **命令日志写入**：先将命令持久化到 Journal，再转发给 MatchingCore
//!
//! ## 设计原理：Write-Ahead 排序
//!
//! ```text
//! 风控通过的命令
//!     │
//!     ▼
//! ┌──────────────┐
//! │  Sequencer   │  ← 单线程！必须是单点
//! │  (排序+日志)  │
//! └──────┬───────┘
//!        │ Sequenced<Command>
//!        ▼
//! ┌──────────────┐
//! │ MatchingCore │
//! └──────────────┘
//! ```
//!
//! 这种设计保证：**命令日志 = 完全可重放的权威输入事实**。
//! 崩溃后只需从快照 + 命令日志重放，即可重建完全一致的撮合状态。
//!
//! ## 批量策略
//!
//! 使用双条件触发批量关闭：
//! - **数量触发**：累积到 `max_batch` 条命令时关闭批次
//! - **时间触发**：第一条命令到达后超过 `max_wait` 时关闭批次
//!
//! 这样在低流量时不浪费延迟，高流量时充分利用聚合优势。

use std::time::{Duration, Instant};

use bytes::Bytes;
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};

use domain::{Command, Sequenced};
use journal::SegmentJournal;
use protocol::encode_sequenced_command;

/// 全局序号分配器与命令日志写入器。
///
/// 此结构应运行在专用 OS 线程上，不共享可变状态。
/// 序号从 `start_seq` 开始递增（恢复场景下从上次快照的 `seq + 1` 开始）。
pub struct Sequencer {
    /// 下一个要分配的序号
    next_seq: u64,
    /// 每批最多聚合的命令数
    max_batch: usize,
    /// 批次开启后最长等待时间（超过则关闭批次并提交）
    max_wait: Duration,
    /// 已处理批次数（用于定时刷盘策略）
    batch_count: u64,
    /// 跳过 journal 编码和写入（Unsafe 模式的直通优化）
    skip_journal: bool,
}

impl Sequencer {
    /// 创建新的 Sequencer 实例。
    ///
    /// ## 参数
    /// - `start_seq`: 起始序号（正常启动为 0，恢复启动为快照序号 + 1）
    /// - `max_batch`: 最大批量大小（64-256 对 10k/s 已足够）
    /// - `max_wait`: 最大批次等待时间（150-500µs 可严格控制 p99 延迟）
    pub fn new(start_seq: u64, max_batch: usize, max_wait: Duration) -> Self {
        Self {
            next_seq: start_seq,
            max_batch,
            max_wait,
            batch_count: 0,
            skip_journal: false,
        }
    }

    /// 设置跳过 journal 编码和写入（纯内存直通模式）。
    pub fn with_skip_journal(mut self, skip: bool) -> Self {
        self.skip_journal = skip;
        self
    }

    /// 启动 sequencer 主循环，阻塞当前线程直到输入 channel 关闭。
    ///
    /// ## 参数
    /// - `rx`: 接收风控通过后的 `Command`
    /// - `tx`: 发送已排序的 `Sequenced<Command>` 给 MatchingCore
    /// - `journal`: 命令日志写入器（可变借用，确保独占写入）
    ///
    /// ## 循环逻辑
    /// 1. 阻塞等待下一条命令
    /// 2. 在 `max_wait` 时间内尽可能多地收集命令（最多 `max_batch` 条）
    /// 3. 为批次中每条命令分配递增序号
    /// 4. 整批写入命令日志后，逐条发送给 MatchingCore
    ///
    /// ## 为什么先写日志再发送？
    /// 保证 MatchingCore 只会处理**已持久化**的命令。如果 journal 写入失败，
    /// 命令不会进入撮合——这是 crash recovery 正确性的基础。
    pub fn run(
        mut self,
        rx: Receiver<Command>,
        tx: Sender<Sequenced<Command>>,
        journal: &mut SegmentJournal,
    ) -> anyhow::Result<()> {
        self.run_inner(rx, tx, None, journal)
    }

    pub fn run_with_replica(
        mut self,
        rx: Receiver<Command>,
        tx: Sender<Sequenced<Command>>,
        replica_tx: Sender<Sequenced<Command>>,
        journal: &mut SegmentJournal,
    ) -> anyhow::Result<()> {
        self.run_inner(rx, tx, Some(replica_tx), journal)
    }

    fn run_inner(
        &mut self,
        rx: Receiver<Command>,
        tx: Sender<Sequenced<Command>>,
        replica_tx: Option<Sender<Sequenced<Command>>>,
        journal: &mut SegmentJournal,
    ) -> anyhow::Result<()> {
        loop {
            // Step 1: 阻塞等待第一条命令（批次起点）
            // 如果没有命令到达，线程在此阻塞，不消耗 CPU
            let first = match rx.recv() {
                Ok(cmd) => cmd,
                Err(_) => break, // channel 关闭，所有发送端已 drop，优雅退出
            };

            // 记录批次起始时间，用于后续的时间触发判断
            let started = Instant::now();
            let mut batch = vec![first];

            // Step 2: 贪婪收集——数量未满且时间未超时持续收集
            // 双条件触发：满足任一条件就关闭批次并提交
            while batch.len() < self.max_batch && started.elapsed() < self.max_wait {
                // 使用 50us 超时避免长阻塞，快速响应批次关闭条件
                // 如果使用 recv()（无超时），在低流量时可能无限等待第二条命令
                match rx.recv_timeout(Duration::from_micros(50)) {
                    Ok(cmd) => batch.push(cmd),
                    // Timeout：暂时无更多命令（可能流量较低）
                    Err(RecvTimeoutError::Timeout) => break,
                    // Disconnected：channel 已关闭，停止收集
                    Err(RecvTimeoutError::Disconnected) => break,
                }
            }

            // Step 3-4: 编码并写 journal（skip_journal 模式跳过）
            let batch_size = batch.len();
            let mut sequenced = Vec::with_capacity(batch_size);

            for cmd in batch {
                let seq = self.next_seq;
                self.next_seq += 1;
                sequenced.push(Sequenced { seq, inner: cmd });
            }

            if !self.skip_journal {
                let encoded: Vec<Bytes> = sequenced
                    .iter()
                    .map(|s| Bytes::from(encode_sequenced_command(s)))
                    .collect();

                let force_sync = self.batch_count % 8 == 0;
                self.batch_count += 1;
                let t0 = Instant::now();
                journal.append_batch(&encoded, force_sync)?;
                metrics::histogram!("command_journal_sync_seconds")
                    .record(t0.elapsed().as_secs_f64());
            }

            // 记录指标：批次大小
            metrics::histogram!("sequencer_batch_size").record(batch_size as f64);

            // Step 5: 发送给 MatchingCore
            for item in sequenced {
                if let Some(ref rep) = replica_tx {
                    let _ = rep.try_send(item.clone());
                }
                tx.send(item)?;
            }
        }

        Ok(())
    }
}
