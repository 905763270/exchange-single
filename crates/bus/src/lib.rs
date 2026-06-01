//! # bus — 事件批量投递与多下游 fanout
//!
//! ## 定位
//!
//! BatchBus 负责将 MatchingCore 产生的事件**批量广播**到多个下游消费者。
//! 典型下游包括：
//!
//! - Projection Workers（Postgres 批量投影）
//! - Market Data（Redis Pub/Sub 行情推送）
//! - WebSocket Fanout（实时订单簿 / 成交推送）
//! - 审计日志
//!
//! ## 设计决策
//!
//! ### 批量而非逐条
//!
//! 热路径里如果把事件一条条发给下游，会导致：
//! - 大量 mpsc channel 操作（每次都有原子操作开销）
//! - 下游频繁唤醒（CPU 缓存 miss）
//! - 无法利用 PostgreSQL COPY 的批量优势
//!
//! ### Arc<[Event]> 共享不可变切片
//!
//! 使用 `Arc<[Event]>`（而非 `Vec<Event>`）的好处：
//! - 多个下游共享同一份数据，避免逐条 clone
//! - `Arc<[Event]>` 是只读的，无需担心下游修改
//! - `.into()` 从 `Vec<Event>` 转换成 `Arc<[Event]>` 是一次堆分配

use std::sync::Arc;

use tokio::sync::mpsc;

use domain::Event;

/// 批量事件总线。
///
/// 持有多个下游 channel 的发送端。`publish()` 时向所有下游发送同一批次的共享引用。
///
/// 使用 `Clone` 派生允许在不同上下文（如多个异步任务）中持有相同总线引用。
#[derive(Clone)]
pub struct BatchBus {
    /// 下游消费者的发送端列表
    sinks: Vec<mpsc::Sender<Arc<[Event]>>>,
}

impl BatchBus {
    /// 创建总线实例。
    ///
    /// ## 参数
    /// - `sinks`: 下游 channel 的发送端。每个 sink 代表一个独立的下游消费者。
    pub fn new(sinks: Vec<mpsc::Sender<Arc<[Event]>>>) -> Self {
        Self { sinks }
    }

    /// 向所有下游广播一批事件。
    ///
    /// ## 参数
    /// - `batch`: 一批待广播的事件
    ///
    /// ## 返回值
    /// 如果任一 sink 的 channel 已关闭（接收端 drop），返回 `SendError`。
    ///
    /// ## 注意
    /// - `Vec<Event>` 通过 `.into()` 转换为 `Arc<[Event]>`，所有下游共享同一份数据
    /// - `Arc::clone()` 只增加引用计数，不复制数据，成本极低
    /// - 如果某个下游处理慢，其 channel 的 backpressure 会使得 `send().await` 等待
    ///   生产环境应为每个下游设置有界 channel 缓冲区，避免慢消费者阻塞整个广播
    pub async fn publish(
        &self,
        batch: Vec<Event>,
    ) -> Result<(), mpsc::error::SendError<Arc<[Event]>>> {
        // Vec<Event> -> Arc<[Event]>：一次堆分配，所有下游共享同一份不可变数据
        let shared: Arc<[Event]> = batch.into();
        // 向每个下游 channel 发送 Arc 的克隆（clone 只增加引用计数，不复制数据）
        // 如果某个下游处理慢产生 backpressure，会使得 send().await 等待
        // 生产环境应为每个下游设置有界 channel 缓冲区，避免慢消费者阻塞整个广播
        for sink in &self.sinks {
            sink.send(shared.clone()).await?;
        }
        Ok(())
    }
}
