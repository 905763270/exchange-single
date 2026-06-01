//! # matching-core — 撮合引擎核心
//!
//! ## 架构定位
//!
//! 这是整个交易所系统最关键的热路径组件。MatchingCore 满足以下硬约束：
//!
//! - **单线程消费**：通过 `crossbeam_channel::Receiver` 接收已排序的命令，顺序执行
//! - **确定性**：相同输入 → 相同输出，这是崩溃恢复和重放的基石
//! - **无锁**：不与任何其他线程共享可变状态
//!
//! ## 撮合规则（Price-Time Priority）
//!
//! 1. Taker 订单到达后，从对手方最优价位开始逐档 (level) 匹配
//! 2. 同价位内按 FIFO 顺序逐单匹配（Maker 先挂单优先成交）
//! 3. Taker 数量耗尽或价格不满足条件时停止
//! 4. GTC 剩余挂入订单簿；IOC 剩余丢弃
//!
//! ## 事件流
//!
//! 每次 `apply()` 调用返回一个 `Vec<Event>`，包含：
//! - 至少一条 `Accepted`（下单）或 `Canceled`/`Rejected`（撤单）
//! - 零或多条 `Trade`（每次撮合产生一条）
//! - 可选一条 `Open`（GTC 剩余挂单）
//!
//! 生产环境中这些事件应送入 Event Journal 持久化，再通过 BatchBus 广播。

use crossbeam_channel::{Receiver, Sender};
use domain::{
    Command, Event, PriceTicks, QtyLots, Seq, Sequenced, Side, Snapshot, SubmitOrder, TimeInForce,
};
use orderbook::OrderBook;
use std::path::PathBuf;
use std::time::{Duration, Instant};

/// 撮合引擎核心。
///
/// 持有单一交易对的订单簿，通过 `apply()` 消费已排序的命令并产生事件。
/// 对单 symbol 场景，整个进程只需一个 MatchingCore 实例。
pub struct MatchingCore {
    /// 交易对标识（如 "BTCUSDT"），主要用于诊断和日志
    pub symbol: String,
    /// 订单簿（买卖双向价格档位 + 订单索引）
    pub book: OrderBook,
}

impl MatchingCore {
    // -----------------------------------------------------------------------
    // 构造
    // -----------------------------------------------------------------------

    /// 创建新的撮合引擎实例。
    ///
    /// ## 参数
    /// - `symbol`: 交易对标识
    /// - `order_cap`: 订单簿预分配容量，避免运行时扩容产生的延迟抖动
    pub fn new(symbol: impl Into<String>, order_cap: usize) -> Self {
        Self {
            symbol: symbol.into(),
            book: OrderBook::with_capacity(order_cap),
        }
    }

    /// 从快照恢复撮合引擎。
    pub fn from_snapshot(symbol: impl Into<String>, snap: &Snapshot, order_cap: usize) -> Self {
        Self {
            symbol: symbol.into(),
            book: OrderBook::from_snapshot(snap, order_cap),
        }
    }

    // -----------------------------------------------------------------------
    // 主事件循环 — 阻塞式逐条消费
    // -----------------------------------------------------------------------

    /// 启动撮合主循环，阻塞当前线程直到 channel 关闭。
    ///
    /// ## 工作流程
    /// 1. 从 `rx` 接收 `Sequenced<Command>`（已排序、已写入命令日志）
    /// 2. 调用 `apply()` 执行撮合，产生事件列表
    /// 3. 丢弃事件输出。生产环境通常应改用 `run_with_events()`。
    ///
    /// ## 线程模型
    /// 此方法应运行在专用 OS 线程上（非 Tokio worker），
    /// 建议通过 `core_affinity` 绑定到独立核心以消除调度抖动。
    pub fn run(mut self, rx: Receiver<Sequenced<Command>>) {
        while let Ok(cmd) = rx.recv() {
            let _events = self.apply(cmd);
        }
    }

    /// 启动撮合主循环（批处理 drain 模式）。
    ///
    /// 一次 drain 最多 64 条命令批量 apply，但逐条 send 事件（兼容现有响应处理器）。
    /// 主要优化：减少 sequenced_rx.recv() 调用次数 ~64x。
    pub fn run_with_events(
        mut self,
        rx: Receiver<Sequenced<Command>>,
        event_tx: Sender<Vec<Event>>,
        snapshot_dir: Option<PathBuf>,
    ) {
        let mut last_seq: u64 = 0;
        let snapshot_interval = Duration::from_secs(
            std::env::var("SNAPSHOT_INTERVAL_SECS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(30),
        );
        let mut last_snapshot = Instant::now();

        while let Ok(first) = rx.recv() {
            let mut cmds = vec![first];
            while cmds.len() < 64 {
                match rx.try_recv() {
                    Ok(cmd) => cmds.push(cmd),
                    Err(_) => break,
                }
            }
            for cmd in cmds {
                last_seq = cmd.seq;
                let events = self.apply(cmd);
                if event_tx.send(events).is_err() {
                    if let Some(ref dir) = snapshot_dir {
                        let _ = save_snapshot(&self.book, last_seq, dir, None);
                    }
                    return;
                }
            }
            // 定期快照：每 N 秒或每 10 万条命令保存一次（仅订单簿，账户由 engine 层管理）
            if last_seq > 0
                && (last_snapshot.elapsed() >= snapshot_interval || last_seq % 100_000 == 0)
            {
                if let Some(ref dir) = snapshot_dir {
                    let _ = save_snapshot(&self.book, last_seq, dir, None);
                }
                last_snapshot = Instant::now();
            }
        }
        // 退出前保存最终快照
        if let Some(ref dir) = snapshot_dir {
            let _ = save_snapshot(&self.book, last_seq, dir, None);
        }
    }

    // -----------------------------------------------------------------------
    // 命令分发 — 下单 vs 撤单
    // -----------------------------------------------------------------------

    /// 对一条已排序的命令执行撮合逻辑。
    ///
    /// ## 返回值
    /// 事件列表。调用方负责持久化和广播。
    ///
    /// ## 确定性保证
    /// 此方法是纯函数——只依赖 `self` 和 `cmd`，不依赖任何外部状态或随机性。
    /// 给定相同的 `OrderBook` 状态和 `cmd`，输出完全确定。
    pub fn apply(&mut self, cmd: Sequenced<Command>) -> Vec<Event> {
        // 记录撮合耗时
        let t0 = Instant::now();

        let events = match cmd.inner {
            Command::Cancel(c) => {
                // 撤单路径：尝试从订单簿中移除订单
                // cancel() 验证 account_id 归属后，返回 Some(qty) 表示成功撤销
                if let Some(canceled) = self.book.cancel(c.order_id, c.account_id) {
                    // 撤单成功 -> Canceled 事件
                    vec![Event::Canceled {
                        seq: cmd.seq,
                        order_id: c.order_id,
                        canceled,
                    }]
                } else {
                    // 订单不在订单簿中（已成交/已撤销/ID 无效）
                    // 注意：即使撤单失败也消耗一个 seq，保证序号连续性
                    vec![Event::Rejected {
                        seq: Some(cmd.seq),
                        order_id: Some(c.order_id),
                        reason: "order_not_found".into(),
                    }]
                }
            }
            // 下单路径
            Command::Submit(s) => self.match_submit(cmd.seq, s),
            // 改单路径：内部展开为 cancel + new
            Command::Amend { cancel, submit } => {
                let mut events =
                    if let Some(canceled) = self.book.cancel(cancel.order_id, cancel.account_id) {
                        vec![Event::Canceled {
                            seq: cmd.seq,
                            order_id: cancel.order_id,
                            canceled,
                        }]
                    } else {
                        vec![Event::Rejected {
                            seq: Some(cmd.seq),
                            order_id: Some(cancel.order_id),
                            reason: "order_not_found".into(),
                        }]
                    };
                events.extend(self.match_submit(cmd.seq, submit));
                events
            }
        };

        // 记录指标：撮合耗时（秒）
        let elapsed = t0.elapsed().as_secs_f64();
        metrics::histogram!("matching_apply_seconds").record(elapsed);

        // 记录指标：活跃订单数
        let live_count = self.book.orders.len() as f64;
        metrics::gauge!("orderbook_live_orders").set(live_count);

        // 记录指标：最优买卖价
        if let Some(bid) = self.book.best_bid() {
            metrics::gauge!("best_bid_ticks").set(bid as f64);
        }
        if let Some(ask) = self.book.best_ask() {
            metrics::gauge!("best_ask_ticks").set(ask as f64);
        }

        events
    }

    // -----------------------------------------------------------------------
    // FOK 辅助：计算最大可成交量
    // -----------------------------------------------------------------------

    /// 计算给定价格和数量下最大可成交数量，不实际修改订单簿。
    fn max_fillable_qty(&self, side: Side, price_ticks: PriceTicks, qty_lots: QtyLots) -> QtyLots {
        let mut remaining = qty_lots;
        match side {
            Side::Buy => {
                for (&ask_px, level) in self.book.asks.iter() {
                    if ask_px > price_ticks {
                        break;
                    }
                    if level.total_qty >= remaining {
                        return qty_lots;
                    }
                    remaining -= level.total_qty;
                }
            }
            Side::Sell => {
                for (key, level) in self.book.bids.iter() {
                    let bid_px = key.0;
                    if bid_px < price_ticks {
                        break;
                    }
                    if level.total_qty >= remaining {
                        return qty_lots;
                    }
                    remaining -= level.total_qty;
                }
            }
        }
        qty_lots - remaining
    }

    // -----------------------------------------------------------------------
    // 撮合核心算法 — match_submit
    // -----------------------------------------------------------------------

    /// 撮合一条新订单与对手方订单簿。
    ///
    /// ## 算法流程
    ///
    /// ### 买方 Taker（bid 侧）
    /// ```text
    /// while taker.qty > 0:
    ///     best_ask = min(卖盘价格)
    ///     if best_ask > taker.price_ticks:  // 价格不交叉，停止
    ///         break
    ///     maker = 卖盘最优价档位队首订单
    ///     traded = min(maker.remaining, taker.qty)
    ///     // 双方数量递减，产生 Trade 事件
    ///     if maker.remaining == 0:  移除 maker
    ///     if 档位为空:              移除档位
    /// ```
    ///
    /// ### 卖方 Taker（ask 侧）
    /// 对称逻辑，方向相反。
    ///
    /// ### 撮合后处理
    /// - GTC 订单剩余挂入订单簿
    /// - IOC 订单剩余丢弃（不产生 Open 事件）
    ///
    /// ## 复杂度
    /// 最坏 O(k × m)，其中 k 是扫过的档位数，m 是每个档位的平均订单数。
    /// 正常情况下档位很浅，近似 O(1) per trade。
    fn match_submit(&mut self, seq: Seq, mut taker: SubmitOrder) -> Vec<Event> {
        // =================================================================
        // POST_ONLY 检查：必须在进入撮合循环前判断
        // =================================================================
        if taker.tif == TimeInForce::PostOnly {
            let would_cross = match taker.side {
                Side::Buy => self
                    .book
                    .best_ask()
                    .map_or(false, |px| px <= taker.price_ticks),
                Side::Sell => self
                    .book
                    .best_bid()
                    .map_or(false, |px| px >= taker.price_ticks),
            };
            if would_cross {
                return vec![Event::Rejected {
                    seq: Some(seq),
                    order_id: Some(taker.order_id),
                    reason: "post_only_would_cross".to_string(),
                }];
            }
        }

        // =================================================================
        // FOK 检查：验证是否可全额成交（不实际执行撮合）
        // =================================================================
        if taker.tif == TimeInForce::Fok {
            let fillable = self.max_fillable_qty(taker.side, taker.price_ticks, taker.qty_lots);
            if fillable < taker.qty_lots {
                return vec![Event::Rejected {
                    seq: Some(seq),
                    order_id: Some(taker.order_id),
                    reason: "fok_cannot_fill".to_string(),
                }];
            }
        }

        // 无论是否成交，下单命令首先产生 Accepted 事件（已通过风控且已排序）
        let mut out = vec![Event::Accepted {
            seq,
            order_id: taker.order_id,
        }];

        // 撮合阶段：taker 与对手方订单簿逐档、逐单匹配
        // Taker(主动方) <-> Maker(对手方被动单)
        match taker.side {
            // =================================================================
            // 买方 Taker（bid）：遍历卖盘（asks），从最低价开始向上扫盘
            // 逻辑：taker买价越高越好，从最低卖价开始匹配（价格优先）
            // =================================================================
            Side::Buy => {
                while taker.qty_lots > 0 {
                    // ① 定价：获取最优卖价，检查价格是否交叉（买价 >= 卖价即可成交）
                    let best_ask = match self.book.best_ask() {
                        Some(px) if px <= taker.price_ticks => px,
                        _ => break, // 无卖盘或价格不交叉，停止撮合
                    };

                    // ② 选单：取最优卖价档位的队首 maker（FIFO 时间优先）
                    let level = self.book.asks.get_mut(&best_ask).unwrap();
                    let maker_slot = *level.fifo.front().unwrap();
                    let maker = self.book.orders.get_mut(maker_slot).unwrap();

                    // ③ 定盘：成交量 = min(卖单剩余, 买单剩余)
                    let traded = maker.remaining.min(taker.qty_lots);
                    // ④ 执行：双方数量递减，档位总量同步递减
                    maker.remaining -= traded;
                    taker.qty_lots -= traded;
                    level.total_qty -= traded;

                    // ⑤ 记录：产生 Trade 事件（成交价格 = maker 的挂单价）
                    let maker_account_id = maker.account_id;
                    let maker_side = maker.side;
                    out.push(Event::Trade {
                        seq,
                        maker_order_id: maker.order_id,
                        maker_account_id,
                        taker_order_id: taker.order_id,
                        taker_account_id: taker.account_id,
                        maker_side,
                        price_ticks: best_ask,
                        qty_lots: traded,
                    });

                    // ⑥ 清理：Maker 被完全消耗时，从三层结构中依次移除
                    if maker.remaining == 0 {
                        let maker_id = maker.order_id;
                        level.fifo.pop_front(); // ① 从档位 FIFO 队首弹出
                        self.book.id_index.remove(&maker_id); // ② 从 OrderId 索引删除
                        self.book.orders.remove(maker_slot); // ③ 从 Slab 内存池释放
                    }

                    // ⑦ 清理：档位已空（所有 maker 均已消耗），删除整个 price level
                    if level.fifo.is_empty() {
                        self.book.asks.remove(&best_ask);
                    }
                    // 循环继续：taker还有剩余数量且下一最优卖价仍满足价格条件
                }
            }

            // =================================================================
            // 卖方 Taker（ask）：遍历买盘（bids），从最高价开始向下扫盘
            // 逻辑：taker卖价越低越好，从最高买价开始匹配（价格优先）
            // =================================================================
            Side::Sell => {
                while taker.qty_lots > 0 {
                    // ① 定价：获取最优买价，检查是否交叉（卖价 <= 买价即可成交）
                    let best_bid = match self.book.best_bid() {
                        Some(px) if px >= taker.price_ticks => px,
                        _ => break, // 无买盘或价格不交叉，停止撮合
                    };

                    // ② 选单：买盘用 Reverse 包装实现降序 BTreeMap
                    //    查找时必须用相同的 Reverse 构造 key（Reverse(best_bid)）
                    let key = std::cmp::Reverse(best_bid);
                    let level = self.book.bids.get_mut(&key).unwrap();
                    let maker_slot = *level.fifo.front().unwrap();
                    let maker = self.book.orders.get_mut(maker_slot).unwrap();

                    // ③ 定盘 + ④ 执行：成交量取双方剩余的最小值
                    let traded = maker.remaining.min(taker.qty_lots);
                    maker.remaining -= traded;
                    taker.qty_lots -= traded;
                    level.total_qty -= traded;

                    // ⑤ 记录：成交价格 = maker 的挂单价
                    let maker_account_id = maker.account_id;
                    let maker_side = maker.side;
                    out.push(Event::Trade {
                        seq,
                        maker_order_id: maker.order_id,
                        maker_account_id,
                        taker_order_id: taker.order_id,
                        taker_account_id: taker.account_id,
                        maker_side,
                        price_ticks: best_bid,
                        qty_lots: traded,
                    });

                    // ⑥ 清理：Maker 完全消耗，三层移除
                    if maker.remaining == 0 {
                        let maker_id = maker.order_id;
                        level.fifo.pop_front(); // ① FIFO 队首弹出
                        self.book.id_index.remove(&maker_id); // ② 索引删除
                        self.book.orders.remove(maker_slot); // ③ Slab 释放
                    }

                    // ⑦ 清理：档位清空，删除整个 price level
                    if level.fifo.is_empty() {
                        self.book.bids.remove(&key);
                    }
                    // 循环继续：taker还有剩余且下一最佳买价仍满足价格条件
                }
            }
        }

        // =====================================================================
        // 撮合后处理：剩余数量根据 TIF（Time In Force）决定生命周期
        // =====================================================================
        if taker.qty_lots > 0 {
            match taker.tif {
                TimeInForce::Gtc | TimeInForce::PostOnly => {
                    // GTC / PostOnly：剩余数量挂入订单簿
                    // taker 的 side/price_ticks 保持不变，仅 qty_lots 被撮合步骤修改过
                    let remaining = taker.qty_lots;
                    self.book.insert_resting(taker);
                    // 产生 Open 事件，通知下游新挂单的产生
                    out.push(Event::Open {
                        seq,
                        order_id: match &out[0] {
                            // out[0] 必定是 Accepted 事件（在函数开头 push 的）
                            Event::Accepted { order_id, .. } => *order_id,
                            _ => unreachable!(),
                        },
                        remaining,
                    });
                }
                TimeInForce::Ioc | TimeInForce::Fok => {
                    // IOC / FOK：剩余数量直接丢弃，必须显式产生 Canceled 事件
                    // 避免下游（风控/结算）将冻结数量挂起，导致资金永久锁定
                    out.push(Event::Canceled {
                        seq,
                        order_id: taker.order_id,
                        canceled: taker.qty_lots,
                    });
                }
            }
        }
        // 如果完全成交（taker.qty_lots == 0），不产生 Open 事件
        // 外部可通过 Trade 事件的总 qty_lots 是否等于原始下单量来判断是否完全成交

        out
    }
}

/// 保存订单簿快照到文件（可选包含账户状态）。
pub fn save_snapshot(
    book: &OrderBook,
    last_seq: u64,
    dir: &PathBuf,
    accounts: Option<&[domain::AccountSnapshot]>,
) -> anyhow::Result<()> {
    let mut snap = book.to_snapshot(last_seq);
    if let Some(accts) = accounts {
        snap.accounts = accts.to_vec();
    }
    let json = serde_json::to_string(&snap)?;
    // 先写临时文件再原子重命名，避免写出半截快照
    let tmp = dir.join(format!(".snap-{last_seq:012}.tmp"));
    let path = dir.join(format!("snap-{last_seq:012}.json"));
    std::fs::write(&tmp, json)?;
    std::fs::rename(&tmp, &path)?;
    // 确保目录项落盘
    if let Ok(f) = std::fs::File::open(dir) {
        let _ = f.sync_all();
    }
    println!(
        "engine-single: snapshot saved seq={last_seq} orders={} accounts={} to {}",
        snap.orders.len(),
        snap.accounts.len(),
        path.display()
    );
    Ok(())
}

/// 加载最新的快照，返回 last_seq+1（即恢复时应从该序号开始重放）。
pub fn load_latest_snapshot(dir: &PathBuf) -> Option<u64> {
    let mut entries: Vec<_> = std::fs::read_dir(dir)
        .ok()?
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("snap-"))
        .collect();
    entries.sort_by_key(|e| e.file_name());
    let latest = entries.last()?;
    let json = std::fs::read_to_string(latest.path()).ok()?;
    let snap: domain::Snapshot = serde_json::from_str(&json).ok()?;
    println!(
        "engine-single: loaded snapshot seq={} with {} orders",
        snap.last_seq,
        snap.orders.len()
    );
    Some(snap.last_seq + 1)
}

/// 加载最新快照，返回 (last_seq+1, 订单簿快照)。
/// 用于恢复时重建 MatchingCore 状态。
pub fn load_latest_snapshot_full(dir: &PathBuf) -> Option<(u64, domain::Snapshot)> {
    let mut entries: Vec<_> = std::fs::read_dir(dir)
        .ok()?
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("snap-"))
        .collect();
    entries.sort_by_key(|e| e.file_name());
    let latest = entries.last()?;
    let json = std::fs::read_to_string(latest.path()).ok()?;
    let snap: domain::Snapshot = serde_json::from_str(&json).ok()?;
    println!(
        "engine-single: loaded snapshot seq={} with {} orders",
        snap.last_seq,
        snap.orders.len()
    );
    Some((snap.last_seq + 1, snap))
}

#[cfg(test)]
mod tests {
    use super::*;
    use domain::{CancelOrder, OrderId, PriceTicks, QtyLots};

    fn submit(
        order_id: OrderId,
        side: Side,
        price_ticks: PriceTicks,
        qty_lots: QtyLots,
        tif: TimeInForce,
    ) -> SubmitOrder {
        SubmitOrder {
            account_id: 1,
            order_id,
            symbol: "BTCUSDT".to_string(),
            side,
            tif,
            price_ticks,
            qty_lots,
        }
    }

    fn submit_cmd(seq: Seq, order: SubmitOrder) -> Sequenced<Command> {
        Sequenced {
            seq,
            inner: Command::Submit(order),
        }
    }

    fn cancel_cmd(seq: Seq, order_id: OrderId) -> Sequenced<Command> {
        Sequenced {
            seq,
            inner: Command::Cancel(CancelOrder {
                account_id: 1,
                order_id,
                symbol: "BTCUSDT".to_string(),
            }),
        }
    }

    /// GTC 买单在不交叉时挂入订单簿。
    ///
    /// 场景：空订单簿中提交 buy@100 GTC 订单。
    /// 预期：产生 Accepted + Open 事件，订单被挂入买盘。
    #[test]
    fn gtc_order_rests_when_book_does_not_cross() {
        let mut core = MatchingCore::new("BTCUSDT", 8);

        let events = core.apply(submit_cmd(
            1,
            submit(10, Side::Buy, 100, 7, TimeInForce::Gtc),
        ));

        assert!(matches!(
            events.as_slice(),
            [
                Event::Accepted {
                    seq: 1,
                    order_id: 10
                },
                Event::Open {
                    seq: 1,
                    order_id: 10,
                    remaining: 7
                },
            ]
        ));
        assert_eq!(core.book.best_bid(), Some(100));
        assert_eq!(core.book.best_ask(), None);
        assert!(core.book.id_index.contains_key(&10));
    }

    /// 买单与休眠卖单完全撮合（相同数量）。
    ///
    /// 场景：先挂 sell@100 (qty=5) GTC，再提交 buy@110 (qty=5) GTC。
    /// 预期：以 maker 价格 100 成交全部 5 手，买卖双方均从订单簿移除。
    #[test]
    fn buy_order_crosses_resting_sell_at_maker_price() {
        let mut core = MatchingCore::new("BTCUSDT", 8);
        core.apply(submit_cmd(
            1,
            submit(10, Side::Sell, 100, 5, TimeInForce::Gtc),
        ));

        let events = core.apply(submit_cmd(
            2,
            submit(20, Side::Buy, 110, 5, TimeInForce::Gtc),
        ));

        assert!(matches!(
            events.as_slice(),
            [
                Event::Accepted {
                    seq: 2,
                    order_id: 20
                },
                Event::Trade {
                    seq: 2,
                    maker_order_id: 10,
                    taker_order_id: 20,
                    maker_account_id: 1,
                    taker_account_id: 1,
                    maker_side: Side::Sell,
                    price_ticks: 100,
                    qty_lots: 5,
                },
            ]
        ));
        assert_eq!(core.book.best_bid(), None);
        assert_eq!(core.book.best_ask(), None);
        assert!(!core.book.id_index.contains_key(&10));
        assert!(!core.book.id_index.contains_key(&20));
    }

    /// Taker 数量大于 Maker 时，Taker 剩余部分挂单。
    ///
    /// 场景：先挂 sell@100 (qty=5) GTC，再提交 buy@110 (qty=8) GTC。
    /// 预期：成交 5 手（消耗全部卖单），Taker 剩余 3 手挂入买盘。
    #[test]
    fn partial_fill_rests_remaining_taker_quantity() {
        let mut core = MatchingCore::new("BTCUSDT", 8);
        core.apply(submit_cmd(
            1,
            submit(10, Side::Sell, 100, 5, TimeInForce::Gtc),
        ));

        let events = core.apply(submit_cmd(
            2,
            submit(20, Side::Buy, 110, 8, TimeInForce::Gtc),
        ));

        assert!(matches!(
            events.as_slice(),
            [
                Event::Accepted {
                    seq: 2,
                    order_id: 20
                },
                Event::Trade { qty_lots: 5, .. },
                Event::Open {
                    seq: 2,
                    order_id: 20,
                    remaining: 3
                },
            ]
        ));
        assert_eq!(core.book.best_bid(), Some(110));
        assert_eq!(core.book.best_ask(), None);

        let slot = *core
            .book
            .id_index
            .get(&20)
            .expect("taker remainder should rest");
        assert_eq!(core.book.orders[slot].remaining, 3);
    }

    /// Taker 数量小于 Maker 时，Maker 剩余部分保留在订单簿。
    ///
    /// 场景：先挂 sell@100 (qty=10) GTC，再提交 buy@110 (qty=4) IOC。
    /// 预期：仅成交 4 手，Maker 保留 6 手（total_qty 和 remaining 均正确更新）。
    #[test]
    fn partial_fill_reduces_resting_maker_quantity() {
        let mut core = MatchingCore::new("BTCUSDT", 8);
        core.apply(submit_cmd(
            1,
            submit(10, Side::Sell, 100, 10, TimeInForce::Gtc),
        ));

        let events = core.apply(submit_cmd(
            2,
            submit(20, Side::Buy, 110, 4, TimeInForce::Ioc),
        ));

        assert!(matches!(
            events.as_slice(),
            [
                Event::Accepted {
                    seq: 2,
                    order_id: 20
                },
                Event::Trade {
                    maker_order_id: 10,
                    taker_order_id: 20,
                    qty_lots: 4,
                    ..
                },
            ]
        ));

        let slot = *core.book.id_index.get(&10).expect("maker should remain");
        assert_eq!(core.book.orders[slot].remaining, 6);
        assert_eq!(
            core.book
                .asks
                .get(&100)
                .expect("ask level should remain")
                .total_qty,
            6
        );
    }

    /// 验证价格-时间优先：同价位遵循 FIFO 顺序。
    ///
    /// 场景：挂两个 sell@100 (qty=10) 订单（#10 先、#11 后），
    /// 再提交 buy@100 (qty=15) IOC。
    /// 预期：#10 先成交 10 手并完全移除，#11 再成交 5 手且剩余 5 手。
    #[test]
    fn price_time_priority_matches_fifo_at_same_price() {
        let mut core = MatchingCore::new("BTCUSDT", 8);
        core.apply(submit_cmd(
            1,
            submit(10, Side::Sell, 100, 10, TimeInForce::Gtc),
        ));
        core.apply(submit_cmd(
            2,
            submit(11, Side::Sell, 100, 10, TimeInForce::Gtc),
        ));

        let events = core.apply(submit_cmd(
            3,
            submit(20, Side::Buy, 100, 15, TimeInForce::Ioc),
        ));

        assert!(matches!(
            events.as_slice(),
            [
                Event::Accepted {
                    seq: 3,
                    order_id: 20
                },
                Event::Trade {
                    maker_order_id: 10,
                    qty_lots: 10,
                    ..
                },
                Event::Trade {
                    maker_order_id: 11,
                    qty_lots: 5,
                    ..
                },
            ]
        ));
        assert!(!core.book.id_index.contains_key(&10));
        let slot = *core
            .book
            .id_index
            .get(&11)
            .expect("second maker should remain");
        assert_eq!(core.book.orders[slot].remaining, 5);
    }

    /// IOC 订单无法成交时产生 Canceled 事件（避免剩余数量冻结）。
    ///
    /// 场景：空订单簿提交 buy@100 (qty=5) IOC。
    /// 预期：产生 Accepted + Canceled(canceled=5)，订单不出现在订单簿中。
    #[test]
    fn ioc_order_discards_unfilled_quantity() {
        let mut core = MatchingCore::new("BTCUSDT", 8);

        let events = core.apply(submit_cmd(
            1,
            submit(20, Side::Buy, 100, 5, TimeInForce::Ioc),
        ));

        assert!(matches!(
            events.as_slice(),
            [
                Event::Accepted {
                    seq: 1,
                    order_id: 20
                },
                Event::Canceled {
                    seq: 1,
                    order_id: 20,
                    canceled: 5,
                },
            ]
        ));
        assert_eq!(core.book.best_bid(), None);
        assert!(!core.book.id_index.contains_key(&20));
    }

    /// 撤销已存在的挂单。
    ///
    /// 场景：先挂 buy@100 (qty=7) GTC，再撤销该订单。
    /// 预期：返回 Canceled 事件，订单从订单簿完全移除（best_bid 变为 None）。
    #[test]
    fn cancel_existing_order_removes_it_from_book() {
        let mut core = MatchingCore::new("BTCUSDT", 8);
        core.apply(submit_cmd(
            1,
            submit(10, Side::Buy, 100, 7, TimeInForce::Gtc),
        ));

        let events = core.apply(cancel_cmd(2, 10));

        assert!(matches!(
            events.as_slice(),
            [Event::Canceled {
                seq: 2,
                order_id: 10,
                canceled: 7
            },]
        ));
        assert_eq!(core.book.best_bid(), None);
        assert!(!core.book.id_index.contains_key(&10));
    }

    /// 撤销不存在的订单返回 Rejected 事件。
    ///
    /// 场景：空订单簿中撤销 order_id=999。
    /// 预期：返回 Rejected 事件，reason="order_not_found"。
    #[test]
    fn cancel_missing_order_is_rejected() {
        let mut core = MatchingCore::new("BTCUSDT", 8);

        let events = core.apply(cancel_cmd(1, 999));

        assert!(matches!(events.as_slice(), [
            Event::Rejected {
                seq: Some(1),
                order_id: Some(999),
                reason,
            },
        ] if reason == "order_not_found"));
    }

    // =====================================================================
    // POST_ONLY 测试
    // =====================================================================

    /// POST_ONLY 买单在不交叉时挂入订单簿。
    #[test]
    fn post_only_rests_when_no_cross() {
        let mut core = MatchingCore::new("BTCUSDT", 8);
        let events = core.apply(submit_cmd(
            1,
            submit(10, Side::Buy, 100, 5, TimeInForce::PostOnly),
        ));
        assert!(matches!(
            events.as_slice(),
            [
                Event::Accepted { order_id: 10, .. },
                Event::Open {
                    order_id: 10,
                    remaining: 5,
                    ..
                },
            ]
        ));
    }

    /// POST_ONLY 买单在会交叉时被拒绝。
    #[test]
    fn post_only_rejected_when_would_cross() {
        let mut core = MatchingCore::new("BTCUSDT", 8);
        core.apply(submit_cmd(
            1,
            submit(10, Side::Sell, 100, 5, TimeInForce::Gtc),
        ));
        let events = core.apply(submit_cmd(
            2,
            submit(20, Side::Buy, 110, 5, TimeInForce::PostOnly),
        ));
        assert!(matches!(events.as_slice(), [
            Event::Rejected { order_id: Some(20), reason, .. },
        ] if reason == "post_only_would_cross"));
        assert!(core.book.id_index.contains_key(&10)); // maker still there
    }

    /// POST_ONLY 卖单在会交叉时被拒绝。
    #[test]
    fn post_only_sell_rejected_when_would_cross() {
        let mut core = MatchingCore::new("BTCUSDT", 8);
        core.apply(submit_cmd(
            1,
            submit(10, Side::Buy, 100, 5, TimeInForce::Gtc),
        ));
        let events = core.apply(submit_cmd(
            2,
            submit(20, Side::Sell, 90, 5, TimeInForce::PostOnly),
        ));
        assert!(matches!(events.as_slice(), [
            Event::Rejected { order_id: Some(20), reason, .. },
        ] if reason == "post_only_would_cross"));
    }

    // =====================================================================
    // FOK 测试
    // =====================================================================

    /// FOK 可全额成交时全部成交。
    #[test]
    fn fok_fills_when_sufficient_liquidity() {
        let mut core = MatchingCore::new("BTCUSDT", 8);
        core.apply(submit_cmd(
            1,
            submit(10, Side::Sell, 100, 5, TimeInForce::Gtc),
        ));
        let events = core.apply(submit_cmd(
            2,
            submit(20, Side::Buy, 110, 3, TimeInForce::Fok),
        ));
        assert!(matches!(
            events.as_slice(),
            [
                Event::Accepted { order_id: 20, .. },
                Event::Trade { qty_lots: 3, .. },
            ]
        ));
    }

    /// FOK 流动性不足时整单拒绝。
    #[test]
    fn fok_rejected_when_insufficient_liquidity() {
        let mut core = MatchingCore::new("BTCUSDT", 8);
        core.apply(submit_cmd(
            1,
            submit(10, Side::Sell, 100, 5, TimeInForce::Gtc),
        ));
        let events = core.apply(submit_cmd(
            2,
            submit(20, Side::Buy, 110, 10, TimeInForce::Fok),
        ));
        assert!(matches!(events.as_slice(), [
            Event::Rejected { order_id: Some(20), reason, .. },
        ] if reason == "fok_cannot_fill"));
        assert!(core.book.id_index.contains_key(&10)); // maker untouched
    }

    /// FOK 空订单簿时拒绝。
    #[test]
    fn fok_rejected_when_empty_book() {
        let mut core = MatchingCore::new("BTCUSDT", 8);
        let events = core.apply(submit_cmd(
            1,
            submit(10, Side::Buy, 100, 5, TimeInForce::Fok),
        ));
        assert!(matches!(events.as_slice(), [
            Event::Rejected { order_id: Some(10), reason, .. },
        ] if reason == "fok_cannot_fill"));
    }

    // =====================================================================
    // Amend 测试
    // =====================================================================

    /// Amend 取消旧单并提交新单。
    #[test]
    fn amend_cancels_old_and_submits_new() {
        let mut core = MatchingCore::new("BTCUSDT", 8);
        // 先挂一单
        core.apply(submit_cmd(
            1,
            submit(10, Side::Buy, 100, 5, TimeInForce::Gtc),
        ));

        // Amend: cancel 10, submit 20
        let events = core.apply(Sequenced {
            seq: 2,
            inner: Command::Amend {
                cancel: CancelOrder {
                    account_id: 1,
                    order_id: 10,
                    symbol: "BTCUSDT".into(),
                },
                submit: submit(20, Side::Buy, 105, 3, TimeInForce::Gtc),
            },
        });

        // 应有 Canceled(10) + Accepted(20) + Open(20)
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::Canceled { order_id: 10, .. }))
        );
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::Accepted { order_id: 20, .. }))
        );
        assert!(!core.book.id_index.contains_key(&10));
        assert!(core.book.id_index.contains_key(&20));
    }
}
