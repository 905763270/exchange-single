//! # orderbook — 订单簿数据结构 crate
//!
//! ## 数据结构选型
//!
//! | 组件              | 数据结构                          | 理由                                     |
//! |-------------------|-----------------------------------|------------------------------------------|
//! | 买盘档位          | `BTreeMap<Reverse<PriceTicks>, PriceLevel>` | 按价格降序排列，最优买价最先       |
//! | 卖盘档位          | `BTreeMap<PriceTicks, PriceLevel>` | 按价格升序排列，最优卖价最先       |
//! | 订单节点          | `Slab<OrderNode>`                 | 预分配、稳定槽位、O(1) 查找/删除     |
//! | OrderId → Slot    | `HashMap<OrderId, usize, ahash::RandomState>` | SwissTable 哈希，极速 ID 索引 |
//!
//! ## 设计原则
//!
//! - **价格有序**：BTreeMap 提供对数级定位 + 常数摊销迭代，天然适合订单簿的"按价遍历"
//! - **稳定槽位**：Slab 的 slot 是稳定索引（usize），移除后不移动其他元素，适合 FIFO 队列
//! - **FIFO 公平**：同价位按时间优先，用 VecDeque 维护入场顺序
//! - **预分配容量**：`with_capacity` 避免运行时 rehash / realloc 的延迟抖动

use std::cmp::Reverse;
use std::collections::{BTreeMap, VecDeque};

use ahash::RandomState;
use hashbrown::HashMap;
use slab::Slab;

use domain::{AccountId, OrderId, PriceTicks, QtyLots, Side, Snapshot, SnapshotOrder, SubmitOrder};

// ---------------------------------------------------------------------------
// OrderNode — 订单簿中的单个订单节点
// ---------------------------------------------------------------------------

/// 存储在 Slab 中的单个订单数据。
///
/// Slab 通过 `usize` 槽位索引访问，避免了指针追逐。
/// 当订单从订单簿中移除时，其槽位被回收以供后续使用。
#[derive(Debug, Clone)]
pub struct OrderNode {
    /// 订单 ID
    pub order_id: OrderId,
    /// 下单账户 ID（用于成交后的资金结算）
    pub account_id: AccountId,
    /// 买卖方向
    pub side: Side,
    /// 限价（tick 单位）
    pub price_ticks: PriceTicks,
    /// 剩余未成交数量（lot 单位），每次部分成交后递减
    pub remaining: QtyLots,
}

// ---------------------------------------------------------------------------
// PriceLevel — 单个价格档位
// ---------------------------------------------------------------------------

/// 某个价格档位上的所有挂单汇总。
///
/// 使用 `VecDeque<usize>`（FIFO 队列）存放 Slab 槽位索引，
/// 保证同价位单按时间优先（Price-Time Priority）顺序成交。
#[derive(Debug, Default, Clone)]
pub struct PriceLevel {
    /// 该档位上所有订单的总数量（lot 单位），用于快速判断档位是否为空和计算深度
    pub total_qty: QtyLots,
    /// FIFO 队列，存放的是 `Slab<OrderNode>` 中的槽位索引
    /// - `front()` 返回最早进入的订单（最高优先级）
    /// - `push_back()` 将新订单追加到队尾（最低优先级）
    pub fifo: VecDeque<usize>,
}

// ---------------------------------------------------------------------------
// OrderBook — 完整订单簿
// ---------------------------------------------------------------------------

/// 单交易对的完整订单簿。
///
/// 同时维护双向价格档位和订单级别的索引，撮合引擎通过此结构
/// 完成价格发现、订单匹配和订单管理。
///
/// ## 内部一致性保证
///
/// - `id_index` 与 `orders` 的槽位始终保持 1:1 映射
/// - `bids`/`asks` 的 `PriceLevel.fifo` 中的槽位必须存在于 `orders` 中
/// - 移除订单时，需要同时清理 `id_index`、`orders` 和对应的 `PriceLevel.fifo`
#[derive(Debug, Default)]
pub struct OrderBook {
    /// 买盘：用 `Reverse` 包装使价格降序排列，`best_bid()` 直接取第一个即为最优
    pub bids: BTreeMap<Reverse<PriceTicks>, PriceLevel>,

    /// 卖盘：自然升序排列，`best_ask()` 直接取第一个即为最优
    pub asks: BTreeMap<PriceTicks, PriceLevel>,

    /// 活跃订单存储池。Slab 的 `insert()` 返回稳定槽位索引，
    /// `try_remove()` 不移动其他元素，适合高频插入/删除场景。
    pub orders: Slab<OrderNode>,

    /// OrderId → Slab 槽位的哈希索引。
    /// 使用 `ahash::RandomState` 提供 keyed 哈希，抵抗 HashDoS 攻击。
    pub id_index: HashMap<OrderId, usize, RandomState>,
}

impl OrderBook {
    // -----------------------------------------------------------------------
    // 构造
    // -----------------------------------------------------------------------

    /// 创建预分配容量的空订单簿。
    ///
    /// ## 参数
    /// - `order_cap`: 预期最大同时活跃订单数。
    ///   预分配 Slab 和 HashMap 的容量，避免运行时扩容引起的延迟抖动。
    ///
    /// ## 注意
    /// 容量设置过小会导致运行时 rehash/realloc；设置过大浪费内存。
    /// 建议按 "目标 RPS × 平均订单生命周期（秒）" 估算。
    pub fn with_capacity(order_cap: usize) -> Self {
        Self {
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            orders: Slab::with_capacity(order_cap),
            id_index: HashMap::with_capacity_and_hasher(order_cap, RandomState::new()),
        }
    }

    // -----------------------------------------------------------------------
    // 行情查询 — 最优价
    // -----------------------------------------------------------------------

    /// 查询当前最优买价（最高买价）。
    ///
    /// 由于买盘用 `Reverse` 包装，`BTreeMap` 的第一个键即为数值最大的价格。
    /// `.map(|p| p.0)` 解包 `Reverse` 得到原始的 `PriceTicks`。
    ///
    /// 返回 `None` 表示买盘为空（市场只有卖盘或无订单）。
    pub fn best_bid(&self) -> Option<PriceTicks> {
        self.bids.keys().next().map(|p| p.0)
    }

    /// 查询当前最优卖价（最低卖价）。
    ///
    /// 卖盘按自然升序排列，第一个键即为最低价格。
    /// 返回 `None` 表示卖盘为空。
    pub fn best_ask(&self) -> Option<PriceTicks> {
        self.asks.keys().next().copied()
    }

    // -----------------------------------------------------------------------
    // 订单管理 — 挂单（Insert Resting Order）
    // -----------------------------------------------------------------------

    /// 将未成交的剩余订单挂入订单簿。
    ///
    /// ## 执行步骤
    /// 1. 构造 `OrderNode` 并插入 `Slab`，获取稳定槽位
    /// 2. 将 `(order_id → slot)` 记入 `id_index`
    /// 3. 根据方向找到或创建对应价格档位，累加 `total_qty` 并将槽位推入 FIFO 队尾
    ///
    /// ## 性能
    /// - Slab insert: O(1)
    /// - HashMap insert: O(1) 摊销
    /// - BTreeMap entry or_default: O(log n)
    /// - VecDeque push_back: O(1) 摊销
    pub fn insert_resting(&mut self, order: SubmitOrder) {
        let node = OrderNode {
            order_id: order.order_id,
            account_id: order.account_id,
            side: order.side,
            price_ticks: order.price_ticks,
            remaining: order.qty_lots,
        };
        // Slab::insert 返回槽位索引（usize），槽位在整个订单生命周期内保持稳定
        let slot = self.orders.insert(node);
        self.id_index.insert(order.order_id, slot);

        match order.side {
            Side::Buy => {
                // 买盘：用 Reverse 包装价格实现降序 BTreeMap
                let level = self.bids.entry(Reverse(order.price_ticks)).or_default();
                level.total_qty += order.qty_lots;
                level.fifo.push_back(slot);
            }
            Side::Sell => {
                // 卖盘：自然升序 BTreeMap
                let level = self.asks.entry(order.price_ticks).or_default();
                level.total_qty += order.qty_lots;
                level.fifo.push_back(slot);
            }
        }
    }

    // -----------------------------------------------------------------------
    // 订单管理 — 撤单（Cancel）
    // -----------------------------------------------------------------------

    /// 从订单簿中撤销指定订单。
    ///
    /// ## 执行步骤
    /// 1. 从 `id_index` 查找订单对应的 Slab 槽位
    /// 2. 从 `Slab` 中获取订单数据（`try_remove` 不移动其他元素）
    /// 3. 在对应价格档位中减去数量并从 FIFO 中移除槽位
    /// 4. 如果档位 FIFO 为空，删除整个价格档位
    ///
    /// ## 返回值
    /// - `Some(canceled)` — 撤单成功，返回被撤销的数量
    /// - `None` — 订单不存在（已成交、已撤销或 ID 无效）
    ///
    /// ## 复杂度
    /// 最坏情况是 `VecDeque::position` 的 O(n)（同价位有许多订单且目标不是队首），
    /// 但实际中层数较浅、队首占比高时近似 O(1)。
    pub fn cancel(&mut self, order_id: OrderId, account_id: AccountId) -> Option<QtyLots> {
        // Step 1: 查找订单槽位（仅查询，先不移除）
        let &slot = self.id_index.get(&order_id)?;
        // Step 2: 获取订单节点（仅查询，先不移除）
        let node = self.orders.get(slot)?;
        // Step 3: 验证订单归属 —— 只有订单所有者才能撤单
        if node.account_id != account_id {
            return None;
        }
        // Step 4: 确认归属后，正式执行移除操作
        let slot = self.id_index.remove(&order_id)?;
        let node = self.orders.try_remove(slot)?;
        let canceled = node.remaining;

        // Step 3 & 4: 清理价格档位
        // 核心逻辑：同时更新 total_qty 并从 FIFO 中移除槽位
        // 如果移除后档位为空（fifo.is_empty()），必须删除整个 price level
        // 避免 BTreeMap 中残留"空档位"影响最优价查询和内存占用
        let remove_level = match node.side {
            Side::Buy => {
                // 买盘：用 Reverse 构造相同的 key 来查找档位
                let key = Reverse(node.price_ticks);
                if let Some(level) = self.bids.get_mut(&key) {
                    // ① 减少档位总数量
                    level.total_qty -= canceled;
                    // ② 在 FIFO 中线性搜索目标槽位并移除
                    //    最坏 O(n) 但实际档位深度通常很浅
                    if let Some(pos) = level.fifo.iter().position(|s| *s == slot) {
                        level.fifo.remove(pos);
                    }
                    // ③ 返回是否需要删除整个档位
                    level.fifo.is_empty()
                } else {
                    false
                }
            }
            Side::Sell => {
                // 卖盘：直接用价格查找（自然升序）
                if let Some(level) = self.asks.get_mut(&node.price_ticks) {
                    // ① 减少档位总数量
                    level.total_qty -= canceled;
                    // ② 在 FIFO 中线性搜索目标槽位并移除
                    if let Some(pos) = level.fifo.iter().position(|s| *s == slot) {
                        level.fifo.remove(pos);
                    }
                    // ③ 返回是否需要删除整个档位
                    level.fifo.is_empty()
                } else {
                    false
                }
            }
        };

        // 档位为空时删除整个 price level，避免 BTreeMap 中残留无用条目
        if remove_level {
            match node.side {
                Side::Buy => {
                    self.bids.remove(&Reverse(node.price_ticks));
                }
                Side::Sell => {
                    self.asks.remove(&node.price_ticks);
                }
            }
        }

        Some(canceled)
    }

    /// 导出当前订单簿为快照（所有挂单）。
    pub fn to_snapshot(&self, last_seq: u64) -> Snapshot {
        let mut orders = Vec::with_capacity(self.orders.len());
        for (_, node) in self.orders.iter() {
            orders.push(SnapshotOrder {
                order_id: node.order_id,
                account_id: node.account_id,
                side: node.side,
                price_ticks: node.price_ticks,
                remaining: node.remaining,
            });
        }
        Snapshot {
            last_seq,
            orders,
            accounts: Vec::new(),
        }
    }

    /// 从快照重建订单簿。
    pub fn from_snapshot(snap: &Snapshot, order_cap: usize) -> Self {
        let mut book = Self::with_capacity(order_cap.max(snap.orders.len()));
        for o in &snap.orders {
            book.insert_resting(SubmitOrder {
                account_id: o.account_id,
                order_id: o.order_id,
                symbol: String::new(), // symbol 在恢复时由调用方设置
                side: o.side,
                tif: domain::TimeInForce::Gtc,
                price_ticks: o.price_ticks,
                qty_lots: o.remaining,
            });
        }
        book
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use domain::TimeInForce;

    /// 快速构造一个 GTC 限价单，用于测试订单簿操作。
    ///
    /// 简化了测试场景中的样板代码，默认账户 ID=1、交易对="BTCUSDT"、TIF=GTC。
    fn order(
        order_id: OrderId,
        side: Side,
        price_ticks: PriceTicks,
        qty_lots: QtyLots,
    ) -> SubmitOrder {
        SubmitOrder {
            account_id: 1,
            order_id,
            symbol: "BTCUSDT".to_string(),
            side,
            tif: TimeInForce::Gtc,
            price_ticks,
            qty_lots,
        }
    }

    /// 验证最优买卖价的正确性：挂单后查询正确、撤单后降级到次优价。
    ///
    /// 场景：
    /// 1. 挂入 buy@100(5)、buy@101(4)、sell@105(2)、sell@104(3)
    /// 2. 验证 best_bid=101、best_ask=104
    /// 3. 撤销 buy@101 → best_bid 降为 100
    /// 4. 撤销 sell@104 → best_ask 升为 105
    /// 5. 撤销不存在的 999 → 返回 None
    #[test]
    fn tracks_best_prices_across_insert_and_cancel() {
        let mut book = OrderBook::with_capacity(8);

        book.insert_resting(order(1, Side::Buy, 100, 5));
        book.insert_resting(order(2, Side::Buy, 101, 4));
        book.insert_resting(order(3, Side::Sell, 105, 2));
        book.insert_resting(order(4, Side::Sell, 104, 3));

        assert_eq!(book.best_bid(), Some(101));
        assert_eq!(book.best_ask(), Some(104));

        assert_eq!(book.cancel(2, 1), Some(4));
        assert_eq!(book.best_bid(), Some(100));

        assert_eq!(book.cancel(4, 1), Some(3));
        assert_eq!(book.best_ask(), Some(105));

        assert_eq!(book.cancel(999, 1), None);
    }

    /// 验证从 FIFO 中间撤单后，档位顺序和总量正确更新。
    ///
    /// 场景：
    /// 1. 挂入 sell@100 三个订单 #1(qty=10)、#2(qty=20)、#3(qty=30)
    /// 2. 撤销中间订单 #2，验证 total_qty=40、FIFO 顺序为 [#1, #3]
    /// 3. 依次撤销 #1、#3，验证档位完全清空
    #[test]
    fn cancel_middle_of_fifo_preserves_level_order_and_quantity() {
        let mut book = OrderBook::with_capacity(8);

        book.insert_resting(order(1, Side::Sell, 100, 10));
        book.insert_resting(order(2, Side::Sell, 100, 20));
        book.insert_resting(order(3, Side::Sell, 100, 30));

        assert_eq!(book.cancel(2, 1), Some(20));

        let level = book.asks.get(&100).expect("level should remain");
        assert_eq!(level.total_qty, 40);
        let remaining_ids: Vec<OrderId> = level
            .fifo
            .iter()
            .map(|slot| book.orders[*slot].order_id)
            .collect();
        assert_eq!(remaining_ids, vec![1, 3]);

        assert_eq!(book.cancel(1, 1), Some(10));
        assert_eq!(book.cancel(3, 1), Some(30));
        assert_eq!(book.best_ask(), None);
        assert!(book.asks.is_empty());
    }
}
