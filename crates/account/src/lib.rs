//! # account — 账户分片与预冻结
//!
//! ## 定位
//!
//! 账户风控模块负责在命令进入 Sequencer **之前**进行资金检查。
//! 采用**预冻结（Pre-Freeze）**模型：
//!
//! 1. `try_pre_freeze()` — 订单进入前冻结所需资金，余额不足则拒绝
//! 2. MatchingCore 产生成交事件后，异步结算应用（解冻 + 实际划转）
//! 3. `rollback()` — 订单被拒绝/撤销时释放冻结资金
//!
//! ## 按账户分片（Sharding）
//!
//! `AccountShard` 持有部分账户的状态映射。多分片并行处理：
//!
//! ```text
//! AccountShard[0]  ←  account_id % SHARD_COUNT == 0
//! AccountShard[1]  ←  account_id % SHARD_COUNT == 1
//! AccountShard[2]  ←  account_id % SHARD_COUNT == 2
//! ...
//! ```
//!
//! 这样风控阶段可以充分利用多核并行，因为不同分片之间无共享状态。
//!
//! ## 数值精度
//!
//! 使用 `i128` 存储余额和冻结量，因为 `price_ticks`（i64）× `qty_lots`（i64）
//! 的乘积可能超出 i64 范围。`i128` 提供足够的精度空间。

use std::sync::Arc;

use hashbrown::HashMap;

use domain::{AccountId, AccountSnapshot, PriceTicks, QtyLots, Side, SubmitOrder, TimeInForce};

// ---------------------------------------------------------------------------
// AccountState — 单个账户的余额状态
// ---------------------------------------------------------------------------

/// 单个账户的持仓和资金状态。
///
/// 区分"可用（free）"和"冻结（frozen）"两部分：
/// - **可用余额**：可以用于新订单的资金
/// - **冻结余额**：已被未成交订单预留的资金，订单成交或撤销后释放
///
/// 使用 `i128` 避免 i64×i64 乘积溢出。
#[derive(Debug, Clone, Default)]
pub struct AccountState {
    /// 可用现金余额（如 USDT）
    pub cash_free: i128,
    /// 已冻结现金（被未成交买单占用）
    pub cash_frozen: i128,
    /// 可用基础资产余额（如 BTC）
    pub base_free: i128,
    /// 已冻结基础资产（被未成交卖单占用）
    pub base_frozen: i128,
}

// ---------------------------------------------------------------------------
// FreezeToken — 冻结凭证
// ---------------------------------------------------------------------------

/// 冻结操作的凭证，用于后续解冻（rollback）或结算（settle）。
///
/// 与数据库的"两阶段提交"类似思想：先预留（freeze），再确认（settle），
/// 失败时回滚（rollback）。FreezeToken 记录了预留了什么以及预留了多少。
///
/// 携带订单元数据（价格、方向、TIF、原始数量），用于 IOC 部分成交后
/// 按比例精确释放剩余冻结资金。
#[derive(Debug, Clone)]
pub struct FreezeToken {
    /// 被冻结的账户 ID
    pub account_id: AccountId,
    /// 冻结的现金变化量（正数表示冻结了 cash_delta）
    pub cash_delta: i128,
    /// 冻结的基础资产变化量（正数表示冻结了 base_delta）
    pub base_delta: i128,
    /// 订单限价（用于 IOC 部分成交后按比例释放）
    pub price_ticks: PriceTicks,
    /// 订单方向
    pub side: Side,
    /// 有效期类型（IOC/FOK 需部分释放，GTC 全额回滚）
    pub tif: TimeInForce,
    /// 原始下单数量（用于计算释放比例）
    pub original_qty: QtyLots,
}

// ---------------------------------------------------------------------------
// AccountShard — 账户分片
// ---------------------------------------------------------------------------

/// 账户分片，持有部分账户的状态。
///
/// 多分片可并行处理不同账户的订单，互不干扰。
/// 使用 `hashbrown::HashMap`（SwissTable）以获得最佳热路径性能。
#[derive(Default)]
pub struct AccountShard {
    /// 账户 ID → 账户状态 的映射
    pub accounts: HashMap<AccountId, AccountState>,
}

impl AccountShard {
    /// 尝试对订单进行预冻结操作。
    ///
    /// ## 逻辑
    /// - **买单**：冻结 `price_ticks × qty_lots` 的现金
    /// - **卖单**：冻结 `qty_lots` 的基础资产
    ///
    /// ## 返回值
    /// - `Ok(FreezeToken)` — 冻结成功，返回凭证供后续解冻/结算
    /// - `Err(reason)` — 余额不足，订单应被**拒绝**（不进入 sequencer）
    ///
    /// ## 账户自动创建
    /// 如果账户不存在（`entry().or_default()`），自动创建零余额账户。
    /// 生产环境应替换为从持久化存储加载初始余额。
    pub fn try_pre_freeze(&mut self, order: &SubmitOrder) -> Result<FreezeToken, &'static str> {
        // 获取或创建账户状态
        let acct = self.accounts.entry(order.account_id).or_default();

        match order.side {
            Side::Buy => {
                // 买入：需要冻结现金 = 价格 * 数量
                // i128 保证溢出安全：i64*i64 最大约 8e18，远小于 i128 的 1.7e38
                let cost = (order.price_ticks as i128) * (order.qty_lots as i128);
                // 余额检查：可用现金必须足够支付
                if acct.cash_free < cost {
                    return Err("insufficient_cash");
                }
                // 资金划转：可用 -> 冻结（现金总量不变，只是不可用）
                acct.cash_free -= cost;
                acct.cash_frozen += cost;
                Ok(FreezeToken {
                    account_id: order.account_id,
                    cash_delta: cost,
                    base_delta: 0,
                    price_ticks: order.price_ticks,
                    side: order.side,
                    tif: order.tif,
                    original_qty: order.qty_lots,
                })
            }
            Side::Sell => {
                // 卖出：需要冻结基础资产 = 下单数量
                let qty = order.qty_lots as i128;
                // 持仓检查：可用基础资产必须足够
                if acct.base_free < qty {
                    return Err("insufficient_position");
                }
                // 资产划转：可用 -> 冻结
                acct.base_free -= qty;
                acct.base_frozen += qty;
                Ok(FreezeToken {
                    account_id: order.account_id,
                    cash_delta: 0,
                    base_delta: qty,
                    price_ticks: order.price_ticks,
                    side: order.side,
                    tif: order.tif,
                    original_qty: order.qty_lots,
                })
            }
        }
    }

    /// 回滚冻结操作，将冻结资金释放回可用余额。
    ///
    /// ## 调用时机
    /// - 订单在 sequencer 之后被拒绝（如撤单目标不存在）
    /// - GTC 订单被显式撤单
    ///
    /// ## 幂等性说明
    /// 当前实现不保证幂等——重复调用 `rollback` 会错误地多次增加可用余额。
    /// 生产环境应加入标志位或使用更严格的 Token 生命周期管理。
    pub fn rollback(&mut self, t: &FreezeToken) {
        if let Some(acct) = self.accounts.get_mut(&t.account_id) {
            if t.cash_delta > 0 {
                acct.cash_free += t.cash_delta;
                acct.cash_frozen -= t.cash_delta;
            }
            if t.base_delta > 0 {
                acct.base_free += t.base_delta;
                acct.base_frozen -= t.base_delta;
            }
        }
    }

    /// 部分释放冻结资金（用于 IOC/FOK 部分成交后剩余释放）。
    ///
    /// 与 `rollback` 不同：rollback 释放全部冻结量，此方法只释放指定数量。
    /// 用于 IOC 订单：settle_trade 已释放成交部分，此方法释放未成交部分的冻结。
    pub fn release_partial(
        &mut self,
        account_id: AccountId,
        cash_release: i128,
        base_release: i128,
    ) {
        if let Some(acct) = self.accounts.get_mut(&account_id) {
            if cash_release > 0 {
                acct.cash_free += cash_release;
                acct.cash_frozen -= cash_release;
            }
            if base_release > 0 {
                acct.base_free += base_release;
                acct.base_frozen -= base_release;
            }
        }
    }

    /// 成交结算：根据 Trade 事件在 maker 和 taker 账户之间划转资金。
    pub fn settle_trade(
        &mut self,
        maker_account_id: AccountId,
        taker_account_id: AccountId,
        maker_side: Side,
        price_ticks: PriceTicks,
        qty_lots: QtyLots,
    ) {
        // 自成交无净划转（生产环境应记录并告警）
        if maker_account_id == taker_account_id {
            return;
        }

        let cost = (price_ticks as i128) * (qty_lots as i128);
        let qty = qty_lots as i128;

        // 确保两个账户存在（正常应由 try_pre_freeze 创建）
        self.accounts
            .entry(maker_account_id)
            .or_insert_with(AccountState::default);
        self.accounts
            .entry(taker_account_id)
            .or_insert_with(AccountState::default);

        // 两个不同 key 的指针，借检查器无法静态区分，用 unsafe 绕开
        let maker = self.accounts.get_mut(&maker_account_id).unwrap() as *mut AccountState;
        let taker = self.accounts.get_mut(&taker_account_id).unwrap() as *mut AccountState;
        // SAFETY: maker_account_id != taker_account_id（上面已判断），两个指针指向不同内存
        unsafe {
            match maker_side {
                Side::Sell => {
                    (*taker).cash_frozen -= cost;
                    (*taker).base_free += qty;
                    (*maker).base_frozen -= qty;
                    (*maker).cash_free += cost;
                }
                Side::Buy => {
                    (*taker).base_frozen -= qty;
                    (*taker).cash_free += cost;
                    (*maker).cash_frozen -= cost;
                    (*maker).base_free += qty;
                }
            }
        }
    }
}
// ---------------------------------------------------------------------------
// AccountShards — 多分片路由
// ---------------------------------------------------------------------------

/// 按 account_id 取模分片的账户集合。
///
/// 每个分片有独立的 Mutex，不同分片之间零竞争。
/// 同一分片内的账户操作仍需串行化，但并行度 = 分片数。
pub struct AccountShards {
    shards: Vec<Arc<parking_lot::Mutex<AccountShard>>>,
    count: usize,
}

impl AccountShards {
    /// 创建 `count` 个分片。一般为 2 的幂，配合位运算取模。
    pub fn new(count: usize) -> Self {
        let shards: Vec<_> = (0..count)
            .map(|_| Arc::new(parking_lot::Mutex::new(AccountShard::default())))
            .collect();
        Self { shards, count }
    }

    /// 返回 account_id 对应的分片索引。
    pub fn route_idx(&self, account_id: AccountId) -> usize {
        account_id as usize % self.count
    }

    /// 返回 account_id 对应的分片（Arc 引用）。
    pub fn route(&self, account_id: AccountId) -> &Arc<parking_lot::Mutex<AccountShard>> {
        &self.shards[self.route_idx(account_id)]
    }

    /// 按索引获取分片（用于跨分片批量操作）。
    /// 调用方需自行保证索引有效性。
    pub fn shard_by_idx(&self, idx: usize) -> &Arc<parking_lot::Mutex<AccountShard>> {
        &self.shards[idx]
    }

    /// 跨分片成交结算。
    ///
    /// ## 死锁预防
    ///
    /// maker 和 taker 可能在不同分片。始终按分片索引升序加锁，保证全局一致的锁顺序。
    pub fn settle_trade(
        &self,
        maker_account_id: AccountId,
        taker_account_id: AccountId,
        maker_side: Side,
        price_ticks: PriceTicks,
        qty_lots: QtyLots,
    ) {
        if maker_account_id == taker_account_id {
            return;
        }

        let cost = (price_ticks as i128) * (qty_lots as i128);
        let qty = qty_lots as i128;

        let mi = self.route_idx(maker_account_id);
        let ti = self.route_idx(taker_account_id);

        if mi == ti {
            self.shards[mi].lock().settle_trade(
                maker_account_id,
                taker_account_id,
                maker_side,
                price_ticks,
                qty_lots,
            );
        } else if mi < ti {
            let mut m = self.shards[mi].lock();
            let mut t = self.shards[ti].lock();
            Self::cross_settle(
                &mut m,
                &mut t,
                maker_account_id,
                taker_account_id,
                maker_side,
                cost,
                qty,
            );
        } else {
            let mut t = self.shards[ti].lock();
            let mut m = self.shards[mi].lock();
            Self::cross_settle(
                &mut m,
                &mut t,
                maker_account_id,
                taker_account_id,
                maker_side,
                cost,
                qty,
            );
        }
    }

    /// 操作两个不同分片上的账户。调用方已保证锁顺序。
    fn cross_settle(
        maker_shard: &mut AccountShard,
        taker_shard: &mut AccountShard,
        maker_id: AccountId,
        taker_id: AccountId,
        maker_side: Side,
        cost: i128,
        qty: i128,
    ) {
        let maker = maker_shard.accounts.entry(maker_id).or_default();
        let taker = taker_shard.accounts.entry(taker_id).or_default();

        match maker_side {
            Side::Sell => {
                taker.cash_frozen -= cost;
                taker.base_free += qty;
                maker.base_frozen -= qty;
                maker.cash_free += cost;
            }
            Side::Buy => {
                taker.base_frozen -= qty;
                taker.cash_free += cost;
                maker.cash_frozen -= cost;
                maker.base_free += qty;
            }
        }
    }

    /// 获取分片数。
    pub fn shard_count(&self) -> usize {
        self.count
    }

    /// 导出所有非零余额账户为快照。
    ///
    /// 仅包含有余额或冻结的账户，减少快照体积。
    /// 使用 i64 以兼容 JSON 序列化。
    pub fn to_snapshot(&self) -> Vec<AccountSnapshot> {
        let mut snap = Vec::new();
        for shard in &self.shards {
            for (id, acct) in &shard.lock().accounts {
                if acct.cash_free != 0
                    || acct.cash_frozen != 0
                    || acct.base_free != 0
                    || acct.base_frozen != 0
                {
                    snap.push(AccountSnapshot {
                        account_id: *id,
                        cash_free: acct.cash_free as i64,
                        cash_frozen: acct.cash_frozen as i64,
                        base_free: acct.base_free as i64,
                        base_frozen: acct.base_frozen as i64,
                    });
                }
            }
        }
        snap
    }

    /// 从快照恢复账户余额。
    ///
    /// 注意：当前仅设置余额，不恢复冻结映射（freeze_registry）。
    /// 生产环境需配合 reservation journal 完整恢复。
    pub fn restore_from_snapshot(&self, accounts: &[AccountSnapshot]) {
        for a in accounts {
            let mut shard = self.route(a.account_id).lock();
            let acct = shard.accounts.entry(a.account_id).or_default();
            acct.cash_free = a.cash_free as i128;
            acct.cash_frozen = a.cash_frozen as i128;
            acct.base_free = a.base_free as i128;
            acct.base_frozen = a.base_frozen as i128;
        }
    }
}
