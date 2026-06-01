//! # domain — 领域模型 crate
//!
//! 定义整个交易所系统共享的核心数据类型，包括：
//!
//! - **类型别名**：账户ID、订单ID、序号、价格tick、数量lot 的统一类型
//! - **命令（Command）**：从客户端发往撮合引擎的业务指令（下单/撤单）
//! - **事件（Event）**：撮合引擎产生的权威输出事件，是整个系统的"源头事实"
//! - **辅助结构**：Sequenced 泛型包装器，将序号附加到任意数据上
//!
//! ## 设计原则
//!
//! - **零外部依赖（除 serde）**：domain 不引入任何 I/O 或并发原语，保证跨 crate 自由使用
//! - **整数价格/数量**：使用 `i64` 而非浮点数或 `numeric`，避免精度问题和数据库中 `numeric` 的性能开销
//! - **可序列化**：全部实现 `Serialize/Deserialize`，支持 JSON（北向 API）和 protobuf（内部热路径）双协议
//! - **确定性**：所有类型均为 `Clone + Debug`，撮合状态机要求完全确定性的输入/输出

use serde::{Deserialize, Serialize};

/// Engine UDS 的默认监听路径。
///
/// API ingress 与 engine-single 默认使用这个路径通信；部署时可通过
/// `ENGINE_SOCKET_PATH` 环境变量覆盖。
pub const DEFAULT_ENGINE_SOCKET_PATH: &str = "/tmp/exchange-single-engine.sock";

// ---------------------------------------------------------------------------
// 类型别名 — 统一系统中关键 ID 的宽度，便于后续审计与索引
// ---------------------------------------------------------------------------

/// 账户唯一标识。
///
/// 使用 `u64` 可表达约 1.8×10¹⁹ 个账户，远超单个撮合引擎的容量。
pub type AccountId = u64;

/// 订单唯一标识。
///
/// 客户端负责生成全局唯一的 `OrderId`，引擎不重复分配。
/// 推荐使用 Snowflake 或 UUID 截断方案。
pub type OrderId = u64;

/// 全局递增序号。
///
/// 由 Sequencer 严格单调递增分配，是系统审计和重放的主键。
/// 序号一旦分配不可更改，崩溃恢复时从 journal 回放即可重建。
pub type Seq = u64;

/// 价格，以最小单位（tick）表示。
///
/// - 正数表示高于基准的价格
/// - 使用 `i64` 允许负价（如某些期货合约），同时兼容数据库 `BIGINT`
/// - 示例：BTCUSDT 若 tick_size=0.01 USD，则 price_ticks=6800000000 表示 $68,000.00
pub type PriceTicks = i64;

/// 数量，以最小单位（lot）表示。
///
/// - 始终为非负数
/// - 使用 `i64` 允许成交时减法运算不产生 panic（用 `.max(0)` 等守护）
/// - 示例：若 lot_size=0.00000001 BTC，则 qty_lots=1000000000 表示 10 BTC
pub type QtyLots = i64;

// ---------------------------------------------------------------------------
// 交易方向 — 买卖
// ---------------------------------------------------------------------------

/// 订单方向：买入或卖出。
///
/// 撮合规则：
/// - **买单**：`price_ticks >= 卖盘最优价` 时成交（买方向愿意付更高价）
/// - **卖单**：`price_ticks <= 买盘最优价` 时成交（卖方向愿意接受更低价）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    /// 买入方向：消耗 cash 获取 base 资产
    Buy,
    /// 卖出方向：消耗 base 资产获取 cash
    Sell,
}

// ---------------------------------------------------------------------------
// 有效期类型 — 订单的生命周期控制
// ---------------------------------------------------------------------------

/// 订单有效期（Time In Force）。
///
/// 决定未立即成交的剩余数量如何处理。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeInForce {
    /// **Good Till Canceled**：剩余数量挂入订单簿，直到被撤单或全部成交。
    Gtc,

    /// **Immediate Or Cancel**：能成交多少算多少，剩余立即丢弃不挂单。
    Ioc,

    /// **Fill Or Kill**：必须全部立即成交，否则整单拒绝（不产生任何成交）。
    Fok,

    /// **Post Only**：只挂单不成交。如果会立即与订单簿交叉则拒绝。
    PostOnly,
}

// ---------------------------------------------------------------------------
// 命令（Command）— 客户端发给引擎的指令
// ---------------------------------------------------------------------------

/// 提交订单命令。
///
/// 包含一次完整下单所需的所有字段。在进入 sequencer 之前，
/// 应先经过 AccountShard 的风控预冻结检查。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitOrder {
    /// 下单账户 ID
    pub account_id: AccountId,
    /// 客户端指定的订单 ID（全局唯一）
    pub order_id: OrderId,
    /// 交易对标识，如 "BTCUSDT"
    pub symbol: String,
    /// 买卖方向
    pub side: Side,
    /// 有效期类型
    pub tif: TimeInForce,
    /// 限价（tick 单位）
    pub price_ticks: PriceTicks,
    /// 下单数量（lot 单位）
    pub qty_lots: QtyLots,
}

/// 撤销订单命令。
///
/// 只需要账户、订单ID 和交易对即可定位目标订单。
/// 注意：撤单也需要经过 sequencer 排序，确保与下单的顺序关系正确。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CancelOrder {
    /// 下单账户 ID（与 SubmitOrder.account_id 一致）
    pub account_id: AccountId,
    /// 要撤销的订单 ID
    pub order_id: OrderId,
    /// 交易对标识
    pub symbol: String,
}

/// 所有客户端命令的枚举。
///
/// 后续可扩展 `AmendOrder`（改单）、`MassCancel`（批量撤单）等。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Command {
    /// 提交新订单
    Submit(SubmitOrder),
    /// 撤销已有订单
    Cancel(CancelOrder),
    /// 改单（内部展开为 cancel + new，保持 seq 顺序）
    Amend {
        cancel: CancelOrder,
        submit: SubmitOrder,
    },
}

/// API ingress 发给 engine 的批量命令请求。
///
/// UDS 通道使用 protobuf 长度前缀帧承载该结构。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineBatchRequest {
    /// 客户端批次幂等键。
    pub client_batch_id: String,
    /// 已完成 HTTP 层解析与基础校验的命令列表。
    pub commands: Vec<Command>,
}

/// Engine 对批量命令的同步响应。
///
/// `event_batches` 按输入命令顺序排列，每个元素是该命令在 matching core 中产生的
/// 事件列表。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineBatchResponse {
    /// 批次处理状态。
    pub status: String,
    /// 客户端批次幂等键。
    pub client_batch_id: String,
    /// 输入命令数量。
    pub command_count: usize,
    /// 每条命令产生的事件批次。
    pub event_batches: Vec<Vec<Event>>,
}

// ---------------------------------------------------------------------------
// Sequenced<T> — 带序号包装器
// ---------------------------------------------------------------------------

/// 为任意数据附加一个全局序号。
///
/// Sequencer 对每个命令分配 `seq` 后，将其包装为 `Sequenced<Command>` 发送给 MatchingCore。
/// 泛型设计允许后续对事件、快照等也使用相同模式。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Sequenced<T> {
    /// Sequencer 分配的全局严格递增序号
    pub seq: Seq,
    /// 被包装的数据
    pub inner: T,
}

// ---------------------------------------------------------------------------
// 事件（Event）— 撮合引擎的输出，是系统"权威事实"
// ---------------------------------------------------------------------------

/// 撮合引擎产生的所有事件类型。
///
/// 事件是仅追加、不可变的权威记录。所有下游（投影、行情、结算）均以事件为源头。
/// 每条事件（除 `Received` 外）都携带 `seq`，对应于触发该事件的命令的序号。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Event {
    /// API 网关已收到请求，完成基本解析。
    ///
    /// 注意：`Received` 不保证请求会进入 sequencer——可能在风控阶段被拒绝。
    /// 与 `Accepted` 分离是为了让客户端尽早获得"已送达"确认，同时允许后续拒绝。
    Received {
        /// 客户端请求 ID（由网关分配或透传）
        request_id: u64,
    },

    /// 命令已通过风控、已分配序号并写入命令日志，正式被系统接受。
    ///
    /// 这是"不可回滚"的分界点。`Accepted` 之后的拒绝只能是业务层面的（如撤单目标不存在），
    /// 而不是风控层面的。
    Accepted {
        /// 分配的全局序号
        seq: Seq,
        /// 被接受的订单 ID
        order_id: OrderId,
    },

    /// 命令被拒绝，未进入撮合。
    ///
    /// 拒绝原因包括：认证失败、参数非法、风控不通过等。
    /// 如果拒绝发生在 sequencer 之前（如风控拒绝），`seq` 为 `None`。
    Rejected {
        /// 序号（风控阶段拒绝时为 None）
        seq: Option<Seq>,
        /// 订单 ID（解析失败时可能为 None）
        order_id: Option<OrderId>,
        /// 拒绝原因的人类可读描述
        reason: String,
    },

    /// 订单未能全部成交，剩余数量挂入订单簿。
    ///
    /// 只有 GTC 订单且未完全成交时产生此事件。
    Open {
        /// 序号
        seq: Seq,
        /// 订单 ID
        order_id: OrderId,
        /// 挂入订单簿的剩余数量（lot 单位）
        remaining: QtyLots,
    },

    /// 撮合成功，发生一笔成交。
    ///
    /// 一条 Trade 事件记录一对 maker-taker 之间的成交。
    /// 一次大的 taker 扫盘可能产生多条连续的 Trade 事件。
    Trade {
        /// 序号
        seq: Seq,
        /// Maker 订单 ID（被动方，挂单方）
        maker_order_id: OrderId,
        /// Maker 账户 ID
        maker_account_id: AccountId,
        /// Taker 订单 ID（主动方，吃单方）
        taker_order_id: OrderId,
        /// Taker 账户 ID
        taker_account_id: AccountId,
        /// Maker 的买卖方向（用于结算时判断资金流向）
        maker_side: Side,
        /// 成交价格（tick 单位）
        price_ticks: PriceTicks,
        /// 成交数量（lot 单位）
        qty_lots: QtyLots,
    },

    /// 订单已被成功撤销。
    ///
    /// 可能由客户端的 Cancel 命令触发，也可能由系统规则触发（如 IOC 部分成交后剩余自动撤销）。
    Canceled {
        /// 序号
        seq: Seq,
        /// 订单 ID
        order_id: OrderId,
        /// 被撤销的数量（lot 单位）
        canceled: QtyLots,
    },
}

// ---------------------------------------------------------------------------
// Snapshot — 订单簿快照
// ---------------------------------------------------------------------------

/// 订单簿快照，用于崩溃恢复。
///
/// 包含所有挂单的完整信息，配合 journal 重放可重建撮合状态。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotOrder {
    pub order_id: OrderId,
    pub account_id: AccountId,
    pub side: Side,
    pub price_ticks: PriceTicks,
    pub remaining: QtyLots,
}

/// 账户状态快照，用于崩溃恢复。
///
/// 使用 `i64` 而非 `i128` 以兼容 JSON 序列化（serde_json 不支持 i128）。
/// i64 可表达约 9.2e18 最小单位，对绝大多数场景足够。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountSnapshot {
    pub account_id: AccountId,
    /// 可用现金余额
    pub cash_free: i64,
    /// 已冻结现金
    pub cash_frozen: i64,
    /// 可用基础资产余额
    pub base_free: i64,
    /// 已冻结基础资产
    pub base_frozen: i64,
}

/// 快照文件内容。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    /// 快照时刻的最后已应用序号
    pub last_seq: Seq,
    /// 所有挂单
    pub orders: Vec<SnapshotOrder>,
    /// 所有非零余额账户的状态
    #[serde(default)]
    pub accounts: Vec<AccountSnapshot>,
}
