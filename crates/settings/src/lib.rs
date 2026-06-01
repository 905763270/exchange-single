//! # settings — 配置加载与 profile 切换
//!
//! ## 定位
//!
//! 集中管理所有可配置项，支持以下 profile（配置预设）：
//!
//! | Profile     | Journal SyncMode | 适用场景                     |
//! |-------------|------------------|------------------------------|
//! | `strict`    | `Strict`         | 生产权威日志，无数据丢失     |
//! | `balanced`  | `Balanced`       | 生产默认，延迟与安全平衡     |
//! | `benchmark` | `Unsafe`         | 压测最大吞吐，不保证持久性   |
//!
//! ## 扩展指南
//!
//! 向 `Config` 添加新字段：
//! 1. 定义字段（带 `#[serde(default)]` 保证向后兼容）
//! 2. 在对应的 profile 文件中设置默认值
//! 3. 在消费端通过 `settings::Config::load()` 获取

use serde::{Deserialize, Serialize};

/// 全局配置结构。
///
/// 可通过 JSON/TOML/YAML 文件加载，或由环境变量覆盖。
/// 当前为最小骨架，后续扩展 journal 参数、端口、symbol 列表等。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// 运行 profile，决定 durability 和性能权衡
    ///
    /// 可选值：`"strict"` | `"balanced"` | `"benchmark"`
    pub profile: String,
}
