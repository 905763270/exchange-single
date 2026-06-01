//! # protocol build script
//!
//! Cargo 构建脚本，在编译 crate 之前运行。
//! 调用 `prost-build` 将 protobuf 定义文件编译为 Rust 代码。
//!
//! ## 路径说明
//!
//! 由于 proto 文件位于 workspace 根目录的 `proto/` 下，
//! 而 build script 的工作目录是 `crates/protocol/`，
//! 所以需要使用 `../../proto/` 相对路径。

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // prost_build::compile_protos 接收两个参数：
    // 1. 要编译的 .proto 文件列表
    // 2. include 搜索路径（用于解析 import 语句）
    //
    // 这里使用 workspace 根目录下的 proto/ 目录
    prost_build::compile_protos(&["../../proto/exchange.proto"], &["../../proto"])?;
    Ok(())
}
