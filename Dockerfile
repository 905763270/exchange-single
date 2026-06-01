# =============================================================================
# exchange-single Dockerfile — 多阶段构建
#
# 用法:
#   docker build -t exchange-single .
#   docker run exchange-single engine-single   # 启动撮合引擎
#   docker run exchange-single api-ingress     # 启动 HTTP 网关
#   docker run exchange-single projector-pg    # 启动 PG 投影
# =============================================================================

# ---- Stage 1: 编译 ----
FROM rust:1.91-slim-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    protobuf-compiler \
    pkg-config \
    libssl-dev \
    cmake \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

# 先复制依赖清单，利用 Docker 缓存层
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates/domain/Cargo.toml        crates/domain/
COPY crates/protocol/Cargo.toml      crates/protocol/
COPY crates/orderbook/Cargo.toml     crates/orderbook/
COPY crates/matching-core/Cargo.toml crates/matching-core/
COPY crates/sequencer/Cargo.toml     crates/sequencer/
COPY crates/journal/Cargo.toml       crates/journal/
COPY crates/account/Cargo.toml       crates/account/
COPY crates/bus/Cargo.toml           crates/bus/
COPY crates/observability/Cargo.toml crates/observability/
COPY crates/settings/Cargo.toml      crates/settings/
COPY apps/engine-single/Cargo.toml   apps/engine-single/
COPY apps/api-ingress/Cargo.toml     apps/api-ingress/
COPY apps/projector-pg/Cargo.toml    apps/projector-pg/
COPY apps/journal-replay/Cargo.toml  apps/journal-replay/
COPY apps/loadgen-rs/Cargo.toml      apps/loadgen-rs/

# 创建假的 src 和 build.rs 让 cargo 只解析依赖
RUN mkdir -p crates/domain/src crates/protocol/src crates/orderbook/src \
    crates/matching-core/src crates/sequencer/src crates/journal/src \
    crates/account/src crates/bus/src crates/observability/src \
    crates/settings/src \
    apps/api-ingress/src apps/engine-single/src apps/projector-pg/src \
    apps/journal-replay/src apps/loadgen-rs/src && \
    for d in crates/*/; do echo 'fn main() {}' > "${d}src/lib.rs"; done && \
    for d in apps/*/; do echo 'fn main() {}' > "${d}src/main.rs"; done && \
    echo 'fn main() {}' > crates/protocol/build.rs

# 下载并编译依赖（这一层会被缓存）
RUN cargo build --release && rm -rf target/release/.fingerprint

# 复制真正的源代码
COPY crates/ crates/
COPY apps/   apps/
COPY proto/  proto/

# 强制重新编译（touch 触发）
RUN find . -name '*.rs' -exec touch {} + && cargo build --release

# ---- Stage 2: 运行时 ----
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# 从 builder 复制二进制
COPY --from=builder /build/target/release/engine-single  /usr/local/bin/
COPY --from=builder /build/target/release/api-ingress    /usr/local/bin/
COPY --from=builder /build/target/release/projector-pg   /usr/local/bin/
COPY --from=builder /build/target/release/journal-replay /usr/local/bin/
COPY --from=builder /build/target/release/loadgen-rs     /usr/local/bin/

# 数据目录
RUN mkdir -p /data/journal /data/sockets

# 默认命令：显示帮助
CMD ["sh", "-c", "echo 'usage: docker run exchange-single {engine-single|api-ingress|projector-pg|journal-replay|loadgen-rs}'"]
