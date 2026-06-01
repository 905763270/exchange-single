# exchange-single

单交易对 10k commands/s 目标的 Rust 交易所骨架。

## 组件
- api-ingress: HTTP/JSON 批量入口
- engine-single: 风控分片 + sequencer + matching core + journals
- journal-replay: protobuf journal 回放与审计校验
- projector-pg: 异步批量写 Postgres
- loadgen-rs: Rust 压测工具

## 快速开始
```bash
docker compose up -d
cargo build --release
cargo run -p engine-single
cargo run -p api-ingress
```

## 压测
```bash
k6 run scripts/k6-batch.js
cargo run -p loadgen-rs -- --rps 10000 --seconds 60
```

## 端到端验证
```bash
scripts/e2e-test.sh
```

脚本会启动 `engine-single` 与 `api-ingress`，通过 HTTP 批量请求打通
`api-ingress -> UDS -> sequencer -> matching core -> journals`，并断言挂单、成交、
参数拒绝和撤单失败事件。

## Journal 回放
```bash
cargo run -p journal-replay -- \
  --command journal/command-000001.log \
  --event journal/event-000001.log \
  --strict-seq
```

工具会解码 protobuf command/event journal，输出记录数、事件类型统计与 seq 范围，
并在 `--strict-seq` 下校验命令序号连续、事件序号不越界。

## 验证
- 查看 `journal/command-*.log` 与 `journal/event-*.log`
- 查询 Postgres `trades` 表行数是否增长
- 调用 `/metrics` 检查 `matching_apply_seconds` 和 `projector_lag_seq`
- 重启 engine，确认能从 snapshot + command journal 恢复

## 当前范围
- 支持 `NEW_ORDER`、`CANCEL_ORDER`
- 支持 `GTC`、`IOC`
- 单 symbol 单撮合核
- 价格与数量使用整数 ticks / lots
- UDS 内部链路与 command/event journal 使用 protobuf payload

## 下一步
- POST_ONLY / FOK
- 更完整的账户结算
- protobuf 协议压测与延迟报告
- snapshot 恢复流程
