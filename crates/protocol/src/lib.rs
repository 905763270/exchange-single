//! # protocol — protobuf 协议 crate
//!
//! ## 构建机制
//!
//! 此 crate 使用 Cargo build script（`build.rs`）在编译期调用 `prost-build`，
//! 将 `proto/exchange.proto` 编译为 Rust 类型。生成的代码输出到 `OUT_DIR`，
//! 由 `src/lib.rs` 通过 `include!` 宏引入。
//!
//! ## 生成的内容
//!
//! | proto message          | 生成的 Rust 类型            | 用途               |
//! |------------------------|-----------------------------|--------------------|
//! | `SubmitOrder`          | `pb::SubmitOrder`           | 下单命令编码       |
//! | `CancelOrder`          | `pb::CancelOrder`           | 撤单命令编码       |
//! | `CommandEnvelope`      | `pb::CommandEnvelope`       | 多态命令包装       |
//! | `SequencedCommand`     | `pb::SequencedCommand`      | 命令日志编码       |
//! | `BatchSubmitRequest`   | `pb::BatchSubmitRequest`    | 批量请求           |
//! | `EventEnvelope`        | `pb::EventEnvelope`         | 多态事件包装       |
//! | `BatchSubmitResponse`  | `pb::BatchSubmitResponse`   | 批量响应           |
//!
//! ## 编码性能
//!
//! `prost` 基于 `bytes::{Buf, BufMut}` 实现零拷贝序列化，适合热路径。
//! 配合长度前缀帧协议（`u32_le frame_len + protobuf payload`），
//! 可在 UDS/TCP 上高效传输。

/// protobuf 生成的 Rust 模块。
///
/// `include!` 在编译期将 prost-build 生成的代码内联到此处。
/// 生成的文件路径由 `OUT_DIR` 环境变量指定，由 Cargo 管理。
pub mod pb {
    // prost-build 将 exchange.proto 编译后输出到 `$OUT_DIR/exchange.rs`
    // 这里通过 include! 将其作为 Rust 模块直接嵌入
    include!(concat!(env!("OUT_DIR"), "/exchange.rs"));
}

use std::fmt;

use domain::{
    CancelOrder, Command, EngineBatchRequest, EngineBatchResponse, Event, Sequenced, Side,
    SubmitOrder, TimeInForce,
};
use prost::Message;

/// UDS protobuf 帧的最大字节数（16 MB）。
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// 协议编解码和 domain/protobuf 转换错误。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    /// Protobuf 解码失败。
    Decode(String),
    /// 命令 envelope 缺少 oneof body。
    MissingCommandBody,
    /// 命令日志记录缺少 command。
    MissingSequencedCommand,
    /// 事件 envelope 缺少 oneof body。
    MissingEventBody,
    /// 字符串方向无法转换为 `Side`。
    InvalidSide(String),
    /// 字符串 TIF 无法转换为 `TimeInForce`。
    InvalidTimeInForce(String),
    /// 响应里的 command_count 超出当前平台 usize。
    CommandCountTooLarge(u64),
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Decode(err) => write!(f, "protobuf decode failed: {err}"),
            Self::MissingCommandBody => write!(f, "command envelope missing body"),
            Self::MissingSequencedCommand => write!(f, "sequenced command missing command"),
            Self::MissingEventBody => write!(f, "event envelope missing body"),
            Self::InvalidSide(side) => write!(f, "invalid side: {side}"),
            Self::InvalidTimeInForce(tif) => write!(f, "invalid time_in_force: {tif}"),
            Self::CommandCountTooLarge(count) => {
                write!(f, "command_count too large for usize: {count}")
            }
        }
    }
}

impl std::error::Error for ProtocolError {}

/// 将 engine 批量请求编码为 protobuf payload。
///
/// 流程：domain::EngineBatchRequest -> prost Message -> Vec<u8>
pub fn encode_engine_batch_request(request: &EngineBatchRequest) -> Vec<u8> {
    request_to_pb(request).encode_to_vec()
}

/// 从 protobuf payload 解码 engine 批量请求。
///
/// 流程：&[u8] -> prost Message decode -> domain::EngineBatchRequest
pub fn decode_engine_batch_request(bytes: &[u8]) -> Result<EngineBatchRequest, ProtocolError> {
    let request = pb::BatchSubmitRequest::decode(bytes)
        .map_err(|err| ProtocolError::Decode(err.to_string()))?;
    request_from_pb(request)
}

/// 将 engine 批量响应编码为 protobuf payload。
pub fn encode_engine_batch_response(response: &EngineBatchResponse) -> Vec<u8> {
    response_to_pb(response).encode_to_vec()
}

/// 从 protobuf payload 解码 engine 批量响应。
pub fn decode_engine_batch_response(bytes: &[u8]) -> Result<EngineBatchResponse, ProtocolError> {
    let response = pb::BatchSubmitResponse::decode(bytes)
        .map_err(|err| ProtocolError::Decode(err.to_string()))?;
    response_from_pb(response)
}

/// 将已排序命令编码为命令 journal 的 protobuf payload。
pub fn encode_sequenced_command(command: &Sequenced<Command>) -> Vec<u8> {
    sequenced_command_to_pb(command).encode_to_vec()
}

/// 从命令 journal 的 protobuf payload 解码已排序命令。
pub fn decode_sequenced_command(bytes: &[u8]) -> Result<Sequenced<Command>, ProtocolError> {
    let command = pb::SequencedCommand::decode(bytes)
        .map_err(|err| ProtocolError::Decode(err.to_string()))?;
    sequenced_command_from_pb(command)
}

/// 将撮合事件编码为事件 journal 的 protobuf payload。
pub fn encode_event(event: &Event) -> Vec<u8> {
    event_to_pb(event).encode_to_vec()
}

/// 从事件 journal 的 protobuf payload 解码撮合事件。
pub fn decode_event(bytes: &[u8]) -> Result<Event, ProtocolError> {
    let event =
        pb::EventEnvelope::decode(bytes).map_err(|err| ProtocolError::Decode(err.to_string()))?;
    event_from_pb(event)
}

fn request_to_pb(request: &EngineBatchRequest) -> pb::BatchSubmitRequest {
    // 将 domain::Command 列表转换为 protobuf CommandEnvelope 列表
    // enumerate 生成 request_id 用于幂等追踪
    pb::BatchSubmitRequest {
        client_batch_id: request.client_batch_id.clone(),
        commands: request
            .commands
            .iter()
            .enumerate()
            .map(|(idx, command)| command_to_pb(idx as u64, command))
            .collect(),
    }
}

fn request_from_pb(request: pb::BatchSubmitRequest) -> Result<EngineBatchRequest, ProtocolError> {
    let commands = request
        .commands
        .into_iter()
        .map(command_from_pb)
        .collect::<Result<Vec<_>, _>>()?;

    Ok(EngineBatchRequest {
        client_batch_id: request.client_batch_id,
        commands,
    })
}

fn sequenced_command_to_pb(command: &Sequenced<Command>) -> pb::SequencedCommand {
    pb::SequencedCommand {
        seq: command.seq,
        command: Some(command_to_pb(command.seq, &command.inner)),
    }
}

fn sequenced_command_from_pb(
    command: pb::SequencedCommand,
) -> Result<Sequenced<Command>, ProtocolError> {
    Ok(Sequenced {
        seq: command.seq,
        inner: command_from_pb(
            command
                .command
                .ok_or(ProtocolError::MissingSequencedCommand)?,
        )?,
    })
}

fn command_to_pb(request_id: u64, command: &Command) -> pb::CommandEnvelope {
    // protobuf oneof 字段：Submit 和 Cancel 互斥，通过 body 字段区分
    let body = match command {
        Command::Submit(order) | Command::Amend { submit: order, .. } => pb::command_envelope::Body::Submit(pb::SubmitOrder {
            account_id: order.account_id,
            order_id: order.order_id,
            symbol: order.symbol.clone(),
            price_ticks: order.price_ticks,
            qty_lots: order.qty_lots,
            // Side/TIF 以字符串形式编码（"BUY"/"SELL", "GTC"/"IOC"），跨语言兼容
            side: side_to_pb(order.side).to_string(),
            tif: tif_to_pb(order.tif).to_string(),
        }),
        Command::Cancel(order) => pb::command_envelope::Body::Cancel(pb::CancelOrder {
            account_id: order.account_id,
            order_id: order.order_id,
            symbol: order.symbol.clone(),
        }),
    };

    pb::CommandEnvelope {
        request_id,
        body: Some(body),
    }
}

fn command_from_pb(envelope: pb::CommandEnvelope) -> Result<Command, ProtocolError> {
    match envelope.body.ok_or(ProtocolError::MissingCommandBody)? {
        pb::command_envelope::Body::Submit(order) => Ok(Command::Submit(SubmitOrder {
            account_id: order.account_id,
            order_id: order.order_id,
            symbol: order.symbol,
            side: side_from_pb(&order.side)?,
            tif: tif_from_pb(&order.tif)?,
            price_ticks: order.price_ticks,
            qty_lots: order.qty_lots,
        })),
        pb::command_envelope::Body::Cancel(order) => Ok(Command::Cancel(CancelOrder {
            account_id: order.account_id,
            order_id: order.order_id,
            symbol: order.symbol,
        })),
    }
}

fn response_to_pb(response: &EngineBatchResponse) -> pb::BatchSubmitResponse {
    pb::BatchSubmitResponse {
        status: response.status.clone(),
        client_batch_id: response.client_batch_id.clone(),
        command_count: response.command_count as u64,
        event_batches: response
            .event_batches
            .iter()
            .map(|events| pb::EventBatch {
                events: events.iter().map(event_to_pb).collect(),
            })
            .collect(),
    }
}

fn response_from_pb(
    response: pb::BatchSubmitResponse,
) -> Result<EngineBatchResponse, ProtocolError> {
    let command_count = usize::try_from(response.command_count)
        .map_err(|_| ProtocolError::CommandCountTooLarge(response.command_count))?;
    let event_batches = response
        .event_batches
        .into_iter()
        .map(|batch| {
            batch
                .events
                .into_iter()
                .map(event_from_pb)
                .collect::<Result<Vec<_>, _>>()
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(EngineBatchResponse {
        status: response.status,
        client_batch_id: response.client_batch_id,
        command_count,
        event_batches,
    })
}

fn event_to_pb(event: &Event) -> pb::EventEnvelope {
    // protobuf oneof 字段：根据 Event 枚举变体选择对应的 message 类型
    let body = match event {
        Event::Received { request_id } => pb::event_envelope::Body::Received(pb::ReceivedEvent {
            request_id: *request_id,
        }),
        Event::Accepted { seq, order_id } => {
            pb::event_envelope::Body::Accepted(pb::AcceptedEvent {
                seq: *seq,
                order_id: *order_id,
            })
        }
        Event::Rejected {
            seq,
            order_id,
            reason,
        } => pb::event_envelope::Body::Rejected(pb::RejectedEvent {
            seq: *seq,
            order_id: *order_id,
            reason: reason.clone(),
        }),
        Event::Open {
            seq,
            order_id,
            remaining,
        } => pb::event_envelope::Body::Open(pb::OpenEvent {
            seq: *seq,
            order_id: *order_id,
            remaining: *remaining,
        }),
        Event::Trade {
            seq,
            maker_order_id,
            taker_order_id,
            maker_account_id,
            taker_account_id,
            maker_side,
            price_ticks,
            qty_lots,
        } => pb::event_envelope::Body::Trade(pb::TradeEvent {
            seq: *seq,
            maker_order_id: *maker_order_id,
            taker_order_id: *taker_order_id,
            maker_account_id: *maker_account_id,
            taker_account_id: *taker_account_id,
            maker_side: side_to_pb(*maker_side).to_string(),
            price_ticks: *price_ticks,
            qty_lots: *qty_lots,
        }),
        Event::Canceled {
            seq,
            order_id,
            canceled,
        } => pb::event_envelope::Body::Canceled(pb::CanceledEvent {
            seq: *seq,
            order_id: *order_id,
            canceled: *canceled,
        }),
    };

    pb::EventEnvelope { body: Some(body) }
}

fn event_from_pb(envelope: pb::EventEnvelope) -> Result<Event, ProtocolError> {
    match envelope.body.ok_or(ProtocolError::MissingEventBody)? {
        pb::event_envelope::Body::Received(event) => Ok(Event::Received {
            request_id: event.request_id,
        }),
        pb::event_envelope::Body::Accepted(event) => Ok(Event::Accepted {
            seq: event.seq,
            order_id: event.order_id,
        }),
        pb::event_envelope::Body::Rejected(event) => Ok(Event::Rejected {
            seq: event.seq,
            order_id: event.order_id,
            reason: event.reason,
        }),
        pb::event_envelope::Body::Open(event) => Ok(Event::Open {
            seq: event.seq,
            order_id: event.order_id,
            remaining: event.remaining,
        }),
        pb::event_envelope::Body::Trade(event) => Ok(Event::Trade {
            seq: event.seq,
            maker_order_id: event.maker_order_id,
            taker_order_id: event.taker_order_id,
            maker_account_id: event.maker_account_id,
            taker_account_id: event.taker_account_id,
            maker_side: side_from_pb(&event.maker_side)?,
            price_ticks: event.price_ticks,
            qty_lots: event.qty_lots,
        }),
        pb::event_envelope::Body::Canceled(event) => Ok(Event::Canceled {
            seq: event.seq,
            order_id: event.order_id,
            canceled: event.canceled,
        }),
    }
}

fn side_to_pb(side: Side) -> &'static str {
    // domain 枚举 -> protobuf 字符串（零拷贝，返回 &'static str）
    match side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    }
}

fn side_from_pb(side: &str) -> Result<Side, ProtocolError> {
    // protobuf 字符串 -> domain 枚举（大小写不敏感）
    match side.to_ascii_uppercase().as_str() {
        "BUY" => Ok(Side::Buy),
        "SELL" => Ok(Side::Sell),
        _ => Err(ProtocolError::InvalidSide(side.to_string())),
    }
}

fn tif_to_pb(tif: TimeInForce) -> &'static str {
    match tif {
        TimeInForce::Gtc => "GTC",
        TimeInForce::Ioc => "IOC",
        TimeInForce::Fok => "FOK",
        TimeInForce::PostOnly => "POST_ONLY",
    }
}

fn tif_from_pb(tif: &str) -> Result<TimeInForce, ProtocolError> {
    match tif.to_ascii_uppercase().as_str() {
        "GTC" => Ok(TimeInForce::Gtc),
        "IOC" => Ok(TimeInForce::Ioc),
        "FOK" => Ok(TimeInForce::Fok),
        "POST_ONLY" => Ok(TimeInForce::PostOnly),
        _ => Err(ProtocolError::InvalidTimeInForce(tif.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_round_trips_through_protobuf() {
        let request = EngineBatchRequest {
            client_batch_id: "batch-1".to_string(),
            commands: vec![
                Command::Submit(SubmitOrder {
                    account_id: 1,
                    order_id: 10,
                    symbol: "BTCUSDT".to_string(),
                    side: Side::Buy,
                    tif: TimeInForce::Gtc,
                    price_ticks: 100,
                    qty_lots: 5,
                }),
                Command::Cancel(CancelOrder {
                    account_id: 1,
                    order_id: 10,
                    symbol: "BTCUSDT".to_string(),
                }),
            ],
        };

        let decoded = decode_engine_batch_request(&encode_engine_batch_request(&request))
            .expect("request should decode");

        assert_eq!(decoded.client_batch_id, "batch-1");
        assert_eq!(decoded.commands.len(), 2);
        assert!(matches!(decoded.commands[0], Command::Submit(_)));
        assert!(matches!(decoded.commands[1], Command::Cancel(_)));
    }

    #[test]
    fn response_round_trips_through_protobuf() {
        let response = EngineBatchResponse {
            status: "applied".to_string(),
            client_batch_id: "batch-1".to_string(),
            command_count: 2,
            event_batches: vec![
                vec![
                    Event::Accepted {
                        seq: 1,
                        order_id: 10,
                    },
                    Event::Open {
                        seq: 1,
                        order_id: 10,
                        remaining: 5,
                    },
                ],
                vec![Event::Rejected {
                    seq: Some(2),
                    order_id: Some(11),
                    reason: "order_not_found".to_string(),
                }],
            ],
        };

        let decoded = decode_engine_batch_response(&encode_engine_batch_response(&response))
            .expect("response should decode");

        assert_eq!(decoded.status, "applied");
        assert_eq!(decoded.client_batch_id, "batch-1");
        assert_eq!(decoded.command_count, 2);
        assert_eq!(decoded.event_batches.len(), 2);
        assert!(matches!(
            decoded.event_batches[0][0],
            Event::Accepted { .. }
        ));
        assert!(matches!(
            decoded.event_batches[1][0],
            Event::Rejected { .. }
        ));
    }

    #[test]
    fn sequenced_command_round_trips_through_protobuf() {
        let command = Sequenced {
            seq: 42,
            inner: Command::Submit(SubmitOrder {
                account_id: 7,
                order_id: 11,
                symbol: "BTCUSDT".to_string(),
                side: Side::Sell,
                tif: TimeInForce::Ioc,
                price_ticks: 101,
                qty_lots: 3,
            }),
        };

        let decoded = decode_sequenced_command(&encode_sequenced_command(&command))
            .expect("sequenced command should decode");

        assert_eq!(decoded.seq, 42);
        match decoded.inner {
            Command::Submit(order) => {
                assert_eq!(order.account_id, 7);
                assert_eq!(order.order_id, 11);
                assert_eq!(order.symbol, "BTCUSDT");
                assert_eq!(order.side, Side::Sell);
                assert_eq!(order.tif, TimeInForce::Ioc);
                assert_eq!(order.price_ticks, 101);
                assert_eq!(order.qty_lots, 3);
            }
            Command::Cancel(_) => panic!("expected submit command"),
            Command::Amend { .. } => panic!("expected submit command"),
        }
    }

    #[test]
    fn event_round_trips_through_protobuf() {
        let event = Event::Trade {
            seq: 9,
            maker_order_id: 101,
            taker_order_id: 202,
            maker_account_id: 1,
            taker_account_id: 2,
            maker_side: Side::Sell,
            price_ticks: 1234,
            qty_lots: 8,
        };

        let decoded = decode_event(&encode_event(&event)).expect("event should decode");

        match decoded {
            Event::Trade {
                seq,
                maker_order_id,
                taker_order_id,
                maker_account_id,
                taker_account_id,
                maker_side,
                price_ticks,
                qty_lots,
            } => {
                assert_eq!(seq, 9);
                assert_eq!(maker_order_id, 101);
                assert_eq!(taker_order_id, 202);
                assert_eq!(maker_account_id, 1);
                assert_eq!(taker_account_id, 2);
                assert_eq!(maker_side, Side::Sell);
                assert_eq!(price_ticks, 1234);
                assert_eq!(qty_lots, 8);
            }
            _ => panic!("expected trade event"),
        }
    }
}
