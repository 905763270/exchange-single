//! # projector-pg — 异步批量投影到 PostgreSQL
//!
//! ## 定位
//!
//! 从 Event Journal 文件读取撮合事件，将 Trade 事件批量写入 PostgreSQL。
//! 非权威——落后或损坏时可从 Journal 重建。
//!
//! ## 工作流程
//!
//! 1. 连接 PostgreSQL，确保 trades 表存在
//! 2. 轮询 Event Journal 文件，读取新帧
//! 3. 解码为 Event，筛选 Trade 事件
//! 4. 累积到批量大小（1024 行）后通过 COPY 批量写入
//! 5. 记录 `projected_seq` 水位，支持断点续传

use std::time::Duration;

use std::io::ErrorKind as IoErrorKind;

use domain::Event;
use journal::read_segments;
use protocol::decode_event;
use tokio_postgres::Client;
use tokio_postgres::NoTls;
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::Type;

// ---------------------------------------------------------------------------
// TradeRow
// ---------------------------------------------------------------------------

/// 成交记录行，对应 PostgreSQL trades 表。
#[derive(Debug, Clone)]
pub struct TradeRow {
    pub seq: i64,
    pub symbol: String,
    pub maker_order_id: i64,
    pub taker_order_id: i64,
    pub maker_account_id: i64,
    pub taker_account_id: i64,
    pub maker_side: String,
    pub price_ticks: i64,
    pub qty_lots: i64,
}

impl TradeRow {
    fn from_event(event: &Event, symbol: &str) -> Option<Self> {
        match event {
            Event::Trade {
                seq,
                maker_order_id,
                taker_order_id,
                maker_account_id,
                taker_account_id,
                maker_side,
                price_ticks,
                qty_lots,
                ..
            } => Some(TradeRow {
                seq: *seq as i64,
                symbol: symbol.to_string(),
                maker_order_id: *maker_order_id as i64,
                taker_order_id: *taker_order_id as i64,
                maker_account_id: *maker_account_id as i64,
                taker_account_id: *taker_account_id as i64,
                maker_side: format!("{maker_side:?}"),
                price_ticks: *price_ticks,
                qty_lots: *qty_lots,
            }),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// copy_trades
// ---------------------------------------------------------------------------

async fn copy_trades(client: &Client, rows: &[TradeRow]) -> anyhow::Result<u64> {
    let sink = client
        .copy_in(
            "COPY trades (seq, symbol, maker_order_id, taker_order_id, \
             maker_account_id, taker_account_id, maker_side, price_ticks, qty_lots) \
             FROM STDIN BINARY",
        )
        .await?;

    let writer = BinaryCopyInWriter::new(
        sink,
        &[
            Type::INT8, // seq
            Type::TEXT, // symbol
            Type::INT8, // maker_order_id
            Type::INT8, // taker_order_id
            Type::INT8, // maker_account_id
            Type::INT8, // taker_account_id
            Type::TEXT, // maker_side
            Type::INT8, // price_ticks
            Type::INT8, // qty_lots
        ],
    );
    let mut writer = std::pin::pin!(writer);

    for row in rows {
        writer
            .as_mut()
            .write(&[
                &row.seq,
                &row.symbol,
                &row.maker_order_id,
                &row.taker_order_id,
                &row.maker_account_id,
                &row.taker_account_id,
                &row.maker_side,
                &row.price_ticks,
                &row.qty_lots,
            ])
            .await?;
    }

    let written = writer.as_mut().finish().await?;
    Ok(written)
}

// ---------------------------------------------------------------------------
// offset persistence
// ---------------------------------------------------------------------------

fn offset_path(journal_dir: &str) -> String {
    format!("{}/projector_offset.txt", journal_dir.trim_end_matches('/'))
}

fn read_offset(journal_dir: &str) -> u64 {
    let path = offset_path(journal_dir);
    match std::fs::read_to_string(&path) {
        Ok(s) => s.trim().parse().unwrap_or(0),
        Err(e) if e.kind() == IoErrorKind::NotFound => {
            println!("projector-pg: no offset file, starting from seq 0");
            0
        }
        Err(e) => {
            eprintln!("projector-pg: failed to read offset file: {e}");
            0
        }
    }
}

fn write_offset(journal_dir: &str, seq: u64) {
    let path = offset_path(journal_dir);
    if let Err(e) = std::fs::write(&path, seq.to_string()) {
        eprintln!("projector-pg: failed to write offset file: {e}");
    }
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let dsn = std::env::var("PG_DSN").unwrap_or_else(|_| {
        "host=127.0.0.1 dbname=exchange user=postgres password=postgres".into()
    });
    let symbol = std::env::var("PROJECTOR_SYMBOL").unwrap_or_else(|_| "BTCUSDT".into());
    let journal_dir =
        std::env::var("EVENT_JOURNAL_DIR").unwrap_or_else(|_| format!("journal/{}", symbol));
    let batch_size: usize = std::env::var("PROJECTOR_BATCH_SIZE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1024);
    let poll_interval = Duration::from_millis(
        std::env::var("PROJECTOR_POLL_MS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(500),
    );

    println!(
        "projector-pg: starting, symbol={symbol}, journal_dir={journal_dir}, \
         batch={batch_size}, poll={poll_interval:?}"
    );

    // 确保 PostgreSQL 表存在
    ensure_table(&dsn).await?;

    // 创建单个连接，整个 projector 生命周期复用
    let (client, connection) = tokio_postgres::connect(&dsn, NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });

    // 从文件读取持久化的 seq 水位
    let mut last_seq: u64 = read_offset(&journal_dir);
    println!("projector-pg: resuming from seq {last_seq}");

    let mut batch: Vec<TradeRow> = Vec::with_capacity(batch_size);
    let mut total_rows: u64 = 0;

    loop {
        // 读取目录下所有 event 段文件
        let frames = match read_segments(&journal_dir, "event") {
            Ok(f) => f,
            Err(e) => {
                eprintln!("projector-pg: read segments failed: {e}");
                tokio::time::sleep(poll_interval).await;
                continue;
            }
        };

        // 处理帧，使用 seq 跳过已写入的 Trade
        for frame in &frames {
            match decode_event(&frame.payload) {
                Ok(event) => {
                    if let Some(row) = TradeRow::from_event(&event, &symbol) {
                        // 基于 seq 过滤，替代 offset 过滤（read_segments 的 offset 是文件内相对值）
                        if row.seq <= last_seq as i64 {
                            continue;
                        }
                        last_seq = row.seq as u64;
                        batch.push(row);
                        if batch.len() >= batch_size {
                            match copy_trades(&client, &batch).await {
                                Ok(n) => {
                                    total_rows += n;
                                    println!(
                                        "projector-pg: flushed {} rows (total: {total_rows})",
                                        n
                                    );
                                    // COPY 成功后持久化 seq 水位
                                    write_offset(&journal_dir, last_seq);
                                }
                                Err(e) => {
                                    eprintln!("projector-pg: copy failed: {e}");
                                    // COPY 失败则回退 last_seq，下轮重试
                                    last_seq -= batch.len() as u64;
                                }
                            }
                            batch.clear();
                        }
                    }
                }
                Err(e) => eprintln!(
                    "projector-pg: decode failed at offset {}: {e}",
                    frame.offset
                ),
            }
        }

        tokio::time::sleep(poll_interval).await;
    }
}

async fn ensure_table(dsn: &str) -> anyhow::Result<()> {
    let (client, connection) = tokio_postgres::connect(dsn, NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });

    client
        .batch_execute(
            "CREATE TABLE IF NOT EXISTS trades (
                seq BIGINT NOT NULL UNIQUE,
                symbol TEXT NOT NULL,
                maker_order_id BIGINT NOT NULL,
                taker_order_id BIGINT NOT NULL,
                maker_account_id BIGINT NOT NULL,
                taker_account_id BIGINT NOT NULL,
                maker_side TEXT NOT NULL,
                price_ticks BIGINT NOT NULL,
                qty_lots BIGINT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_trades_seq ON trades (seq);
            CREATE INDEX IF NOT EXISTS idx_trades_symbol_seq ON trades (symbol, seq);",
        )
        .await?;
    println!("projector-pg: table 'trades' ready");
    Ok(())
}
