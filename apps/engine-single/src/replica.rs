//! # replica — 跨机房命令复制
//!
//! ## 架构
//!
//! ```text
//! Leader                          Follower
//! Sequencer ──→ sequenced_tx ──→ MatchingCore
//!     │
//!     └──→ ReplicaSender ──TCP──→ ReplicaReceiver ──→ sequenced_tx ──→ MatchingCore
//! ```
//!
//! ## 协议
//!
//! 与 UDS 相同的长度前缀帧格式：
//! ```text
//! [u32_le: len][protobuf: SequencedCommand][u32_le: len][...]
//! ```
//!
//! ## 启动方式
//!
//! Leader: 设置 `REPLICA_PORT=9000`，接受 follower 连接。
//! Follower: 设置 `REPLICA_LEADER=192.168.1.1:9000`，连接 leader 并消费命令流。

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use crossbeam_channel::Sender;
use domain::{Command, Sequenced};
use protocol::{MAX_FRAME_BYTES, decode_sequenced_command, encode_sequenced_command};

/// 启动复制发送端（leader 侧）。
///
/// 在独立线程中运行，接收 `Sequenced<Command>` 并转发给所有连接的 follower。
pub fn start_replica_sender(
    rx: crossbeam_channel::Receiver<Sequenced<Command>>,
    port: u16,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(("0.0.0.0", port))?;
    listener.set_nonblocking(true)?;
    println!("replica-sender: listening on 0.0.0.0:{port}");

    let mut streams: Vec<TcpStream> = Vec::new();

    loop {
        // Accept new connections
        match listener.accept() {
            Ok((stream, addr)) => {
                stream.set_nonblocking(true)?;
                println!("replica-sender: follower connected from {addr}");
                streams.push(stream);
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => eprintln!("replica-sender: accept error: {e}"),
        }

        // Drain all available commands and broadcast
        let mut batch = Vec::new();
        while let Ok(cmd) = rx.try_recv() {
            batch.push(cmd);
        }

        if !batch.is_empty() {
            let encoded: Vec<u8> = batch
                .iter()
                .flat_map(|cmd| {
                    let payload = encode_sequenced_command(cmd);
                    let len = payload.len() as u32;
                    let mut frame = Vec::with_capacity(4 + payload.len());
                    frame.extend_from_slice(&len.to_le_bytes());
                    frame.extend_from_slice(&payload);
                    frame
                })
                .collect();

            // Send to all connected followers, remove dead ones
            streams.retain_mut(|stream| match stream.write_all(&encoded) {
                Ok(()) => match stream.flush() {
                    Ok(()) => true,
                    Err(_) => false,
                },
                Err(_) => false,
            });
        }

        if batch.is_empty() && streams.is_empty() {
            thread::sleep(Duration::from_millis(10));
        }
    }
}

/// 启动复制接收端（follower 侧）。
///
/// 连接到 leader，接收 `Sequenced<Command>` 并通过 `tx` 发送给 MatchingCore。
/// 在独立线程中运行，阻塞直到连接断开。
pub fn start_replica_receiver(
    tx: Sender<Sequenced<Command>>,
    leader_addr: &str,
) -> anyhow::Result<()> {
    println!("replica-receiver: connecting to leader at {leader_addr}");

    let mut stream = loop {
        match TcpStream::connect(leader_addr) {
            Ok(s) => break s,
            Err(e) => {
                eprintln!("replica-receiver: connect failed ({e}), retrying...");
                thread::sleep(Duration::from_secs(1));
            }
        }
    };

    println!("replica-receiver: connected, receiving commands");

    let mut buf = Vec::new();
    loop {
        let mut len_buf = [0u8; 4];
        if stream.read_exact(&mut len_buf).is_err() {
            break;
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        if len > MAX_FRAME_BYTES {
            eprintln!("replica-receiver: frame too large ({len}), disconnecting");
            break;
        }
        buf.resize(len, 0);
        if stream.read_exact(&mut buf).is_err() {
            break;
        }
        match decode_sequenced_command(&buf) {
            Ok(cmd) => {
                if tx.send(cmd).is_err() {
                    break;
                }
            }
            Err(e) => {
                eprintln!("replica-receiver: decode error: {e}");
            }
        }
    }

    eprintln!("replica-receiver: disconnected from leader");
    Ok(())
}
