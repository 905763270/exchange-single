//! # journal-replay — protobuf journal 回放与审计工具
//!
//! ## 定位
//!
//! 此工具读取 command/event journal 的长度前缀记录，使用 `protocol` crate 解码 protobuf
//! payload，并输出可审计的汇总信息。它不修改 journal 文件，适合本地验证、CI e2e
//! 校验以及后续恢复流程的基础构件。

use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use clap::Parser;
use domain::{Command, Event};
use journal::read_frames;
use protocol::{decode_event, decode_sequenced_command};

/// CLI 参数定义。
#[derive(Debug, Parser)]
struct Args {
    /// command journal 文件路径
    #[arg(long, default_value = "journal/command-000001.log")]
    command: PathBuf,

    /// event journal 文件路径
    #[arg(long, default_value = "journal/event-000001.log")]
    event: PathBuf,

    /// 检查 command seq 必须严格连续，且事件 seq 必须落在 command seq 范围内
    #[arg(long)]
    strict_seq: bool,
}

#[derive(Debug, Default)]
struct CommandStats {
    records: usize,
    submits: usize,
    cancels: usize,
    min_seq: Option<u64>,
    max_seq: Option<u64>,
}

#[derive(Debug, Default)]
struct EventStats {
    records: usize,
    received: usize,
    accepted: usize,
    rejected: usize,
    open: usize,
    trade: usize,
    canceled: usize,
    min_seq: Option<u64>,
    max_seq: Option<u64>,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    let commands = replay_commands(&args.command, args.strict_seq)
        .with_context(|| format!("replay command journal {}", args.command.display()))?;
    let events = replay_events(&args.event)
        .with_context(|| format!("replay event journal {}", args.event.display()))?;

    if args.strict_seq {
        validate_event_seq_range(&commands, &events)?;
    }

    print_command_summary(&args.command, &commands);
    print_event_summary(&args.event, &events);
    println!("validation: ok");

    Ok(())
}

fn replay_commands(path: &Path, strict_seq: bool) -> anyhow::Result<CommandStats> {
    let frames = read_frames(path)?;
    let mut stats = CommandStats::default();
    let mut previous_seq: Option<u64> = None;

    for frame in frames {
        let command = decode_sequenced_command(&frame.payload)
            .with_context(|| format!("decode command record at offset {}", frame.offset))?;

        if strict_seq {
            if let Some(previous) = previous_seq {
                let expected = previous
                    .checked_add(1)
                    .context("command seq overflow while validating continuity")?;
                if command.seq != expected {
                    bail!(
                        "command seq discontinuity at offset {}: expected {}, got {}",
                        frame.offset,
                        expected,
                        command.seq
                    );
                }
            }
        }
        previous_seq = Some(command.seq);

        stats.records += 1;
        stats.min_seq = Some(
            stats
                .min_seq
                .map_or(command.seq, |seq| seq.min(command.seq)),
        );
        stats.max_seq = Some(
            stats
                .max_seq
                .map_or(command.seq, |seq| seq.max(command.seq)),
        );
        match command.inner {
            Command::Submit(_) => stats.submits += 1,
            Command::Cancel(_) => stats.cancels += 1,
            Command::Amend { .. } => { stats.submits += 1; stats.cancels += 1; }
        }
    }

    Ok(stats)
}

fn replay_events(path: &Path) -> anyhow::Result<EventStats> {
    let frames = read_frames(path)?;
    let mut stats = EventStats::default();

    for frame in frames {
        let event = decode_event(&frame.payload)
            .with_context(|| format!("decode event record at offset {}", frame.offset))?;

        stats.records += 1;
        match &event {
            Event::Received { .. } => stats.received += 1,
            Event::Accepted { .. } => stats.accepted += 1,
            Event::Rejected { .. } => stats.rejected += 1,
            Event::Open { .. } => stats.open += 1,
            Event::Trade { .. } => stats.trade += 1,
            Event::Canceled { .. } => stats.canceled += 1,
        }

        if let Some(seq) = event_seq(&event) {
            stats.min_seq = Some(stats.min_seq.map_or(seq, |current| current.min(seq)));
            stats.max_seq = Some(stats.max_seq.map_or(seq, |current| current.max(seq)));
        }
    }

    Ok(stats)
}

fn validate_event_seq_range(commands: &CommandStats, events: &EventStats) -> anyhow::Result<()> {
    match (
        commands.min_seq,
        commands.max_seq,
        events.min_seq,
        events.max_seq,
    ) {
        (Some(command_min), Some(command_max), Some(event_min), Some(event_max)) => {
            if event_min < command_min || event_max > command_max {
                bail!(
                    "event seq range {event_min}..={event_max} is outside command seq range {command_min}..={command_max}"
                );
            }
        }
        (None, None, Some(_), Some(_)) => {
            bail!("event journal contains sequenced events but command journal is empty");
        }
        _ => {}
    }
    Ok(())
}

fn event_seq(event: &Event) -> Option<u64> {
    match event {
        Event::Received { .. } => None,
        Event::Accepted { seq, .. }
        | Event::Open { seq, .. }
        | Event::Trade { seq, .. }
        | Event::Canceled { seq, .. } => Some(*seq),
        Event::Rejected { seq, .. } => *seq,
    }
}

fn print_command_summary(path: &Path, stats: &CommandStats) {
    println!("command_journal: {}", path.display());
    println!("  records: {}", stats.records);
    println!(
        "  seq_range: {}",
        format_range(stats.min_seq, stats.max_seq)
    );
    println!("  submits: {}", stats.submits);
    println!("  cancels: {}", stats.cancels);
}

fn print_event_summary(path: &Path, stats: &EventStats) {
    println!("event_journal: {}", path.display());
    println!("  records: {}", stats.records);
    println!(
        "  seq_range: {}",
        format_range(stats.min_seq, stats.max_seq)
    );
    println!("  received: {}", stats.received);
    println!("  accepted: {}", stats.accepted);
    println!("  rejected: {}", stats.rejected);
    println!("  open: {}", stats.open);
    println!("  trade: {}", stats.trade);
    println!("  canceled: {}", stats.canceled);
}

fn format_range(min: Option<u64>, max: Option<u64>) -> String {
    match (min, max) {
        (Some(min), Some(max)) => format!("{min}..={max}"),
        _ => "empty".to_string(),
    }
}
