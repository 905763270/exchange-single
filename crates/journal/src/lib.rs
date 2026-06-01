//! # journal — 追加日志 crate
//!
//! ## 定位
//!
//! Journal 是系统的**权威持久化层**。所有通过 sequencer 排序后的命令和撮合产生的事件
//! 都必须先写入 Journal 才视为"已提交"。Postgres、Redis 等下游存储均为**非权威副本**。
//!
//! ## 帧格式
//!
//! 每条记录以长度前缀帧的形式写入：
//! ```text
//! [u32_le: record_len][... record_bytes ...][u32_le: record_len][... record_bytes ...]...
//! ```
//!
//! 这种格式允许恢复时快速定位记录边界，并在文件尾部出现半条记录时明确报错。
//!
//! ## 刷盘策略（SyncMode）
//!
//! | 模式      | `sync_data` 调用          | 数据安全性                     | 适用场景         |
//! |-----------|---------------------------|--------------------------------|------------------|
//! | `Strict`  | 每批都调用                 | 最强：崩溃后零丢失             | 生产权威日志     |
//! | `Balanced`| 仅 `force_sync=true` 时    | 可配置窗口丢失                 | 多数生产环境     |
//! | `Unsafe`  | 从不调用                   | 崩溃可能丢失大量数据           | 仅压测           |
//!
//! ## 与 PostgreSQL WAL 的对比
//!
//! PostgreSQL 提供了类似的 `synchronous_commit` 配置。本系统的 Journal 独立于 PG，
//! 允许撮合热路径不被数据库提交延迟拖慢，同时保持独立的 durability 保证。
//!
//! ## 操作系统刷盘语义
//!
//! - `flush()`: 将用户态缓冲区刷入 OS 页缓存
//! - `sync_data()`: 请求 OS 将文件数据和元数据（除时间戳外）写入磁盘（对应 `fdatasync`）
//! - `sync_all()`: 请求 OS 将文件数据和所有元数据写入磁盘（对应 `fsync`）

use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Error, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use bytes::{BufMut, Bytes};

/// 单条 journal 记录 payload 的最大字节数（16 MB）。
///
/// 这是读取侧的防御性上限，避免损坏长度前缀导致恢复工具尝试分配超大内存。
pub const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;

/// 日志持久化安全级别。
///
/// 决定 `append_batch` 后是否调用 `sync_data()` 强制刷盘。
/// 越高安全性意味着越高延迟——这是物理定律无法规避的权衡。
#[derive(Debug, Clone, Copy)]
pub enum SyncMode {
    /// **严格模式**：每批 `append_batch` 后立即 `sync_data()`。
    /// 提供最强的审计和重放一致性保证，适合生产环境权威日志。
    Strict,

    /// **平衡模式**：仅当 `force_sync=true` 时才刷盘。
    /// 调用方可按时间间隔（如每 500µs）或按批次数（如每 8 批）触发强制同步。
    /// 崩溃时可能丢失最近一个小窗口的数据（通常 < 1ms 的命令）。
    Balanced,

    /// **非安全模式**：从不调用 `sync_data()`。
    /// 数据仅到达 OS 页缓存，崩溃/断电后丢失全部未刷盘数据。
    /// **仅用于压测容量上限**，严禁在生产环境使用。
    Unsafe,
}

/// 追加日志写入器。
///
/// 封装 `BufWriter<File>`，提供批量追加和可配置刷盘策略。
/// 使用 1MB 内部缓冲区减少系统调用次数。
pub struct Journal {
    /// 带缓冲的文件写入器，内部缓冲区 1MB
    file: BufWriter<File>,
    /// 刷盘策略
    sync_mode: SyncMode,
}

/// 从 journal 文件中读出的单条长度前缀记录。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalFrame {
    /// 记录在文件中的起始 offset，指向长度前缀的第一个字节。
    pub offset: u64,
    /// 记录 payload，不包含 4 字节长度前缀。
    pub payload: Bytes,
}

impl Journal {
    /// 创建或打开一个追加日志文件。
    ///
    /// ## 参数
    /// - `path`: 日志文件路径，如 `journal/command-000001.log`
    /// - `sync_mode`: 刷盘策略
    ///
    /// ## 文件打开选项
    /// - `.create(true)`: 文件不存在时自动创建
    /// - `.append(true)`: 总是从文件末尾追加写入
    ///
    /// ## 缓冲区大小
    /// `BufWriter::with_capacity(1 << 20)` = 1MB，平衡了内存占用和系统调用频率。
    /// 10k commands/s 场景下，1MB 缓冲区大约可容纳数百到数千条记录。
    pub fn open(path: impl AsRef<Path>, sync_mode: SyncMode) -> std::io::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            file: BufWriter::with_capacity(1 << 20, file),
            sync_mode,
        })
    }

    /// 批量追加记录到日志。
    ///
    /// ## 参数
    /// - `records`: 一批已编码的记录（Bytes），每条将独立加上长度前缀
    /// - `force_sync`: 是否强制刷盘（Balanced 模式下用于定时/计数触发）
    ///
    /// ## 写入流程
    /// 1. 将所有记录序列化为长度前缀帧格式，写入预分配的临时缓冲区
    /// 2. `write_all` 将整批数据写入 BufWriter（可能不立即到达磁盘）
    /// 3. `flush()` 将 BufWriter 内部缓冲刷入 OS 页缓存
    /// 4. 根据 `sync_mode` 和 `force_sync` 决定是否调用 `sync_data()`
    ///
    /// ## 原子性说明
    /// 此方法**不保证**单批写入的原子性——OS 可能在写入中途崩溃导致部分写入。
    /// 恢复时通过校验长度前缀来检测和跳过损坏帧。
    pub fn append_batch(&mut self, records: &[Bytes], force_sync: bool) -> std::io::Result<()> {
        // Step 1: 预分配临时缓冲区
        // 每条记录格式：[u32_le: len][record_bytes...]
        // 总容量 = 所有 record 长度之和 + 每条 4 字节长度前缀
        let mut buf = Vec::with_capacity(records.iter().map(|r| r.len() + 4).sum());
        for rec in records {
            // 写入小端 u32 长度前缀（恢复时用此边界切分帧）
            buf.put_u32_le(rec.len() as u32);
            // 写入记录内容
            buf.extend_from_slice(rec);
        }

        // Step 2: 整批写入 BufWriter（1MB 缓冲，减少 write syscall 次数）
        self.file.write_all(&buf)?;
        // Step 3: flush() 将 BufWriter 内部缓冲刷入 OS 页缓存
        self.file.flush()?;

        // Step 4: 根据策略决定是否调用 sync_data()（fdatasync）强制刷盘
        // Strict 模式：每批都 sync，提供最强一致性保证
        // Balanced 模式：仅 force_sync=true 时 sync
        // Unsafe 模式：从不 sync，数据可能只在 OS 页缓存中
        let need_sync = force_sync || matches!(self.sync_mode, SyncMode::Strict);
        if need_sync {
            // sync_data() = POSIX fdatasync：只刷数据和必要元数据，不刷访问时间
            self.file.get_ref().sync_data()?;
        }
        Ok(())
    }
}

/// 读取完整 journal 文件中的所有长度前缀记录。
///
/// 如果文件末尾出现半条长度前缀或半条 payload，则返回 `UnexpectedEof`。
/// 调用方可据此决定截断、报警或进入人工恢复流程。
pub fn read_frames(path: impl AsRef<Path>) -> std::io::Result<Vec<JournalFrame>> {
    let file = File::open(path)?;
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let mut frames = Vec::new();
    let mut offset = 0u64;

    loop {
        let mut len_buf = [0u8; 4];
        let mut read = reader.read(&mut len_buf)?;
        if read == 0 {
            break;
        }

        while read < len_buf.len() {
            let n = reader.read(&mut len_buf[read..])?;
            if n == 0 {
                return Err(Error::new(
                    ErrorKind::UnexpectedEof,
                    format!("partial journal length prefix at offset {offset}"),
                ));
            }
            read += n;
        }

        let len = u32::from_le_bytes(len_buf) as usize;
        if len > MAX_RECORD_BYTES {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("journal record at offset {offset} exceeds max size: {len}"),
            ));
        }

        let mut payload = vec![0u8; len];
        let mut read = 0usize;
        while read < len {
            let n = reader.read(&mut payload[read..])?;
            if n == 0 {
                return Err(Error::new(
                    ErrorKind::UnexpectedEof,
                    format!("partial journal payload at offset {offset}"),
                ));
            }
            read += n;
        }

        frames.push(JournalFrame {
            offset,
            payload: Bytes::from(payload),
        });
        offset += 4 + len as u64;
    }

    Ok(frames)
}

/// 分段日志写入器，自动轮转和保留。
///
/// 当当前段超过 `max_segment_bytes` 时自动创建新段文件。
/// 保留最近 `keep_segments` 个段，超出部分自动删除。
pub struct SegmentJournal {
    /// 段文件存放目录
    dir: PathBuf,
    /// 文件名前缀（如 "command" 或 "event"）
    prefix: String,
    /// 当前段编号（从 1 开始）
    segment_num: u64,
    /// 当前段的写入器
    writer: Journal,
    /// 当前段已写入字节数
    bytes_written: u64,
    /// 段文件最大字节数（超过则轮转）
    max_segment_bytes: u64,
    /// 保留的段文件数量
    keep_segments: usize,
}

impl SegmentJournal {
    /// 创建或打开分段日志。
    ///
    /// 如果目录中已有段文件，从最大编号的段继续写入；
    /// 否则创建 segment-000001。
    pub fn open(
        dir: impl Into<PathBuf>,
        prefix: &str,
        sync_mode: SyncMode,
        max_segment_bytes: u64,
        keep_segments: usize,
    ) -> std::io::Result<Self> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;

        // 找最大段编号
        let mut max_num = 0u64;
        if let Ok(entries) = fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if name.starts_with(prefix) {
                    if let Some(num) = name
                        .strip_prefix(&format!("{prefix}-"))
                        .and_then(|s| s.strip_suffix(".log"))
                        .and_then(|s| s.parse::<u64>().ok())
                    {
                        max_num = max_num.max(num);
                    }
                }
            }
        }

        let segment_num = if max_num > 0 { max_num } else { 1 };
        let path = dir.join(format!("{prefix}-{segment_num:06}.log"));
        let writer = Journal::open(&path, sync_mode)?;

        // 获取当前文件大小
        let bytes_written = fs::metadata(&path).map(|m| m.len()).unwrap_or(0);

        Ok(Self {
            dir,
            prefix: prefix.to_string(),
            segment_num,
            writer,
            bytes_written,
            max_segment_bytes,
            keep_segments: keep_segments.max(1),
        })
    }

    /// 批量追加记录，自动触发段轮转和旧段清理。
    pub fn append_batch(&mut self, records: &[Bytes], force_sync: bool) -> std::io::Result<()> {
        let batch_bytes: usize = records.iter().map(|r| r.len() + 4).sum();

        // 轮转检查：当前段超过限制则创建新段
        if self.bytes_written > 0
            && self.bytes_written + batch_bytes as u64 > self.max_segment_bytes
        {
            self.rotate()?;
        }

        self.writer.append_batch(records, force_sync)?;
        self.bytes_written += batch_bytes as u64;
        Ok(())
    }

    fn rotate(&mut self) -> std::io::Result<()> {
        // flush + sync 当前段
        self.writer.file.flush()?;
        self.writer.file.get_ref().sync_all()?;

        // 创建新段
        self.segment_num += 1;
        let path = self
            .dir
            .join(format!("{}-{:06}.log", self.prefix, self.segment_num));
        self.writer = Journal::open(&path, self.writer.sync_mode)?;
        self.bytes_written = 0;

        // 删除超出保留数量的旧段
        let keep = self.keep_segments as u64;
        if self.segment_num > keep {
            let oldest = self.segment_num - keep;
            let old_path = self.dir.join(format!("{}-{:06}.log", self.prefix, oldest));
            let _ = fs::remove_file(&old_path);
        }

        // 确保目录项落盘（Linux 手册：文件 fsync 不保证目录项已落盘）
        if let Ok(dir_f) = std::fs::File::open(&self.dir) {
            let _ = dir_f.sync_all();
        }

        Ok(())
    }
}

/// 读取目录中所有匹配前缀的段文件，按编号排序后合并返回。
pub fn read_segments(dir: impl AsRef<Path>, prefix: &str) -> std::io::Result<Vec<JournalFrame>> {
    let dir = dir.as_ref();
    let mut segment_files: Vec<PathBuf> = Vec::new();
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with(prefix) && name.ends_with(".log") {
                segment_files.push(entry.path());
            }
        }
    }
    segment_files.sort();

    let mut all_frames = Vec::new();
    for path in &segment_files {
        match read_frames(path) {
            Ok(frames) => all_frames.extend(frames),
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => {
                // 最后一个段可能不完整（崩溃），截断即可
                eprintln!(
                    "journal: truncated segment {} at offset (UnexpectedEof)",
                    path.display()
                );
            }
            Err(e) => return Err(e),
        }
    }
    Ok(all_frames)
}

#[cfg(test)]
#[cfg(test)]
mod tests {
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    fn temp_log_path(name: &str) -> std::path::PathBuf {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time should be after epoch")
            .as_nanos();
        std::env::temp_dir().join(format!("exchange-single-{name}-{unique}.log"))
    }

    #[test]
    fn reads_length_prefixed_frames() {
        let path = temp_log_path("journal-read");
        let records = [Bytes::from_static(b"alpha"), Bytes::from_static(b"beta")];

        {
            let mut journal = Journal::open(&path, SyncMode::Unsafe).expect("open journal");
            journal
                .append_batch(&records, false)
                .expect("append records");
        }

        let frames = read_frames(&path).expect("read frames");
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].offset, 0);
        assert_eq!(frames[0].payload, Bytes::from_static(b"alpha"));
        assert_eq!(frames[1].offset, 9);
        assert_eq!(frames[1].payload, Bytes::from_static(b"beta"));

        let _ = fs::remove_file(path);
    }

    #[test]
    fn rejects_partial_payload() {
        let path = temp_log_path("journal-partial");
        fs::write(&path, [8u8, 0, 0, 0, b'a', b'b']).expect("write partial frame");

        let err = read_frames(&path).expect_err("partial payload should fail");
        assert_eq!(err.kind(), ErrorKind::UnexpectedEof);

        let _ = fs::remove_file(path);
    }
}
