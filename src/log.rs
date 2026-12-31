//! Ghi mọi thay đổi xuống file, để khởi động lại không mất dữ liệu.
//!
//! File chứa kết quả chứ không chứa lệnh gốc (`INCR` được ghi thành `SET`, hạn là giờ
//! tuyệt đối), nên chạy lại lúc nào cũng ra cùng dữ liệu.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Error, ErrorKind, Read, Result, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::resp::{MAX_COMMAND, bulk, read_command};
use crate::store::{Item, Store};

/// Bản ghi có thể dài hơn lệnh gốc một chút, vì có thêm hạn hoặc tên lệnh dài hơn.
const MAX_RECORD: usize = MAX_COMMAND + 64;

/// File nhỏ hơn mức này thì không đáng thu gọn.
const MIN_COMPACT: u64 = 64 * 1024 * 1024;

pub struct Log {
    /// Đường dẫn thật, để đổi tên đè đúng file kể cả khi người dùng đặt symlink.
    path: PathBuf,
    file: File,
    pub length: u64,
    /// Có dữ liệu chưa chắc đã nằm trên đĩa.
    pub unsynced: bool,
}

impl Log {
    /// Mở file, tạo mới nếu chưa có, và nạp dữ liệu trong đó vào `store`.
    pub fn open(path: &Path, store: &mut Store) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        let path = fs::canonicalize(path)?;
        // Còn sót lại nếu lần trước server bị tắt khi đang thu gọn.
        let _ = fs::remove_file(temp_path(&path));
        let mut input = BufReader::new(&file);
        let mut good = 0;
        loop {
            match read_command(&mut input, MAX_RECORD) {
                Ok(Some(record)) => replay(&record, store),
                Ok(None) => break,
                // Server bị tắt khi đang ghi dở: lệnh cuối chưa được trả lời, bỏ đi được.
                Err(error) if error.kind() == ErrorKind::UnexpectedEof => {
                    eprintln!("Bỏ bản ghi dở dang ở cuối file, từ byte {good}.");
                    file.set_len(good)?;
                    break;
                }
                Err(error) => Err(error),
            }
            .map_err(|error| Error::new(error.kind(), format!("ở byte {good}: {error}")))?;
            good = input.stream_position()?;
        }
        Ok(Self {
            path,
            file,
            length: good,
            unsynced: false,
        })
    }

    /// Lỗi nghĩa là file có thể đã bị ghi dở, không được ghi tiếp.
    pub fn append(&mut self, record: &[u8]) -> Result<()> {
        self.unsynced = true;
        self.file.write_all(record)?;
        self.length += record.len() as u64;
        Ok(())
    }

    /// `used` là `Store::used`. File vừa thu gọn luôn nhỏ hơn mức đó, nên phải ghi thêm
    /// ít nhất chừng ấy nữa mới thu gọn lại.
    pub fn is_bloated(&self, used: usize) -> bool {
        self.length > MIN_COMPACT.max(2 * used as u64)
    }

    /// Bản sao để đồng bộ xuống đĩa mà không phải giữ khóa.
    pub fn file(&self) -> Result<File> {
        self.file.try_clone()
    }
}

/// Một lần viết lại file cho gọn: `start`, `write`, `catch_up`, rồi `finish`.
///
/// File đang dùng không bị đụng tới cho đến khi `finish` đổi tên file mới đè lên nó.
pub struct Compaction {
    path: PathBuf,
    old: File,
    /// Các bản ghi trong file cũ từ vị trí này trở đi chưa có trong file mới.
    copied: u64,
    new: File,
    length: u64,
    directory: File,
}

impl Compaction {
    /// Phải giữ khóa từ đây tới khi chụp xong `Store::snapshot`.
    pub fn start(log: &Log) -> Result<Self> {
        let old = File::open(&log.path)?;
        let directory = File::open(log.path.parent().unwrap())?;
        let new = OpenOptions::new()
            .read(true)
            .append(true)
            .create_new(true)
            .open(temp_path(&log.path))?;
        let compaction = Self {
            path: log.path.clone(),
            old,
            copied: log.length,
            new,
            length: 0,
            directory,
        };
        let permissions = compaction.old.metadata()?.permissions();
        compaction.new.set_permissions(permissions)?;
        Ok(compaction)
    }

    pub fn write(&mut self, items: Vec<Item>) -> Result<()> {
        let mut output = BufWriter::new(&self.new);
        for (key, value, expires) in items {
            let record = set_record(&key, &value, expires);
            output.write_all(&record)?;
            self.length += record.len() as u64;
        }
        output.flush()?;
        self.new.sync_data()
    }

    /// Chép các bản ghi được thêm vào file cũ từ lần chép trước, tới `end`.
    pub fn catch_up(&mut self, end: u64) -> Result<()> {
        self.copy_until(end)?;
        self.new.sync_data()
    }

    /// Đổi sang file mới, phải giữ khóa. Nếu lỗi thì `log` vẫn dùng file cũ.
    ///
    /// Sau đó phải gọi `sync_directory`.
    pub fn finish(&mut self, log: &mut Log) -> Result<()> {
        self.copy_until(log.length)?;
        fs::rename(temp_path(&self.path), &self.path)?;
        std::mem::swap(&mut log.file, &mut self.new);
        log.length = self.length;
        log.unsynced = true;
        Ok(())
    }

    /// Nếu thiếu bước này, mất điện có thể làm tên file quay về file cũ.
    pub fn sync_directory(&self) -> Result<()> {
        self.directory.sync_all()
    }

    /// Bản sao của file mới, như `Log::file`.
    pub fn file(&self) -> Result<File> {
        self.new.try_clone()
    }

    fn copy_until(&mut self, end: u64) -> Result<()> {
        let missing = end - self.copied;
        self.old.seek(SeekFrom::Start(self.copied))?;
        if io::copy(&mut (&self.old).take(missing), &mut self.new)? != missing {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        self.copied = end;
        self.length += missing;
        Ok(())
    }
}

impl Drop for Compaction {
    /// Dọn file tạm khi bỏ dở. Nếu đã xong thì file tạm không còn ở tên đó nữa.
    fn drop(&mut self) {
        let _ = fs::remove_file(temp_path(&self.path));
    }
}

fn temp_path(path: &Path) -> PathBuf {
    path.with_extension("tmp.aof")
}

pub fn set_record(key: &[u8], value: &[u8], expires: Option<i64>) -> Vec<u8> {
    match expires {
        Some(at) => record(&[b"SET", key, value, b"PXAT", at.to_string().as_bytes()]),
        None => record(&[b"SET", key, value]),
    }
}

pub fn expire_record(key: &[u8], at: i64) -> Vec<u8> {
    record(&[b"PEXPIREAT", key, at.to_string().as_bytes()])
}

pub fn delete_record(key: &[u8]) -> Vec<u8> {
    record(&[b"DEL", key])
}

fn record(arguments: &[&[u8]]) -> Vec<u8> {
    let mut record = format!("*{}\r\n", arguments.len()).into_bytes();
    for argument in arguments {
        bulk(&mut record, argument);
    }
    record
}

fn replay(record: &[Vec<u8>], store: &mut Store) -> Result<()> {
    // Chưa coi key nào là hết hạn, vì lúc ghi các bản ghi sau thì nó vẫn còn.
    const NOW: i64 = i64::MIN;
    let time = |text: &[u8]| {
        let time = str::from_utf8(text).ok().and_then(|text| text.parse().ok());
        time.ok_or_else(|| Error::new(ErrorKind::InvalidData, "invalid time"))
    };
    let record: Vec<&[u8]> = record.iter().map(Vec::as_slice).collect();
    match record[..] {
        [b"SET", key, value] => {
            store.set(key, value.to_vec(), None);
        }
        [b"SET", key, value, b"PXAT", at] => {
            store.set(key, value.to_vec(), Some(time(at)?));
        }
        [b"PEXPIREAT", key, at] => {
            store.expire(key, time(at)?, NOW);
        }
        [b"DEL", key] => {
            store.delete(key, NOW);
        }
        _ => return Err(Error::new(ErrorKind::InvalidData, "unknown record")),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;

    struct TempFile(PathBuf);

    impl TempFile {
        fn new(name: &str, content: &[u8]) -> Self {
            let name = format!("redis-mini-{}-{name}", std::process::id());
            let path = std::env::temp_dir().join(name);
            fs::write(&path, content).unwrap();
            Self(path)
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
            let _ = fs::remove_file(temp_path(&self.0));
        }
    }

    fn open(file: &TempFile) -> (Store, Log) {
        let mut store = Store::new(usize::MAX);
        let log = Log::open(&file.0, &mut store).unwrap();
        (store, log)
    }

    /// Dữ liệu cũ ở định dạng trước khi có thu gọn, với nhiều bản ghi thừa.
    fn bloated() -> Vec<u8> {
        let mut content = set_record(b"count", b"0", None).repeat(100);
        content.extend(set_record(b"gone", b"1", None));
        content.extend(delete_record(b"gone"));
        content.extend(set_record(b"kept", b"a\r\nb", Some(500)));
        content.extend(expire_record(b"count", 900));
        content
    }

    /// Ghi thêm trong lúc đang thu gọn, đụng tới cả key đã có trong bản chụp.
    fn write_more(log: &mut Log) {
        log.append(&delete_record(b"kept")).unwrap();
        log.append(&expire_record(b"count", 700)).unwrap();
        log.append(&set_record(b"new", b"1", Some(800))).unwrap();
    }

    fn assert_written_more(file: &TempFile) {
        let (mut store, _) = open(file);
        assert_eq!(store.get(b"kept", 0), None);
        assert_eq!(store.get(b"count", 0), Some(b"0".as_slice()));
        assert_eq!(store.expires(b"count", 0), Some(700));
        assert_eq!(store.expires(b"new", 0), Some(800));
        assert_eq!(store.snapshot().len(), 2);
        assert!(!temp_path(&file.0).exists());
    }

    #[test]
    fn compacting_keeps_data_expiry_and_later_writes() {
        let file = TempFile::new("compact", &bloated());
        let (store, mut log) = open(&file);
        let mut compaction = Compaction::start(&log).unwrap();
        compaction.write(store.snapshot()).unwrap();
        compaction.finish(&mut log).unwrap();
        compaction.sync_directory().unwrap();
        drop(compaction);
        let length = fs::metadata(&file.0).unwrap().len();
        assert_eq!(log.length, length);
        assert!(length < store.used() as u64);
        let (mut store, _) = open(&file);
        assert_eq!(store.get(b"kept", 0), Some(b"a\r\nb".as_slice()));
        assert_eq!(store.expires(b"kept", 0), Some(500));
        assert_eq!(store.expires(b"count", 0), Some(900));
        assert_eq!(store.snapshot().len(), 2);

        // Ghi ở mỗi giai đoạn: trước khi chép thêm, trước khi đổi file, sau khi đổi file.
        for stage in 0..3 {
            let file = TempFile::new("compact-writes", &bloated());
            let (store, mut log) = open(&file);
            let mut compaction = Compaction::start(&log).unwrap();
            compaction.write(store.snapshot()).unwrap();
            for step in 0..3 {
                if step == stage {
                    write_more(&mut log);
                }
                match step {
                    0 => compaction.catch_up(log.length).unwrap(),
                    1 => compaction.finish(&mut log).unwrap(),
                    _ => {}
                }
            }
            drop(compaction);
            assert_eq!(log.length, fs::metadata(&file.0).unwrap().len());
            assert_written_more(&file);
        }
    }

    #[test]
    fn a_compaction_stopped_at_any_step_loses_nothing() {
        for steps in 0..3 {
            for killed in [true, false] {
                let file = TempFile::new("compact-stopped", &bloated());
                let (store, mut log) = open(&file);
                let mut compaction = Compaction::start(&log).unwrap();
                if steps > 0 {
                    compaction.write(store.snapshot()).unwrap();
                }
                write_more(&mut log);
                if steps > 1 {
                    compaction.catch_up(log.length).unwrap();
                }
                if killed {
                    // Như khi bị `kill -9`: không ai dọn, file tạm còn một bản ghi dở.
                    compaction.new.write_all(b"*3\r\n$3\r\nSE").unwrap();
                    std::mem::forget(compaction);
                    assert!(temp_path(&file.0).exists());
                } else {
                    drop(compaction);
                    assert!(!temp_path(&file.0).exists());
                }
                assert_written_more(&file);
            }
        }
    }

    #[test]
    fn a_failed_switch_leaves_the_old_file_in_use() {
        let file = TempFile::new("compact-failed", &bloated());
        let (store, mut log) = open(&file);
        let mut compaction = Compaction::start(&log).unwrap();
        compaction.write(store.snapshot()).unwrap();
        fs::remove_file(temp_path(&file.0)).unwrap();
        assert!(compaction.finish(&mut log).is_err());
        drop(compaction);
        write_more(&mut log);
        assert_written_more(&file);
    }

    #[test]
    fn a_half_written_record_is_dropped_and_writing_continues() {
        let whole = set_record(b"a", b"1\r\n", None);
        let next = set_record(b"b", b"2", Some(50));
        for cut in 1..next.len() {
            let file = TempFile::new("cut", &[&whole, &next[..cut]].concat());
            let mut store = Store::new(usize::MAX);
            let mut log = Log::open(&file.0, &mut store).unwrap();
            assert_eq!(store.get(b"b", 0), None);
            log.append(&next).unwrap();

            let mut store = Store::new(usize::MAX);
            Log::open(&file.0, &mut store).unwrap();
            assert_eq!(store.get(b"a", 0), Some(b"1\r\n".as_slice()));
            assert_eq!(store.expires(b"b", 0), Some(50));
        }
    }

    #[test]
    fn a_damaged_file_is_refused_and_left_alone() {
        let good = set_record(b"a", b"1", None);
        for bad in ["*1\r\n$4\r\nPING\r\n", "rác\n", "*x\r\n", "\n"] {
            let content = [&good, bad.as_bytes(), &good].concat();
            let file = TempFile::new("damaged", &content);
            let error = Log::open(&file.0, &mut Store::new(usize::MAX))
                .err()
                .unwrap();
            assert_eq!(error.kind(), ErrorKind::InvalidData, "{bad:?}");
            assert!(error.to_string().contains(&good.len().to_string()));
            assert_eq!(fs::read(&file.0).unwrap(), content);
        }
    }

    #[test]
    fn the_largest_command_can_be_read_back() {
        let key = vec![b'k'; MAX_COMMAND - "EXPIRE1".len()];
        let content = [
            set_record(&key, b"", Some(i64::MAX)),
            expire_record(&key, i64::MAX - 1),
        ];
        let file = TempFile::new("largest", &content.concat());
        let mut store = Store::new(usize::MAX);
        Log::open(&file.0, &mut store).unwrap();
        assert_eq!(store.expires(&key, 0), Some(i64::MAX - 1));
    }
}
