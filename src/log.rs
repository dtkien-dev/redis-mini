//! Ghi mọi thay đổi xuống file, để khởi động lại không mất dữ liệu.
//!
//! File chứa kết quả chứ không chứa lệnh gốc (`INCR` được ghi thành `SET`, hạn là giờ
//! tuyệt đối), nên chạy lại lúc nào cũng ra cùng dữ liệu.

use std::fs::{File, OpenOptions};
use std::io::{BufReader, Error, ErrorKind, Result, Seek, Write};
use std::path::Path;

use crate::resp::{MAX_COMMAND, bulk, read_command};
use crate::store::Store;

/// Bản ghi có thể dài hơn lệnh gốc một chút, vì có thêm hạn hoặc tên lệnh dài hơn.
const MAX_RECORD: usize = MAX_COMMAND + 64;

// shortcut: file chỉ dài thêm, viết lại file gọn hơn khi nó quá lớn hoặc khởi động quá chậm.
pub struct Log {
    file: File,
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
            file,
            unsynced: false,
        })
    }

    /// Lỗi nghĩa là file có thể đã bị ghi dở, không được ghi tiếp.
    pub fn append(&mut self, record: &[u8]) -> Result<()> {
        self.unsynced = true;
        self.file.write_all(record)
    }

    /// Bản sao để đồng bộ xuống đĩa mà không phải giữ khóa.
    pub fn file(&self) -> Result<File> {
        self.file.try_clone()
    }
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
        }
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
