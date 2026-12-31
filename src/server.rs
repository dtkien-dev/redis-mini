use std::fs::File;
use std::io::{BufReader, BufWriter, ErrorKind, Read, Result, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::log::{Compaction, Log, delete_record, expire_record, set_record};
use crate::resp::{self, Command, MAX_COMMAND, read_command};
use crate::store::{Store, Ttl};

const OUT_OF_MEMORY: &[u8] = b"-OOM command not allowed when used memory > 'maxmemory'.\r\n";

/// Dữ liệu và file ghi lại nó, chung một khóa để thứ tự trong file đúng như trong RAM.
struct Database {
    store: Store,
    log: Log,
}

// shortcut: mỗi kết nối một luồng, chuyển sang tokio khi cần hàng nghìn kết nối.
pub fn serve(listener: TcpListener, store: Store, log: Log) -> Result<()> {
    let mut log_file = log.file()?;
    let database = Arc::new(Mutex::new(Database { store, log }));
    let shared = Arc::clone(&database);
    thread::Builder::new().spawn(move || {
        let mut compact_after = 0;
        loop {
            // Nhả khóa sau mỗi 1000 key để các lệnh không phải chờ lâu.
            while shared.lock().unwrap().store.remove_expired(now(), 1000) {}
            let bloated = {
                let Database { store, log } = &*shared.lock().unwrap();
                log.is_bloated(store.used())
            };
            if bloated && now() >= compact_after {
                match compact(&shared) {
                    Ok(file) => log_file = file,
                    Err(error) => {
                        eprintln!("Chưa thu gọn được file dữ liệu, một phút nữa thử lại: {error}");
                        compact_after = now() + 60_000;
                    }
                }
            }
            let unsynced = std::mem::take(&mut shared.lock().unwrap().log.unsynced);
            if unsynced && let Err(error) = log_file.sync_data() {
                stop(&error);
            }
            thread::sleep(Duration::from_secs(1));
        }
    })?;
    for stream in listener.incoming() {
        let database = Arc::clone(&database);
        let started = stream.and_then(|stream| {
            thread::Builder::new().spawn(move || {
                // Client ngắt giữa chừng là chuyện thường, không phải lỗi của server.
                let _ = talk(stream, &database);
            })
        });
        if let Err(error) = started {
            eprintln!("không nhận được kết nối: {error}");
            // Thường do hết file hoặc luồng: nghỉ một chút thay vì lặp liên tục.
            thread::sleep(Duration::from_millis(100));
        }
    }
    Ok(())
}

/// Viết lại file chỉ gồm dữ liệu hiện tại. Trả về bản sao của file mới để đồng bộ.
///
/// Chỉ giữ khóa lúc chụp dữ liệu và lúc đổi file, còn lại client vẫn đọc ghi bình thường.
fn compact(database: &Mutex<Database>) -> Result<File> {
    let (mut compaction, items) = {
        let Database { store, log } = &*database.lock().unwrap();
        (Compaction::start(log)?, store.snapshot())
    };
    compaction.write(items)?;
    // Chép phần client vừa ghi thêm trước khi giữ khóa, để lúc đổi file chỉ còn lại rất ít.
    let length = database.lock().unwrap().log.length;
    compaction.catch_up(length)?;
    let file = compaction.file()?;
    compaction.finish(&mut database.lock().unwrap().log)?;
    if let Err(error) = compaction.sync_directory() {
        stop(&error);
    }
    Ok(file)
}

/// Dừng hẳn khi không ghi được file: chạy tiếp là báo `OK` cho dữ liệu sẽ mất.
fn stop(error: &std::io::Error) -> ! {
    eprintln!("Dừng server vì không ghi được dữ liệu xuống đĩa: {error}");
    std::process::exit(1)
}

fn now() -> i64 {
    let elapsed = SystemTime::now().duration_since(UNIX_EPOCH);
    elapsed.expect("đồng hồ máy trước năm 1970").as_millis() as i64
}

/// Gom các câu trả lời, chỉ gửi khi sắp phải chờ client hoặc khi đã đầy.
struct Connection(BufWriter<TcpStream>);

impl Read for Connection {
    fn read(&mut self, buffer: &mut [u8]) -> Result<usize> {
        self.0.flush()?;
        self.0.get_mut().read(buffer)
    }
}

fn talk(stream: TcpStream, database: &Mutex<Database>) -> Result<()> {
    stream.set_nodelay(true)?;
    let mut connection = BufReader::new(Connection(BufWriter::new(stream)));
    loop {
        let command = match read_command(&mut connection, MAX_COMMAND) {
            Ok(Some(command)) => command,
            Ok(None) => return Ok(()),
            Err(error) => {
                if error.kind() == ErrorKind::InvalidData {
                    let output = &mut connection.get_mut().0;
                    output.write_all(&failure(&format!("Protocol error: {error}")))?;
                    output.flush()?;
                }
                return Err(error);
            }
        };
        let Some(name) = command.first() else {
            continue;
        };
        // Trang web lạ có thể bắt trình duyệt gửi HTTP tới cổng này và giấu lệnh trong đó.
        if name.eq_ignore_ascii_case(b"POST") || name.eq_ignore_ascii_case(b"Host:") {
            return Ok(());
        }
        let reply = {
            let database = &mut *database.lock().unwrap();
            execute(command, database, now()).unwrap_or_else(|error| stop(&error))
        };
        connection.get_mut().0.write_all(&reply)?;
    }
}

/// Lỗi trả về là lỗi ghi file. Lỗi của client nằm trong câu trả lời.
fn execute(mut command: Command, database: &mut Database, now: i64) -> Result<Vec<u8>> {
    let Database { store, log } = database;
    let name = command.remove(0).to_ascii_uppercase();
    Ok(match (name.as_slice(), command.as_mut_slice()) {
        (b"PING", []) => b"+PONG\r\n".to_vec(),
        (b"PING", [message]) => bulk(message),
        (b"SET", [key, value, options @ ..]) => {
            let expires = match options {
                [] => None,
                [option, seconds] if option.eq_ignore_ascii_case(b"EX") => {
                    let Some(seconds) = parse_integer(seconds) else {
                        return Ok(not_an_integer());
                    };
                    match deadline(seconds, now) {
                        Some(at) if seconds > 0 => Some(at),
                        _ => return Ok(failure("invalid expire time in 'set' command")),
                    }
                }
                _ => return Ok(failure("syntax error")),
            };
            if save(store, log, key, std::mem::take(value), expires)? {
                b"+OK\r\n".to_vec()
            } else {
                OUT_OF_MEMORY.to_vec()
            }
        }
        (b"GET", [key]) => match store.get(key, now) {
            Some(value) => bulk(value),
            None => b"$-1\r\n".to_vec(),
        },
        (b"INCR", [key]) => {
            let Some(old) = store.get(key, now).map_or(Some(0), parse_integer) else {
                return Ok(not_an_integer());
            };
            let Some(new) = old.checked_add(1) else {
                return Ok(failure("increment or decrement would overflow"));
            };
            let expires = store.expires(key, now);
            if save(store, log, key, new.to_string().into_bytes(), expires)? {
                integer(new)
            } else {
                OUT_OF_MEMORY.to_vec()
            }
        }
        (b"DEL", keys @ [_, ..]) => {
            let mut deleted = 0;
            for key in keys {
                if store.delete(key, now) {
                    log.append(&delete_record(key))?;
                    deleted += 1;
                }
            }
            integer(deleted)
        }
        (b"EXPIRE", [key, seconds]) => {
            let Some(seconds) = parse_integer(seconds) else {
                return Ok(not_an_integer());
            };
            // Số âm nghĩa là hết hạn ngay.
            let Some(at) = deadline(seconds, now) else {
                return Ok(failure("invalid expire time in 'expire' command"));
            };
            let found = store.expire(key, at, now);
            if found {
                log.append(&expire_record(key, at))?;
            }
            integer(found.into())
        }
        (b"TTL", [key]) => integer(match store.ttl(key, now) {
            Ttl::Missing => -2,
            Ttl::Forever => -1,
            // Làm tròn như Redis, để vừa đặt 10 giây thì thấy 10 chứ không phải 9.
            Ttl::Left(left) => left.saturating_add(500) / 1000,
        }),
        (b"PING" | b"SET" | b"GET" | b"INCR" | b"DEL" | b"EXPIRE" | b"TTL", _) => {
            failure(&format!(
                "wrong number of arguments for '{}' command",
                name.to_ascii_lowercase().escape_ascii()
            ))
        }
        _ => failure(&format!(
            "unknown command '{}'",
            name[..name.len().min(64)].escape_ascii()
        )),
    })
}

/// Lưu vào RAM và file. `false` nếu hết chỗ, khi đó không có gì thay đổi.
fn save(
    store: &mut Store,
    log: &mut Log,
    key: &[u8],
    value: Vec<u8>,
    expires: Option<i64>,
) -> Result<bool> {
    let record = set_record(key, &value, expires);
    let saved = store.set(key, value, expires);
    if saved {
        log.append(&record)?;
    }
    Ok(saved)
}

fn deadline(seconds: i64, now: i64) -> Option<i64> {
    seconds.checked_mul(1000)?.checked_add(now)
}

/// Như Redis, chỉ nhận dạng viết chuẩn: `+5` và `007` không phải số nguyên.
fn parse_integer(text: &[u8]) -> Option<i64> {
    let text = str::from_utf8(text).ok()?;
    let number: i64 = text.parse().ok()?;
    (number.to_string() == text).then_some(number)
}

fn not_an_integer() -> Vec<u8> {
    failure("value is not an integer or out of range")
}

fn bulk(value: &[u8]) -> Vec<u8> {
    let mut reply = Vec::new();
    resp::bulk(&mut reply, value);
    reply
}

fn integer(number: i64) -> Vec<u8> {
    format!(":{number}\r\n").into_bytes()
}

fn failure(message: &str) -> Vec<u8> {
    format!("-ERR {message}\r\n").into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::net::{Shutdown, SocketAddr};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn temp_path() -> PathBuf {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let next = NEXT.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!("redis-mini-{}-server-{next}", std::process::id()))
    }

    fn start() -> SocketAddr {
        start_with_limit(usize::MAX)
    }

    fn start_with_limit(limit: usize) -> SocketAddr {
        let path = temp_path();
        let mut store = Store::new(limit);
        let log = Log::open(&path, &mut store).unwrap();
        // File đang mở vẫn dùng được sau khi xóa, nên test không để lại rác.
        fs::remove_file(path).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        thread::spawn(move || serve(listener, store, log));
        address
    }

    /// Gửi rồi đọc mọi câu trả lời cho tới khi server đóng kết nối.
    fn ask(address: SocketAddr, input: &[u8]) -> String {
        let mut stream = TcpStream::connect(address).unwrap();
        stream.write_all(input).unwrap();
        stream.shutdown(Shutdown::Write).unwrap();
        let mut reply = String::new();
        stream.read_to_string(&mut reply).unwrap();
        reply
    }

    #[test]
    fn commands_reply_like_redis() {
        let address = start();
        for (input, reply) in [
            ("PING\r\n", "+PONG\r\n"),
            ("ping chào\r\n", "$5\r\nchào\r\n"),
            ("GET ten\r\n", "$-1\r\n"),
            ("SET ten kien\r\nGET ten\r\n", "+OK\r\n$4\r\nkien\r\n"),
            ("TTL ten\r\nTTL khong\r\n", ":-1\r\n:-2\r\n"),
            ("EXPIRE ten 10\r\nTTL ten\r\n", ":1\r\n:10\r\n"),
            ("EXPIRE khong 10\r\n", ":0\r\n"),
            ("EXPIRE ten -1\r\nGET ten\r\n", ":1\r\n$-1\r\n"),
            (
                "SET a 1\r\nSET b 2\r\nDEL a b a c\r\n",
                "+OK\r\n+OK\r\n:2\r\n",
            ),
            (
                "EXPIRE a x\r\n",
                "-ERR value is not an integer or out of range\r\n",
            ),
            (
                "EXPIRE a 9223372036854775807\r\n",
                "-ERR invalid expire time in 'expire' command\r\n",
            ),
            (
                "GET\r\nPING\r\n",
                "-ERR wrong number of arguments for 'get' command\r\n+PONG\r\n",
            ),
            (
                "SET han 1 ex 10\r\nINCR han\r\nTTL han\r\nSET han 1\r\nTTL han\r\n",
                "+OK\r\n:2\r\n:10\r\n+OK\r\n:-1\r\n",
            ),
            (
                "SET x 1 EX 0\r\nSET x 1 EX a\r\nSET x 1 EX\r\nSET x 1 XX 5\r\nGET x\r\n",
                "-ERR invalid expire time in 'set' command\r\n\
                 -ERR value is not an integer or out of range\r\n\
                 -ERR syntax error\r\n-ERR syntax error\r\n$-1\r\n",
            ),
            ("INCR dem\r\nINCR dem\r\n", ":1\r\n:2\r\n"),
            (
                "SET chu 007\r\nINCR chu\r\nGET chu\r\n",
                "+OK\r\n-ERR value is not an integer or out of range\r\n$3\r\n007\r\n",
            ),
            (
                "SET max 9223372036854775807\r\nINCR max\r\n",
                "+OK\r\n-ERR increment or decrement would overflow\r\n",
            ),
            // Tên lệnh có xuống dòng không được tạo ra câu trả lời giả.
            (
                "*1\r\n$3\r\nA\r\n\r\n",
                "-ERR unknown command 'A\\r\\n'\r\n",
            ),
        ] {
            assert_eq!(ask(address, input.as_bytes()), reply, "{input:?}");
        }
    }

    #[test]
    fn bad_input_closes_only_that_connection() {
        let address = start();
        let reply = ask(address, b"*1\r\n$999999999999\r\n");
        assert_eq!(reply, "-ERR Protocol error: invalid length\r\n");
        assert_eq!(ask(address, b"PING\r\n"), "+PONG\r\n");
    }

    #[test]
    fn commands_hidden_in_a_web_request_do_not_run() {
        let address = start();
        ask(address, b"POST / HTTP/1.1\r\n\r\nSET a 1\r\n");
        ask(address, b"GET / HTTP/1.1\r\nHost: x\r\n\r\nSET a 1\r\n");
        assert_eq!(ask(address, b"GET a\r\n"), "$-1\r\n");
    }

    #[test]
    fn many_connections_writing_at_once_lose_nothing() {
        let address = start();
        thread::scope(|scope| {
            for worker in 0..8 {
                scope.spawn(move || {
                    let input: String = (0..200)
                        .map(|n| format!("SET {worker}-{n} {n}\r\n"))
                        .collect();
                    assert_eq!(ask(address, input.as_bytes()), "+OK\r\n".repeat(200));
                });
            }
        });
        let keys: String = (0..8)
            .flat_map(|worker| (0..200).map(move |n| format!("GET {worker}-{n}\r\n")))
            .collect();
        let values: String = (0..8)
            .flat_map(|_| (0..200).map(|n| format!("${}\r\n{n}\r\n", n.to_string().len())))
            .collect();
        assert_eq!(ask(address, keys.as_bytes()), values);
    }

    #[test]
    fn replies_are_sent_while_the_next_command_is_incomplete() {
        let mut stream = TcpStream::connect(start()).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream.write_all(b"PING\r\nPI").unwrap();
        let mut reply = [0; 7];
        stream.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"+PONG\r\n");
    }

    #[test]
    fn a_full_server_refuses_writes_but_still_reads_and_deletes() {
        let address = start_with_limit(200);
        let reply = ask(
            address,
            b"SET a 1\r\nSET b 1\r\nINCR c\r\nGET a\r\nDEL a\r\nINCR c\r\n",
        );
        let full = str::from_utf8(OUT_OF_MEMORY).unwrap();
        assert_eq!(reply, format!("+OK\r\n{full}{full}$1\r\n1\r\n:1\r\n:1\r\n"));
    }

    #[test]
    fn data_is_the_same_after_a_restart() {
        let path = temp_path();
        let open = || {
            let mut store = Store::new(usize::MAX);
            let log = Log::open(&path, &mut store).unwrap();
            Database { store, log }
        };
        let run = |database: &mut Database, now, text: &str| {
            let command = text.split(' ').map(|word| word.as_bytes().to_vec());
            String::from_utf8(execute(command.collect(), database, now).unwrap()).unwrap()
        };

        let mut database = open();
        for (now, command) in [
            (0, "SET a 1"),
            (0, "SET b 1"),
            (0, "DEL b"),
            (0, "SET c 5 EX 10"),
            (1_000, "INCR c"),
            // d hết hạn rồi mới tăng, nên đếm lại từ đầu và không còn hạn.
            (0, "SET d 5 EX 1"),
            (2_000, "INCR d"),
            (2_000, "EXPIRE a 100"),
            (2_000, "SET e 1"),
            (2_000, "EXPIRE e -1"),
        ] {
            run(&mut database, now, command);
        }
        drop(database);

        let mut database = open();
        for (now, command, reply) in [
            (2_000, "TTL a", ":100\r\n"),
            (2_000, "GET b", "$-1\r\n"),
            (2_000, "GET c", "$1\r\n6\r\n"),
            (2_000, "TTL c", ":8\r\n"),
            (2_000, "GET d", "$1\r\n1\r\n"),
            (2_000, "TTL d", ":-1\r\n"),
            (2_000, "GET e", "$-1\r\n"),
            (10_000, "GET c", "$-1\r\n"),
        ] {
            assert_eq!(run(&mut database, now, command), reply, "{command}");
        }
        fs::remove_file(&path).unwrap();
    }
}
