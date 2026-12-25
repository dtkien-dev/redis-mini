use std::io::{BufReader, ErrorKind, Result, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::resp::{Command, read_command};
use crate::store::{Store, Ttl};

// shortcut: mỗi kết nối một luồng, chuyển sang tokio khi cần hàng nghìn kết nối.
pub fn serve(listener: TcpListener) {
    let store = Arc::new(Mutex::new(Store::default()));
    for stream in listener.incoming() {
        let store = Arc::clone(&store);
        let started = stream.and_then(|stream| {
            thread::Builder::new().spawn(move || {
                // Client ngắt giữa chừng là chuyện thường, không phải lỗi của server.
                let _ = talk(stream, &store);
            })
        });
        if let Err(error) = started {
            eprintln!("không nhận được kết nối: {error}");
            // Thường do hết file hoặc luồng: nghỉ một chút thay vì lặp liên tục.
            thread::sleep(Duration::from_millis(100));
        }
    }
}

fn talk(mut stream: TcpStream, store: &Mutex<Store>) -> Result<()> {
    stream.set_nodelay(true)?;
    let mut input = BufReader::new(stream.try_clone()?);
    loop {
        let command = match read_command(&mut input) {
            Ok(Some(command)) => command,
            Ok(None) => return Ok(()),
            Err(error) => {
                if error.kind() == ErrorKind::InvalidData {
                    stream.write_all(&failure(&format!("Protocol error: {error}")))?;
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
        let reply = execute(command, &mut store.lock().unwrap(), Instant::now());
        stream.write_all(&reply)?;
    }
}

fn execute(mut command: Command, store: &mut Store, now: Instant) -> Vec<u8> {
    let name = command.remove(0).to_ascii_uppercase();
    match (name.as_slice(), command.as_mut_slice()) {
        (b"PING", []) => b"+PONG\r\n".to_vec(),
        (b"PING", [message]) => bulk(message),
        (b"SET", [key, value]) => {
            store.set(std::mem::take(key), std::mem::take(value));
            b"+OK\r\n".to_vec()
        }
        (b"GET", [key]) => match store.get(key, now) {
            Some(value) => bulk(value),
            None => b"$-1\r\n".to_vec(),
        },
        (b"DEL", keys @ [_, ..]) => {
            integer(keys.iter().filter(|key| store.delete(key, now)).count() as i64)
        }
        (b"EXPIRE", [key, seconds]) => {
            let Some(seconds) = str::from_utf8(seconds)
                .ok()
                .and_then(|text| text.parse::<i64>().ok())
            else {
                return failure("value is not an integer or out of range");
            };
            // Số âm nghĩa là hết hạn ngay.
            let left = Duration::from_secs(seconds.try_into().unwrap_or(0));
            match now.checked_add(left) {
                Some(at) => integer(store.expire(key, at, now).into()),
                None => failure("invalid expire time in 'expire' command"),
            }
        }
        (b"TTL", [key]) => integer(match store.ttl(key, now) {
            Ttl::Missing => -2,
            Ttl::Forever => -1,
            // Làm tròn như Redis, để vừa đặt 10 giây thì thấy 10 chứ không phải 9.
            Ttl::Left(left) => (left + Duration::from_millis(500)).as_secs() as i64,
        }),
        (b"PING" | b"SET" | b"GET" | b"DEL" | b"EXPIRE" | b"TTL", _) => failure(&format!(
            "wrong number of arguments for '{}' command",
            name.to_ascii_lowercase().escape_ascii()
        )),
        _ => failure(&format!(
            "unknown command '{}'",
            name[..name.len().min(64)].escape_ascii()
        )),
    }
}

fn bulk(value: &[u8]) -> Vec<u8> {
    let mut reply = format!("${}\r\n", value.len()).into_bytes();
    reply.extend_from_slice(value);
    reply.extend_from_slice(b"\r\n");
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
    use std::io::Read;
    use std::net::{Shutdown, SocketAddr};

    fn start() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        thread::spawn(move || serve(listener));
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
}
