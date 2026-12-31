//! Đọc lệnh và ghi giá trị theo giao thức RESP của Redis.

use std::io::{BufRead, Error, ErrorKind, Read, Result};

const MAX_LINE: usize = 64 * 1024;
const MAX_ARGUMENTS: usize = 1024;
/// Tổng dung lượng các tham số của một lệnh từ client.
pub const MAX_COMMAND: usize = 16 * 1024 * 1024;

pub type Command = Vec<Vec<u8>>;

/// Đọc trọn một lệnh, chờ nếu dữ liệu tới từng mẩu. `None` khi client đã ngắt kết nối.
///
/// `max` là tổng dung lượng các tham số. Lỗi `InvalidData` nghĩa là client gửi sai giao thức.
pub fn read_command(input: &mut impl BufRead, max: usize) -> Result<Option<Command>> {
    let Some(line) = read_line(input)? else {
        return Ok(None);
    };
    let Some(count) = line.strip_prefix(b"*") else {
        // Lệnh gõ trực tiếp, ví dụ từ `nc`.
        let words = line.split(u8::is_ascii_whitespace);
        return Ok(Some(
            words
                .filter(|word| !word.is_empty())
                .map(<[u8]>::to_vec)
                .collect(),
        ));
    };

    let count = number(count, MAX_ARGUMENTS)?;
    let mut remaining = max;
    let mut command = Command::new();
    for _ in 0..count {
        let line = read_line(input)?.ok_or(ErrorKind::UnexpectedEof)?;
        let length = line
            .strip_prefix(b"$")
            .ok_or_else(|| invalid("expected '$'"))?;
        let length = number(length, remaining)?;
        remaining -= length;

        // Vec lớn dần theo dữ liệu thật nhận được, không cấp phát theo độ dài client khai.
        let mut argument = Vec::new();
        input
            .by_ref()
            .take(length as u64)
            .read_to_end(&mut argument)?;
        let mut end = [0; 2];
        input.read_exact(&mut end)?;
        if end != *b"\r\n" {
            return Err(invalid("expected CRLF after argument"));
        }
        command.push(argument);
    }
    Ok(Some(command))
}

pub fn bulk(output: &mut Vec<u8>, value: &[u8]) {
    output.extend_from_slice(format!("${}\r\n", value.len()).as_bytes());
    output.extend_from_slice(value);
    output.extend_from_slice(b"\r\n");
}

fn read_line(input: &mut impl BufRead) -> Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    input
        .by_ref()
        .take(MAX_LINE as u64)
        .read_until(b'\n', &mut line)?;
    if line.is_empty() {
        return Ok(None);
    }
    if line.pop() != Some(b'\n') {
        return Err(if line.len() + 1 == MAX_LINE {
            invalid("line too long")
        } else {
            ErrorKind::UnexpectedEof.into()
        });
    }
    if line.last() == Some(&b'\r') {
        line.pop();
    }
    Ok(Some(line))
}

fn number(text: &[u8], max: usize) -> Result<usize> {
    str::from_utf8(text)
        .ok()
        .and_then(|text| text.parse().ok())
        .filter(|number| *number <= max)
        .ok_or_else(|| invalid("invalid length"))
}

fn invalid(message: &str) -> Error {
    Error::new(ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::BufReader;

    /// Trả từng byte một, như khi mạng cắt lệnh thành nhiều gói.
    struct OneByte<'a>(&'a [u8]);

    impl Read for OneByte<'_> {
        fn read(&mut self, buffer: &mut [u8]) -> Result<usize> {
            let length = buffer.len().min(1);
            self.0.read(&mut buffer[..length])
        }
    }

    #[test]
    fn commands_split_into_single_bytes_are_read_whole() {
        let mut input = BufReader::new(OneByte(
            b"*2\r\n$3\r\nGET\r\n$4\r\na\r\nb\r\n*0\r\nPING  xin\n*1\r\n$0\r\n\r\n",
        ));
        let mut next = || read_command(&mut input, MAX_COMMAND).unwrap();
        assert_eq!(next().unwrap(), [b"GET".to_vec(), b"a\r\nb".to_vec()]);
        assert!(next().unwrap().is_empty());
        assert_eq!(next().unwrap(), [b"PING".to_vec(), b"xin".to_vec()]);
        assert_eq!(next().unwrap(), [b"".to_vec()]);
        assert_eq!(next(), None);
    }

    #[test]
    fn malformed_and_oversized_commands_are_rejected() {
        let too_big = format!("*1\r\n${}\r\n", MAX_COMMAND + 1);
        let too_big_together = format!("*2\r\n$1\r\na\r\n${MAX_COMMAND}\r\n");
        let too_long = "a".repeat(MAX_LINE + 1);
        for input in [
            "*1025\r\n",
            "*-5\r\n",
            "*x\r\n",
            "*99999999999999999999999\r\n",
            "*1\r\nPING\r\n",
            "*1\r\n$-1\r\n",
            "*1\r\n$2\r\nabcd",
            &too_big,
            &too_big_together,
            &too_long,
        ] {
            let error = read_command(&mut input.as_bytes(), MAX_COMMAND).unwrap_err();
            let start = &input[..input.len().min(40)];
            assert_eq!(error.kind(), ErrorKind::InvalidData, "{start:?}");
        }
    }

    #[test]
    fn a_connection_cut_in_the_middle_is_not_a_command() {
        for input in ["PIN", "*1\r\n", "*1\r\n$4\r\nPI", "*1\r\n$4\r\nPING"] {
            let error = read_command(&mut input.as_bytes(), MAX_COMMAND).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::UnexpectedEof, "{input:?}");
        }
    }
}
