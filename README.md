# Redis thu nhỏ

Server lưu key-value trong RAM, nói cùng giao thức với Redis nên dùng được với `redis-cli` thật.

Đây là dự án học Rust: TCP, đọc giao thức nhị phân, nhiều luồng dùng chung dữ liệu. Chỉ dùng thư viện chuẩn.

## Dùng thử

Đã thử với Rust 1.101 trên macOS.

```sh
cargo run --release
```

Mở một cửa sổ Terminal khác, dùng `nc` có sẵn trên Mac:

```text
$ nc 127.0.0.1 6380
SET ten kien
+OK
GET ten
$4
kien
```

`$4` là độ dài của giá trị. Nhấn Ctrl+C để thoát. Nếu đã cài Redis thì dùng `redis-cli -p 6380` cho dễ đọc, và giá trị có khoảng trắng đặt trong dấu nháy được.

## Lệnh

| Lệnh | Kết quả |
|---|---|
| `PING` | `PONG` |
| `SET key giá-trị` | Lưu, ghi đè giá trị và hạn cũ |
| `GET key` | Giá trị, hoặc rỗng nếu không có |
| `DEL key [key ...]` | Số key đã xóa |
| `EXPIRE key số-giây` | `1` nếu đặt được hạn, `0` nếu không có key |
| `TTL key` | Số giây còn lại, `-1` nếu không có hạn, `-2` nếu không có key |

## Giới hạn

- Dữ liệu chỉ nằm trong RAM: dừng server là mất.
- Chưa có mật khẩu, nên server chỉ nhận kết nối từ chính máy này.
- Mỗi lệnh tối đa 16 MB, nhưng tổng dữ liệu không bị giới hạn.
- Key hết hạn chỉ được xóa khỏi RAM khi có người đọc tới.
- Mỗi kết nối một luồng, đủ để học nhưng không hợp với hàng nghìn kết nối.

## Test

`cargo test`
