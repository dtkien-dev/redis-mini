# Redis thu nhỏ

Server lưu key-value trong RAM, ghi lại xuống đĩa, nói cùng giao thức với Redis nên dùng được với `redis-cli` thật.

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
| `SET key giá-trị EX số-giây` | Lưu kèm hạn |
| `GET key` | Giá trị, hoặc rỗng nếu không có |
| `INCR key` | Tăng 1 và trả về số mới, giữ nguyên hạn. Chưa có key thì tính từ 0 |
| `DEL key [key ...]` | Số key đã xóa |
| `EXPIRE key số-giây` | `1` nếu đặt được hạn, `0` nếu không có key |
| `TTL key` | Số giây còn lại, `-1` nếu không có hạn, `-2` nếu không có key |

## Lưu xuống đĩa

Mỗi thay đổi được ghi vào `redis-mini.aof` trong thư mục đang đứng, rồi mới trả lời client. Khởi động lại thì server đọc file này để dựng lại dữ liệu. Muốn xóa hết: dừng server rồi xóa file.

- Server bị tắt đột ngột: không mất dữ liệu đã trả lời `OK`.
- Máy mất điện: có thể mất khoảng một giây cuối, vì server yêu cầu ghi hẳn xuống đĩa mỗi giây một lần. Nếu đang thu gọn file thì có thể mất từ lúc bắt đầu thu gọn.
- Bản ghi dở ở cuối file được bỏ đi. File hỏng ở giữa thì server báo vị trí và không chạy, để không làm mất thêm.
- Không ghi được file, ví dụ đầy đĩa: server dừng.
- File tự thu gọn khi lớn hơn 64 MB và gấp đôi dữ liệu trong RAM: server viết dữ liệu hiện tại ra `redis-mini.tmp.aof` rồi đổi tên đè lên file cũ. Bị ngắt giữa chừng thì file cũ vẫn nguyên. Lúc thu gọn cần thêm chỗ trống trên đĩa, nhiều nhất khoảng 256 MB cộng phần client ghi trong lúc đó.

## Giới hạn

- Dữ liệu tối đa 256 MB (ước lượng). Đầy thì `SET` và `INCR` bị từ chối, server không tự xóa key cũ.
- Chưa có mật khẩu, nên server chỉ nhận kết nối từ chính máy này.
- Mỗi lệnh tối đa 16 MB.
- Mỗi kết nối một luồng, đủ để học nhưng không hợp với hàng nghìn kết nối.

## Test

`cargo test`
