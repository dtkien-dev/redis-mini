# Redis thu nhỏ

**Mục tiêu:** server lưu key-value trong RAM, dùng được với `redis-cli` thật.

**Học được:** TCP, đọc giao thức nhị phân, `Arc<Mutex<_>>`, nhiều kết nối cùng lúc.

**Folder code:** `~/source-code/redis-mini`

**Thư viện:** chỉ thư viện chuẩn.

## Các bước

1. Mở TCP trên `127.0.0.1:6380`, trả lời `PING`.
2. Viết bộ đọc giao thức RESP. Dữ liệu có thể tới từng mẩu, nên phải đọc đủ mới xử lý.
3. Làm `SET`, `GET`, `DEL` với `HashMap<Vec<u8>, Vec<u8>>`.
4. Mỗi kết nối một luồng, dùng chung dữ liệu qua `Arc<Mutex<_>>`.
5. Thêm `EXPIRE` và `TTL`, xóa key hết hạn khi có người đọc tới.

## Kiểm tra

- `redis-cli -p 6380 SET ten kien` rồi `GET ten` trả về đúng.
- Lệnh bị cắt làm nhiều gói vẫn đọc đúng.
- Độ dài khai báo quá lớn bị từ chối, không cấp phát RAM theo nó.
- Nhiều kết nối ghi cùng lúc không mất dữ liệu.

**Chưa làm:** lưu xuống đĩa, cluster, mật khẩu. Mỗi kết nối một luồng là đủ để học; cần hàng nghìn kết nối thì chuyển sang `tokio`.
