mod log;
mod resp;
mod server;
mod store;

use std::error::Error;
use std::net::TcpListener;
use std::path::Path;

use log::Log;
use store::Store;

// Chỉ máy này truy cập được. Chưa có mật khẩu nên đừng đổi thành 0.0.0.0.
const ADDRESS: &str = "127.0.0.1:6380";
/// Nằm trong thư mục đang đứng khi chạy server.
const DATA_FILE: &str = "redis-mini.aof";
const MAX_MEMORY: usize = 256 * 1024 * 1024;

fn main() -> Result<(), Box<dyn Error>> {
    let listener = TcpListener::bind(ADDRESS)
        .map_err(|error| format!("Không mở được {ADDRESS}, có thể đang chạy sẵn: {error}"))?;
    // Mở file sau khi giữ được cổng, để hai server không cùng ghi một file.
    // Lúc nạp thì chưa giới hạn RAM, vì trong file có cả dữ liệu đã hết hạn.
    let mut store = Store::new(usize::MAX);
    let log = Log::open(Path::new(DATA_FILE), &mut store)
        .map_err(|error| format!("Không đọc được {DATA_FILE}: {error}"))?;
    store.limit = MAX_MEMORY;
    println!("Đang chạy ở {ADDRESS}, dữ liệu lưu trong {DATA_FILE}. Nhấn Ctrl+C để dừng.");
    server::serve(listener, store, log)?;
    Ok(())
}
