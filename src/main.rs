mod resp;
mod server;
mod store;

use std::error::Error;
use std::net::TcpListener;

// Chỉ máy này truy cập được. Chưa có mật khẩu nên đừng đổi thành 0.0.0.0.
const ADDRESS: &str = "127.0.0.1:6380";

fn main() -> Result<(), Box<dyn Error>> {
    let listener = TcpListener::bind(ADDRESS)
        .map_err(|error| format!("Không mở được {ADDRESS}, có thể đang chạy sẵn: {error}"))?;
    println!("Đang chạy ở {ADDRESS}. Nhấn Ctrl+C để dừng, dữ liệu trong RAM sẽ mất.");
    server::serve(listener);
    Ok(())
}
