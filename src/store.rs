//! Dữ liệu trong RAM. Thời gian được truyền vào để test không phải chờ thật.

use std::collections::HashMap;
use std::time::{Duration, Instant};

struct Entry {
    value: Vec<u8>,
    expires: Option<Instant>,
}

pub enum Ttl {
    Missing,
    Forever,
    Left(Duration),
}

// shortcut: key hết hạn chỉ bị xóa khi có người đọc tới, thêm luồng dọn định kỳ nếu RAM đầy vì key bị bỏ quên.
#[derive(Default)]
pub struct Store(HashMap<Vec<u8>, Entry>);

impl Store {
    /// Ghi đè giá trị cũ và bỏ hạn cũ, giống Redis.
    pub fn set(&mut self, key: Vec<u8>, value: Vec<u8>) {
        let expires = None;
        self.0.insert(key, Entry { value, expires });
    }

    pub fn get(&mut self, key: &[u8], now: Instant) -> Option<&[u8]> {
        self.live(key, now).map(|entry| entry.value.as_slice())
    }

    pub fn delete(&mut self, key: &[u8], now: Instant) -> bool {
        self.live(key, now).is_some() && self.0.remove(key).is_some()
    }

    /// Trả về `false` nếu không có key.
    pub fn expire(&mut self, key: &[u8], at: Instant, now: Instant) -> bool {
        let entry = self.live(key, now);
        let found = entry.is_some();
        if let Some(entry) = entry {
            entry.expires = Some(at);
        }
        found
    }

    pub fn ttl(&mut self, key: &[u8], now: Instant) -> Ttl {
        match self.live(key, now) {
            None => Ttl::Missing,
            Some(Entry { expires: None, .. }) => Ttl::Forever,
            Some(Entry {
                expires: Some(at), ..
            }) => Ttl::Left(*at - now),
        }
    }

    /// Mọi thao tác đọc đi qua đây, nên key hết hạn luôn bị xóa trước khi có ai thấy.
    fn live(&mut self, key: &[u8], now: Instant) -> Option<&mut Entry> {
        let expired = |entry: &Entry| entry.expires.is_some_and(|at| at <= now);
        if self.0.get(key).is_some_and(expired) {
            self.0.remove(key);
        }
        self.0.get_mut(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_disappear_exactly_when_they_expire() {
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let mut store = Store::default();
        store.set(b"a".to_vec(), b"1".to_vec());
        assert!(matches!(store.ttl(b"a", start), Ttl::Forever));
        assert!(store.expire(b"a", at(10), start));
        assert!(matches!(store.ttl(b"a", at(4)), Ttl::Left(left) if left.as_secs() == 6));
        assert_eq!(store.get(b"a", at(9)), Some(b"1".as_slice()));

        assert_eq!(store.get(b"a", at(10)), None);
        assert!(store.0.is_empty());
        assert!(matches!(store.ttl(b"a", at(10)), Ttl::Missing));
        assert!(!store.expire(b"a", at(20), at(10)));
    }

    #[test]
    fn an_expired_key_does_not_count_as_deleted() {
        let now = Instant::now();
        let mut store = Store::default();
        store.set(b"a".to_vec(), b"1".to_vec());
        store.expire(b"a", now, now);
        assert!(!store.delete(b"a", now));
    }

    #[test]
    fn setting_again_clears_the_old_expiry() {
        let now = Instant::now();
        let mut store = Store::default();
        store.set(b"a".to_vec(), b"1".to_vec());
        store.expire(b"a", now + Duration::from_secs(1), now);
        store.set(b"a".to_vec(), b"2".to_vec());
        let later = now + Duration::from_secs(5);
        assert_eq!(store.get(b"a", later), Some(b"2".as_slice()));
    }
}
