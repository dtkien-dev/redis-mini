//! Dữ liệu trong RAM. Thời gian được truyền vào để test không phải chờ thật.
//!
//! Mọi mốc thời gian là mili giây tính từ 1970, để còn đúng sau khi khởi động lại.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

/// Ước lượng phần RAM mỗi key tốn thêm ngoài key và giá trị.
const ENTRY_COST: usize = 128;

/// Một key, giá trị và hạn, dùng chung vùng nhớ với `Store`.
pub type Item = (Arc<[u8]>, Arc<[u8]>, Option<i64>);

struct Entry {
    value: Arc<[u8]>,
    expires: Option<i64>,
}

pub enum Ttl {
    Missing,
    Forever,
    Left(i64),
}

pub struct Store {
    entries: HashMap<Arc<[u8]>, Entry>,
    /// Các key có hạn, sớm nhất đứng đầu, để dọn mà không phải quét hết dữ liệu.
    deadlines: BTreeSet<(i64, Arc<[u8]>)>,
    used: usize,
    /// Số byte tối đa, tính cả `ENTRY_COST`.
    pub limit: usize,
}

impl Store {
    pub fn new(limit: usize) -> Self {
        Self {
            entries: HashMap::new(),
            deadlines: BTreeSet::new(),
            used: 0,
            limit,
        }
    }

    /// Ghi đè cả giá trị lẫn hạn cũ. Trả về `false` và giữ nguyên dữ liệu nếu hết chỗ.
    pub fn set(&mut self, key: &[u8], value: Vec<u8>, expires: Option<i64>) -> bool {
        let old = self.entries.get(key).map_or(0, |old| cost(key, &old.value));
        if self.used - old + cost(key, &value) > self.limit {
            return false;
        }
        self.remove(key);
        self.used += cost(key, &value);
        // Chép sang vùng nhớ vừa khít, vì Vec đọc từ mạng có thể chiếm gấp đôi độ dài thật.
        let value = value.into();
        let key: Arc<[u8]> = key.into();
        if let Some(at) = expires {
            self.deadlines.insert((at, Arc::clone(&key)));
        }
        self.entries.insert(key, Entry { value, expires });
        true
    }

    pub fn get(&mut self, key: &[u8], now: i64) -> Option<&[u8]> {
        self.live(key, now).map(|entry| &*entry.value)
    }

    pub fn delete(&mut self, key: &[u8], now: i64) -> bool {
        self.live(key, now).is_some() && self.remove(key)
    }

    /// Trả về `false` nếu không có key.
    pub fn expire(&mut self, key: &[u8], at: i64, now: i64) -> bool {
        let Some(entry) = self.live(key, now) else {
            return false;
        };
        let old = entry.expires.replace(at);
        let (key, _) = self.entries.get_key_value(key).unwrap();
        if let Some(old) = old {
            self.deadlines.remove(&(old, Arc::clone(key)));
        }
        self.deadlines.insert((at, Arc::clone(key)));
        true
    }

    pub fn expires(&mut self, key: &[u8], now: i64) -> Option<i64> {
        self.live(key, now)?.expires
    }

    pub fn ttl(&mut self, key: &[u8], now: i64) -> Ttl {
        match self.live(key, now) {
            None => Ttl::Missing,
            Some(Entry { expires: None, .. }) => Ttl::Forever,
            Some(Entry {
                expires: Some(at), ..
            }) => Ttl::Left(*at - now),
        }
    }

    /// Số byte đang dùng, luôn lớn hơn file ghi lại đúng chừng đó dữ liệu.
    pub fn used(&self) -> usize {
        self.used
    }

    /// Dữ liệu lúc này. Không chép key và giá trị nên nhanh, dù dữ liệu lớn.
    pub fn snapshot(&self) -> Vec<Item> {
        let items = self.entries.iter();
        items
            .map(|(key, entry)| (Arc::clone(key), Arc::clone(&entry.value), entry.expires))
            .collect()
    }

    /// Xóa tối đa `max` key hết hạn. Trả về `true` nếu có thể vẫn còn.
    pub fn remove_expired(&mut self, now: i64, max: usize) -> bool {
        for _ in 0..max {
            match self.deadlines.first() {
                Some((at, key)) if *at <= now => {
                    let key = Arc::clone(key);
                    self.remove(&key);
                }
                _ => return false,
            }
        }
        true
    }

    /// Mọi thao tác đọc đi qua đây, nên key hết hạn luôn bị xóa trước khi có ai thấy.
    fn live(&mut self, key: &[u8], now: i64) -> Option<&mut Entry> {
        let expired = |entry: &Entry| entry.expires.is_some_and(|at| at <= now);
        if self.entries.get(key).is_some_and(expired) {
            self.remove(key);
        }
        self.entries.get_mut(key)
    }

    fn remove(&mut self, key: &[u8]) -> bool {
        let Some((key, entry)) = self.entries.remove_entry(key) else {
            return false;
        };
        self.used -= cost(&key, &entry.value);
        if let Some(at) = entry.expires {
            self.deadlines.remove(&(at, key));
        }
        true
    }
}

fn cost(key: &[u8], value: &[u8]) -> usize {
    key.len() + value.len() + ENTRY_COST
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store_with(key: &[u8], expires: Option<i64>) -> Store {
        let mut store = Store::new(usize::MAX);
        assert!(store.set(key, b"1".to_vec(), expires));
        store
    }

    fn assert_empty(store: &Store) {
        assert!(store.entries.is_empty() && store.deadlines.is_empty());
        assert_eq!(store.used, 0);
    }

    #[test]
    fn keys_disappear_exactly_when_they_expire() {
        let mut store = store_with(b"a", None);
        assert!(matches!(store.ttl(b"a", 0), Ttl::Forever));
        assert!(store.expire(b"a", 10, 0));
        assert!(matches!(store.ttl(b"a", 4), Ttl::Left(6)));
        assert_eq!(store.get(b"a", 9), Some(b"1".as_slice()));

        assert_eq!(store.get(b"a", 10), None);
        assert_empty(&store);
        assert!(matches!(store.ttl(b"a", 10), Ttl::Missing));
        assert!(!store.expire(b"a", 20, 10));
    }

    #[test]
    fn an_expired_key_does_not_count_as_deleted() {
        let mut store = store_with(b"a", Some(5));
        assert!(!store.delete(b"a", 5));
    }

    #[test]
    fn setting_again_clears_the_old_expiry() {
        let mut store = store_with(b"a", Some(1));
        store.set(b"a", b"2".to_vec(), None);
        assert!(!store.remove_expired(5, 10));
        assert_eq!(store.get(b"a", 5), Some(b"2".as_slice()));
    }

    #[test]
    fn expired_keys_are_removed_in_steps_without_being_read() {
        let mut store = store_with(b"a", Some(1));
        store.set(b"b", b"1".to_vec(), Some(2));
        store.set(b"c", b"1".to_vec(), Some(3));
        store.expire(b"a", 9, 0);
        assert!(store.remove_expired(3, 1));
        assert!(!store.remove_expired(3, 10));
        assert_eq!(store.entries.len(), 1);
        assert!(!store.remove_expired(9, 10));
        assert_empty(&store);
    }

    #[test]
    fn a_full_store_refuses_growth_and_keeps_the_old_value() {
        let mut store = store_with(b"a", Some(9));
        store.limit = store.used;
        assert!(!store.set(b"a", b"22".to_vec(), None));
        assert!(!store.set(b"b", b"".to_vec(), None));
        assert_eq!(store.get(b"a", 0), Some(b"1".as_slice()));
        assert_eq!(store.expires(b"a", 0), Some(9));
        assert!(store.set(b"a", b"2".to_vec(), None));
        assert!(store.delete(b"a", 0));
        assert_empty(&store);
        assert!(store.set(b"b", b"1".to_vec(), None));
    }
}
