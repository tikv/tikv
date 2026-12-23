// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::future::Future;

use engine_rocks::RocksSstIterator;
use engine_traits::Iterator;
use tikv_util::future::RescheduleChecker;
use txn_types::{Write, WriteType};

const DEFAULT_SEEK_NEXT_LIMIT: usize = 32;

/// DefaultSeekIterator is a lightweight helper for point seek on multiple
/// default CF SST iterators. It only supports exact seek matching and avoids
/// merge-iteration logic that is unnecessary for this access pattern. The
/// caller must request keys in non-decreasing order; this iterator does not
/// validate or repair backward seeks. For ordered requests, it advances
/// existing iterator positions with `next` before falling back to `seek`.
pub struct DefaultSeekIterator<'a> {
    sst_iters: Vec<RocksSstIterator<'a>>,
    initialized: Vec<bool>,
    valid: Vec<bool>,
    matched_idx: Option<usize>,
}

impl<'a> DefaultSeekIterator<'a> {
    pub fn new(sst_iters: Vec<RocksSstIterator<'a>>) -> Self {
        let len = sst_iters.len();
        Self {
            sst_iters,
            initialized: vec![false; len],
            valid: vec![false; len],
            matched_idx: None,
        }
    }

    pub fn seek_exact(&mut self, key: &[u8]) -> engine_traits::Result<bool> {
        self.matched_idx = None;

        for (idx, iter) in self.sst_iters.iter_mut().enumerate() {
            if !Self::advance_iter_to(iter, &mut self.initialized[idx], &mut self.valid[idx], key)?
            {
                continue;
            }
            if iter.key() == key && !iter.value().is_empty() {
                // The caller orders the SSTs by file name. Empty values are physical deletes.
                self.matched_idx = Some(idx);
                break;
            }
        }
        Ok(self.matched_idx.is_some())
    }

    fn advance_iter_to(
        iter: &mut RocksSstIterator<'a>,
        initialized: &mut bool,
        valid: &mut bool,
        key: &[u8],
    ) -> engine_traits::Result<bool> {
        if !*initialized {
            *initialized = true;
            *valid = iter.seek(key)?;
            return Ok(*valid);
        }

        if !*valid {
            return Ok(false);
        }

        if iter.key() >= key {
            return Ok(true);
        }

        for _ in 0..DEFAULT_SEEK_NEXT_LIMIT {
            *valid = iter.next()?;
            if !*valid {
                return Ok(false);
            }
            if iter.key() >= key {
                return Ok(true);
            }
        }

        *valid = iter.seek(key)?;
        Ok(*valid)
    }

    #[cfg(test)]
    pub fn key(&self) -> &[u8] {
        self.sst_iters[self.matched_idx.unwrap()].key()
    }

    pub fn value(&self) -> &[u8] {
        self.sst_iters[self.matched_idx.unwrap()].value()
    }
}

/// Merges sorted SST files into a single stream and deduplicates equal keys.
///
/// The write CF conflict rules are specific to PiTR. Restore writes to a new
/// cluster or a new table ID, so retries from source transactions cannot reach
/// the restored keys. If two rollback records differ only in their protected
/// flag, either preserves the same MVCC read history.
pub struct BinaryIterator<'a> {
    /// Vector of SST file iterators
    sst_iters: Vec<RocksSstIterator<'a>>,

    /// Minimum heap storing indices of sst_iters
    entry_cache: Vec<usize>,
    resolve_write_conflicts: bool,
}

impl<'a> BinaryIterator<'a> {
    pub fn new(sst_iters: Vec<RocksSstIterator<'a>>) -> Self {
        let entry_cache = Vec::with_capacity(sst_iters.len());
        BinaryIterator {
            sst_iters,
            entry_cache,
            resolve_write_conflicts: false,
        }
    }

    pub(crate) fn for_write_cf(sst_iters: Vec<RocksSstIterator<'a>>) -> Self {
        Self {
            resolve_write_conflicts: true,
            ..Self::new(sst_iters)
        }
    }

    fn iter_key(&self, pos: usize) -> &[u8] {
        self.sst_iters[self.entry_cache[pos]].key()
    }

    /// Sift down operation to maintain heap property (move larger elements
    /// down)
    fn sift_down(&mut self, mut pos: usize) {
        // Start with left child
        let mut child = pos * 2 + 1;
        while child < self.entry_cache.len() {
            // Choose the smaller child
            if child + 1 < self.entry_cache.len() && self.iter_key(child) > self.iter_key(child + 1)
            {
                child += 1; // Use right child instead
            }

            // If current position is already smaller than or equal to the smallest child,
            // stop
            if self.iter_key(pos) <= self.iter_key(child) {
                return;
            }

            // Swap and continue sifting down
            self.entry_cache.swap(pos, child);
            pos = child;
            child = pos * 2 + 1;
        }
    }

    /// Remove and return the iterator index with the smallest key (heap top)
    fn pop(&mut self) -> Option<usize> {
        if self.entry_cache.is_empty() {
            return None;
        }
        let from = self.entry_cache.swap_remove(0);
        if !self.entry_cache.is_empty() {
            self.sift_down(0);
        }
        Some(from)
    }

    /// Build heap from current entry_cache (heapify)
    /// Called after adding all initial elements
    fn heap(&mut self) {
        if self.entry_cache.len() <= 1 {
            return;
        }
        let end = self.entry_cache.len() - 1;
        let mut parent = (end - 1) / 2;
        loop {
            self.sift_down(parent);

            if parent == 0 {
                return;
            }

            parent -= 1;
        }
    }

    /// Get the iterator index at heap top (minimum key)
    fn peek(&self) -> usize {
        self.entry_cache[0]
    }

    fn duplicate_child(&self) -> Option<usize> {
        let len = self.entry_cache.len();
        if len < 2 {
            return None;
        }
        let root_key = self.iter_key(0);
        (1..len.min(3)).find(|&pos| self.iter_key(pos) == root_key)
    }

    fn should_skip_value(&self, value: &[u8]) -> bool {
        const LOCK: u8 = WriteType::Lock.to_u8();
        // A retried Lock may carry a stale last_change hint and hide an older Put.
        value.is_empty() || (self.resolve_write_conflicts && value[0] == LOCK)
    }

    fn prefer_current_write(current: &[u8], other: &[u8]) -> txn_types::Result<bool> {
        // BR disables GC on the restore target (gc.ratio-threshold = -1.0)
        // so versions survive out-of-order replay. For copies of the same
        // write, prefer the shorter encoding without extra rollback metadata.
        if current.first() == other.first() {
            return Ok(current.len() < other.len());
        }
        Ok(Write::parse_type(other)? == WriteType::Rollback)
    }

    fn advance_current_key(&mut self) -> engine_traits::Result<()> {
        if self.entry_cache.is_empty() {
            return Ok(());
        }

        let root = self.peek();
        if self.sst_iters[root].next()? {
            self.sift_down(0);
        } else {
            self.pop();
        }
        Ok(())
    }

    // Return true if a record must be discarded, moving that record to
    // the root so the caller can advance exactly one source iterator.
    fn should_advance(&mut self) -> engine_traits::Result<bool> {
        if self.entry_cache.is_empty() {
            return Ok(false);
        }

        let current = self.value();
        if self.should_skip_value(current) {
            // Another SST may still hold a live value for this MVCC key.
            return Ok(true);
        }

        let Some(duplicate) = self.duplicate_child() else {
            return Ok(false);
        };

        let other = self.sst_iters[self.entry_cache[duplicate]].value();
        if self.should_skip_value(other)
            || (self.resolve_write_conflicts
                && Self::prefer_current_write(current, other).map_err(std::io::Error::other)?)
        {
            // Swapping equal keys preserves the heap.
            self.entry_cache.swap(0, duplicate);
        }
        Ok(true)
    }

    fn normalize_current_key(&mut self) -> engine_traits::Result<bool> {
        while self.should_advance()? {
            self.advance_current_key()?;
        }
        self.valid()
    }

    fn seek_all(&mut self, key: Option<&[u8]>) -> engine_traits::Result<()> {
        self.entry_cache.clear();
        for (i, iter) in self.sst_iters.iter_mut().enumerate() {
            let valid = match key {
                Some(key) => iter.seek(key)?,
                None => iter.seek_to_first()?,
            };
            if valid {
                self.entry_cache.push(i);
            }
        }
        self.heap();
        Ok(())
    }

    pub(crate) fn cooperative<B>(
        &mut self,
        checker: RescheduleChecker<B>,
    ) -> CooperativeIterator<'_, 'a, B> {
        CooperativeIterator {
            inner: self,
            checker,
            remaining: YIELD_CHECK_INTERVAL,
        }
    }
}

const YIELD_CHECK_INTERVAL: usize = 1024;

/// Share one budget across initial positioning, visible records and records
/// discarded inside the merge, including duplicate copies, empty values and
/// locks.
pub(crate) struct CooperativeIterator<'i, 'a, B> {
    inner: &'i mut BinaryIterator<'a>,
    checker: RescheduleChecker<B>,
    remaining: usize,
}

impl<F: Future, B: Fn() -> F> CooperativeIterator<'_, '_, B> {
    pub(crate) async fn seek(&mut self, key: Option<&[u8]>) -> engine_traits::Result<()> {
        self.inner.seek_all(key)?;
        if self.inner.should_advance()? {
            self.next().await?;
        }
        Ok(())
    }

    pub(crate) async fn next(&mut self) -> engine_traits::Result<()> {
        loop {
            self.inner.advance_current_key()?;
            self.remaining -= 1;
            if self.remaining == 0 {
                self.remaining = YIELD_CHECK_INTERVAL;
                self.checker.check().await;
            }
            if !self.inner.should_advance()? {
                return Ok(());
            }
        }
    }

    pub(crate) fn valid(&self) -> bool {
        !self.inner.entry_cache.is_empty()
    }

    pub(crate) fn key(&self) -> &[u8] {
        self.inner.key()
    }

    pub(crate) fn value(&self) -> &[u8] {
        self.inner.value()
    }
}

impl Iterator for BinaryIterator<'_> {
    fn seek(&mut self, key: &[u8]) -> engine_traits::Result<bool> {
        self.seek_all(Some(key))?;
        self.normalize_current_key()
    }

    fn seek_for_prev(&mut self, _key: &[u8]) -> engine_traits::Result<bool> {
        unimplemented!("seek_for_prev is not implemented for BinaryIterator")
    }

    fn seek_to_first(&mut self) -> engine_traits::Result<bool> {
        self.seek_all(None)?;
        self.normalize_current_key()
    }

    fn seek_to_last(&mut self) -> engine_traits::Result<bool> {
        unimplemented!("seek_to_last is not implemented for BinaryIterator")
    }

    fn prev(&mut self) -> engine_traits::Result<bool> {
        unimplemented!("prev is not implemented for BinaryIterator")
    }

    fn next(&mut self) -> engine_traits::Result<bool> {
        self.advance_current_key()?;
        self.normalize_current_key()
    }

    fn key(&self) -> &[u8] {
        self.sst_iters[self.peek()].key()
    }

    fn value(&self) -> &[u8] {
        self.sst_iters[self.peek()].value()
    }

    fn valid(&self) -> engine_traits::Result<bool> {
        Ok(!self.entry_cache.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, path::Path};

    use engine_rocks::RocksSstReader;
    use engine_traits::{
        IterOptions, Iterator, KvEngine, RefIterable, SstExt, SstReader, SstWriter,
        SstWriterBuilder,
    };
    use tempfile::TempDir;
    use tikv::storage::TestEngineBuilder;
    use txn_types::{Key, TimeStamp};

    use super::{BinaryIterator, DefaultSeekIterator};

    fn prepare_ssts<E: KvEngine>(name: &str, db: E, path: &Path, suffix_set: &mut HashSet<usize>) {
        let mut writer = <E as SstExt>::SstWriterBuilder::new()
            .set_cf(engine_traits::CF_WRITE)
            .set_db(&db)
            .set_compression_type(None)
            .set_compression_level(0)
            .build(path.join(name).to_str().unwrap())
            .unwrap();

        let mut suffix = 0;
        for _ in 0..10 {
            suffix += rand::random::<usize>() % 32 + 1;
            suffix_set.insert(suffix);
            let raw = format!("test{:010}", suffix);
            println!("{raw}");
            let mut key = Key::from_encoded(raw.into_bytes());
            key.append_ts_inplace(TimeStamp::new(10));
            let dkey = keys::data_key(key.as_encoded());
            let val = format!("for test {}, {}.", name, suffix);
            writer.put(&dkey, val.as_bytes()).unwrap();
        }

        writer.finish().unwrap();
    }

    fn read_ssts(names: Vec<String>, path: &Path, expected_kv_count: usize) {
        let mut readers = Vec::new();
        let mut iters = Vec::new();
        for name in names {
            let dst_file_name = path.join(name);
            let sst_reader =
                RocksSstReader::open_with_env(dst_file_name.to_str().unwrap(), None).unwrap();
            sst_reader.verify_checksum().unwrap();
            readers.push(sst_reader);
        }

        for reader in &readers {
            let iter = reader.iter(IterOptions::default()).unwrap();
            iters.push(iter);
        }

        let mut iter = BinaryIterator::new(iters);
        iter.seek_to_first().unwrap();

        let mut kv_count = 0;
        let mut last_key = Key::from_encoded(Vec::new());
        while iter.valid().unwrap() {
            let key = Key::from_encoded(iter.key().to_vec());
            assert!(last_key < key, "last = {}, current = {}", last_key, key);
            last_key = key;
            iter.next().unwrap();
            kv_count += 1;
        }
        assert_eq!(kv_count, expected_kv_count);
    }

    #[test]
    fn test_binary_iterator() {
        let temp = TempDir::new().unwrap();
        let rocks = TestEngineBuilder::new()
            .path(temp.path())
            .cfs([
                engine_traits::CF_DEFAULT,
                engine_traits::CF_LOCK,
                engine_traits::CF_WRITE,
            ])
            .build()
            .unwrap();
        let db = rocks.get_rocksdb();
        let mut names = Vec::new();
        let mut suffix_set = HashSet::new();
        for i in 0..5 {
            let name = format!("foo{i}");
            prepare_ssts(&name, db.clone(), temp.path(), &mut suffix_set);
            names.push(name);
        }

        read_ssts(names, temp.path(), suffix_set.len());
    }

    #[test]
    fn test_binary_iterator_keeps_nonempty_duplicates() {
        let temp = TempDir::new().unwrap();
        let rocks = TestEngineBuilder::new()
            .path(temp.path())
            .cfs([
                engine_traits::CF_DEFAULT,
                engine_traits::CF_LOCK,
                engine_traits::CF_WRITE,
            ])
            .build()
            .unwrap();
        let db = rocks.get_rocksdb();

        let mk_key = |raw: &[u8], ts: u64| {
            let mut key = Key::from_encoded(raw.to_vec());
            key.append_ts_inplace(TimeStamp::new(ts));
            keys::data_key(key.as_encoded())
        };

        fn write_entries<E: KvEngine>(db: E, path: &Path, name: &str, entries: &[(&[u8], &[u8])]) {
            let mut writer = <E as SstExt>::SstWriterBuilder::new()
                .set_cf(engine_traits::CF_WRITE)
                .set_db(&db)
                .set_compression_type(None)
                .set_compression_level(0)
                .build(path.join(name).to_str().unwrap())
                .unwrap();
            for (k, v) in entries {
                writer.put(k, v).unwrap();
            }
            writer.finish().unwrap();
        }

        let k1 = mk_key(b"k1", 40);
        let k2 = mk_key(b"k2", 30);
        let k3 = mk_key(b"k3", 20);
        let k4 = mk_key(b"k4", 10);

        write_entries(
            db.clone(),
            temp.path(),
            "w1.sst",
            &[
                (k1.as_slice(), b"v1"),
                (k2.as_slice(), b"v2"),
                (k4.as_slice(), b""),
            ],
        );
        write_entries(
            db.clone(),
            temp.path(),
            "w2.sst",
            &[
                (k1.as_slice(), b""),
                (k2.as_slice(), b"v2-dup"),
                (k3.as_slice(), b"v3"),
                (k4.as_slice(), b""),
            ],
        );

        let readers = [
            RocksSstReader::open_with_env(temp.path().join("w1.sst").to_str().unwrap(), None)
                .unwrap(),
            RocksSstReader::open_with_env(temp.path().join("w2.sst").to_str().unwrap(), None)
                .unwrap(),
        ];
        let iters: Vec<_> = readers
            .iter()
            .map(|reader| reader.iter(IterOptions::default()).unwrap())
            .collect();
        let mut iter = BinaryIterator::new(iters);

        assert!(iter.seek_to_first().unwrap());
        assert_eq!(iter.key(), k1.as_slice());
        assert_eq!(iter.value(), b"v1");
        assert!(iter.next().unwrap());
        assert_eq!(iter.key(), k2.as_slice());
        assert!(iter.value() == b"v2" || iter.value() == b"v2-dup");
        assert!(iter.next().unwrap());
        assert_eq!(iter.key(), k3.as_slice());
        assert_eq!(iter.value(), b"v3");
        assert!(!iter.next().unwrap());

        assert!(iter.seek(&k1).unwrap());
        assert_eq!(iter.key(), k1.as_slice());
        assert_eq!(iter.value(), b"v1");
        assert!(!iter.seek(&k4).unwrap());
    }

    #[test]
    fn test_duplicate_writes_with_unknown_type() {
        assert!(!BinaryIterator::prefer_current_write(b"?a", b"?b").unwrap());
        assert!(BinaryIterator::prefer_current_write(b"?a", b"?bc").unwrap());
        assert!(BinaryIterator::prefer_current_write(b"?a", b"R\x01").unwrap());
        assert!(!BinaryIterator::prefer_current_write(b"?a", b"P\x01").unwrap());
        BinaryIterator::prefer_current_write(b"P\x01", b"?b").unwrap_err();
    }

    #[tokio::test]
    async fn test_cooperative_merge_counts_skipped_versions() {
        use std::{cell::Cell, time::Duration};

        use test_sst_importer::{new_sst_reader, new_sst_writer};
        use tikv_util::future::RescheduleChecker;
        use txn_types::{Write, WriteType};

        let temp = TempDir::new().unwrap();
        let n = super::YIELD_CHECK_INTERVAL;
        let key = |ts: usize| {
            keys::data_key(
                Key::from_raw(b"hot")
                    .append_ts((ts as u64).into())
                    .as_encoded(),
            )
        };
        let put = Write::new(WriteType::Put, 1.into(), Some(b"v".to_vec()))
            .as_ref()
            .to_bytes();
        let lock = Write::new(WriteType::Lock, 1.into(), None)
            .as_ref()
            .to_bytes();
        let path = temp.path().join("versions.sst");
        let mut writer = new_sst_writer(path.to_str().unwrap());
        for ts in (1..4 * n).rev() {
            let value: &[u8] = if ts > 3 * n {
                &[]
            } else if ts == 3 * n || ts <= n {
                &put
            } else {
                &lock
            };
            writer.put(&key(ts), value).unwrap();
        }
        writer.finish().unwrap();
        let duplicate = temp.path().join("duplicate.sst");
        let mut writer = new_sst_writer(duplicate.to_str().unwrap());
        writer.put(&key(3 * n), &put).unwrap();
        writer.finish().unwrap();

        let readers = [path, duplicate].map(|p| new_sst_reader(p.to_str().unwrap(), None));
        let start = key(4 * n);
        for bound in [None, Some(start.as_slice())] {
            let mut merged = BinaryIterator::for_write_cf(
                readers
                    .iter()
                    .map(|r| r.iter(IterOptions::default()).unwrap())
                    .collect(),
            );
            // Force every budget check to yield, independent of machine speed.
            let yields = Cell::new(0);
            let mut iter = merged.cooperative(RescheduleChecker::new(
                || {
                    yields.set(yields.get() + 1);
                    tokio::task::yield_now()
                },
                Duration::ZERO,
            ));
            // Initial positioning consumes n - 1 empty values and one duplicate.
            iter.seek(bound).await.unwrap();
            assert_eq!(iter.key(), key(3 * n));
            assert_eq!(yields.get(), 1);

            // A single next consumes one Put and 2n - 1 Locks.
            iter.next().await.unwrap();
            assert_eq!(yields.get(), 3);
            for ts in (1..=n).rev() {
                assert_eq!(iter.key(), key(ts));
                iter.next().await.unwrap();
            }
            assert!(!iter.valid());
            assert_eq!(yields.get(), 4);
        }
    }

    #[test]
    fn test_write_conflicts_across_ssts() {
        use test_sst_importer::{new_sst_reader, new_sst_writer};
        use txn_types::{Write, WriteType};

        let temp = TempDir::new().unwrap();
        let put = Write::new(WriteType::Put, 42.into(), Some(b"value".to_vec()))
            .set_overlapped_rollback(true, None)
            .as_ref()
            .to_bytes();
        let rollback = Write::new_rollback(60.into(), true).as_ref().to_bytes();
        let plain = Write::new_rollback(60.into(), false).as_ref().to_bytes();
        let original = Write::new(WriteType::Put, 42.into(), Some(b"value".to_vec()))
            .as_ref()
            .to_bytes();
        let key = |raw| keys::data_key(Key::from_raw(raw).append_ts(60.into()).as_encoded());
        let delete = Write::new(WriteType::Delete, 42.into(), None)
            .as_ref()
            .to_bytes();
        let keys = [key(b"a"), key(b"b"), key(b"c"), key(b"d")];
        let mut readers = Vec::new();
        for (i, values) in [
            [put.as_slice(), &rollback, &original, &delete],
            [&rollback, &plain, &put, &[]],
            [&[], &put, &original, &rollback],
        ]
        .into_iter()
        .enumerate()
        {
            let path = temp.path().join(format!("{i}.sst"));
            let path = path.to_str().unwrap();
            let mut writer = new_sst_writer(path);
            for (k, v) in keys.iter().zip(values) {
                writer.put(k, v).unwrap();
            }
            writer.finish().unwrap();
            readers.push(new_sst_reader(path, None));
        }
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let mut iter = BinaryIterator::for_write_cf(
                order
                    .into_iter()
                    .map(|i: usize| readers[i].iter(IterOptions::default()).unwrap())
                    .collect(),
            );
            assert!(iter.seek_to_first().unwrap());
            assert_eq!(
                (iter.key(), iter.value()),
                (keys[0].as_slice(), put.as_slice())
            );
            assert!(iter.next().unwrap());
            assert_eq!(
                (iter.key(), iter.value()),
                (keys[1].as_slice(), put.as_slice())
            );
            assert!(iter.next().unwrap());
            assert_eq!(
                (iter.key(), iter.value()),
                (keys[2].as_slice(), original.as_slice())
            );
            assert!(iter.next().unwrap());
            assert_eq!(
                (iter.key(), iter.value()),
                (keys[3].as_slice(), delete.as_slice())
            );
            assert!(!iter.next().unwrap());
            assert!(iter.seek(&keys[1]).unwrap());
            assert_eq!(iter.value(), put.as_slice());
        }
    }

    #[test]
    fn test_default_seek_iterator_seek_exact() {
        let temp = TempDir::new().unwrap();
        let rocks = TestEngineBuilder::new()
            .path(temp.path())
            .cfs([
                engine_traits::CF_DEFAULT,
                engine_traits::CF_LOCK,
                engine_traits::CF_WRITE,
            ])
            .build()
            .unwrap();
        let db = rocks.get_rocksdb();

        let mk_key = |raw: &[u8], ts: u64| {
            let mut key = Key::from_encoded(raw.to_vec());
            key.append_ts_inplace(TimeStamp::new(ts));
            keys::data_key(key.as_encoded())
        };

        fn write_entries<E: KvEngine>(db: E, path: &Path, name: &str, entries: &[(&[u8], &[u8])]) {
            let mut writer = <E as SstExt>::SstWriterBuilder::new()
                .set_cf(engine_traits::CF_DEFAULT)
                .set_db(&db)
                .set_compression_type(None)
                .set_compression_level(0)
                .build(path.join(name).to_str().unwrap())
                .unwrap();
            for (k, v) in entries {
                writer.put(k, v).unwrap();
            }
            writer.finish().unwrap();
        }

        let d1k1 = mk_key(b"k1", 50);
        let d1k2 = mk_key(b"k2", 30);
        let deleted = mk_key(b"k4", 10);
        write_entries(
            db.clone(),
            temp.path(),
            "d1.sst",
            &[
                (d1k1.as_slice(), b"v1"),
                (d1k2.as_slice(), b"v2"),
                (&deleted, b""),
            ],
        );

        let d2k1 = mk_key(b"k3", 20);
        write_entries(
            db.clone(),
            temp.path(),
            "d2.sst",
            &[(d2k1.as_slice(), b"v3"), (&deleted, b"")],
        );

        let r1 = RocksSstReader::open_with_env(temp.path().join("d1.sst").to_str().unwrap(), None)
            .unwrap();
        let r2 = RocksSstReader::open_with_env(temp.path().join("d2.sst").to_str().unwrap(), None)
            .unwrap();

        let it1 = r1.iter(IterOptions::default()).unwrap();
        let it2 = r2.iter(IterOptions::default()).unwrap();
        let mut seek_iter = DefaultSeekIterator::new(vec![it1, it2]);

        let k1 = mk_key(b"k1", 50);
        assert!(seek_iter.seek_exact(&k1).unwrap());
        assert_eq!(seek_iter.key(), k1.as_slice());
        assert_eq!(seek_iter.value(), b"v1");

        // Existing user key, but absent timestamp.
        let missing_ts = mk_key(b"k1", 40);
        assert!(!seek_iter.seek_exact(&missing_ts).unwrap());

        let k2 = mk_key(b"k2", 30);
        assert!(seek_iter.seek_exact(&k2).unwrap());
        assert_eq!(seek_iter.key(), k2.as_slice());
        assert_eq!(seek_iter.value(), b"v2");

        let k3 = mk_key(b"k3", 20);
        assert!(seek_iter.seek_exact(&k3).unwrap());
        assert_eq!(seek_iter.key(), k3.as_slice());
        assert_eq!(seek_iter.value(), b"v3");
        assert!(!seek_iter.seek_exact(&deleted).unwrap());
    }
}
