//! Stage M single-threaded functional tests: ascending/descending/random
//! bulk inserts with multi-level splits, point lookups, range scans,
//! duplicate keys, physical deletes, structural validation, and reopen.

use std::sync::Arc;

use pg_am_btree::key::{decode_i32, encode_i32};
use pg_am_btree::{
    btree_redo_handlers, BTreeAM, BTreeError, BTreeIndex, BTreeUndoHandler, DeleteHint,
};
use pg_am_heap::HeapUndoHandler;

use pg_am_heap::tuple::ColumnType;
use pg_storage::config::StorageConfig;
use pg_storage::engine::StorageEngine;
use pg_storage::types::{Oid, PageId, Tid};

use tempfile::TempDir;

const REL_OID: Oid = Oid(16_385);
/// Number of keys in the bulk tests: enough to force dozens of leaf splits
/// and a root split (~18 B per Int4 entry, ~450 entries per page).
const BULK_KEYS: i32 = 12_000;

fn tid(i: u64) -> Tid {
    Tid {
        page_id: PageId(42_000 + i / 60_000),
        slot_id: (i % 60_000) as u16,
    }
}

fn key(i: i32) -> Vec<u8> {
    encode_i32(i).to_vec()
}

fn setup() -> (TempDir, StorageEngine, BTreeIndex) {
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &config).unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let index = am.create_index(REL_OID, ColumnType::Int4).unwrap();
    (tmp, engine, index)
}

/// Every key in `0..n` must point-lookup to its own TID.
fn assert_all_present(index: &BTreeIndex, n: i32) {
    for i in 0..n {
        assert_eq!(
            index.lookup(&key(i)).unwrap(),
            Some(tid(i as u64)),
            "key {i} must be found"
        );
    }
    // And keys outside the range must miss.
    assert_eq!(index.lookup(&key(-1)).unwrap(), None);
    assert_eq!(index.lookup(&key(n)).unwrap(), None);
}

#[test]
fn ascending_bulk_insert_lookup_scan_validate() {
    let (_tmp, _engine, mut index) = setup();
    for i in 0..BULK_KEYS {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    assert!(
        index.tree_level() >= 1,
        "12k keys must have split the root leaf"
    );
    assert_all_present(&index, BULK_KEYS);

    // Range scan boundaries: [100, 105) yields exactly 100..104 in order.
    let rows = index.range_scan(Some(&key(100)), Some(&key(105))).unwrap();
    let got: Vec<i32> = rows
        .iter()
        .map(|(k, _)| decode_i32(k.clone().try_into().unwrap()))
        .collect();
    assert_eq!(got, vec![100, 101, 102, 103, 104]);

    // Open start: everything below 3.
    let rows = index.range_scan(None, Some(&key(3))).unwrap();
    assert_eq!(rows.len(), 3);

    // Open end: the last two keys.
    let rows = index.range_scan(Some(&key(BULK_KEYS - 2)), None).unwrap();
    assert_eq!(rows.len(), 2);

    // Full scan returns everything, in order, with no duplicates.
    let rows = index.range_scan(None, None).unwrap();
    assert_eq!(rows.len(), BULK_KEYS as usize);
    for (i, (k, t)) in rows.iter().enumerate() {
        assert_eq!(k.as_slice(), key(i as i32).as_slice());
        assert_eq!(*t, tid(i as u64));
    }

    index.validate().unwrap();
}

#[test]
fn descending_bulk_insert_lookup_validate() {
    let (_tmp, _engine, mut index) = setup();
    for i in (0..BULK_KEYS).rev() {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    assert_all_present(&index, BULK_KEYS);
    index.validate().unwrap();
}

#[test]
fn random_bulk_insert_lookup_validate() {
    let (_tmp, _engine, mut index) = setup();
    // Deterministic shuffle via an LCG over the full range.
    let mut perm: Vec<i32> = (0..BULK_KEYS).collect();
    let mut state: u64 = 0x1234_5678_9ABC_DEF0;
    for i in (1..perm.len()).rev() {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let j = (state >> 33) as usize % (i + 1);
        perm.swap(i, j);
    }
    for i in perm {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    assert_all_present(&index, BULK_KEYS);
    index.validate().unwrap();
}

#[test]
fn multi_level_tree_with_wide_keys() {
    // 32-byte Text keys shrink the fan-out so ~40k keys produce a 3-level
    // tree (root -> internal -> leaf).
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &config).unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let mut index = am.create_index(REL_OID, ColumnType::Text).unwrap();

    let wide_key = |i: u32| format!("key-{i:028}").into_bytes();
    let n = 40_000u32;
    for i in 0..n {
        index.insert(&wide_key(i), tid(i as u64)).unwrap();
    }
    assert!(
        index.tree_level() >= 2,
        "40k wide keys must produce a multi-level tree, got level {}",
        index.tree_level()
    );
    index.validate().unwrap();

    // Spot-check lookups across the range.
    for i in [0, 1, n / 3, n / 2, n - 2, n - 1] {
        assert_eq!(index.lookup(&wide_key(i)).unwrap(), Some(tid(i as u64)));
    }
    let rows = index
        .range_scan(Some(&wide_key(1000)), Some(&wide_key(1005)))
        .unwrap();
    assert_eq!(rows.len(), 5);
}

#[test]
fn duplicate_keys_allowed_with_distinct_tids() {
    let (_tmp, _engine, mut index) = setup();
    let k = key(7);
    for i in 0..500u64 {
        index.insert(&k, tid(i)).unwrap();
    }
    // The exact (key, tid) pair is rejected.
    assert!(matches!(
        index.insert(&k, tid(0)),
        Err(BTreeError::DuplicateKey)
    ));
    // Lookup returns the first entry with the key.
    assert_eq!(index.lookup(&k).unwrap(), Some(tid(0)));
    // lookup_all returns every duplicate in (key, tid) order.
    let all = index.lookup_all(&k).unwrap();
    assert_eq!(all.len(), 500);
    for (i, t) in all.iter().enumerate() {
        assert_eq!(*t, tid(i as u64));
    }
    // lookup_all on a missing key is empty (not an error).
    assert_eq!(index.lookup_all(&key(8)).unwrap(), Vec::<Tid>::new());
    // Range scan returns every duplicate in (key, tid) order.
    let rows = index.range_scan(Some(&k), None).unwrap();
    assert_eq!(rows.len(), 500);
    for (i, (_, t)) in rows.iter().enumerate() {
        assert_eq!(*t, tid(i as u64));
    }
    index.validate().unwrap();
}

#[test]
fn delete_removes_entries_physically() {
    let (_tmp, _engine, mut index) = setup();
    let n = 5_000i32;
    for i in 0..n {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    // Delete every third key.
    let mut i = 0;
    while i < n {
        index.delete(&key(i), tid(i as u64)).unwrap();
        i += 3;
    }
    for i in 0..n {
        let expect = if i % 3 == 0 {
            None
        } else {
            Some(tid(i as u64))
        };
        assert_eq!(index.lookup(&key(i)).unwrap(), expect, "key {i}");
    }
    // Deleting a missing entry is EntryNotFound.
    assert!(matches!(
        index.delete(&key(0), tid(0)),
        Err(BTreeError::EntryNotFound)
    ));
    assert!(matches!(
        index.delete(&key(1), tid(999_999)),
        Err(BTreeError::EntryNotFound)
    ));
    index.validate().unwrap();

    // The freed LP space is reusable: reinsert the deleted keys.
    let mut i = 0;
    while i < n {
        index.insert(&key(i), tid(i as u64)).unwrap();
        i += 3;
    }
    assert_all_present(&index, n);
    index.validate().unwrap();
}

#[test]
fn delete_hint_follows_right_hops_without_rescanning_empty_leaves() {
    let (_tmp, engine, mut index) = setup();
    for i in 0..3_000i32 {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    let mut prefix_hint = DeleteHint::new();
    for i in 0..1_000i32 {
        index
            .delete_with_hint(&key(i), tid(i as u64), &mut prefix_hint)
            .unwrap();
    }

    let target_key = key(1_000);
    let target_tid = tid(1_000);
    let target_leaf = index
        .relation_pages()
        .unwrap()
        .into_iter()
        .find(|page_id| {
            let guard = engine.buffer_pool().pin(*page_id).unwrap();
            let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
            if pg_am_btree::page::BtreePage::level(page).unwrap() != 0 {
                return false;
            }
            (0..pg_am_heap::SlottedPage::slot_count(page) as u16).any(|slot| {
                let Some(bytes) = pg_am_heap::SlottedPage::tuple(page, slot).unwrap() else {
                    return false;
                };
                let (key, tid) = pg_am_btree::page::decode_leaf_entry(bytes).unwrap();
                key == target_key.as_slice() && tid == target_tid
            })
        })
        .expect("target entry must have a leaf");

    let mut hint = DeleteHint::new();
    let hits_before = engine.buffer_pool().hits();
    for i in 0..1_000i32 {
        assert!(matches!(
            index.delete_with_hint(&key(i), tid(i as u64), &mut hint),
            Err(BTreeError::EntryNotFound)
        ));
        assert_eq!(hint.leaf(), target_leaf);
    }
    let hits = engine.buffer_pool().hits() - hits_before;
    assert!(
        hits <= 3_000,
        "ordered misses must not rescan the empty prefix: {hits} buffer hits"
    );

    index
        .delete_with_hint(&target_key, target_tid, &mut hint)
        .unwrap();
    assert_eq!(hint.leaf(), target_leaf);
    assert_eq!(index.lookup(&target_key).unwrap(), None);
    index.validate().unwrap();
}

#[test]
fn delete_hint_recomputes_the_slot_under_the_write_latch() {
    use pg_am_btree::index::{
        DELETE_HINT_WINDOW_ENTERED, DELETE_HINT_WINDOW_PARK, DELETE_HINT_WINDOW_RELEASE,
    };
    use std::sync::atomic::Ordering;

    // Two entries exercise the old out-of-bounds slot; three also prove that
    // the entry after the target cannot be deleted by mistake. The paired
    // mutation intentionally violates the API's external-serialization
    // contract to force the exact read-to-write window being defended.
    for initial in [vec![10i32, 20], vec![10i32, 20, 30]] {
        let (_tmp, engine, mut index) = setup();
        for i in &initial {
            index.insert(&key(*i), tid(*i as u64)).unwrap();
        }
        let am = BTreeAM::new(
            Arc::clone(engine.buffer_pool()),
            Arc::clone(engine.wal_writer()),
        );
        let mut other = am
            .open_index(REL_OID, index.meta_page(), ColumnType::Int4)
            .unwrap();
        DELETE_HINT_WINDOW_ENTERED.store(0, Ordering::SeqCst);
        DELETE_HINT_WINDOW_RELEASE.store(false, Ordering::SeqCst);
        let worker = std::thread::spawn(move || {
            DELETE_HINT_WINDOW_PARK.with(|armed| armed.set(true));
            index.delete_with_hint(&key(20), tid(20), &mut DeleteHint::new())
        });
        let started = std::time::Instant::now();
        while DELETE_HINT_WINDOW_ENTERED.load(Ordering::SeqCst) == 0 {
            assert!(
                started.elapsed() < std::time::Duration::from_secs(5),
                "delete_with_hint did not reach its read-to-write window"
            );
            std::thread::yield_now();
        }
        other.delete(&key(10), tid(10)).unwrap();
        DELETE_HINT_WINDOW_RELEASE.store(true, Ordering::SeqCst);
        worker.join().unwrap().unwrap();
        DELETE_HINT_WINDOW_RELEASE.store(false, Ordering::SeqCst);

        assert_eq!(other.lookup(&key(10)).unwrap(), None);
        assert_eq!(other.lookup(&key(20)).unwrap(), None);
        for surviving in initial.into_iter().filter(|i| *i > 20) {
            assert_eq!(
                other.lookup(&key(surviving)).unwrap(),
                Some(tid(surviving as u64)),
                "entry {surviving} was deleted with a stale slot"
            );
        }
        other.validate().unwrap();
    }
}

#[test]
fn reopen_recovers_root_from_meta_page() {
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let meta_page;
    {
        let engine = StorageEngine::open(tmp.path(), &config).unwrap();
        let am = BTreeAM::new(
            Arc::clone(engine.buffer_pool()),
            Arc::clone(engine.wal_writer()),
        );
        let mut index = am.create_index(REL_OID, ColumnType::Int4).unwrap();
        meta_page = index.meta_page();
        for i in 0..3_000i32 {
            index.insert(&key(i), tid(i as u64)).unwrap();
        }
        engine.wal_writer().flush().unwrap();
        engine.release_data_dir_lock_for_test();
        std::mem::forget(engine); // crash: no checkpoint, no shutdown
    }
    let engine = StorageEngine::open_with_redo_handlers(
        tmp.path(),
        &config,
        pg_am_btree::btree_redo_handlers(),
        Vec::new(),
    )
    .unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let index = am.open_index(REL_OID, meta_page, ColumnType::Int4).unwrap();
    assert!(index.tree_level() >= 1);
    assert_all_present(&index, 3_000);
    index.validate().unwrap();
}

/// Stage D: ordinary DML keeps the relation generation stable, while split
/// and root publication advance it and make it recoverable through WAL replay.
#[test]
fn relation_generation_advances_only_on_structure_and_survives_reopen() {
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let meta_page;
    let expected_generation;
    {
        let engine = StorageEngine::open(tmp.path(), &config).unwrap();
        let am = BTreeAM::new(
            Arc::clone(engine.buffer_pool()),
            Arc::clone(engine.wal_writer()),
        );
        let mut index = am.create_index(REL_OID, ColumnType::Int4).unwrap();
        meta_page = index.meta_page();
        assert_eq!(index.relation_generation(), 0);

        index.insert(&key(0), tid(0)).unwrap();
        assert_eq!(index.relation_generation(), 0);
        for i in 1..3_000i32 {
            index.insert(&key(i), tid(i as u64)).unwrap();
        }
        expected_generation = index.relation_generation();
        assert!(expected_generation > 0, "split must advance generation");

        index.delete(&key(0), tid(0)).unwrap();
        assert_eq!(index.relation_generation(), expected_generation);
        index.insert(&key(0), tid(0)).unwrap();
        assert_eq!(index.relation_generation(), expected_generation);
        engine.wal_writer().flush().unwrap();
        engine.release_data_dir_lock_for_test();
        std::mem::forget(engine); // crash: no checkpoint, no shutdown
    }

    let engine = StorageEngine::open_with_redo_handlers(
        tmp.path(),
        &config,
        pg_am_btree::btree_redo_handlers(),
        Vec::new(),
    )
    .unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let index = am.open_index(REL_OID, meta_page, ColumnType::Int4).unwrap();
    assert_eq!(index.relation_generation(), expected_generation);
    index.validate().unwrap();
}

/// A second handle must never republish a stale generation after another
/// handle has advanced the tree. The final meta record must be monotonic.
#[test]
fn relation_generation_is_monotonic_across_handles() {
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &config).unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let mut a = am.create_index(REL_OID, ColumnType::Int4).unwrap();
    let meta_page = a.meta_page();
    let mut b = am.open_index(REL_OID, meta_page, ColumnType::Int4).unwrap();

    for i in 0..3_000i32 {
        a.insert(&key(i), tid(i as u64)).unwrap();
    }
    let generation_a = a.relation_generation();
    assert!(generation_a > 0);

    for i in 0..10_000u64 {
        b.insert(&key(i as i32 % 500), tid(5_000_000 + i)).unwrap();
    }
    let generation_b = b.relation_generation();
    assert!(generation_b > generation_a);

    // `a` still holds a stale handle. Its next structural operation must
    // publish generation_b + N, not generation_a + N.
    for i in 3_000..6_000i32 {
        a.insert(&key(i), tid(i as u64)).unwrap();
    }
    let final_generation = a.relation_generation();
    assert!(final_generation > generation_b);

    let fresh = am.open_index(REL_OID, meta_page, ColumnType::Int4).unwrap();
    assert_eq!(fresh.relation_generation(), final_generation);
    fresh.validate().unwrap();
}

/// P1-2 regression: a page whose split lost its Commit (SPLIT_INCOMPLETE
/// with an unlinked right twin) must refuse a SECOND split — otherwise the
/// new split re-points `left.next` and orphans the first twin forever.
#[test]
fn second_split_of_incomplete_page_is_rejected() {
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let meta_page;
    let left;
    let n;
    {
        let engine = StorageEngine::open(tmp.path(), &config).unwrap();
        let am = BTreeAM::new(
            Arc::clone(engine.buffer_pool()),
            Arc::clone(engine.wal_writer()),
        );
        let mut index = am.create_index(REL_OID, ColumnType::Int4).unwrap();
        // Fill the root leaf, then run ONLY split_prepare (the Commit is
        // "lost" — we simply never run it).
        const ENTRY_BYTES: usize = 4 + 10 + 4;
        let mut i = 0i32;
        while index.page_free_space(index.root_page()).unwrap() >= ENTRY_BYTES {
            index.insert(&key(i), tid(i as u64)).unwrap();
            i += 1;
        }
        n = i;
        left = index.root_page();
        let st = index.split_prepare(left).unwrap();
        meta_page = index.meta_page();
        engine.wal_writer().flush().unwrap();
        engine.release_data_dir_lock_for_test();
        std::mem::forget(engine); // crash with only Prepare durable
        let _ = st;
    }

    let engine = StorageEngine::open_with_redo_handlers(
        tmp.path(),
        &config,
        pg_am_btree::btree_redo_handlers(),
        Vec::new(),
    )
    .unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let mut index = am.open_index(REL_OID, meta_page, ColumnType::Int4).unwrap();

    // The left page is full and SPLIT_INCOMPLETE: any insert that targets
    // it must surface the guard (not silently split it a second time).
    let err = index.insert(&key(1_000_000), tid(9_999_999)).unwrap_err();
    assert!(
        matches!(err, BTreeError::Unsupported(_)),
        "expected Unsupported from the SPLIT_INCOMPLETE guard, got {err:?}"
    );
    // Directly driving the step API hits the same guard.
    assert!(matches!(
        index.split_prepare(left),
        Err(BTreeError::Unsupported(_))
    ));
    // Existing keys are still all readable through the incomplete split.
    for i in [0, n / 2, n - 1] {
        assert_eq!(index.lookup(&key(i)).unwrap(), Some(tid(i as u64)));
    }
}

/// P2-1 regression: a handle whose cached root was promoted by ANOTHER
/// handle must not fork the tree. Stage Q changed the mechanism: the
/// pessimistic write path re-reads the meta page on every pass and verifies
/// the `ROOT` flag under the root's write latch, so a stale handle now
/// refreshes inline and keeps inserting into the one shared tree, instead
/// of failing loudly for the caller to reopen. What must NOT happen is
/// unchanged: no second root, no unreachable half-tree.
#[test]
fn stale_root_handle_cannot_fork_the_tree() {
    let (_tmp, _engine, mut a) = setup();
    let am = BTreeAM::new(
        Arc::clone(_engine.buffer_pool()),
        Arc::clone(_engine.wal_writer()),
    );
    let meta_page = a.meta_page();
    let mut b = am.open_index(REL_OID, meta_page, ColumnType::Int4).unwrap();

    // A inserts enough to promote the root (tree_level 0 -> 1).
    for i in 0..3_000i32 {
        a.insert(&key(i), tid(i as u64)).unwrap();
    }
    assert!(a.tree_level() >= 1, "A must have promoted the root");
    let current_root = a.root_page();
    assert_ne!(b.root_page(), current_root, "B still caches the old root");

    // B keeps inserting into the OLD root leaf's key range (duplicate keys
    // with fresh TIDs land on it). B's stale root is refreshed inline; every
    // insert must succeed and land in A's tree — and B must trigger further
    // splits of that leaf without forking anything.
    for i in 0..10_000u64 {
        b.insert(&key(i as i32 % 500), tid(5_000_000 + i)).unwrap();
    }

    // One consistent tree: a freshly opened handle (authoritative root from
    // the meta page) validates the structure and finds all of A's keys.
    let fresh = am.open_index(REL_OID, meta_page, ColumnType::Int4).unwrap();
    fresh.validate().unwrap();
    assert_all_present(&fresh, 3_000);
    // And all of B's entries landed in the same tree.
    for k in [0i32, 250, 499] {
        let all = fresh.lookup_all(&key(k)).unwrap();
        for i in (0..10_000u64).filter(|i| (*i as i32 % 500) == k) {
            assert!(
                all.contains(&tid(5_000_000 + i)),
                "B's entry (key {k}, tid {i}) is missing from the shared tree"
            );
        }
    }
}

/// lookup_all must walk leaf siblings: one key with enough duplicates to
/// span several leaf pages (~18 B per Int4 entry, ~450 per page, so 3000
/// duplicates cover ~7 leaves) returns every TID, in (key, tid) order.
#[test]
fn lookup_all_spans_leaf_siblings() {
    let (_tmp, _engine, mut index) = setup();
    let k = key(7);
    const DUPS: u64 = 3_000;
    for i in 0..DUPS {
        index.insert(&k, tid(i)).unwrap();
    }
    // Sanity: the tree did split (duplicates are not on one leaf).
    assert!(index.tree_level() >= 1, "3000 duplicates must split leaves");
    let all = index.lookup_all(&k).unwrap();
    assert_eq!(all.len(), DUPS as usize);
    for (i, t) in all.iter().enumerate() {
        assert_eq!(*t, tid(i as u64), "duplicate {i} out of order or missing");
    }
    // Neighboring keys are untouched.
    assert_eq!(index.lookup_all(&key(6)).unwrap(), Vec::<Tid>::new());
    assert_eq!(index.lookup_all(&key(8)).unwrap(), Vec::<Tid>::new());
    index.validate().unwrap();
}

/// Stage Q review (H3): the split point must account for the pending
/// entry's BYTE size and landing half — a count-based median overloads the
/// receiving half when entry sizes are skewed, wedging the insert with
/// `PageFull` AFTER Copy was WAL-logged (permanent SPLIT_INCOMPLETE).
///
/// Build one leaf holding ~100 tiny keys + 2 near-limit keys (their bytes
/// leave < one big entry of free space), then insert more big keys: the
/// count-median split would put 51 tiny + 2 big on the right and the
/// pending big would not fit. The byte/pending-aware split moves the split
/// point so every insert succeeds and the tree validates.
#[test]
fn mixed_size_keys_split_point_accounts_for_pending_bytes() {
    let (_tmp, _engine, mut index) = {
        let tmp = TempDir::new().unwrap();
        let config = StorageConfig::new(tmp.path());
        let engine = StorageEngine::open(tmp.path(), &config).unwrap();
        let am = BTreeAM::new(
            Arc::clone(engine.buffer_pool()),
            Arc::clone(engine.wal_writer()),
        );
        let index = am
            .create_index(REL_OID, pg_am_heap::tuple::ColumnType::Text)
            .unwrap();
        (tmp, engine, index)
    };

    const SMALL: u64 = 100;
    const BIGS: u64 = 8;
    let small_key = |i: u64| format!("a{i:04}").into_bytes();
    // Near the 1/3-page key bound: 2698 key bytes + 10 tid + 4 lp = 2712.
    let big_key = |i: u64| {
        let mut k = format!("b{i:04}").into_bytes();
        k.resize(pg_am_btree::MAX_INDEX_KEY_BYTES, b'x');
        k
    };

    let mut n = 0u64;
    for i in 0..SMALL {
        index.insert(&small_key(i), tid(n)).unwrap();
        n += 1;
    }
    // Every one of these would have wedged on the count-median split point.
    for i in 0..BIGS {
        index.insert(&big_key(i), tid(n)).unwrap();
        n += 1;
    }

    for i in 0..SMALL {
        assert!(index.lookup(&small_key(i)).unwrap().is_some());
    }
    for i in 0..BIGS {
        assert!(index.lookup(&big_key(i)).unwrap().is_some());
    }
    index.validate().unwrap();
}

/// Stage Q review (M1): internal entries are ordered by (key,
/// child_page_id), and freelist reuse can hand a split twin a SMALLER page
/// id than its left sibling — flipping the tie order of duplicate
/// separators so `find_child` picks a page that no longer owns the probe.
/// The write descent must hop right when the parent provably holds the
/// twin's downlink, not restart into a deterministic wedge.
///
/// Construction: promote the root first, then free two sacrificial pages
/// (freelist LIFO [5, 6]); identical "dup" keys force every separator to
/// be "dup"; the next splits pop twins 6 then 5 — the NEWEST twin (5) has
/// a smaller page id than its left sibling (6), so the root's tie order is
/// [("dup",5),("dup",6)] and `find_child("dup")` returns 6 although the
/// newest entries live on 5.
#[test]
fn freelist_recycled_page_id_disorder_write_path_succeeds() {
    let (_tmp, engine, mut index) = {
        let tmp = TempDir::new().unwrap();
        let config = StorageConfig::new(tmp.path());
        let engine = StorageEngine::open(tmp.path(), &config).unwrap();
        let am = BTreeAM::new(
            Arc::clone(engine.buffer_pool()),
            Arc::clone(engine.wal_writer()),
        );
        let index = am
            .create_index(REL_OID, pg_am_heap::tuple::ColumnType::Text)
            .unwrap();
        (tmp, engine, index)
    };

    let k = b"dup".to_vec();
    // Phase 1: fill the root leaf until the root is promoted (twin=3,
    // root=4 with fresh ids).
    let mut n = 0u64;
    while index.tree_level() == 0 {
        index.insert(&k, tid(n)).unwrap();
        n += 1;
    }

    // Two sacrificial pages, allocated BEFORE freeing (freeing between the
    // two allocations would hand the same id back): ids 5 and 6, freelist
    // (LIFO) [5, 6] — the next split's twin pops 6, the one after pops 5,
    // so the NEWEST twin (5) has a SMALLER page id than its left sibling
    // (6), flipping the (key, child) tie order of their duplicate "dup"
    // separators in the root.
    let v1 = engine.buffer_pool().new_page().unwrap().page_id();
    let v2 = engine.buffer_pool().new_page().unwrap().page_id();
    {
        let mut allocator = engine.page_allocator().lock();
        allocator.free_page(v1).unwrap();
        allocator.free_page(v2).unwrap();
    }

    // Phase 2: ~17 B per entry, ~480 per leaf — 900 more duplicates force
    // both recycled-id splits AND fill the newest (small-id) twin to
    // overflowing, so inserts into its key range must right-hop onto it
    // from the tie-winning larger-id sibling (the M1 wedge).
    const PHASE2: u64 = 900;
    for _ in 0..PHASE2 {
        index.insert(&k, tid(n)).unwrap();
        n += 1;
    }

    let all = index.lookup_all(&k).unwrap();
    assert_eq!(all.len(), n as usize, "every duplicate must be present");
    for (i, t) in all.iter().enumerate() {
        assert_eq!(*t, tid(i as u64));
    }
    index.validate().unwrap();
}

/// Stage Q review (M2): `validate` must re-read the authoritative root
/// from the meta page — a handle whose cached root was promoted by ANOTHER
/// handle must still validate the whole (healthy) tree, not a subtree.
#[test]
fn validate_uses_meta_root_not_cached_root() {
    let (_tmp, _engine, a) = setup();
    let am = BTreeAM::new(
        Arc::clone(_engine.buffer_pool()),
        Arc::clone(_engine.wal_writer()),
    );
    let meta_page = a.meta_page();
    let mut b = am.open_index(REL_OID, meta_page, ColumnType::Int4).unwrap();

    // B promotes the root; A's cached root is now demoted.
    for i in 0..3_000i32 {
        b.insert(&key(i), tid(i as u64)).unwrap();
    }
    assert!(b.tree_level() >= 1);
    assert_ne!(a.root_page(), b.root_page(), "A still caches the old root");

    // A's validate must see the whole tree via the meta root and pass.
    a.validate().unwrap();
}

#[test]
fn compact_skips_split_incomplete_pages() {
    let (_tmp, engine, mut index) = setup();
    let key = key(7);
    let tid = tid(7);
    index.insert(&key, tid).unwrap();
    let leaf = index.descend_to_leaf(&key, &tid).unwrap().0;
    let before = {
        let mut guard = engine.buffer_pool().pin_mut(leaf).unwrap();
        let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
        pg_am_btree::page::BtreePage::set_flag(
            page,
            pg_am_btree::page::BTREE_FLAG_SPLIT_INCOMPLETE,
            true,
        )
        .unwrap();
        let mut before = page.to_vec();
        before[0..8].fill(0);
        before
    };
    index.compact_page(leaf).unwrap();
    let guard = engine.buffer_pool().pin(leaf).unwrap();
    let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
    let mut after = page.to_vec();
    after[0..8].fill(0);
    assert_eq!(after, before);
}

#[test]
fn locate_after_draining_more_than_600_leaves_is_not_a_cycle() {
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &config).unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let mut index = am.create_index(REL_OID, ColumnType::Bytea).unwrap();
    let key_for = |i: u64| {
        let mut key = vec![0x5a; 200];
        key[..8].copy_from_slice(&i.to_be_bytes());
        key
    };
    for i in 0..18_000 {
        index.insert(&key_for(i), tid(i)).unwrap();
    }
    for i in 0..18_000 {
        index.delete(&key_for(i), tid(i)).unwrap();
    }

    assert_eq!(index.lookup(&key_for(9_000)).unwrap(), None);
    assert!(index.lookup_all(&key_for(9_000)).unwrap().is_empty());
    assert!(index.range_scan(None, None).unwrap().is_empty());
    index.validate().unwrap();
}

#[test]
fn reinsert_large_keys_after_draining_leaf_compacts_before_split() {
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &config).unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let mut index = am.create_index(REL_OID, ColumnType::Bytea).unwrap();
    let key_for = |i: u64| {
        let mut key = vec![0x5a; 2_500];
        key[..8].copy_from_slice(&i.to_be_bytes());
        key
    };
    for i in 0..3 {
        index.insert(&key_for(i), tid(i)).unwrap();
    }
    for i in 0..3 {
        index.delete(&key_for(i), tid(i)).unwrap();
    }

    for i in 3..6 {
        index.insert(&key_for(i), tid(i)).unwrap();
        assert_eq!(index.lookup(&key_for(i)).unwrap(), Some(tid(i)));
        index.validate().unwrap();
    }
}

fn reopen_large_index(dir: &std::path::Path, meta_page: PageId) -> (StorageEngine, BTreeIndex) {
    let config = StorageConfig::new(dir);
    let engine = StorageEngine::open_with_redo_handlers(
        dir,
        &config,
        btree_redo_handlers(),
        vec![Box::new(HeapUndoHandler), Box::new(BTreeUndoHandler)],
    )
    .unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let index = am
        .open_index(REL_OID, meta_page, ColumnType::Bytea)
        .unwrap();
    (engine, index)
}

fn large_key(i: u64) -> Vec<u8> {
    let mut key = vec![0x5a; 2_500];
    key[..8].copy_from_slice(&i.to_be_bytes());
    key
}

#[test]
fn large_key_insert_growth_is_logarithmic() {
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &config).unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let mut index = am.create_index(REL_OID, ColumnType::Bytea).unwrap();
    for i in 0..200 {
        index.insert(&large_key(i), tid(i)).unwrap();
    }
    assert!(index.tree_level() <= 6, "tree level {}", index.tree_level());
    for i in 0..200 {
        assert_eq!(index.lookup(&large_key(i)).unwrap(), Some(tid(i)));
    }
    index.validate().unwrap();
}

#[test]
fn bulk_build_large_keys_supports_continued_inserts() {
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &config).unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let entries = (0..600).map(|i| (large_key(i), tid(i))).collect::<Vec<_>>();
    let mut index = am.build_index(REL_OID, ColumnType::Bytea, entries).unwrap();
    for i in 600..1_000 {
        index.insert(&large_key(i), tid(i)).unwrap();
    }
    assert!(index.tree_level() <= 7, "tree level {}", index.tree_level());
    for i in 0..1_000 {
        assert_eq!(index.lookup(&large_key(i)).unwrap(), Some(tid(i)));
    }
    index.validate().unwrap();
}

#[test]
fn compact_page_then_insert_recovers_without_checkpoint() {
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &config).unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let mut index = am.create_index(REL_OID, ColumnType::Bytea).unwrap();
    for i in 0..3 {
        index.insert(&large_key(i), tid(i)).unwrap();
    }
    for i in 0..3 {
        index.delete(&large_key(i), tid(i)).unwrap();
    }
    let root = index.root_page();
    index.compact_page(root).unwrap();
    index.insert(&large_key(3), tid(3)).unwrap();
    let meta = index.meta_page();
    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);

    let (_engine, index) = reopen_large_index(tmp.path(), meta);
    assert_eq!(index.lookup(&large_key(3)).unwrap(), Some(tid(3)));
    index.validate().unwrap();
}

#[test]
fn inline_compact_then_insert_recovers_without_checkpoint() {
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &config).unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let mut index = am.create_index(REL_OID, ColumnType::Bytea).unwrap();
    for i in 0..3 {
        index.insert(&large_key(i), tid(i)).unwrap();
    }
    for i in 0..3 {
        index.delete(&large_key(i), tid(i)).unwrap();
    }
    index.insert(&large_key(3), tid(3)).unwrap();
    let meta = index.meta_page();
    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);

    let (_engine, index) = reopen_large_index(tmp.path(), meta);
    assert_eq!(index.lookup(&large_key(3)).unwrap(), Some(tid(3)));
    index.validate().unwrap();
}

/// Regression (Stage C review): deleting the TAIL of a duplicate-key run
/// drains the leaf the lookup descent lands on and its left neighbours,
/// while the surviving head of the run sits further left. The locate walk
/// must keep searching left past those EMPTY `prev` hints; stopping at the
/// first drained hint made every lookup of the key return nothing.
#[test]
fn lookup_survives_deleting_the_tail_of_a_duplicate_run() {
    let (_tmp, _engine, mut index) = setup();
    let k = key(7);
    const DUPS: u64 = 12_000;
    const DELETED_FROM: u64 = 9_000;
    for i in 0..DUPS {
        index.insert(&k, tid(i)).unwrap();
    }
    for i in DELETED_FROM..DUPS {
        index.delete(&k, tid(i)).unwrap();
    }

    let survivors: Vec<Tid> = (0..DELETED_FROM).map(tid).collect();
    assert_eq!(index.lookup_all(&k).unwrap(), survivors);
    assert_eq!(index.lookup(&k).unwrap(), Some(tid(0)));
    assert_eq!(
        index.range_scan(Some(&k), None).unwrap().len(),
        survivors.len()
    );
    assert!(index.range_scan(None, Some(&k)).unwrap().is_empty());
    index.validate().unwrap();
}

/// Same regression with a distinct key every 50th entry, so the duplicate
/// run is followed by a larger key and `find_child` lands to its right.
#[test]
fn lookup_survives_deleting_the_tail_of_a_mixed_duplicate_run() {
    let (_tmp, _engine, mut index) = setup();
    const ENTRIES: u64 = 12_000;
    const DELETED_FROM: u64 = 9_000;
    let key_of = |i: u64| {
        if i.is_multiple_of(50) {
            key(1_000 + i as i32)
        } else {
            key(7)
        }
    };
    for i in 0..ENTRIES {
        index.insert(&key_of(i), tid(i)).unwrap();
    }
    for i in DELETED_FROM..ENTRIES {
        index.delete(&key_of(i), tid(i)).unwrap();
    }

    let survivors: Vec<Tid> = (0..DELETED_FROM).filter(|i| i % 50 != 0).map(tid).collect();
    assert_eq!(index.lookup_all(&key(7)).unwrap(), survivors);
    for i in (0..DELETED_FROM).step_by(50) {
        assert_eq!(index.lookup(&key(1_000 + i as i32)).unwrap(), Some(tid(i)));
    }
    index.validate().unwrap();
}

/// Regression (Stage C review): the insert placement used the same
/// single-hint left search. After the run's tail was drained, an entry
/// whose TID sorts before every surviving entry (slot reuse) was placed at
/// slot 0 of an empty leaf in the drained tail — right of larger TIDs.
#[test]
fn insert_with_a_smaller_tid_after_a_partial_delete_keeps_chain_order() {
    let (_tmp, _engine, mut index) = setup();
    let k = key(7);
    const DUPS: u64 = 12_000;
    const DELETED_FROM: u64 = 9_000;
    for i in 0..DUPS {
        index.insert(&k, tid(i)).unwrap();
    }
    for i in DELETED_FROM..DUPS {
        index.delete(&k, tid(i)).unwrap();
    }

    // Sorts before tid(0): the run's new head, not its tail.
    let smallest = Tid {
        page_id: PageId(41_999),
        slot_id: 9,
    };
    index.insert(&k, smallest).unwrap();

    let mut expected: Vec<Tid> = (0..DELETED_FROM).map(tid).collect();
    expected.insert(0, smallest);
    assert_eq!(index.lookup_all(&k).unwrap(), expected);
    assert_eq!(index.lookup(&k).unwrap(), Some(smallest));
    let scanned: Vec<Tid> = index
        .range_scan(None, None)
        .unwrap()
        .into_iter()
        .map(|(_, tid)| tid)
        .collect();
    assert_eq!(scanned, expected);
    index.validate().unwrap();
}

/// A key-only comparison would accept this leaf. Full `(key, tid)` order is
/// required by `leaf_lower_bound`, so validate must reject the inversion.
#[test]
fn validate_rejects_leaf_trailer_inversion() {
    let (_tmp, engine, mut index) = setup();
    let k = key(7);
    index.insert(&k, tid(0)).unwrap();
    index.insert(&k, tid(1)).unwrap();

    let root = index.root_page();
    let mut guard = engine.buffer_pool().pin_mut(root).unwrap();
    let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
    let flags = pg_am_btree::page::BtreePage::flags(page).unwrap();
    pg_am_btree::page::BtreePage::init(page, 0, flags);
    for (slot, entry_tid) in [tid(1), tid(0)].into_iter().enumerate() {
        let entry = pg_am_btree::page::encode_leaf_entry(&k, entry_tid);
        pg_am_btree::page::BtreePage::insert_entry_at(page, slot as u16, &entry).unwrap();
    }
    drop(guard);

    let err = index.validate().unwrap_err();
    assert!(
        matches!(err, BTreeError::Corrupted(ref message) if message.contains("entries out of order")),
        "unexpected validation result: {err:?}"
    );
}

/// Likewise, equal separator keys do not make descending child PageIds a
/// valid internal page: `internal_lower_bound` orders by `(key, child)`.
#[test]
fn validate_rejects_internal_child_inversion() {
    let (_tmp, engine, mut index) = setup();
    for i in 0..500 {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    assert!(index.tree_level() > 0);

    let root = index.root_page();
    let mut guard = engine.buffer_pool().pin_mut(root).unwrap();
    let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
    let level = pg_am_btree::page::BtreePage::level(page).unwrap();
    let flags = pg_am_btree::page::BtreePage::flags(page).unwrap();
    let first = pg_am_heap::slotted_page::SlottedPage::tuple(page, 0)
        .unwrap()
        .unwrap()
        .to_vec();
    let second = pg_am_heap::slotted_page::SlottedPage::tuple(page, 1)
        .unwrap()
        .unwrap()
        .to_vec();
    let (_, child0) = pg_am_btree::page::decode_internal_entry(&first).unwrap();
    let (separator, child1) = pg_am_btree::page::decode_internal_entry(&second).unwrap();
    let separator = separator.to_vec();
    let (low, high) = if child0 < child1 {
        (child0, child1)
    } else {
        (child1, child0)
    };
    pg_am_btree::page::BtreePage::init(page, level, flags);
    for (slot, child) in [high, low].into_iter().enumerate() {
        let entry = pg_am_btree::page::encode_internal_entry(&separator, child);
        pg_am_btree::page::BtreePage::insert_entry_at(page, slot as u16, &entry).unwrap();
    }
    drop(guard);

    let err = index.validate().unwrap_err();
    assert!(
        matches!(err, BTreeError::Corrupted(ref message) if message.contains("entries out of order")),
        "unexpected validation result: {err:?}"
    );
}

fn reopen_int4_index(dir: &std::path::Path, meta_page: PageId) -> (StorageEngine, BTreeIndex) {
    let config = StorageConfig::new(dir);
    let engine = StorageEngine::open_with_redo_handlers(
        dir,
        &config,
        btree_redo_handlers(),
        vec![Box::new(HeapUndoHandler), Box::new(BTreeUndoHandler)],
    )
    .unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let index = am.open_index(REL_OID, meta_page, ColumnType::Int4).unwrap();
    (engine, index)
}

#[test]
fn empty_leaf_merge_unlinks_frees_and_preserves_tree() {
    let (_tmp, engine, mut index) = setup();
    for i in 0..500i32 {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    let target = index.descend_to_leaf(&key(499), &tid(499)).unwrap().0;
    for i in 200..500i32 {
        index.delete(&key(i), tid(i as u64)).unwrap();
    }
    let base = index.relation_generation();
    assert!(base > 0);
    assert!(!index.merge_empty_leaf(target, base - 1).unwrap());
    assert_eq!(index.relation_generation(), base);

    assert!(index.merge_empty_leaf(target, base).unwrap());
    assert_eq!(index.relation_generation(), base + 2);
    assert_all_present(&index, 200);
    index.validate().unwrap();
    assert_eq!(
        engine
            .page_allocator()
            .lock()
            .freelist()
            .iter()
            .filter(|page| **page == target)
            .count(),
        1
    );
    assert!(!index
        .merge_empty_leaf(target, index.relation_generation())
        .unwrap());
    assert!(!index
        .merge_empty_leaf(index.root_page(), index.relation_generation())
        .unwrap());

    // A fully completed operation must not pull recovery behind the next
    // checkpoint; only an unfinished cleanup/free may do that.
    let meta_page = index.meta_page();
    let checkpoint = engine.checkpoint().trigger_checkpoint().unwrap();
    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);
    let (_engine, index) = reopen_int4_index(_tmp.path(), meta_page);
    assert_eq!(_engine.recovered_redo_start(), checkpoint);
    index.validate().unwrap();
}

#[test]
fn empty_leaf_merge_recovers_after_cleanup_and_after_free() {
    for (before_cleanup, after_free, checkpoint) in [
        (false, false, false),
        (false, true, false),
        (false, false, true),
        (false, true, true),
        (true, false, true),
    ] {
        let tmp = TempDir::new().unwrap();
        let config = StorageConfig::new(tmp.path());
        let engine = StorageEngine::open(tmp.path(), &config).unwrap();
        let am = BTreeAM::new(
            Arc::clone(engine.buffer_pool()),
            Arc::clone(engine.wal_writer()),
        );
        let mut index = am.create_index(REL_OID, ColumnType::Int4).unwrap();
        let meta_page = index.meta_page();
        for i in 0..500i32 {
            index.insert(&key(i), tid(i as u64)).unwrap();
        }
        let target = index.descend_to_leaf(&key(499), &tid(499)).unwrap().0;
        for i in 200..500i32 {
            index.delete(&key(i), tid(i as u64)).unwrap();
        }
        let base = index.relation_generation();
        pg_am_btree::index::MERGE_BEFORE_CLEANUP_HOOK.with(|c| c.set(false));
        pg_am_btree::index::MERGE_AFTER_CLEANUP_HOOK.with(|c| c.set(false));
        pg_am_btree::index::MERGE_AFTER_FREE_HOOK.with(|c| c.set(false));
        if before_cleanup {
            pg_am_btree::index::MERGE_BEFORE_CLEANUP_HOOK.with(|c| c.set(true));
        } else if after_free {
            pg_am_btree::index::MERGE_AFTER_FREE_HOOK.with(|c| c.set(true));
        } else {
            pg_am_btree::index::MERGE_AFTER_CLEANUP_HOOK.with(|c| c.set(true));
        }
        assert!(matches!(
            index.merge_empty_leaf(target, base),
            Err(BTreeError::Unsupported(_))
        ));
        if checkpoint {
            engine.checkpoint().trigger_checkpoint().unwrap();
        }
        engine.release_data_dir_lock_for_test();
        std::mem::forget(engine);

        let (_engine, index) = reopen_int4_index(tmp.path(), meta_page);
        assert_all_present(&index, 200);
        index.validate().unwrap();
        assert_eq!(
            index.relation_generation(),
            base + 2,
            "before_cleanup={before_cleanup} after_free={after_free} checkpoint={checkpoint}"
        );
        let freelist = _engine.page_allocator().lock().freelist().to_vec();
        assert_eq!(freelist.iter().filter(|page| **page == target).count(), 1);
    }
}

#[test]
fn empty_leaf_merge_replay_never_frees_a_reused_page() {
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &config).unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let mut index = am.create_index(REL_OID, ColumnType::Int4).unwrap();
    let meta_page = index.meta_page();
    for i in 0..500i32 {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    let target = index.descend_to_leaf(&key(499), &tid(499)).unwrap().0;
    for i in 200..500i32 {
        index.delete(&key(i), tid(i as u64)).unwrap();
    }
    let base = index.relation_generation();
    pg_am_btree::index::MERGE_AFTER_FREE_HOOK.with(|c| c.set(true));
    assert!(matches!(
        index.merge_empty_leaf(target, base),
        Err(BTreeError::Unsupported(_))
    ));

    // Complete the operation's generation publication, then reuse its page as
    // another relation's meta before replaying the original cleanup/free WAL.
    index.advance_relation_generation().unwrap();
    let other = am
        .create_index(Oid(REL_OID.0 + 1), ColumnType::Int4)
        .unwrap();
    let other_meta = other.meta_page();
    assert_eq!(other_meta, target, "the freed page must actually be reused");
    std::mem::forget(other);
    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);

    let (engine, index) = reopen_int4_index(tmp.path(), meta_page);
    assert_all_present(&index, 200);
    index.validate().unwrap();
    assert!(!engine.page_allocator().lock().freelist().contains(&target));
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let other = am
        .open_index(Oid(REL_OID.0 + 1), other_meta, ColumnType::Int4)
        .unwrap();
    other.validate().unwrap();
}

#[test]
fn deleted_target_redo_completes_parent_and_sibling_unlink() {
    use pg_storage::recovery::RedoHandler as _;

    let (_tmp, engine, mut index) = setup();
    for i in 0..500i32 {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    for i in 200..500i32 {
        index.delete(&key(i), tid(i as u64)).unwrap();
    }
    let mut current = index
        .descend_to_leaf(
            &[],
            &Tid {
                page_id: PageId::INVALID,
                slot_id: 0,
            },
        )
        .unwrap()
        .0;
    let target = loop {
        let guard = engine.buffer_pool().pin(current).unwrap();
        let next = pg_am_btree::page::BtreePage::next(guard.page().try_into().unwrap()).unwrap();
        if next == PageId::INVALID {
            break current;
        }
        current = next;
    };
    let left = {
        let guard = engine.buffer_pool().pin(target).unwrap();
        pg_am_btree::page::BtreePage::prev(guard.page().try_into().unwrap()).unwrap()
    };
    let parent = index.root_page();
    let parent_slot = {
        let guard = engine.buffer_pool().pin(parent).unwrap();
        let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
        let mut found = None;
        for slot in 0..pg_am_heap::SlottedPage::slot_count(page) as u16 {
            let (_, child) = pg_am_btree::page::decode_internal_entry(
                pg_am_heap::SlottedPage::tuple(page, slot).unwrap().unwrap(),
            )
            .unwrap();
            if child == target {
                found = Some(slot);
            }
        }
        found.unwrap()
    };
    let base = index.relation_generation();
    {
        let mut guard = engine.buffer_pool().pin_mut_without_fpi(target).unwrap();
        let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
        pg_am_btree::page::BtreePage::set_flag(page, pg_am_btree::page::BTREE_FLAG_DELETED, true)
            .unwrap();
    }
    index.advance_relation_generation().unwrap();
    engine.buffer_pool().flush_all_dirty().unwrap();

    let operation_id = pg_storage::gc::GcOperationId {
        relation_oid: REL_OID,
        base_generation: base,
        page_id: target,
    };
    let cleanup = pg_storage::wal::record::BTreePageCleanupRecord {
        parent_page_id: parent,
        parent_slot,
        new_separator_key: Vec::new(),
        new_child_page_id: PageId::INVALID,
        sibling_page_id: left,
        base_generation: base,
        post_unlink_generation: base + 1,
        operation_id,
    };
    let record = pg_storage::wal::record::WalRecord {
        lsn: pg_storage::types::Lsn(100_000),
        prev_lsn: pg_storage::types::Lsn::INVALID,
        txn_id: pg_storage::types::TxnId::INVALID,
        record_type: pg_storage::wal::WalRecordType::BTreePageCleanup,
        flags: 0,
        payload: cleanup.encode().unwrap(),
    };
    let clog = pg_storage::clog::NoOpClogAccessor;
    let mut att = pg_storage::recovery::ActiveXactTable::new();
    let mut dpt = pg_storage::recovery::DirtyPageTable::new();
    let mut splits = pg_storage::recovery::IncompleteSplitTracker::new();
    let mut ctx = pg_storage::recovery::RedoContext {
        buffer_pool: Some(engine.buffer_pool()),
        page_allocator: engine.page_allocator(),
        clog: &clog,
        att: &mut att,
        dpt: &mut dpt,
        incomplete_splits: &mut splits,
    };
    pg_am_btree::redo::BTreePageCleanupHandler
        .apply(&record, &mut ctx)
        .unwrap();
    // Online, both unlink records are appended back to back and the sibling
    // relink is carried by PageFreeV2; replay it exactly like recovery would.
    let free = pg_storage::wal::record::PageFreeV2Record {
        version: pg_storage::wal::record::PAGE_FREE_V2_VERSION,
        relation_oid: REL_OID,
        page_id: target,
        prev_page_id: left,
        next_page_id: PageId::INVALID,
        base_generation: base,
        post_unlink_generation: base + 1,
        operation_id,
    };
    let record = pg_storage::wal::record::WalRecord {
        lsn: pg_storage::types::Lsn(100_048),
        prev_lsn: pg_storage::types::Lsn::INVALID,
        txn_id: pg_storage::types::TxnId::INVALID,
        record_type: pg_storage::wal::WalRecordType::PageFree,
        flags: 0,
        payload: free.encode().unwrap(),
    };
    pg_am_btree::redo::PageFreeV2Handler
        .apply(&record, &mut ctx)
        .unwrap();

    let left_next = {
        let guard = engine.buffer_pool().pin(left).unwrap();
        pg_am_btree::page::BtreePage::next(guard.page().try_into().unwrap()).unwrap()
    };
    assert_eq!(left_next, PageId::INVALID);
    let parent_guard = engine.buffer_pool().pin(parent).unwrap();
    let parent_page: &[u8; pg_storage::types::PAGE_SIZE] = parent_guard.page().try_into().unwrap();
    for slot in 0..pg_am_heap::SlottedPage::slot_count(parent_page) as u16 {
        let (_, child) = pg_am_btree::page::decode_internal_entry(
            pg_am_heap::SlottedPage::tuple(parent_page, slot)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_ne!(child, target, "the parent must not retain a freed downlink");
    }
    drop(parent_guard);
    index.validate().unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let recovered = am
        .open_index(REL_OID, index.meta_page(), ColumnType::Int4)
        .unwrap();
    assert_eq!(recovered.relation_generation(), base + 2);
    assert_eq!(
        engine
            .page_allocator()
            .lock()
            .freelist()
            .iter()
            .filter(|page| **page == target)
            .count(),
        1
    );
}

#[test]
fn consecutive_empty_leaves_merge_until_no_candidate_remains() {
    let (_tmp, _engine, mut index) = setup();
    for i in 0..2_000i32 {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    for i in 200..2_000i32 {
        index.delete(&key(i), tid(i as u64)).unwrap();
    }
    let mut merged = 0usize;
    for _ in 0..16 {
        pg_am_btree::index::MERGE_BEFORE_CLEANUP_HOOK.with(|c| c.set(false));
        pg_am_btree::index::MERGE_AFTER_CLEANUP_HOOK.with(|c| c.set(false));
        pg_am_btree::index::MERGE_AFTER_FREE_HOOK.with(|c| c.set(false));
        if !index
            .merge_next_empty_leaf(index.relation_generation())
            .unwrap()
        {
            break;
        }
        merged += 1;
    }
    assert!(
        merged > 1,
        "adjacent empty leaves must not block later merges"
    );
    pg_am_btree::index::MERGE_BEFORE_CLEANUP_HOOK.with(|c| c.set(false));
    pg_am_btree::index::MERGE_AFTER_CLEANUP_HOOK.with(|c| c.set(false));
    pg_am_btree::index::MERGE_AFTER_FREE_HOOK.with(|c| c.set(false));
    assert!(!index
        .merge_next_empty_leaf(index.relation_generation())
        .unwrap());
    assert_all_present(&index, 200);
    index.validate().unwrap();
}

#[test]
fn relation_generation_advances_atomically_across_handles() {
    let (_tmp, _engine, index) = setup();
    let am = BTreeAM::new(
        Arc::clone(_engine.buffer_pool()),
        Arc::clone(_engine.wal_writer()),
    );
    let meta_page = index.meta_page();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
    let mut threads = Vec::new();
    for _ in 0..4 {
        let mut handle = am.open_index(REL_OID, meta_page, ColumnType::Int4).unwrap();
        let barrier = std::sync::Arc::clone(&barrier);
        threads.push(std::thread::spawn(move || {
            barrier.wait();
            for _ in 0..25 {
                handle.advance_relation_generation().unwrap();
            }
        }));
    }
    for thread in threads {
        thread.join().unwrap();
    }

    let recovered = am.open_index(REL_OID, meta_page, ColumnType::Int4).unwrap();
    assert_eq!(recovered.relation_generation(), 100);
}

// ---------------------------------------------------------------------------
// Stage D review regressions: empty-leaf merge
// ---------------------------------------------------------------------------

fn setup_large(rel_oid: Oid) -> (TempDir, StorageEngine, BTreeIndex) {
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &config).unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let index = am.create_index(rel_oid, ColumnType::Bytea).unwrap();
    (tmp, engine, index)
}

fn reopen_bytea_index(
    dir: &std::path::Path,
    rel_oid: Oid,
    meta_page: PageId,
) -> (StorageEngine, BTreeIndex) {
    let config = StorageConfig::new(dir);
    let engine = StorageEngine::open_with_redo_handlers(
        dir,
        &config,
        btree_redo_handlers(),
        vec![Box::new(HeapUndoHandler), Box::new(BTreeUndoHandler)],
    )
    .unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let index = am
        .open_index(rel_oid, meta_page, ColumnType::Bytea)
        .unwrap();
    (engine, index)
}

/// `(page_id, entry_count, prev, next)` for every leaf in sibling-chain order.
fn leaf_chain(engine: &StorageEngine, root: PageId) -> Vec<(PageId, usize, PageId, PageId)> {
    let btree_page = |page_id: PageId| -> [u8; pg_storage::types::PAGE_SIZE] {
        engine
            .buffer_pool()
            .pin(page_id)
            .unwrap()
            .page()
            .try_into()
            .unwrap()
    };
    let mut current = root;
    while pg_am_btree::page::BtreePage::level(&btree_page(current)).unwrap() > 0 {
        let page = btree_page(current);
        let (_, child) = pg_am_btree::page::decode_internal_entry(
            pg_am_heap::SlottedPage::tuple(&page, 0).unwrap().unwrap(),
        )
        .unwrap();
        current = child;
    }
    let mut out = Vec::new();
    loop {
        let page = btree_page(current);
        let next = pg_am_btree::page::BtreePage::next(&page).unwrap();
        out.push((
            current,
            pg_am_heap::SlottedPage::slot_count(&page),
            pg_am_btree::page::BtreePage::prev(&page).unwrap(),
            next,
        ));
        if next == PageId::INVALID {
            break;
        }
        current = next;
    }
    out
}

fn assert_large_keys(index: &BTreeIndex, present: &[u64], absent: &[u64]) {
    for i in present {
        assert_eq!(
            index.lookup(&large_key(*i)).unwrap(),
            Some(tid(*i)),
            "key {i}"
        );
    }
    for i in absent {
        assert_eq!(index.lookup(&large_key(*i)).unwrap(), None, "key {i}");
    }
}

/// Stage D review P0: the merge unlinked the target from its left sibling but
/// left the RIGHT sibling's `prev` pointing at the freed page. Once another
/// relation reused that PageId, a left walk from the right sibling pinned and
/// parsed a foreign page as a B+Tree leaf.
#[test]
fn merge_repoints_the_right_sibling_and_survives_reuse_of_the_freed_page() {
    let (_tmp, engine, mut index) = setup_large(Oid(50_001));
    for i in 0..8u64 {
        index.insert(&large_key(i), tid(i)).unwrap();
    }
    assert_eq!(index.tree_level(), 1, "the scenario needs a 2-level tree");
    for i in 2..6u64 {
        index.delete(&large_key(i), tid(i)).unwrap();
    }
    let before = leaf_chain(&engine, index.root_page());
    let (target, _, left, right) = *before
        .iter()
        .find(|(_, count, _, _)| *count == 0)
        .expect("a drained leaf");
    assert_ne!(
        right,
        PageId::INVALID,
        "the target must have a right sibling"
    );

    assert!(index
        .merge_next_empty_leaf(index.relation_generation())
        .unwrap());
    let after = leaf_chain(&engine, index.root_page());
    assert!(
        after.iter().all(|(_, _, prev, _)| *prev != target),
        "no live leaf may keep a prev pointer at the freed page: {after:?}"
    );
    assert_eq!(
        after.iter().find(|(page, ..)| *page == right).unwrap().2,
        left,
        "the right sibling's prev must name the new left neighbour"
    );

    // Another relation takes the freed page and turns it into a heap page.
    {
        let mut guard = engine.buffer_pool().new_page().unwrap();
        assert_eq!(guard.page_id(), target, "the freed page must be reused");
        let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
        pg_am_heap::SlottedPage::init_with_special(page, pg_am_heap::HEAP_SPECIAL_SIZE);
        pg_am_heap::SlottedPage::add_tuple(page, b"another relation's heap row").unwrap();
    }
    // Key 4 descends onto the still-empty leaf whose `prev` used to dangle.
    index.insert(&large_key(4), tid(4)).unwrap();
    assert_large_keys(&index, &[0, 1, 4, 6, 7], &[2, 3, 5]);
    index.validate().unwrap();
    assert!(
        leaf_chain(&engine, index.root_page())
            .iter()
            .all(|(page, ..)| *page != target),
        "the foreign page must not be part of the chain"
    );
}

/// Stage D review P0: removing a downlink could empty a non-root internal
/// page, after which every descent through it failed with `Corrupted`.
#[test]
fn merge_never_empties_an_internal_page() {
    let (_tmp, _engine, mut index) = setup_large(Oid(50_002));
    let mut n = 0u64;
    while index.tree_level() < 2 {
        index.insert(&large_key(n), tid(n)).unwrap();
        n += 1;
        assert!(n < 64, "failed to reach a 3-level tree");
    }
    for i in 2..n {
        index.delete(&large_key(i), tid(i)).unwrap();
    }
    let mut merged = 0usize;
    loop {
        let generation = index.relation_generation();
        if !index.merge_next_empty_leaf(generation).unwrap() {
            break;
        }
        merged += 1;
        // The tree must stay structurally valid and searchable after EVERY merge.
        index.validate().unwrap();
        assert_large_keys(&index, &[0, 1], &[2, n - 1]);
        // A merge that succeeded must have advanced the generation twice.
        assert_eq!(index.relation_generation(), generation + 2);
    }
    assert!(merged >= 3, "merged {merged} leaves");
    index.validate().unwrap();
    // No internal page may have lost its last downlink.
    for page_id in index.relation_pages().unwrap() {
        let guard = _engine.buffer_pool().pin(page_id).unwrap();
        let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
        if pg_am_btree::page::BtreePage::level(page).unwrap() > 0 {
            assert!(
                pg_am_heap::SlottedPage::slot_count(page) >= 1,
                "internal page {page_id} is empty"
            );
        }
    }
    // The drained range is usable again.
    index.insert(&large_key(n / 2), tid(n / 2)).unwrap();
    assert_eq!(index.lookup(&large_key(n / 2)).unwrap(), Some(tid(n / 2)));
    index.validate().unwrap();
    // A further call finds nothing left to merge and does not error.
    assert!(!index
        .merge_next_empty_leaf(index.relation_generation())
        .unwrap());
}

/// Stage D review P0: the merge logged `BTreePageCleanup` BEFORE taking the
/// parent's and left sibling's write latches, so a due cycle FPI landed after
/// the record. Recovery replayed cleanup → FPI and restored the pre-unlink
/// parent: the live tree pointed at a page that was already on the freelist.
#[test]
fn merge_fpi_is_logged_before_the_unlink_so_recovery_keeps_the_tree_linked() {
    let (tmp, engine, mut index) = setup_large(Oid(50_003));
    for i in 0..12u64 {
        index.insert(&large_key(i), tid(i)).unwrap();
    }
    for i in 2..6u64 {
        index.delete(&large_key(i), tid(i)).unwrap();
    }
    let meta_page = index.meta_page();
    // Fresh checkpoint cycle: parent and both siblings now owe a cycle FPI.
    engine.checkpoint().trigger_checkpoint().unwrap();
    assert!(index
        .merge_next_empty_leaf(index.relation_generation())
        .unwrap());
    let freed = engine.page_allocator().lock().freelist().to_vec();
    assert_eq!(freed.len(), 1, "exactly one leaf must be freed");
    let target = freed[0];
    drop(index);
    // Crash: the WAL is complete, the merge's dirty pages never reached disk.
    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);

    let (engine, index) = reopen_bytea_index(tmp.path(), Oid(50_003), meta_page);
    index.validate().unwrap();
    let live = index.relation_pages().unwrap();
    let freelist = engine.page_allocator().lock().freelist().to_vec();
    assert_eq!(freelist.iter().filter(|page| **page == target).count(), 1);
    assert!(
        live.iter().all(|page| !freelist.contains(page)),
        "live tree pages {live:?} overlap the freelist {freelist:?}"
    );
    for (page, _, prev, next) in leaf_chain(&engine, index.root_page()) {
        assert!(
            prev == PageId::INVALID || live.contains(&prev),
            "{page} prev {prev}"
        );
        assert!(
            next == PageId::INVALID || live.contains(&next),
            "{page} next {next}"
        );
        assert_ne!(page, target);
    }
    assert_large_keys(&index, &[0, 1, 6, 7, 8, 9, 10, 11], &[2, 3, 4, 5]);
}

/// Stage D review P2: a non-empty target is "not mergeable", not corruption.
#[test]
fn merge_refuses_a_non_empty_leaf_instead_of_reporting_corruption() {
    let (_tmp, _engine, mut index) = setup();
    for i in 0..500i32 {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    // Not the leftmost leaf: its downlink is the parent's -infinity slot,
    // which the plan refuses for an unrelated reason.
    let leaf = index.descend_to_leaf(&key(499), &tid(499)).unwrap().0;
    let generation = index.relation_generation();
    assert!(!index.merge_empty_leaf(leaf, generation).unwrap());
    assert_eq!(index.relation_generation(), generation);
    index.validate().unwrap();
    assert_all_present(&index, 500);
}

/// Stage D review P1: a checkpoint and reopen used to drop every page's
/// allocation provenance, so leaves allocated before the checkpoint could
/// never be merged and blocked every later candidate behind them.
#[test]
fn merge_still_reclaims_pages_allocated_before_the_last_checkpoint() {
    let (tmp, engine, mut index) = setup_large(Oid(50_004));
    for i in 0..20u64 {
        index.insert(&large_key(i), tid(i)).unwrap();
    }
    let meta_page = index.meta_page();
    engine.checkpoint().trigger_checkpoint().unwrap();
    drop(index);
    engine.shutdown();
    drop(engine);

    let (_engine, mut index) = reopen_bytea_index(tmp.path(), Oid(50_004), meta_page);
    for i in 4..8u64 {
        index.delete(&large_key(i), tid(i)).unwrap();
    }
    let generation = index.relation_generation();
    assert!(
        index.merge_next_empty_leaf(generation).unwrap(),
        "a leaf allocated before the checkpoint must still be mergeable"
    );
    assert_eq!(index.relation_generation(), generation + 2);
    index.validate().unwrap();
    assert_large_keys(&index, &[0, 1, 2, 3, 8, 9, 10, 19], &[4, 5, 6, 7]);
}

/// Every tree page still knows its allocation generation.
fn assert_all_pages_have_provenance(engine: &StorageEngine, index: &BTreeIndex) {
    for page in index.relation_pages().unwrap() {
        assert!(
            engine.buffer_pool().page_generation(page).is_some(),
            "page {page} lost its allocation provenance"
        );
    }
}

/// A crash between the checkpoint's snapshot files and its superblock update
/// leaves `meta/page-generations.meta` naming a later checkpoint than the
/// superblock. Requiring an exact match dropped it, and with it the
/// provenance of every page allocated before the older checkpoint: their
/// `PageAlloc` records are no longer replayed, so leaves from before it
/// could never be merged again. The same held when the two files were out of
/// step with each other: the page-generations file still matching the old
/// superblock while the freelist file did not.
#[test]
fn merge_survives_a_crash_between_the_checkpoint_snapshots_and_the_superblock() {
    #[derive(Clone, Copy)]
    enum Rewritten {
        /// The death came after all snapshot files.
        All,
        /// Only the freelist file had been rewritten.
        FreelistOnly,
        /// Only the page-generations file, the first one written, had been.
        GenerationsOnly,
    }
    for rewritten in [
        Rewritten::All,
        Rewritten::FreelistOnly,
        Rewritten::GenerationsOnly,
    ] {
        let (tmp, engine, mut index) = setup_large(Oid(50_099));
        for i in 0..20u64 {
            index.insert(&large_key(i), tid(i)).unwrap();
        }
        let meta_page = index.meta_page();
        // The first checkpoint completes.
        engine.checkpoint().trigger_checkpoint().unwrap();
        let superblock_path = pg_storage::superblock::Superblock::path(tmp.path());
        let superblock_before = std::fs::read(&superblock_path).unwrap();
        let generations_path = pg_storage::freelist_meta::PageGenerationsMeta::path(tmp.path());
        let generations_before = std::fs::read(&generations_path).unwrap();
        let freelist_path = pg_storage::freelist_meta::FreelistMeta::path(tmp.path());
        let freelist_before = std::fs::read(&freelist_path).unwrap();
        for i in 20..24u64 {
            index.insert(&large_key(i), tid(i)).unwrap();
        }
        // The second checkpoint gets through writing its snapshot files ...
        engine.checkpoint().trigger_checkpoint().unwrap();
        drop(index);
        engine.shutdown();
        drop(engine);
        // ... and the process dies before its superblock update.
        std::fs::write(&superblock_path, &superblock_before).unwrap();
        match rewritten {
            Rewritten::All => {}
            Rewritten::FreelistOnly => {
                std::fs::write(&generations_path, &generations_before).unwrap();
            }
            Rewritten::GenerationsOnly => {
                std::fs::write(&freelist_path, &freelist_before).unwrap();
            }
        }

        let (engine, mut index) = reopen_bytea_index(tmp.path(), Oid(50_099), meta_page);
        assert_all_pages_have_provenance(&engine, &index);
        for i in 4..8u64 {
            index.delete(&large_key(i), tid(i)).unwrap();
        }
        let generation = index.relation_generation();
        assert!(
            index.merge_next_empty_leaf(generation).unwrap(),
            "a leaf allocated before the crash's redo point must still be mergeable"
        );
        assert_eq!(index.relation_generation(), generation + 2);
        index.validate().unwrap();
        assert_large_keys(
            &index,
            &[0, 1, 2, 3, 8, 9, 10, 19, 20, 21, 22, 23],
            &[4, 5, 6, 7],
        );
        drop(index);
        engine.shutdown();
    }
}

fn hand_built_redo_context<'a>(
    engine: &'a StorageEngine,
    clog: &'a pg_storage::clog::NoOpClogAccessor,
    att: &'a mut pg_storage::recovery::ActiveXactTable,
    dpt: &'a mut pg_storage::recovery::DirtyPageTable,
    splits: &'a mut pg_storage::recovery::IncompleteSplitTracker,
) -> pg_storage::recovery::RedoContext<'a> {
    pg_storage::recovery::RedoContext {
        buffer_pool: Some(engine.buffer_pool()),
        page_allocator: engine.page_allocator(),
        clog,
        att,
        dpt,
        incomplete_splits: splits,
    }
}

/// Stage D review P1: the PageFreeV2 payload names both siblings, so redo
/// relinks the left sibling's `next` AND the right sibling's `prev` without
/// reading either off the target page.
#[test]
fn page_free_v2_redo_relinks_both_siblings_from_the_payload() {
    use pg_storage::recovery::RedoHandler as _;

    let (_tmp, engine, mut index) = setup_large(Oid(50_005));
    for i in 0..8u64 {
        index.insert(&large_key(i), tid(i)).unwrap();
    }
    for i in 2..4u64 {
        index.delete(&large_key(i), tid(i)).unwrap();
    }
    let chain = leaf_chain(&engine, index.root_page());
    let (target, _, left, right) = *chain
        .iter()
        .find(|(_, count, _, _)| *count == 0)
        .expect("a drained leaf");
    assert_ne!(right, PageId::INVALID);
    let parent = index.root_page();
    let parent_slot = {
        let guard = engine.buffer_pool().pin(parent).unwrap();
        let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
        (0..pg_am_heap::SlottedPage::slot_count(page) as u16)
            .find(|slot| {
                let (_, child) = pg_am_btree::page::decode_internal_entry(
                    pg_am_heap::SlottedPage::tuple(page, *slot)
                        .unwrap()
                        .unwrap(),
                )
                .unwrap();
                child == target
            })
            .expect("downlink")
    };
    // The left sibling already carries its new link (say its online image is
    // durable) while the right sibling's `prev` still names the target, so
    // the cleanup record cannot read the chain off the target any more: the
    // right sibling must be repaired from the PageFreeV2 payload alone.
    {
        let mut guard = engine.buffer_pool().pin_mut_without_fpi(left).unwrap();
        let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
        pg_am_btree::page::BtreePage::set_next(page, right);
    }
    // Replay exactly what the online merge logs, including the base+1 advance.
    let base = index.relation_generation();
    index.advance_relation_generation().unwrap();
    let operation_id = pg_storage::gc::GcOperationId {
        relation_oid: Oid(50_005),
        base_generation: base,
        page_id: target,
    };
    let wal_record = |record_type, payload: Vec<u8>, lsn: u64| pg_storage::wal::record::WalRecord {
        lsn: pg_storage::types::Lsn(lsn),
        prev_lsn: pg_storage::types::Lsn::INVALID,
        txn_id: pg_storage::types::TxnId::INVALID,
        record_type,
        flags: 0,
        payload,
    };
    let cleanup = pg_storage::wal::record::BTreePageCleanupRecord {
        parent_page_id: parent,
        parent_slot,
        new_separator_key: Vec::new(),
        new_child_page_id: PageId::INVALID,
        sibling_page_id: left,
        base_generation: base,
        post_unlink_generation: base + 1,
        operation_id,
    };
    let free = pg_storage::wal::record::PageFreeV2Record {
        version: pg_storage::wal::record::PAGE_FREE_V2_VERSION,
        relation_oid: Oid(50_005),
        page_id: target,
        prev_page_id: left,
        next_page_id: right,
        base_generation: base,
        post_unlink_generation: base + 1,
        operation_id,
    };
    let clog = pg_storage::clog::NoOpClogAccessor;
    let mut att = pg_storage::recovery::ActiveXactTable::new();
    let mut dpt = pg_storage::recovery::DirtyPageTable::new();
    let mut splits = pg_storage::recovery::IncompleteSplitTracker::new();
    let mut ctx = hand_built_redo_context(&engine, &clog, &mut att, &mut dpt, &mut splits);
    let next_lsn = engine.wal_writer().current_lsn().0 + 64;
    pg_am_btree::redo::BTreePageCleanupHandler
        .apply(
            &wal_record(
                pg_storage::wal::WalRecordType::BTreePageCleanup,
                cleanup.encode().unwrap(),
                next_lsn,
            ),
            &mut ctx,
        )
        .unwrap();
    pg_am_btree::redo::PageFreeV2Handler
        .apply(
            &wal_record(
                pg_storage::wal::WalRecordType::PageFree,
                free.encode().unwrap(),
                next_lsn + 32,
            ),
            &mut ctx,
        )
        .unwrap();

    let after = leaf_chain(&engine, index.root_page());
    assert!(after.iter().all(|(page, ..)| *page != target));
    assert_eq!(
        after.iter().find(|(page, ..)| *page == left).unwrap().3,
        right
    );
    assert_eq!(
        after.iter().find(|(page, ..)| *page == right).unwrap().2,
        left
    );
    assert_eq!(
        engine
            .page_allocator()
            .lock()
            .freelist()
            .iter()
            .filter(|page| **page == target)
            .count(),
        1
    );
    let recovered = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    )
    .open_index(Oid(50_005), index.meta_page(), ColumnType::Bytea)
    .unwrap();
    assert_eq!(recovered.relation_generation(), base + 2);
    recovered.validate().unwrap();
    // Replaying the same pair again is a no-op.
    let mut ctx = hand_built_redo_context(&engine, &clog, &mut att, &mut dpt, &mut splits);
    pg_am_btree::redo::PageFreeV2Handler
        .apply(
            &wal_record(
                pg_storage::wal::WalRecordType::PageFree,
                free.encode().unwrap(),
                next_lsn + 96,
            ),
            &mut ctx,
        )
        .unwrap();
    assert_eq!(
        engine
            .page_allocator()
            .lock()
            .freelist()
            .iter()
            .filter(|page| **page == target)
            .count(),
        1
    );
}

/// Stage D review P1: a cleanup/free pair whose relation no longer has a meta
/// page (it was dropped) is obsolete. Recovery must skip it, not refuse to
/// open the database.
#[test]
fn stale_unlink_records_of_a_relation_without_a_meta_page_are_skipped() {
    use pg_storage::recovery::RedoHandler as _;

    let (_tmp, engine, index) = setup();
    let operation_id = pg_storage::gc::GcOperationId {
        relation_oid: Oid(99_999),
        base_generation: 3,
        page_id: PageId(7_777),
    };
    let cleanup = pg_storage::wal::record::BTreePageCleanupRecord {
        parent_page_id: index.root_page(),
        parent_slot: 0,
        new_separator_key: Vec::new(),
        new_child_page_id: PageId::INVALID,
        sibling_page_id: index.meta_page(),
        base_generation: 3,
        post_unlink_generation: 4,
        operation_id,
    };
    let free = pg_storage::wal::record::PageFreeV2Record {
        version: pg_storage::wal::record::PAGE_FREE_V2_VERSION,
        relation_oid: Oid(99_999),
        page_id: PageId(7_777),
        prev_page_id: index.meta_page(),
        next_page_id: PageId::INVALID,
        base_generation: 3,
        post_unlink_generation: 4,
        operation_id,
    };
    let wal_record = |record_type, payload: Vec<u8>| pg_storage::wal::record::WalRecord {
        lsn: pg_storage::types::Lsn(500_000),
        prev_lsn: pg_storage::types::Lsn::INVALID,
        txn_id: pg_storage::types::TxnId::INVALID,
        record_type,
        flags: 0,
        payload,
    };
    let clog = pg_storage::clog::NoOpClogAccessor;
    let mut att = pg_storage::recovery::ActiveXactTable::new();
    let mut dpt = pg_storage::recovery::DirtyPageTable::new();
    let mut splits = pg_storage::recovery::IncompleteSplitTracker::new();
    let mut ctx = hand_built_redo_context(&engine, &clog, &mut att, &mut dpt, &mut splits);
    pg_am_btree::redo::BTreePageCleanupHandler
        .apply(
            &wal_record(
                pg_storage::wal::WalRecordType::BTreePageCleanup,
                cleanup.encode().unwrap(),
            ),
            &mut ctx,
        )
        .unwrap();
    pg_am_btree::redo::PageFreeV2Handler
        .apply(
            &wal_record(
                pg_storage::wal::WalRecordType::PageFree,
                free.encode().unwrap(),
            ),
            &mut ctx,
        )
        .unwrap();
    assert!(engine.page_allocator().lock().freelist().is_empty());
    index.validate().unwrap();
}

/// Stage D review P3: advancing the generation must keep the authoritative
/// root recorded in the meta page, not write a stale cached root back.
#[test]
fn advance_generation_keeps_the_root_promoted_by_another_handle() {
    let (_tmp, _engine, index) = setup();
    let am = BTreeAM::new(
        Arc::clone(_engine.buffer_pool()),
        Arc::clone(_engine.wal_writer()),
    );
    let meta_page = index.meta_page();
    let mut stale = am.open_index(REL_OID, meta_page, ColumnType::Int4).unwrap();
    let root_before = stale.root_page();

    // Another handle grows the tree past a root split.
    let mut writer = am.open_index(REL_OID, meta_page, ColumnType::Int4).unwrap();
    for i in 0..3_000i32 {
        writer.insert(&key(i), tid(i as u64)).unwrap();
    }
    assert!(writer.tree_level() >= 1);
    assert_ne!(writer.root_page(), root_before);

    // The stale handle publishes a generation; the promoted root must survive.
    stale.advance_relation_generation().unwrap();
    let fresh = am.open_index(REL_OID, meta_page, ColumnType::Int4).unwrap();
    assert_eq!(fresh.root_page(), writer.root_page());
    assert_eq!(fresh.tree_level(), writer.tree_level());
    assert_eq!(stale.root_page(), writer.root_page());
    fresh.validate().unwrap();
}

// ---------------------------------------------------------------------------
// Stage D review regressions: crash windows of the merge WAL protocol
// ---------------------------------------------------------------------------

fn redo_record(
    record_type: pg_storage::wal::WalRecordType,
    payload: Vec<u8>,
    lsn: u64,
) -> pg_storage::wal::record::WalRecord {
    pg_storage::wal::record::WalRecord {
        lsn: pg_storage::types::Lsn(lsn),
        prev_lsn: pg_storage::types::Lsn::INVALID,
        txn_id: pg_storage::types::TxnId::INVALID,
        record_type,
        flags: 0,
        payload,
    }
}

/// Slot of `parent` whose downlink names `child`.
fn slot_pointing_at(engine: &StorageEngine, parent: PageId, child: PageId) -> Option<u16> {
    let guard = engine.buffer_pool().pin(parent).unwrap();
    let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
    (0..pg_am_heap::SlottedPage::slot_count(page) as u16).find(|slot| {
        let (_, page_id) = pg_am_btree::page::decode_internal_entry(
            pg_am_heap::SlottedPage::tuple(page, *slot)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        page_id == child
    })
}

fn freed_count(engine: &StorageEngine, page_id: PageId) -> usize {
    engine
        .page_allocator()
        .lock()
        .freelist()
        .iter()
        .filter(|page| **page == page_id)
        .count()
}

/// The cleanup/free pair the online merge logs for `target`, relative to the
/// generation the caller published with `advance_relation_generation`.
fn merge_pair(
    rel_oid: Oid,
    base: u64,
    parent: PageId,
    parent_slot: u16,
    target: PageId,
    left: PageId,
    right: PageId,
) -> (
    pg_storage::wal::record::BTreePageCleanupRecord,
    pg_storage::wal::record::PageFreeV2Record,
) {
    let operation_id = pg_storage::gc::GcOperationId {
        relation_oid: rel_oid,
        base_generation: base,
        page_id: target,
    };
    let cleanup = pg_storage::wal::record::BTreePageCleanupRecord {
        parent_page_id: parent,
        parent_slot,
        new_separator_key: Vec::new(),
        new_child_page_id: PageId::INVALID,
        sibling_page_id: left,
        base_generation: base,
        post_unlink_generation: base + 1,
        operation_id,
    };
    let free = pg_storage::wal::record::PageFreeV2Record {
        version: pg_storage::wal::record::PAGE_FREE_V2_VERSION,
        relation_oid: rel_oid,
        page_id: target,
        prev_page_id: left,
        next_page_id: right,
        base_generation: base,
        post_unlink_generation: base + 1,
        operation_id,
    };
    (cleanup, free)
}

/// Crash between the two merge records: the `BTreePageCleanup` reached the
/// WAL, its `PageFreeV2` did not. Replaying the cleanup alone must leave a
/// fully linked tree and reclaim the page — otherwise the leaf stayed in the
/// sibling chain forever and blocked every later merge behind it.
#[test]
fn cleanup_redo_alone_completes_the_unlink_when_the_free_record_is_missing() {
    use pg_storage::recovery::RedoHandler as _;

    let rel_oid = Oid(50_006);
    let (_tmp, engine, mut index) = setup_large(rel_oid);
    for i in 0..8u64 {
        index.insert(&large_key(i), tid(i)).unwrap();
    }
    for i in 2..4u64 {
        index.delete(&large_key(i), tid(i)).unwrap();
    }
    let chain = leaf_chain(&engine, index.root_page());
    let (target, _, left, right) = *chain
        .iter()
        .find(|(_, count, _, _)| *count == 0)
        .expect("a drained leaf");
    assert_ne!(right, PageId::INVALID, "the scenario needs a right sibling");
    let parent_slot = slot_pointing_at(&engine, index.root_page(), target).unwrap();
    let base = index.relation_generation();
    index.advance_relation_generation().unwrap();
    let (cleanup, free) = merge_pair(
        rel_oid,
        base,
        index.root_page(),
        parent_slot,
        target,
        left,
        right,
    );
    let clog = pg_storage::clog::NoOpClogAccessor;
    let mut att = pg_storage::recovery::ActiveXactTable::new();
    let mut dpt = pg_storage::recovery::DirtyPageTable::new();
    let mut splits = pg_storage::recovery::IncompleteSplitTracker::new();
    let cleanup_lsn = engine.wal_writer().current_lsn().0 + 64;
    let mut ctx = hand_built_redo_context(&engine, &clog, &mut att, &mut dpt, &mut splits);
    pg_am_btree::redo::BTreePageCleanupHandler
        .apply(
            &redo_record(
                pg_storage::wal::WalRecordType::BTreePageCleanup,
                cleanup.encode().unwrap(),
                cleanup_lsn,
            ),
            &mut ctx,
        )
        .unwrap();

    let after = leaf_chain(&engine, index.root_page());
    assert!(
        after.iter().all(|(page, ..)| *page != target),
        "the unlinked leaf is still in the chain: {after:?}"
    );
    assert_eq!(
        after.iter().find(|(page, ..)| *page == left).unwrap().3,
        right
    );
    assert_eq!(
        after.iter().find(|(page, ..)| *page == right).unwrap().2,
        left
    );
    assert!(slot_pointing_at(&engine, index.root_page(), target).is_none());
    assert_eq!(
        freed_count(&engine, target),
        1,
        "the page must be reclaimed"
    );
    {
        let guard = engine.buffer_pool().pin(target).unwrap();
        let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
        assert_ne!(
            pg_am_btree::page::BtreePage::flags(page).unwrap()
                & pg_am_btree::page::BTREE_FLAG_DELETED,
            0
        );
    }
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let recovered = am
        .open_index(rel_oid, index.meta_page(), ColumnType::Bytea)
        .unwrap();
    assert_eq!(recovered.relation_generation(), base + 1);
    recovered.validate().unwrap();
    assert_large_keys(&recovered, &[0, 1, 4, 5, 6, 7], &[2, 3]);

    // The free record arriving later is a no-op apart from its generation.
    let mut ctx = hand_built_redo_context(&engine, &clog, &mut att, &mut dpt, &mut splits);
    pg_am_btree::redo::PageFreeV2Handler
        .apply(
            &redo_record(
                pg_storage::wal::WalRecordType::PageFree,
                free.encode().unwrap(),
                cleanup_lsn + 32,
            ),
            &mut ctx,
        )
        .unwrap();
    assert_eq!(freed_count(&engine, target), 1);
    let recovered = am
        .open_index(rel_oid, index.meta_page(), ColumnType::Bytea)
        .unwrap();
    assert_eq!(recovered.relation_generation(), base + 2);
    recovered.validate().unwrap();
}

/// The merge completed and another relation reused the page; only that page's
/// image reached disk before a crash. Recovery restarts BEFORE the merge, so
/// it replays the original cleanup/free pair over a page that is now a later
/// tenant's. That page must be recognised as "past this record", not judged a
/// corrupted merge target.
#[test]
fn merge_records_replayed_over_a_reused_page_image_do_not_fail_recovery() {
    let (tmp, engine, mut index) = setup();
    for i in 0..500i32 {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    let target = index.descend_to_leaf(&key(499), &tid(499)).unwrap().0;
    for i in 200..500i32 {
        index.delete(&key(i), tid(i as u64)).unwrap();
    }
    let meta_page = index.meta_page();
    let base = index.relation_generation();
    assert!(index.merge_empty_leaf(target, base).unwrap());
    assert_eq!(freed_count(&engine, target), 1);

    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let other_oid = Oid(REL_OID.0 + 1);
    let other = am.create_index(other_oid, ColumnType::Int4).unwrap();
    let other_meta = other.meta_page();
    assert_eq!(other_meta, target, "the freed page must be reused");
    drop(other);
    drop(index);
    // Only the later tenant's image is durable; everything else is replayed.
    engine.buffer_pool().flush(target).unwrap();
    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);

    let (engine, index) = reopen_int4_index(tmp.path(), meta_page);
    assert_all_present(&index, 200);
    index.validate().unwrap();
    assert_eq!(index.relation_generation(), base + 2);
    assert!(!engine.page_allocator().lock().freelist().contains(&target));
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let other = am
        .open_index(other_oid, other_meta, ColumnType::Int4)
        .unwrap();
    other.validate().unwrap();
}

/// A merge frees and unregisters under the page_allocator lock, a checkpoint
/// snapshots and copies the pending pairs under the same lock. Whatever the
/// interleaving, every page must end up exactly once: live in a tree or on
/// the freelist — before and after recovery from the last checkpoint.
#[test]
fn concurrent_merges_and_checkpoints_keep_every_page_accounted_for() {
    use std::sync::atomic::{AtomicBool, Ordering};

    const RELS: [Oid; 2] = [Oid(50_009), Oid(50_010)];
    const KEYS: i32 = 6_000;
    const KEEP: i32 = 300;
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &config).unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let mut meta_pages = Vec::new();
    for rel_oid in RELS {
        let mut index = am.create_index(rel_oid, ColumnType::Int4).unwrap();
        for i in 0..KEYS {
            index.insert(&key(i), tid(i as u64)).unwrap();
        }
        for i in KEEP..KEYS {
            index.delete(&key(i), tid(i as u64)).unwrap();
        }
        meta_pages.push(index.meta_page());
    }
    let live_pages = |am: &BTreeAM, meta_pages: &[PageId]| -> Vec<PageId> {
        let mut pages = Vec::new();
        for (rel_oid, meta_page) in RELS.iter().zip(meta_pages) {
            pages.extend(
                am.open_index(*rel_oid, *meta_page, ColumnType::Int4)
                    .unwrap()
                    .relation_pages()
                    .unwrap(),
            );
        }
        pages.sort_unstable();
        pages
    };
    let mut freelist = engine.page_allocator().lock().freelist().to_vec();
    freelist.sort_unstable();
    let accounted: usize = live_pages(&am, &meta_pages).len() + freelist.len();
    let merged = AtomicBool::new(false);

    std::thread::scope(|scope| {
        {
            let checkpoint = engine.checkpoint();
            let merged = &merged;
            scope.spawn(move || {
                while !merged.load(Ordering::Relaxed) {
                    checkpoint.trigger_checkpoint().unwrap();
                }
            });
        }
        for (rel_oid, meta_page) in RELS.iter().zip(&meta_pages) {
            let mut index = am
                .open_index(*rel_oid, *meta_page, ColumnType::Int4)
                .unwrap();
            let mut merged_here = 0usize;
            while index
                .merge_next_empty_leaf(index.relation_generation())
                .unwrap()
            {
                merged_here += 1;
            }
            assert!(
                merged_here >= 8,
                "expected a sequence of merges, got {merged_here}"
            );
        }
        merged.store(true, Ordering::Relaxed);
    });
    engine.checkpoint().trigger_checkpoint().unwrap();

    fn check(
        engine: &StorageEngine,
        am: &BTreeAM,
        meta_pages: &[PageId],
        live_pages: &dyn Fn(&BTreeAM, &[PageId]) -> Vec<PageId>,
        accounted: usize,
        label: &str,
    ) {
        let live = live_pages(am, meta_pages);
        let mut freelist = engine.page_allocator().lock().freelist().to_vec();
        freelist.sort_unstable();
        assert!(
            freelist.windows(2).all(|pair| pair[0] != pair[1]),
            "{label}: a page is on the freelist twice: {freelist:?}"
        );
        assert!(
            live.windows(2).all(|pair| pair[0] != pair[1]),
            "{label}: a page is live twice"
        );
        assert!(
            live.iter().all(|page| !freelist.contains(page)),
            "{label}: a page is both live and free"
        );
        assert_eq!(
            live.len() + freelist.len(),
            accounted,
            "{label}: a page was lost"
        );
        for (rel_oid, meta_page) in RELS.iter().zip(meta_pages) {
            let index = am
                .open_index(*rel_oid, *meta_page, ColumnType::Int4)
                .unwrap();
            assert_all_present(&index, KEEP);
            index.validate().unwrap();
        }
    }
    check(
        &engine,
        &am,
        &meta_pages,
        &live_pages,
        accounted,
        "before recovery",
    );

    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);
    let config = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open_with_redo_handlers(
        tmp.path(),
        &config,
        btree_redo_handlers(),
        vec![Box::new(HeapUndoHandler), Box::new(BTreeUndoHandler)],
    )
    .unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    check(
        &engine,
        &am,
        &meta_pages,
        &live_pages,
        accounted,
        "after recovery",
    );
}

/// The targeted form of the same window: only the freed page's later image is
/// durable and the replayed generation is still `post` (the merge's second
/// generation record lies ahead). Judging the page by its content used to
/// fail recovery here; a target newer than the record must simply be skipped.
#[test]
fn page_free_redo_skips_a_target_whose_image_belongs_to_a_later_tenant() {
    use pg_storage::recovery::RedoHandler as _;

    let rel_oid = Oid(50_011);
    let (_tmp, engine, mut index) = setup_large(rel_oid);
    for i in 0..8u64 {
        index.insert(&large_key(i), tid(i)).unwrap();
    }
    for i in 2..6u64 {
        index.delete(&large_key(i), tid(i)).unwrap();
    }
    let chain = leaf_chain(&engine, index.root_page());
    let (target, _, left, right) = *chain
        .iter()
        .find(|(_, count, _, _)| *count == 0)
        .expect("a drained leaf");
    assert_ne!(right, PageId::INVALID);
    let parent_slot = slot_pointing_at(&engine, index.root_page(), target).unwrap();
    let base = index.relation_generation();
    assert!(index.merge_next_empty_leaf(base).unwrap());
    let merge_lsn = engine.wal_writer().current_lsn().0;
    let parent = index.root_page();
    let meta_page = index.meta_page();
    drop(index);

    // A later tenant owns the page from here on.
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    let other = am.create_index(Oid(50_012), ColumnType::Bytea).unwrap();
    let other_meta = other.meta_page();
    assert_eq!(other_meta, target, "the freed page must be reused");
    drop(other);
    let tenant_lsn = {
        let guard = engine.buffer_pool().pin(target).unwrap();
        let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
        pg_storage::page::page_pd_lsn(page).0
    };

    // Rewind the replayed generation to `post`, as it is at the position of
    // the original pair, then replay that pair.
    let (cleanup, free) = merge_pair(rel_oid, base, parent, parent_slot, target, left, right);
    let cleanup_lsn = merge_lsn + 64;
    assert!(
        tenant_lsn > cleanup_lsn + 32,
        "the later tenant's image must be newer than both records"
    );
    let clog = pg_storage::clog::NoOpClogAccessor;
    let mut att = pg_storage::recovery::ActiveXactTable::new();
    let mut dpt = pg_storage::recovery::DirtyPageTable::new();
    let mut splits = pg_storage::recovery::IncompleteSplitTracker::new();
    let mut ctx = hand_built_redo_context(&engine, &clog, &mut att, &mut dpt, &mut splits);
    let mut rewind = pg_storage::wal::record::WalRecord::btree_meta_update(
        rel_oid,
        meta_page,
        parent,
        index_tree_level(&engine, parent) as u16,
        base + 1,
    )
    .unwrap();
    rewind.lsn = pg_storage::types::Lsn(cleanup_lsn + 128);
    pg_am_btree::redo::BTreeMetaUpdateHandler
        .apply(&rewind, &mut ctx)
        .unwrap();
    assert_eq!(
        am.open_index(rel_oid, meta_page, ColumnType::Bytea)
            .unwrap()
            .relation_generation(),
        base + 1
    );
    pg_am_btree::redo::BTreePageCleanupHandler
        .apply(
            &redo_record(
                pg_storage::wal::WalRecordType::BTreePageCleanup,
                cleanup.encode().unwrap(),
                cleanup_lsn,
            ),
            &mut ctx,
        )
        .unwrap();
    pg_am_btree::redo::PageFreeV2Handler
        .apply(
            &redo_record(
                pg_storage::wal::WalRecordType::PageFree,
                free.encode().unwrap(),
                cleanup_lsn + 32,
            ),
            &mut ctx,
        )
        .unwrap();

    // The later tenant's page is untouched and still allocated.
    assert_eq!(freed_count(&engine, target), 0);
    let guard = engine.buffer_pool().pin(target).unwrap();
    let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
    assert_eq!(pg_storage::page::page_pd_lsn(page).0, tenant_lsn);
    assert_eq!(
        pg_am_btree::page::BtreePage::flags(page).unwrap() & pg_am_btree::page::BTREE_FLAG_DELETED,
        0
    );
    drop(guard);
    let other = am
        .open_index(Oid(50_012), other_meta, ColumnType::Bytea)
        .unwrap();
    other.validate().unwrap();
    // The merged relation stays consistent with the replayed generation.
    let recovered = am
        .open_index(rel_oid, meta_page, ColumnType::Bytea)
        .unwrap();
    recovered.validate().unwrap();
    assert_large_keys(&recovered, &[0, 1, 6, 7], &[2, 3, 4, 5]);
}

/// The same rule for the record's parent PageId. An image at least as new as
/// the cleanup record is not this operation's parent — it either already
/// carries the unlink or belongs to a later tenant — and must not be parsed
/// at all. Parsing it first read a later tenant's page as an interior page
/// of the merged tree and failed recovery.
#[test]
fn cleanup_redo_never_parses_a_parent_whose_image_belongs_to_a_later_tenant() {
    use pg_storage::recovery::RedoHandler as _;

    let rel_oid = Oid(50_013);
    let (_tmp, engine, mut index) = setup_large(rel_oid);
    for i in 0..8u64 {
        index.insert(&large_key(i), tid(i)).unwrap();
    }
    for i in 2..4u64 {
        index.delete(&large_key(i), tid(i)).unwrap();
    }
    let chain = leaf_chain(&engine, index.root_page());
    let (target, _, left, right) = *chain
        .iter()
        .find(|(_, count, _, _)| *count == 0)
        .expect("a drained leaf");
    assert_ne!(right, PageId::INVALID);
    let parent = index.root_page();
    let parent_slot = slot_pointing_at(&engine, parent, target).unwrap();
    let base = index.relation_generation();
    index.advance_relation_generation().unwrap();
    let (cleanup, _free) = merge_pair(rel_oid, base, parent, parent_slot, target, left, right);
    drop(index);

    // Only a later tenant's image of the parent PageId is durable: bytes no
    // interior page is made of, stamped past the record.
    let cleanup_lsn = engine.wal_writer().current_lsn().0 + 64;
    let tenant_lsn = cleanup_lsn + 256;
    let tenant_image: Vec<u8> = {
        let mut guard = engine.buffer_pool().pin_mut(parent).unwrap();
        let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
        page.fill(0xFF);
        pg_storage::page::set_page_pd_lsn(page, pg_storage::types::Lsn(tenant_lsn));
        page.to_vec()
    };

    let clog = pg_storage::clog::NoOpClogAccessor;
    let mut att = pg_storage::recovery::ActiveXactTable::new();
    let mut dpt = pg_storage::recovery::DirtyPageTable::new();
    let mut splits = pg_storage::recovery::IncompleteSplitTracker::new();
    let mut ctx = hand_built_redo_context(&engine, &clog, &mut att, &mut dpt, &mut splits);
    pg_am_btree::redo::BTreePageCleanupHandler
        .apply(
            &redo_record(
                pg_storage::wal::WalRecordType::BTreePageCleanup,
                cleanup.encode().unwrap(),
                cleanup_lsn,
            ),
            &mut ctx,
        )
        .unwrap();

    // The later tenant's page was neither judged nor written ...
    {
        let guard = engine.buffer_pool().pin(parent).unwrap();
        let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
        assert_eq!(page.to_vec(), tenant_image);
    }
    // ... and the unlink went ahead from the siblings that do belong to the
    // operation: the leaf is out of the chain and reclaimed exactly once.
    assert_eq!(
        freed_count(&engine, target),
        1,
        "the page must be reclaimed"
    );
    let next_of = |page_id: PageId| {
        let guard = engine.buffer_pool().pin(page_id).unwrap();
        let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
        pg_am_btree::page::BtreePage::next(page).unwrap()
    };
    assert_eq!(next_of(left), right);
}

fn index_tree_level(engine: &StorageEngine, root: PageId) -> u8 {
    let guard = engine.buffer_pool().pin(root).unwrap();
    let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
    pg_am_btree::page::BtreePage::level(page).unwrap()
}

fn medium_key(i: u64) -> Vec<u8> {
    format!("{i:06}{}", "k".repeat(1_494)).into_bytes()
}

/// `(low key prefix, child)` for every internal page left with a single
/// downlink, sorted by low key.
fn single_child_pages(engine: &StorageEngine, index: &BTreeIndex) -> Vec<(String, PageId)> {
    let mut out = Vec::new();
    for page_id in index.relation_pages().unwrap() {
        let guard = engine.buffer_pool().pin(page_id).unwrap();
        let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
        if pg_am_btree::page::BtreePage::level(page).unwrap() == 0
            || pg_am_heap::SlottedPage::slot_count(page) != 1
        {
            continue;
        }
        let (key, child) = pg_am_btree::page::decode_internal_entry(
            pg_am_heap::SlottedPage::tuple(page, 0).unwrap().unwrap(),
        )
        .unwrap();
        out.push((String::from_utf8_lossy(&key[..6]).to_string(), child));
    }
    out.sort();
    out
}

/// Stage D review P0 (follow-up): draining every leaf under an internal page
/// used to leave that page either empty (`Corrupted`) or, with a single child,
/// holding a separator above the drained range. That range then became a
/// routing gap: the write descent treated every probe inside it as a stale
/// separator and inserts failed after exhausting their restart budget. The
/// last empty child also blocked the merges of every empty leaf to its right.
#[test]
fn drained_range_stays_writable_after_whole_internal_pages_drain() {
    let rel_oid = Oid(50_013);
    let tmp = TempDir::new().unwrap();
    let config = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &config).unwrap();
    let am = BTreeAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    );
    // Bulk-built: five 1500-byte entries per leaf and per internal page, so
    // ids 25..100 drain exactly the three internal pages 25..49, 50..74 and
    // 75..99.
    let entries = (0..130u64).map(|i| (medium_key(i), tid(i))).collect();
    let mut index = am.build_index(rel_oid, ColumnType::Bytea, entries).unwrap();
    let meta_page = index.meta_page();
    assert_eq!(index.tree_level(), 3);
    for i in 25..100u64 {
        index.delete(&medium_key(i), tid(i)).unwrap();
    }

    let mut merged = 0usize;
    while index
        .merge_next_empty_leaf(index.relation_generation())
        .unwrap()
    {
        merged += 1;
        index.validate().unwrap();
    }
    assert_eq!(
        merged, 12,
        "every drained leaf merges except one per drained internal page"
    );
    // Each drained internal page keeps exactly one child, and that child now
    // owns the page's whole range: no key interval is without an owner.
    let singles = single_child_pages(&engine, &index);
    for low in ["000025", "000050", "000075"] {
        assert!(
            singles.iter().any(|(key, child)| key == low
                && leaf_chain(&engine, index.root_page())
                    .iter()
                    .any(|(page, ..)| page == child)),
            "drained internal page {low} must keep one child owning its whole range: {singles:?}"
        );
    }
    index.validate().unwrap();
    for i in (0..25u64).chain(100..130) {
        assert_eq!(index.lookup(&medium_key(i)).unwrap(), Some(tid(i)));
    }
    for i in 25..100u64 {
        assert_eq!(index.lookup(&medium_key(i)).unwrap(), None);
    }

    // The drained range takes keys again, on both sides of every boundary.
    let reinserted = [25, 30, 49, 50, 74, 75, 99];
    for i in reinserted {
        index.insert(&medium_key(i), tid(i)).unwrap();
    }
    index.validate().unwrap();
    for i in reinserted {
        assert_eq!(
            index.lookup(&medium_key(i)).unwrap(),
            Some(tid(i)),
            "key {i}"
        );
    }
    assert!(!index
        .merge_next_empty_leaf(index.relation_generation())
        .unwrap());

    // Recovery reproduces the same structure, separator hand-over included.
    drop(index);
    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);
    let (engine, index) = reopen_bytea_index(tmp.path(), rel_oid, meta_page);
    assert_eq!(single_child_pages(&engine, &index), singles);
    index.validate().unwrap();
    for i in (0..25u64).chain(100..130).chain(reinserted) {
        assert_eq!(
            index.lookup(&medium_key(i)).unwrap(),
            Some(tid(i)),
            "key {i}"
        );
    }
}

// ---------------------------------------------------------------------------
// Stage D review regressions: stale `prev` hints
// ---------------------------------------------------------------------------

/// `(key, tid)` entries of a leaf, in page order.
fn leaf_entries(engine: &StorageEngine, page_id: PageId) -> Vec<(i32, Tid)> {
    use pg_am_btree::key::decode_i32;
    let guard = engine.buffer_pool().pin(page_id).unwrap();
    let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
    (0..pg_am_heap::SlottedPage::slot_count(page) as u16)
        .map(|slot| {
            let (k, t) = pg_am_btree::page::decode_leaf_entry(
                pg_am_heap::SlottedPage::tuple(page, slot).unwrap().unwrap(),
            )
            .unwrap();
            (decode_i32(k.try_into().unwrap()), t)
        })
        .collect()
}

fn prev_hint(engine: &StorageEngine, page_id: PageId) -> PageId {
    let guard = engine.buffer_pool().pin(page_id).unwrap();
    pg_am_btree::page::BtreePage::prev(guard.page().try_into().unwrap()).unwrap()
}

fn free_space(engine: &StorageEngine, page_id: PageId) -> usize {
    let guard = engine.buffer_pool().pin(page_id).unwrap();
    let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
    pg_am_heap::SlottedPage::free_space(page)
}

/// Leave `index` with a leaf whose `prev` hint names a page another relation
/// now owns, and nothing else wrong. Returns that leaf.
///
/// Split Prepare writes the twin's `prev` but never the old right sibling's,
/// so after splitting leaf B into (B, B') the old right sibling R keeps
/// `R.prev = B`. Merging B afterwards repairs B'.prev only, so once B's PageId
/// is handed to another relation R's hint names a foreign page.
fn leave_stale_prev_hint(engine: &StorageEngine, index: &mut BTreeIndex) -> PageId {
    for i in 0..1_500i32 {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    let chain = leaf_chain(engine, index.root_page());
    assert!(chain.len() >= 4, "{chain:?}");
    let (split_page, split_first) = (chain[1].0, leaf_entries(engine, chain[1].0)[0].0);
    let old_right = chain[2].0;
    // Split the SECOND leaf, which is not the rightmost, with duplicates of
    // its first key.
    let mut duplicate = 0u64;
    while leaf_chain(engine, index.root_page()).len() == chain.len() {
        index
            .insert(
                &key(split_first),
                Tid {
                    page_id: PageId(50_000 + duplicate),
                    slot_id: 0,
                },
            )
            .unwrap();
        duplicate += 1;
        assert!(duplicate < 2_000, "the second leaf never split");
    }
    assert_eq!(
        prev_hint(engine, old_right),
        split_page,
        "the split leaves the old right sibling's hint stale"
    );
    // Drain and merge the split's LEFT page.
    for (k, t) in leaf_entries(engine, split_page) {
        index.delete(&key(k), t).unwrap();
    }
    assert!(index
        .merge_next_empty_leaf(index.relation_generation())
        .unwrap());
    // Another relation takes the freed page and makes it a heap page.
    {
        let mut guard = engine.buffer_pool().new_page().unwrap();
        assert_eq!(
            guard.page_id(),
            split_page,
            "the merged page must be reused"
        );
        let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
        pg_am_heap::SlottedPage::init_with_special(page, pg_am_heap::HEAP_SPECIAL_SIZE);
        pg_am_heap::SlottedPage::add_tuple(page, b"another relation's heap row").unwrap();
    }
    index.validate().unwrap();
    assert_eq!(
        prev_hint(engine, old_right),
        split_page,
        "the hint names the foreign page"
    );
    old_right
}

/// A `prev` hint is a hint. When it names a page that was merged and reused
/// by another relation, following it used to fail point lookups of the leaf's
/// first key, range scans starting at the leaf, left-edge inserts and the
/// leaf's own merge with `Corrupted` — on a tree `validate` accepts — until
/// the leaf's true left neighbour happened to be merged.
#[test]
fn stale_prev_hint_to_a_reused_page_never_fails_reads_inserts_or_merges() {
    let (_tmp, engine, mut index) = setup();
    let stale = leave_stale_prev_hint(&engine, &mut index);
    let chain = leaf_chain(&engine, index.root_page());
    let position = chain.iter().position(|(page, ..)| *page == stale).unwrap();
    let (true_left, old_right) = (chain[position - 1].0, chain[position + 1].0);
    let total: usize = chain.iter().map(|(_, count, _, _)| count).sum();
    let (first_key, _) = leaf_entries(&engine, stale)[0];
    let in_stale = leaf_entries(&engine, stale).len();

    // Reads.
    assert!(
        index.lookup(&key(first_key)).unwrap().is_some(),
        "the leaf's first key"
    );
    assert!(
        index.lookup(&key(first_key - 1)).unwrap().is_some(),
        "the left neighbour's last key"
    );
    assert_eq!(index.lookup(&key(-1)).unwrap(), None);
    let from_stale = in_stale
        + chain[position + 1..]
            .iter()
            .map(|(_, count, _, _)| count)
            .sum::<usize>();
    assert_eq!(
        index.range_scan(Some(&key(first_key)), None).unwrap().len(),
        from_stale,
        "range scan starting at the leaf"
    );
    assert_eq!(
        index.range_scan(None, Some(&key(first_key))).unwrap().len(),
        total - from_stale,
        "range scan ending at the leaf"
    );
    assert_eq!(index.range_scan(None, None).unwrap().len(), total);

    // Optimistic left-edge insert: a duplicate that sorts before slot 0.
    let smaller = Tid {
        page_id: PageId(1),
        slot_id: 0,
    };
    let needed = pg_am_btree::page::encode_leaf_entry(&key(first_key), tid(0)).len() + 4;
    index.insert(&key(first_key), smaller).unwrap();
    assert_eq!(index.lookup(&key(first_key)).unwrap(), Some(smaller));
    index.delete(&key(first_key), smaller).unwrap();

    // Pessimistic path: fill the leaf, then insert at its left edge again.
    // Without room the placement decision belongs to the latched write
    // descent, which holds the root and cannot locate the neighbour itself.
    let mut filler = 10_000u64;
    while free_space(&engine, stale) >= needed {
        index
            .insert(
                &key(first_key),
                Tid {
                    page_id: PageId(60_000 + filler),
                    slot_id: 0,
                },
            )
            .unwrap();
        filler += 1;
        assert!(filler < 20_000, "leaf never filled up");
    }
    index.insert(&key(first_key), smaller).unwrap();
    index.validate().unwrap();
    assert_eq!(index.lookup(&key(first_key)).unwrap(), Some(smaller));
    index.delete(&key(first_key), smaller).unwrap();
    index.validate().unwrap();

    // Drain the range (the leaf split on the way, so two leaves hold it) and
    // merge: the plan needs the same left neighbour.
    let chain = leaf_chain(&engine, index.root_page());
    let position = chain.iter().position(|(page, ..)| *page == stale).unwrap();
    for (page, ..) in &chain[position..position + 2] {
        for (k, t) in leaf_entries(&engine, *page) {
            index.delete(&key(k), t).unwrap();
        }
    }
    let mut merged = 0usize;
    while index
        .merge_next_empty_leaf(index.relation_generation())
        .unwrap()
    {
        merged += 1;
        index.validate().unwrap();
        assert!(merged <= 2, "only the two drained leaves can merge");
    }
    assert_eq!(merged, 2, "both drained leaves merge");
    let after = leaf_chain(&engine, index.root_page());
    assert!(after.iter().all(|(page, ..)| *page != stale));
    let (_, _, prev, _) = *after.iter().find(|(page, ..)| *page == old_right).unwrap();
    assert_eq!(
        prev, true_left,
        "the merge repairs the right sibling's hint"
    );
    index.validate().unwrap();
    // Everything outside the drained range survives, duplicates included.
    assert_eq!(
        index.range_scan(None, None).unwrap().len(),
        total - in_stale
    );
    assert_eq!(
        index.range_scan(None, Some(&key(first_key))).unwrap().len(),
        total - from_stale
    );
    assert_eq!(
        index
            .range_scan(Some(&key(first_key + 1)), None)
            .unwrap()
            .len(),
        from_stale - in_stale
    );
    assert_eq!(index.lookup(&key(first_key)).unwrap(), None);
}

/// Tids strictly between `lo` and `hi`: on every page from `lo`'s to `hi`'s,
/// slots `offset`, `offset + spacing`, ... They land INSIDE the duplicate run
/// bounded by `lo` and `hi`; a probe sorting between two leaves is placed at
/// the right leaf's slot 0 by the placement protocol instead.
fn interior_tids(lo: Tid, hi: Tid, offset: u64, spacing: u64) -> Vec<Tid> {
    let mut out = Vec::new();
    for page in lo.page_id.0..=hi.page_id.0 {
        let mut slot = offset;
        while slot < u64::from(u16::MAX) {
            let tid = Tid {
                page_id: PageId(page),
                slot_id: slot as u16,
            };
            if lo < tid && tid < hi {
                out.push(tid);
            }
            slot += spacing;
        }
    }
    out
}

/// `(left neighbour, right neighbour)` of a leaf in sibling-chain order.
fn neighbours(
    engine: &StorageEngine,
    index: &BTreeIndex,
    page: PageId,
) -> (PageId, Option<PageId>) {
    let chain = leaf_chain(engine, index.root_page());
    let position = chain.iter().position(|(p, ..)| *p == page).unwrap();
    (
        chain[position - 1].0,
        chain.get(position + 1).map(|entry| entry.0),
    )
}

/// Split the leaf `x` — duplicates of `k` only, with a right neighbour —
/// `splits` more times by filling the gaps between its duplicates, then
/// drain and merge it. Every twin it created and its old right sibling keep
/// naming `x`; the merge repairs only the twin that became its immediate
/// right neighbour. Returns the twins left to right, the repaired one first.
fn split_n_times_then_merge(
    engine: &StorageEngine,
    index: &mut BTreeIndex,
    x: PageId,
    k: i32,
    splits: usize,
) -> Vec<PageId> {
    let entries = |page: PageId| leaf_entries(engine, page);
    let right = neighbours(engine, index, x)
        .1
        .expect("`x` has a right neighbour");
    // Each generation of duplicates is spaced out to leave room for the next.
    for offset in [1u64, 141, 71, 211].into_iter().take(splits) {
        let (lo, hi) = (entries(x).first().unwrap().1, entries(x).last().unwrap().1);
        let mut candidates = interior_tids(lo, hi, offset, 280);
        let right_now = neighbours(engine, index, x).1;
        while neighbours(engine, index, x).1 == right_now {
            let tid = candidates.pop().expect("`x` never split");
            index.insert(&key(k), tid).unwrap();
        }
    }
    let mut twins = Vec::new();
    let mut page = x;
    while let Some(twin) = neighbours(engine, index, page).1 {
        if twin == right {
            break;
        }
        assert_eq!(prev_hint(engine, twin), x);
        twins.push(twin);
        page = twin;
    }
    assert_eq!(twins.len(), splits);

    let left = neighbours(engine, index, x).0;
    for (_, t) in entries(x) {
        index.delete(&key(k), t).unwrap();
    }
    assert!(index
        .merge_next_empty_leaf(index.relation_generation())
        .unwrap());
    assert_eq!(neighbours(engine, index, twins[0]).0, left);
    assert_eq!(
        prev_hint(engine, twins[0]),
        left,
        "the immediate right neighbour is repaired"
    );
    for twin in &twins[1..] {
        assert_eq!(prev_hint(engine, *twin), x, "the other twins are not");
    }
    assert_eq!(prev_hint(engine, right), x, "nor is the old right sibling");
    twins
}

/// Fill `page` with duplicates of `k` between the duplicates it already
/// holds, up to the last entry that fits.
fn fill_leaf(engine: &StorageEngine, index: &mut BTreeIndex, page: PageId, k: i32) {
    let dups: Vec<Tid> = leaf_entries(engine, page)
        .iter()
        .filter(|(key, _)| *key == k)
        .map(|(_, tid)| *tid)
        .collect();
    // Only the duplicated tids bound the range; an original's tid sits on a
    // page far below the duplicates' pages.
    let first = *dups.iter().find(|tid| tid.page_id.0 >= 2_000_000).unwrap();
    let mut candidates = interior_tids(first, dups[dups.len() - 1], 1, 50);
    let needed = pg_am_btree::page::encode_leaf_entry(&key(k), tid(0)).len() + 4;
    let right = neighbours(engine, index, page).1;
    while free_space(engine, page) >= needed {
        let candidate = candidates.pop().expect("`page` never filled up");
        index.insert(&key(k), candidate).unwrap();
    }
    assert_eq!(
        neighbours(engine, index, page).1,
        right,
        "filling a leaf must not split it"
    );
}

/// Another relation takes `pages`: each becomes a heap page, so nothing on
/// them parses as a leaf of this tree.
fn reuse_as_heap_pages(engine: &StorageEngine, pages: &[PageId]) {
    let mut reused = Vec::new();
    for _ in pages {
        let mut guard = engine.buffer_pool().new_page().unwrap();
        reused.push(guard.page_id());
        let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
        pg_am_heap::SlottedPage::init_with_special(page, pg_am_heap::HEAP_SPECIAL_SIZE);
        pg_am_heap::SlottedPage::add_tuple(page, b"another relation's heap row").unwrap();
    }
    reused.sort();
    let mut expected = pages.to_vec();
    expected.sort();
    assert_eq!(reused, expected, "the merged pages must be the ones reused");
}

/// A leaf can carry a `prev` that another relation's page now answers to:
/// merging a leaf repairs only the neighbour it was immediately left of,
/// while the other twins of its splits and their old right sibling keep
/// naming it. The pessimistic write descent cannot resolve such a hint
/// itself (the trusted lookup re-reads the root it latches), so it hands the
/// request up, once per such leaf it walks through. Resolving one leaf per
/// pass and forgetting it let every pass hand up the same leaves again,
/// until the insert failed with `Unsupported`.
///
/// The descent lands on the leaf with the highest PageId among those whose
/// separator is `k` — equal separators are ordered by child PageId — and a
/// merged leaf's PageId is the next one the allocator hands out. So the
/// merged PageIds are taken out of circulation first, and the shape is
/// nested: the repaired twin of the second group is the landing leaf, and
/// left of it lie two stale leaves of the first group.
///
/// ```text
/// [full, t3, t2, t1, r, u2, u1, s]                before the merges
///       ^   .   .   .   ^   .   .                 repaired / name r / name x
/// ```
#[test]
fn pessimistic_insert_walks_through_every_stale_leaf_of_one_descent() {
    let (_tmp, engine, mut index) = setup();
    for i in 0..1_500i32 {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    let k = 1_499;
    // Every duplicate of `k` sorts after the original; `n` orders them.
    let mut n = 0u64;
    let dup = |n: u64| Tid {
        page_id: PageId(2_000_000 + n),
        slot_id: 0,
    };
    let entries = |page: PageId| leaf_entries(&engine, page);
    let all_k = |page: PageId| entries(page).iter().all(|(key, _)| *key == k);

    // Split the tail until a leaf holds duplicates of `k` only ...
    let x = loop {
        index.insert(&key(k), dup(n)).unwrap();
        n += 1;
        let last = leaf_chain(&engine, index.root_page()).last().unwrap().0;
        if all_k(last) {
            break last;
        }
    };
    // ... and once more, so that `x` has a right neighbour `r` naming it.
    let r = loop {
        index.insert(&key(k), dup(n)).unwrap();
        n += 1;
        if let Some(right) = neighbours(&engine, &index, x).1 {
            break right;
        }
    };
    assert!(all_k(r), "everything right of `x` is a duplicate of `k`");

    let first = split_n_times_then_merge(&engine, &mut index, x, k, 3);
    // [m, t3, t2, t1, r]: `t2`, `t1` and `r` name the merged `x`.
    let (t2, t1) = (first[1], first[2]);
    assert_eq!(neighbours(&engine, &index, t1).1, Some(r));
    reuse_as_heap_pages(&engine, &[x]);
    // Give `r` a right neighbour of its own: it is the last leaf now.
    let s = loop {
        index.insert(&key(k), dup(n)).unwrap();
        n += 1;
        if let Some(right) = neighbours(&engine, &index, r).1 {
            break right;
        }
    };
    assert!(all_k(s));
    let second = split_n_times_then_merge(&engine, &mut index, r, k, 2);
    // [m, t3, t2, t1, u2, u1, s]: `u1` and `s` name the merged `r`.
    let (u2, u1) = (second[0], second[1]);
    reuse_as_heap_pages(&engine, &[r]);
    assert_eq!(neighbours(&engine, &index, t1).1, Some(u2));
    assert_eq!(neighbours(&engine, &index, u1).1, Some(s));
    let m = neighbours(&engine, &index, first[0]).0;
    assert!(!all_k(m), "the mixed leaf left of the duplicates");
    assert_eq!(prev_hint(&engine, t2), x);
    assert_eq!(prev_hint(&engine, t1), x);
    assert_eq!(prev_hint(&engine, u1), r);
    assert_eq!(prev_hint(&engine, s), r);
    index.validate().unwrap();
    // The insert below must need the pessimistic descent.
    fill_leaf(&engine, &mut index, m, k);

    // The read descent resolves one leaf per left hop and needs no budget.
    assert!(index.lookup(&key(k)).unwrap().is_some());
    // The write descent lands on `u2` and walks left through `t1` and `t2`
    // — two stale hints in one pass — to place the entry in the full leaf
    // `m`.
    let small = Tid {
        page_id: PageId(1),
        slot_id: 0,
    };
    index.insert(&key(k), small).unwrap();
    index.validate().unwrap();
    let found: Vec<Tid> = index
        .range_scan(Some(&key(k)), Some(&key(k + 1)))
        .unwrap()
        .into_iter()
        .filter(|(_, t)| *t == small)
        .map(|(_, t)| t)
        .collect();
    assert_eq!(found, vec![small]);
}

/// Downlinks are ordered by `(key, child PageId)`, which is not the chain
/// order among equal separators, and a merged leaf's PageId is the next one
/// the allocator hands out. So the leaf physically left of a stale-hinted
/// leaf can lie at the far RIGHT of the chain: taking it as the starting
/// point for the trusted left-neighbour lookup walked off the chain's end
/// and failed a healthy tree with `Corrupted`. The candidate is now judged
/// by key range and the lookup continues with the slots further left.
#[test]
fn left_neighbour_lookup_survives_a_reused_page_id_right_of_the_chain() {
    let (_tmp, engine, mut index) = setup();
    for i in 0..1_500i32 {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    let k = 1_499;
    let mut n = 0u64;
    let dup = |n: u64| Tid {
        page_id: PageId(2_000_000 + n),
        slot_id: 0,
    };
    let entries = |page: PageId| leaf_entries(&engine, page);
    let all_k = |page: PageId| entries(page).iter().all(|(key, _)| *key == k);

    let x = loop {
        index.insert(&key(k), dup(n)).unwrap();
        n += 1;
        let last = leaf_chain(&engine, index.root_page()).last().unwrap().0;
        if all_k(last) {
            break last;
        }
    };
    let r = loop {
        index.insert(&key(k), dup(n)).unwrap();
        n += 1;
        if let Some(right) = neighbours(&engine, &index, x).1 {
            break right;
        }
    };
    let first = split_n_times_then_merge(&engine, &mut index, x, k, 2);
    // `x` stays in circulation: the next split gets its PageId.
    let s = loop {
        index.insert(&key(k), dup(n)).unwrap();
        n += 1;
        if let Some(right) = neighbours(&engine, &index, r).1 {
            break right;
        }
    };
    assert_eq!(s, x, "the new leaf reuses the merged leaf's PageId");
    assert!(all_k(s));
    // [m, t2, t1, r, ...]: `r` names `s` now, a live leaf at the chain's end
    // and, by PageId order, in the root's slot before `r`'s.
    assert_eq!(prev_hint(&engine, r), s);
    // Draining and merging `r` needs its left neighbour `t1`, through a
    // hint that leads to the wrong end of the chain.
    let second = split_n_times_then_merge(&engine, &mut index, r, k, 2);
    reuse_as_heap_pages(&engine, &[r]);
    assert_eq!(neighbours(&engine, &index, first[1]).1, Some(second[0]));
    assert_eq!(neighbours(&engine, &index, second[1]).1, Some(s));
    index.validate().unwrap();

    // Reads and a left-edge insert walk the same chain.
    assert!(index.lookup(&key(k)).unwrap().is_some());
    let small = Tid {
        page_id: PageId(1),
        slot_id: 0,
    };
    index.insert(&key(k), small).unwrap();
    index.validate().unwrap();
    assert!(index
        .range_scan(Some(&key(k)), Some(&key(k + 1)))
        .unwrap()
        .iter()
        .any(|(_, t)| *t == small));
}

/// An EMPTY leaf whose `prev` names a reused PageId is resolved through the
/// downlinks. Its right neighbour can sit in an EARLIER parent slot: among
/// equal separators the slots are ordered by child PageId, and the old right
/// sibling of a split has the lowest PageId of a duplicate run. When that
/// neighbour holds a single entry, it equals the key bound of everything
/// left of the empty leaf — and taking it as the anchor walks to the chain's
/// end without ever reaching the leaf: `Corrupted` on a tree `validate`
/// accepts, out of the GC's own merge plan.
#[test]
fn empty_leaf_with_a_stale_hint_next_to_a_single_entry_leaf_in_an_earlier_slot() {
    let (_tmp, engine, mut index) = setup();
    for i in 0..1_500i32 {
        index.insert(&key(i), tid(i as u64)).unwrap();
    }
    let k = 1_499;
    let mut n = 0u64;
    let dup = |n: u64| Tid {
        page_id: PageId(2_000_000 + n),
        slot_id: 0,
    };
    let entries = |page: PageId| leaf_entries(&engine, page);
    let all_k = |page: PageId| entries(page).iter().all(|(key, _)| *key == k);

    // A leaf `a` holding duplicates of `k` only, with a right neighbour `z`
    // of the same kind.
    let a = loop {
        index.insert(&key(k), dup(n)).unwrap();
        n += 1;
        let last = leaf_chain(&engine, index.root_page()).last().unwrap().0;
        if all_k(last) {
            break last;
        }
    };
    let z = loop {
        index.insert(&key(k), dup(n)).unwrap();
        n += 1;
        if let Some(right) = neighbours(&engine, &index, a).1 {
            break right;
        }
    };
    assert!(all_k(z));
    // [y, x, z]: `x` keeps naming the merged `a`.
    let twins = split_n_times_then_merge(&engine, &mut index, a, k, 2);
    let x = twins[1];
    reuse_as_heap_pages(&engine, &[a]);
    assert_eq!(neighbours(&engine, &index, x).1, Some(z));
    assert_eq!(prev_hint(&engine, x), a);

    // Drain `x`; leave exactly one entry on `z`.
    for (_, t) in entries(x) {
        index.delete(&key(k), t).unwrap();
    }
    for (_, t) in entries(z).into_iter().skip(1) {
        index.delete(&key(k), t).unwrap();
    }
    assert_eq!(entries(x).len(), 0);
    assert_eq!(entries(z).len(), 1);
    assert!(x.0 > z.0, "`z` sits in the parent slot before `x`'s");
    index.validate().unwrap();

    assert!(
        index
            .merge_next_empty_leaf(index.relation_generation())
            .unwrap(),
        "the empty leaf is mergeable"
    );
    assert_eq!(neighbours(&engine, &index, twins[0]).1, Some(z));
    index.validate().unwrap();
}
