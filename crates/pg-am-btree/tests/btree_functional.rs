//! Stage M single-threaded functional tests: ascending/descending/random
//! bulk inserts with multi-level splits, point lookups, range scans,
//! duplicate keys, physical deletes, structural validation, and reopen.

use std::sync::Arc;

use pg_am_btree::key::{decode_i32, encode_i32};
use pg_am_btree::{btree_redo_handlers, BTreeAM, BTreeError, BTreeIndex, BTreeUndoHandler};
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
        if i % 50 == 0 {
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
