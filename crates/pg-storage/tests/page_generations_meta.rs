//! Stage D review regression: page allocation provenance must survive a
//! checkpoint and reopen.
//!
//! `page_generation` is the allocation LSN of a page's current tenant. Before
//! the checkpoint it is rebuilt from `PageAlloc` WAL replay; once those
//! segments are recycled the only source is `meta/page-generations.meta`,
//! written by the checkpoint. Losing it turned every pre-checkpoint page into
//! "no provenance", which made empty-leaf merges refuse those pages forever.

use std::collections::BTreeMap;
use std::sync::Arc;

use pg_storage::buffer_pool::BufferPool;
use pg_storage::config::StorageConfig;
use pg_storage::engine::StorageEngine;
use pg_storage::freelist_meta::{FreelistMeta, PageGenerationsMeta};
use pg_storage::page_allocator::PageAllocator;
use pg_storage::superblock::Superblock;
use pg_storage::types::PageId;
use pg_storage::wal::WalWriter;
use tempfile::TempDir;

fn test_config(dir: &std::path::Path) -> StorageConfig {
    let mut cfg = StorageConfig::new(dir);
    cfg.wal_segment_size = 64 * 1024;
    cfg
}

/// The checkpoint writes its snapshot files before the superblock, so a
/// crash between the two leaves both files naming the newer checkpoint while
/// the superblock still names the older one. Replaying that state needs the
/// WAL from the older checkpoint on to be intact, as it is after a real
/// crash (the newer checkpoint never reached its recycle step), so these
/// tests keep the default segment size.
fn crash_between_snapshots_and_superblock(dir: &std::path::Path, superblock_before: &[u8]) {
    std::fs::write(Superblock::path(dir), superblock_before).unwrap();
}

fn allocate(engine: &StorageEngine, count: usize) -> Vec<(PageId, u64)> {
    (0..count)
        .map(|_| {
            let page = engine.buffer_pool().new_page().unwrap().page_id();
            (page, engine.buffer_pool().page_generation(page).unwrap())
        })
        .collect()
}

/// Every page below `next_page_id`: its allocation generation, or `None`
/// when it is on the freelist.
fn allocator_state(engine: &StorageEngine) -> BTreeMap<PageId, Option<u64>> {
    let allocator = engine.page_allocator().lock();
    let free: Vec<PageId> = allocator.freelist().to_vec();
    (1..allocator.next_page_id().0)
        .map(|id| {
            let page = PageId(id);
            let generation = if free.contains(&page) {
                None
            } else {
                allocator.page_generation(page)
            };
            (page, generation)
        })
        .collect()
}

#[test]
fn page_generations_survive_checkpoint_and_reopen() {
    let tmp = TempDir::new().unwrap();
    let cfg = test_config(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    let mut expected = Vec::new();
    for _ in 0..5 {
        let page = engine.buffer_pool().new_page().unwrap().page_id();
        let generation = engine.buffer_pool().page_generation(page).unwrap();
        assert!(generation > 0);
        expected.push((page, generation));
    }
    let checkpoint = engine.checkpoint().trigger_checkpoint().unwrap();
    let snapshot = PageGenerationsMeta::read(&PageGenerationsMeta::path(tmp.path())).unwrap();
    assert_eq!(snapshot.checkpoint_lsn, checkpoint);
    engine.shutdown();
    drop(engine);

    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    for (page, generation) in &expected {
        assert_eq!(
            engine.buffer_pool().page_generation(*page),
            Some(*generation),
            "page {page} lost its allocation provenance across the checkpoint"
        );
    }
    // Pages that are not allocated carry no provenance.
    let beyond = engine.page_allocator().lock().next_page_id();
    assert_eq!(engine.buffer_pool().page_generation(beyond), None);
    engine.shutdown();
    drop(engine);
}

#[test]
fn generations_of_freed_pages_are_dropped_and_reuse_installs_a_new_tenant() {
    let tmp = TempDir::new().unwrap();
    let cfg = test_config(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    let freed = engine.buffer_pool().new_page().unwrap().page_id();
    let kept = engine.buffer_pool().new_page().unwrap().page_id();
    let freed_generation = engine.buffer_pool().page_generation(freed).unwrap();
    let kept_generation = engine.buffer_pool().page_generation(kept).unwrap();
    engine.checkpoint().trigger_checkpoint().unwrap();
    // Free AFTER the checkpoint: only the WAL replay carries this.
    engine.page_allocator().lock().free_page(freed).unwrap();
    engine.shutdown();
    drop(engine);

    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    assert_eq!(engine.buffer_pool().page_generation(freed), None);
    assert_eq!(
        engine.buffer_pool().page_generation(kept),
        Some(kept_generation)
    );
    let reused = engine.buffer_pool().new_page().unwrap().page_id();
    assert_eq!(reused, freed);
    assert_ne!(
        engine.buffer_pool().page_generation(reused),
        Some(freed_generation),
        "reuse must install the new tenant's allocation LSN"
    );
    engine.shutdown();
    drop(engine);
}

#[test]
fn mismatched_or_missing_generation_snapshot_never_blocks_open() {
    let tmp = TempDir::new().unwrap();
    let cfg = test_config(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    let page = engine.buffer_pool().new_page().unwrap().page_id();
    engine.checkpoint().trigger_checkpoint().unwrap();
    // A snapshot older than the superblock must be ignored: the WAL between
    // the two may already be recycled, so its entries cannot be trusted.
    let stale = PageGenerationsMeta {
        checkpoint_lsn: pg_storage::types::Lsn(1),
        entries: vec![(page, 1)],
    };
    stale.write(&PageGenerationsMeta::path(tmp.path())).unwrap();
    engine.shutdown();
    drop(engine);
    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    assert_eq!(engine.buffer_pool().page_generation(page), None);
    engine.shutdown();
}

/// Direct allocator-level check of the seeding helper: entries for free pages
/// and zero generations are ignored, everything else is restored verbatim.
#[test]
fn seed_allocation_generations_ignores_free_and_zero_entries() {
    let tmp = TempDir::new().unwrap();
    let cfg = test_config(tmp.path());
    let wal = Arc::new(WalWriter::open(tmp.path(), &cfg).unwrap());
    let mut allocator = PageAllocator::open(tmp.path(), &cfg, Arc::clone(&wal)).unwrap();
    allocator.seed_freelist(&[PageId(2)]);
    allocator.seed_allocation_generations(&[
        (PageId(1), 500),
        (PageId(2), 600),
        (PageId(3), 0),
        (PageId(0), 700),
    ]);
    assert_eq!(allocator.page_generation(PageId(1)), Some(500));
    assert_eq!(allocator.page_generation(PageId(2)), None);
    assert_eq!(allocator.page_generation(PageId(3)), None);
    assert_eq!(allocator.page_generation(PageId(0)), None);
    drop(allocator);
}

/// The storage-level handle exposes the same allocator the pool uses, so
/// `BufferPool::page_generation` and the checkpoint snapshot agree.
#[test]
fn buffer_pool_and_allocator_report_the_same_generation() {
    let tmp = TempDir::new().unwrap();
    let cfg = test_config(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    let page = engine.buffer_pool().new_page().unwrap().page_id();
    let direct = engine.page_allocator().lock().page_generation(page);
    assert_eq!(engine.buffer_pool().page_generation(page), direct);
    assert!(direct.is_some());
    let pool: &Arc<BufferPool> = engine.buffer_pool();
    assert_eq!(pool.page_generation(page), direct);
    engine.shutdown();
}

/// A crash between the checkpoint's snapshot files (step 8) and its
/// superblock update (step 9) leaves a page-generations snapshot that names a
/// later checkpoint than the superblock. Demanding an exact match dropped it,
/// and with it the provenance of every page allocated before the older
/// checkpoint — permanently, because their `PageAlloc` records are no longer
/// replayed.
#[test]
fn snapshot_newer_than_the_superblock_still_seeds_generations() {
    let tmp = TempDir::new().unwrap();
    let cfg = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    let before = allocate(&engine, 5);
    let c1 = engine.checkpoint().trigger_checkpoint().unwrap();
    let superblock_at_c1 = std::fs::read(Superblock::path(tmp.path())).unwrap();
    // Work between the two checkpoints, so the second one is a real one.
    let after = allocate(&engine, 3);
    let c2 = engine.checkpoint().trigger_checkpoint().unwrap();
    assert_ne!(c1, c2);
    engine.shutdown();
    drop(engine);
    crash_between_snapshots_and_superblock(tmp.path(), &superblock_at_c1);
    assert_eq!(
        PageGenerationsMeta::read(&PageGenerationsMeta::path(tmp.path()))
            .unwrap()
            .checkpoint_lsn,
        c2
    );

    for round in 0..2 {
        let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
        if round == 0 {
            assert_eq!(engine.superblock().lock().checkpoint_lsn, c1);
        }
        for (page, generation) in before.iter().chain(&after) {
            assert_eq!(
                engine.buffer_pool().page_generation(*page),
                Some(*generation),
                "page {page} lost its allocation provenance (round {round})"
            );
        }
        // A checkpoint on top of the seeded state must not bake a hole in.
        engine.checkpoint().trigger_checkpoint().unwrap();
        engine.shutdown();
    }
}

/// The snapshot files are written one after another. A death between the
/// freelist file and the page-generations file leaves the latter matching
/// the superblock exactly — but the freelist snapshot naming a later
/// checkpoint. Seeding the generations must not depend on the freelist
/// snapshot: the two files are validated on their own.
#[test]
fn matching_generation_snapshot_is_seeded_even_when_the_freelist_snapshot_is_not() {
    let tmp = TempDir::new().unwrap();
    let cfg = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    let before = allocate(&engine, 5);
    let c1 = engine.checkpoint().trigger_checkpoint().unwrap();
    let superblock_at_c1 = std::fs::read(Superblock::path(tmp.path())).unwrap();
    let gens_path = PageGenerationsMeta::path(tmp.path());
    let generations_at_c1 = std::fs::read(&gens_path).unwrap();
    // A free between the checkpoints makes the two files disagree.
    engine
        .page_allocator()
        .lock()
        .free_page(before[4].0)
        .unwrap();
    let after = allocate(&engine, 2);
    let c2 = engine.checkpoint().trigger_checkpoint().unwrap();
    assert_ne!(c1, c2);
    engine.shutdown();
    drop(engine);
    crash_between_snapshots_and_superblock(tmp.path(), &superblock_at_c1);
    std::fs::write(&gens_path, &generations_at_c1).unwrap();
    assert_ne!(
        pg_storage::freelist_meta::FreelistMeta::read(
            &pg_storage::freelist_meta::FreelistMeta::path(tmp.path())
        )
        .unwrap()
        .checkpoint_lsn,
        c1
    );

    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    // `before[4]` was freed and is reused by `after` with a new generation.
    for (page, generation) in before.iter().take(4).chain(&after) {
        assert_eq!(
            engine.buffer_pool().page_generation(*page),
            Some(*generation),
            "page {page} lost its allocation provenance"
        );
    }
    engine.shutdown();
}

/// Accepting a newer snapshot replays the allocator records it already
/// reflects on top of it. Both replayers are idempotent, so the result must
/// be the true allocator state, whatever frees and reallocations happened
/// between the two checkpoints and after the later one.
#[test]
fn replay_over_a_newer_snapshot_converges_to_the_allocator_state() {
    let tmp = TempDir::new().unwrap();
    let cfg = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    let early = allocate(&engine, 6);
    let c1 = engine.checkpoint().trigger_checkpoint().unwrap();
    let superblock_at_c1 = std::fs::read(Superblock::path(tmp.path())).unwrap();
    // Between the checkpoints: frees, reuse of the freed pages, fresh pages.
    for page in [early[1].0, early[3].0] {
        engine.page_allocator().lock().free_page(page).unwrap();
    }
    let reused = allocate(&engine, 2);
    let fresh = allocate(&engine, 2);
    let c2 = engine.checkpoint().trigger_checkpoint().unwrap();
    assert_ne!(c1, c2);
    // After the later checkpoint completed: only the WAL carries these.
    engine
        .page_allocator()
        .lock()
        .free_page(early[0].0)
        .unwrap();
    let last = allocate(&engine, 1);
    let truth = allocator_state(&engine);
    engine.shutdown();
    drop(engine);
    crash_between_snapshots_and_superblock(tmp.path(), &superblock_at_c1);

    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    assert_eq!(allocator_state(&engine), truth);
    for (page, generation) in reused.iter().chain(&fresh).chain(&last) {
        assert_eq!(
            engine.buffer_pool().page_generation(*page),
            Some(*generation)
        );
    }
    // The reused pages carry their new tenant's generation, never the old one.
    assert_ne!(
        engine.buffer_pool().page_generation(reused[0].0),
        Some(early[3].1)
    );
    engine.shutdown();
}

/// The page-generations snapshot is the only source of provenance for pages
/// allocated before a checkpoint. When it cannot be written, the checkpoint
/// must stop before the superblock names a redo point whose WAL it then
/// recycles.
#[test]
fn unwritable_generation_snapshot_stops_the_checkpoint_before_the_superblock() {
    let tmp = TempDir::new().unwrap();
    let cfg = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    let before = allocate(&engine, 5);
    let c1 = engine.checkpoint().trigger_checkpoint().unwrap();
    let after = allocate(&engine, 3);
    // A directory where the atomic write puts its temp file: creating the
    // temp file fails.
    let gens_path = PageGenerationsMeta::path(tmp.path());
    let blocker = pg_storage::io::atomic_temp_path(&gens_path);
    std::fs::create_dir(&blocker).unwrap();
    let result = engine.checkpoint().trigger_checkpoint();
    assert!(
        result.is_err(),
        "a checkpoint that cannot persist page generations must not succeed"
    );
    drop(engine);
    assert_eq!(
        Superblock::read(&Superblock::path(tmp.path()))
            .unwrap()
            .checkpoint_lsn,
        c1,
        "the superblock must still name the last complete checkpoint"
    );
    assert_eq!(
        PageGenerationsMeta::read(&gens_path)
            .unwrap()
            .checkpoint_lsn,
        c1
    );
    // Written first, the page-generations file's failure leaves the freelist
    // snapshot untouched, so it still matches the superblock as well.
    assert_eq!(
        FreelistMeta::read(&FreelistMeta::path(tmp.path()))
            .unwrap()
            .checkpoint_lsn,
        c1
    );
    std::fs::remove_dir(&blocker).unwrap();

    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    for (page, generation) in before.iter().chain(&after) {
        assert_eq!(
            engine.buffer_pool().page_generation(*page),
            Some(*generation),
            "page {page} lost its allocation provenance"
        );
    }
    // With the file writable again the next checkpoint completes.
    let c2 = engine.checkpoint().trigger_checkpoint().unwrap();
    assert_ne!(c1, c2);
    engine.shutdown();
    drop(engine);
    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    assert_eq!(engine.superblock().lock().checkpoint_lsn, c2);
    for (page, generation) in before.iter().chain(&after) {
        assert_eq!(
            engine.buffer_pool().page_generation(*page),
            Some(*generation)
        );
    }
    engine.shutdown();
}

/// The page-generations file is written before the freelist file. A death
/// between the two leaves the former naming the newer checkpoint (accepted,
/// see above) and the latter still matching the superblock. A page freed
/// before the older checkpoint is then carried by the freelist snapshot; it
/// leaked whenever the freelist file had been rewritten first and was then
/// rejected for naming a later checkpoint.
#[test]
fn newer_generation_snapshot_keeps_the_matching_freelist_snapshot() {
    let tmp = TempDir::new().unwrap();
    let cfg = StorageConfig::new(tmp.path());
    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    let early = allocate(&engine, 5);
    // Freed before the first checkpoint: no replayed record carries them.
    // One is reused again before the death, the other stays free.
    let freed_early = early[4].0;
    let stays_free = early[3].0;
    for page in [stays_free, freed_early] {
        engine.page_allocator().lock().free_page(page).unwrap();
    }
    let c1 = engine.checkpoint().trigger_checkpoint().unwrap();
    let superblock_at_c1 = std::fs::read(Superblock::path(tmp.path())).unwrap();
    let freelist_path = FreelistMeta::path(tmp.path());
    let freelist_at_c1 = std::fs::read(&freelist_path).unwrap();
    let after = allocate(&engine, 1);
    assert_eq!(
        after[0].0, freed_early,
        "the last freed page is reused first"
    );
    engine.checkpoint().trigger_checkpoint().unwrap();
    engine.shutdown();
    drop(engine);
    // The process died after the page-generations file was rewritten and
    // before the freelist file was.
    crash_between_snapshots_and_superblock(tmp.path(), &superblock_at_c1);
    std::fs::write(&freelist_path, &freelist_at_c1).unwrap();

    let engine = StorageEngine::open(tmp.path(), &cfg).unwrap();
    assert_eq!(engine.superblock().lock().checkpoint_lsn, c1);
    for (page, generation) in early.iter().take(3).chain(&after) {
        assert_eq!(
            engine.buffer_pool().page_generation(*page),
            Some(*generation),
            "page {page} lost its allocation provenance"
        );
    }
    assert!(
        engine
            .page_allocator()
            .lock()
            .freelist()
            .contains(&stays_free),
        "a free from before the redo point must come from the snapshot"
    );
    engine.shutdown();
}
