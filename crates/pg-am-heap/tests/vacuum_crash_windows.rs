//! M3 Stage C (tech-selection §12.1): crash windows of vacuum's physical
//! half.
//!
//! - **Window ②**: the `HeapCleanup` carrying compaction + chain unlink is
//!   durable, but the `PageFree` for the unlinked page never reached the WAL
//!   before the crash. The unlink and the release are one operation
//!   (`HeapAM::unlink_and_release_page`), so recovery must land on: the
//!   unlinked page OFF the chain AND ON the freelist exactly once, while
//!   chain traversal and heap scans stay consistent.
//!   [`heap_unlink_recovers_in_every_crash_window`] walks every stop of the
//!   operation, with and without a checkpoint in between;
//!   [`heap_unlink_replay_never_frees_a_reused_page`] keeps a later tenant's
//!   page out of the allocator.
//! - **Compact-mid-crash convergence**, multi-page: an online `reclaim`
//!   spanning several pages (compactions plus one unlink+free) vs
//!   crash-recovery replay of the same WAL stream must produce byte-identical
//!   pages — the multi-page extension of Stage B's convergence test.

use std::sync::Arc;

use pg_am_heap::access_method::{
    AccessMethod, DeleteContext, InsertContext, RelationDesc, ScanContext, Vacuumable,
};
use pg_am_heap::tuple::{encode_tuple, ColumnType, Datum, TupleHeader};
use pg_am_heap::{heap_redo_handlers_with_generations, HeapAM, SlottedPage};

use pg_storage::clog::NoOpClogAccessor;
use pg_storage::config::StorageConfig;
use pg_storage::engine::StorageEngine;
use pg_storage::freelist_meta::HeapGenerationsMeta;
use pg_storage::types::{Oid, PageId, Tid, TxnId, PAGE_SIZE};
use pg_storage::wal::reader::WalReader;
use pg_storage::wal::WalRecordType;

use pg_txn::{ClogAccessor, CommitWal, InMemoryClogAccessor, Snapshot, TxnManager};

use tempfile::TempDir;

const COLUMNS: [ColumnType; 2] = [ColumnType::Int4, ColumnType::Text];
const REL_OID: Oid = Oid(16_384);
/// A second relation: to take pages the first one released, or to release
/// its own alongside it.
const OTHER_OID: Oid = Oid(16_385);
const HORIZON: TxnId = TxnId(1000);

fn encode_row(xid: TxnId, id: i32, text_len: usize) -> Vec<u8> {
    let header = TupleHeader::new(
        xid,
        TxnId::INVALID,
        0,
        [0u8; 16],
        Tid {
            page_id: PageId(0),
            slot_id: 0,
        },
        0,
    );
    encode_tuple(
        header,
        &COLUMNS,
        &[
            Some(Datum::Int4(id)),
            Some(Datum::Text(format!("r{id}-{}", "x".repeat(text_len)))),
        ],
    )
    .unwrap()
}

fn relation(rel_oid: Oid, first_page: PageId) -> RelationDesc<'static> {
    RelationDesc {
        rel_oid,
        first_page,
        columns: &COLUMNS,
    }
}

fn rel(first_page: PageId) -> RelationDesc<'static> {
    relation(REL_OID, first_page)
}

fn other(first_page: PageId) -> RelationDesc<'static> {
    relation(OTHER_OID, first_page)
}

struct Fixture {
    engine: StorageEngine,
    heap: HeapAM,
    mgr: TxnManager,
    clog: Arc<InMemoryClogAccessor>,
    first_page: PageId,
}

impl Fixture {
    fn new(tmp: &TempDir) -> Self {
        let config = StorageConfig::new(tmp.path());
        let engine = StorageEngine::open(tmp.path(), &config).unwrap();
        let clog = Arc::new(InMemoryClogAccessor::new());
        let wal: Arc<dyn CommitWal> = Arc::clone(engine.wal_writer()) as Arc<dyn CommitWal>;
        let mgr = TxnManager::new(
            engine.txn_id_clock(),
            wal,
            Arc::clone(&clog) as Arc<dyn ClogAccessor>,
        );
        let mut heap = HeapAM::new(
            Arc::clone(engine.buffer_pool()),
            Arc::clone(engine.wal_writer()),
        );
        heap.set_page_allocator(Arc::clone(engine.page_allocator()));
        let first_page = heap.create_heap(REL_OID).unwrap();
        // As in `pg-engine`: the checkpoint persists the generation map, so
        // generations logged before its redo point survive a reopen.
        engine
            .checkpoint()
            .set_heap_generations_source(heap.generation_state());
        Fixture {
            engine,
            heap,
            mgr,
            clog,
            first_page,
        }
    }

    fn insert(&self, xid: TxnId, id: i32, text_len: usize) -> Tid {
        self.insert_into(REL_OID, self.first_page, xid, id, text_len)
    }

    fn insert_into(
        &self,
        rel_oid: Oid,
        first_page: PageId,
        xid: TxnId,
        id: i32,
        text_len: usize,
    ) -> Tid {
        let mut snap = Snapshot::everything();
        snap.set_current_xid(xid);
        let tuple = encode_row(xid, id, text_len);
        let mut out_tid = Tid {
            page_id: PageId(0),
            slot_id: 0,
        };
        self.heap
            .insert(InsertContext {
                rel: relation(rel_oid, first_page),
                snapshot: &snap,
                tuple: &tuple,
                out_tid: Some(&mut out_tid),
            })
            .unwrap();
        out_tid
    }

    fn delete(&self, xid: TxnId, tid: Tid) {
        let mut snap = Snapshot::everything();
        snap.set_current_xid(xid);
        self.heap
            .delete(DeleteContext {
                rel: rel(self.first_page),
                snapshot: &snap,
                tid,
                clog: self.clog.as_ref(),
            })
            .unwrap();
    }

    fn dead(&self) -> Vec<Tid> {
        self.heap
            .scan_dead_tuples(rel(self.first_page), HORIZON, self.clog.as_ref())
            .unwrap()
    }
}

/// Reopen after a simulated kill -9, replaying the heap + txn WAL (the
/// registered handler set includes `HeapCleanupRedoHandler`; the txn
/// handlers cover the fixture's commit/abort records).
///
/// Relation generations are wired the way `pg-engine` wires them: the
/// checkpoint's `heap-generations.meta` is loaded into the map before the
/// replay, the replayed `GcGenerationUpdate` records merge into the same map
/// (higher wins), and the reopened `HeapAM` reads that map.
fn recover_heap(tmp: &TempDir) -> (StorageEngine, HeapAM) {
    let config = StorageConfig::new(tmp.path());
    let generations = Arc::new(std::sync::Mutex::new(
        std::collections::HashMap::<Oid, u64>::new(),
    ));
    if let Ok(snapshot) = HeapGenerationsMeta::read(&HeapGenerationsMeta::path(tmp.path())) {
        let mut map = generations.lock().unwrap();
        for (rel_oid, generation) in snapshot.entries {
            map.entry(rel_oid)
                .and_modify(|current| *current = (*current).max(generation))
                .or_insert(generation);
        }
    }
    let mut handlers = heap_redo_handlers_with_generations(Arc::clone(&generations));
    handlers.extend(pg_txn::redo::txn_redo_handlers());
    let engine =
        StorageEngine::open_with_redo_handlers(tmp.path(), &config, handlers, Vec::new()).unwrap();
    let heap = HeapAM::new(
        Arc::clone(engine.buffer_pool()),
        Arc::clone(engine.wal_writer()),
    )
    .with_generation_state(generations);
    (engine, heap)
}

/// Post-recovery scan: `NoOpClogAccessor` reads every XID as committed, so a
/// tuple with any `t_xmax` stamp is invisible and the rest are visible —
/// exactly the settled state the committed fixture transactions left behind.
fn visible_ids_in(heap: &HeapAM, rel_oid: Oid, first_page: PageId) -> Vec<i32> {
    let rows = heap
        .scan(ScanContext {
            rel: relation(rel_oid, first_page),
            snapshot: &Snapshot::everything(),
            clog: &NoOpClogAccessor,
        })
        .unwrap();
    let mut ids: Vec<i32> = rows
        .into_iter()
        .map(|(_, values)| match values[0] {
            Some(Datum::Int4(v)) => v,
            ref other => panic!("unexpected id datum: {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids
}

fn visible_ids(heap: &HeapAM, first_page: PageId) -> Vec<i32> {
    visible_ids_in(heap, REL_OID, first_page)
}

/// How often `page_id` is on the allocator's freelist.
fn freelist_entries(engine: &StorageEngine, page_id: PageId) -> usize {
    engine
        .page_allocator()
        .lock()
        .freelist()
        .iter()
        .filter(|page| **page == page_id)
        .count()
}

/// The record types in the data directory's WAL, in order.
fn wal_record_types(tmp: &TempDir) -> Vec<WalRecordType> {
    let config = StorageConfig::new(tmp.path());
    let mut reader = WalReader::open(tmp.path().join("wal"), config.wal_segment_size).unwrap();
    reader
        .records()
        .map(|record| record.unwrap().record_type)
        .collect()
}

/// Where a test stops the heap page unlink.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
    /// Before the relation generation moves on: nothing of the unlink is
    /// logged.
    BeforeGeneration,
    /// Between the two relation generation advances: the generation moved on
    /// once, nothing names the page.
    BetweenGenerations,
    /// Registered, neither WAL record written yet.
    BeforeRecords,
    /// Between the `HeapCleanup` and the `PageFree`.
    BetweenRecords,
    /// Both records durable, neither applied to the pages in memory.
    AfterRecords,
    /// The page is with the allocator, the registration still stands.
    AfterFree,
}

const STOPS: [Stop; 6] = [
    Stop::BeforeGeneration,
    Stop::BetweenGenerations,
    Stop::BeforeRecords,
    Stop::BetweenRecords,
    Stop::AfterRecords,
    Stop::AfterFree,
];

/// Arm one stop of the heap page unlink on this thread.
fn arm(stop: Stop) {
    use pg_am_heap::heap_am::{
        UNLINK_AFTER_FREE_HOOK, UNLINK_AFTER_RECORDS_HOOK, UNLINK_BEFORE_GENERATION_HOOK,
        UNLINK_BEFORE_RECORDS_HOOK, UNLINK_BETWEEN_GENERATIONS_HOOK, UNLINK_BETWEEN_RECORDS_HOOK,
    };
    UNLINK_BEFORE_GENERATION_HOOK.with(|hook| hook.set(stop == Stop::BeforeGeneration));
    UNLINK_BETWEEN_GENERATIONS_HOOK.with(|hook| hook.set(stop == Stop::BetweenGenerations));
    UNLINK_BEFORE_RECORDS_HOOK.with(|hook| hook.set(stop == Stop::BeforeRecords));
    UNLINK_BETWEEN_RECORDS_HOOK.with(|hook| hook.set(stop == Stop::BetweenRecords));
    UNLINK_AFTER_RECORDS_HOOK.with(|hook| hook.set(stop == Stop::AfterRecords));
    UNLINK_AFTER_FREE_HOOK.with(|hook| hook.set(stop == Stop::AfterFree));
}

/// Whether a process lost at `stop` — with a checkpoint in between or not —
/// leaves the page waiting for the next pass: nothing has logged its release.
fn page_left_waiting(stop: Stop, checkpoint: bool) -> bool {
    match stop {
        Stop::BeforeGeneration | Stop::BetweenGenerations => true,
        // Registered but unlogged: only the checkpoint's copy carries it.
        Stop::BeforeRecords => !checkpoint,
        _ => false,
    }
}

/// How far the relation generation has moved on when the process is lost at
/// `stop`: the two advances precede the pair, so every stop from `BeforeRecords`
/// on — and every copy a checkpoint makes of it — carries both.
fn advances_logged_at(stop: Stop) -> u64 {
    match stop {
        Stop::BeforeGeneration => 0,
        Stop::BetweenGenerations => 1,
        _ => 2,
    }
}

/// Pages A(0,1) → B(2,3) → C(4,5), every row of B deleted and committed:
/// reclaim has exactly one page to splice out, B, relinking A to C.
struct ThreePages {
    first_page: PageId,
    page_a: PageId,
    page_b: PageId,
    page_c: PageId,
    /// The relation's generation before the unlink. The unlink moves it on
    /// twice — once for the splice, once for the release.
    base_generation: u64,
}

fn three_pages_with_the_middle_dead(fx: &Fixture) -> ThreePages {
    let xa = fx.mgr.begin_txn();
    let mut tids = Vec::new();
    for i in 0..6 {
        tids.push(fx.insert(xa, i, 3500));
    }
    fx.mgr.commit_txn(xa).unwrap();
    let page_a = tids[0].page_id;
    let page_b = tids[2].page_id;
    let page_c = tids[4].page_id;
    assert_eq!(tids[1].page_id, page_a);
    assert_eq!(tids[3].page_id, page_b);
    assert_eq!(tids[5].page_id, page_c);

    let xd = fx.mgr.begin_txn();
    for &tid in &tids[2..4] {
        fx.delete(xd, tid);
    }
    fx.mgr.commit_txn(xd).unwrap();
    ThreePages {
        first_page: fx.first_page,
        page_a,
        page_b,
        page_c,
        base_generation: fx.heap.relation_generation(REL_OID),
    }
}

/// Run the reclaim that splices `page_b` out, stopped at `stop`. The stop
/// models a process loss: the operation reports an error, and a registration
/// it had taken stays up for a checkpoint.
fn reclaim_stopped_at(fx: &Fixture, stop: Stop) {
    arm(stop);
    let error = fx.heap.reclaim(rel(fx.first_page), &fx.dead()).unwrap_err();
    assert!(error.to_string().contains("injected crash"), "{error}");
}

/// The page is out of its chain and with the allocator exactly once, and
/// every other row is still readable.
fn assert_page_released(engine: &StorageEngine, heap: &HeapAM, pages: &ThreePages, label: &str) {
    assert_eq!(
        heap.relation_pages(&rel(pages.first_page)).unwrap(),
        vec![pages.page_a, pages.page_c],
        "{label}: the chain skips the unlinked page"
    );
    let guard = engine.buffer_pool().pin(pages.page_a).unwrap();
    let page: &[u8; PAGE_SIZE] = guard.page().try_into().unwrap();
    assert_eq!(
        SlottedPage::next_page(page).unwrap(),
        Some(pages.page_c),
        "{label}: the predecessor is relinked past it"
    );
    drop(guard);
    assert_eq!(
        freelist_entries(engine, pages.page_b),
        1,
        "{label}: the unlinked page is with the allocator exactly once"
    );
    assert_eq!(
        visible_ids(heap, pages.first_page),
        vec![0, 1, 4, 5],
        "{label}"
    );
    assert!(heap
        .scan_dead_tuples(rel(pages.first_page), HORIZON, &NoOpClogAccessor)
        .unwrap()
        .is_empty());
}

fn assert_generation(heap: &HeapAM, expected: u64, label: &str) {
    assert_eq!(
        heap.relation_generation(REL_OID),
        expected,
        "{label}: the relation generation recovered"
    );
}

/// Crash window ② (§12.1): `HeapCleanup` (compaction + unlink of the empty
/// tail page) is flushed; the crash hits before `free_page` runs — no
/// `PageFree` exists. Recovery contract, precisely: the page is OFF the chain
/// (the unlink replayed) AND ON the freelist exactly once (the `HeapCleanup`
/// redo returns the page it unlinks) — nothing is left to leak — and both
/// chain traversal and heap scans are consistent with that. The generation
/// the release owes is in the WAL ahead of the `HeapCleanup`, so the torn
/// tail carries it too.
#[test]
fn crash_between_unlink_and_free_releases_the_page_once() {
    let tmp = TempDir::new().unwrap();

    let (first_page, page_b, base_generation) = {
        let fx = Fixture::new(&tmp);
        let xa = fx.mgr.begin_txn();
        let t0 = fx.insert(xa, 0, 3500);
        let t1 = fx.insert(xa, 1, 3500);
        let t2 = fx.insert(xa, 2, 3500);
        let t3 = fx.insert(xa, 3, 3500);
        fx.mgr.commit_txn(xa).unwrap();
        let page_a = t0.page_id;
        let page_b = t2.page_id;
        assert_eq!(t1.page_id, page_a);
        assert_eq!(t3.page_id, page_b);
        assert_ne!(page_a, page_b);

        // Page B entirely dead.
        let xd = fx.mgr.begin_txn();
        fx.delete(xd, t2);
        fx.delete(xd, t3);
        fx.mgr.commit_txn(xd).unwrap();

        // Drive reclaim's unlink half, stopping between its two records:
        // compact + unlink under one HeapCleanup record (B is the tail:
        // prev = A, relink target = None), no PageFree.
        let kills: Vec<u16> = fx
            .dead()
            .iter()
            .filter(|t| t.page_id == page_b)
            .map(|t| t.slot_id)
            .collect();
        assert_eq!(kills, vec![0, 1]);
        // The relation's generation before the unlink: recovery must land on
        // two past it, the splice's advance and the release's.
        let base_generation = fx.heap.relation_generation(REL_OID);
        arm(Stop::BetweenRecords);
        let error = fx
            .heap
            .compact_page(page_b, &kills, page_a, PageId::INVALID)
            .unwrap_err();
        assert!(error.to_string().contains("injected crash"), "{error}");
        fx.engine.wal_writer().flush().unwrap();
        let types = wal_record_types(&tmp);
        assert_eq!(
            types.last(),
            Some(&WalRecordType::HeapCleanup),
            "the WAL ends with the HeapCleanup: no PageFree was written"
        );
        assert_eq!(
            types
                .iter()
                .filter(|kind| **kind == WalRecordType::PageFree)
                .count(),
            0
        );
        fx.engine.release_data_dir_lock_for_test();
        std::mem::forget(fx.engine); // kill -9: PageFree never written
        (fx.first_page, page_b, base_generation)
    };

    let (engine, heap) = recover_heap(&tmp);
    assert_generation(&heap, base_generation + 2, "crash window ②");

    // Off-chain: seeding from the head walks the relinked chain and never
    // reaches page B; the predecessor's next pointer is cleared.
    assert_eq!(
        heap.relation_pages(&rel(first_page)).unwrap(),
        vec![first_page]
    );
    {
        let guard = engine.buffer_pool().pin(first_page).unwrap();
        let page: &[u8; PAGE_SIZE] = guard.page().try_into().unwrap();
        assert_eq!(
            SlottedPage::next_page(page).unwrap(),
            None,
            "the unlink replayed: the chain terminates at the head"
        );
    }

    // Back with the allocator exactly once: although no PageFree was ever
    // written, the record that took the page out of its chain returned it.
    assert_eq!(
        freelist_entries(&engine, page_b),
        1,
        "the unlinked page must be on the freelist"
    );

    // Heap scan consistency: the live rows survive, the dead page's rows are
    // gone, and no dangling content is reachable.
    assert_eq!(visible_ids(&heap, first_page), vec![0, 1]);

    // The dead scan agrees: nothing left to collect on the surviving chain.
    let dead = heap
        .scan_dead_tuples(rel(first_page), HORIZON, &NoOpClogAccessor)
        .unwrap();
    assert!(dead.is_empty());

    // The page is usable again, and handed out only once.
    assert_eq!(
        heap.create_heap(OTHER_OID).unwrap(),
        page_b,
        "the released page is back on the freelist"
    );
    assert_eq!(freelist_entries(&engine, page_b), 0);
    engine.shutdown();
}

/// What recovery lands on when nothing records the unlink at all: the page
/// is still in its chain and still allocated — nothing is released, and
/// nothing is lost.
/// What recovery lands on when nothing has logged the release: the page is
/// still in its chain and still allocated — nothing is released, and nothing
/// is lost — and the relation sits on exactly the generation the stop left.
fn assert_untouched(
    engine: &StorageEngine,
    heap: &HeapAM,
    pages: &ThreePages,
    generation: u64,
    label: &str,
) {
    assert_eq!(
        heap.relation_pages(&rel(pages.first_page)).unwrap(),
        vec![pages.page_a, pages.page_b, pages.page_c],
        "{label}: the page is still in its chain"
    );
    assert_eq!(
        freelist_entries(engine, pages.page_b),
        0,
        "{label}: nothing was released"
    );
    assert_eq!(
        visible_ids(heap, pages.first_page),
        vec![0, 1, 4, 5],
        "{label}"
    );
    assert_generation(heap, generation, label);
}

/// Every stop of the heap page unlink, each with and without a checkpoint
/// between the stop and the process loss.
///
/// Two things must hold in each of the twelve windows. A page that is
/// released — by its own records, by a torn tail after the `HeapCleanup`
/// alone, or by the copy a checkpoint makes of a registered pair — comes back
/// with the allocator exactly once AND on the generation its release owes:
/// both advances are logged ahead of the pair, so no window releases a page
/// under its old generation. A page nothing has released is still in its
/// chain and still allocated, and the relation on whatever the stop advanced
/// — nothing, once, or twice: an advance whose release never landed only
/// moves the relation on. The next pass then does the work as if nothing had
/// happened, and a second reopen replays the same WAL, or the checkpoint's
/// copy of the pair, and finds nothing left to do.
#[test]
fn heap_unlink_recovers_in_every_crash_window() {
    for stop in STOPS {
        for checkpoint in [false, true] {
            let tmp = TempDir::new().unwrap();
            let label = format!("stop={stop:?} checkpoint={checkpoint}");
            let waiting = page_left_waiting(stop, checkpoint);
            let pages = {
                let fx = Fixture::new(&tmp);
                let pages = three_pages_with_the_middle_dead(&fx);
                reclaim_stopped_at(&fx, stop);
                if checkpoint {
                    fx.engine.trigger_checkpoint().unwrap();
                }
                fx.engine.release_data_dir_lock_for_test();
                std::mem::forget(fx.engine); // kill -9
                pages
            };
            // A waiting page sits on whatever the stop advanced; a released
            // page always on the generation its release owes. The next pass
            // adds its own two.
            let generation =
                pages.base_generation + if waiting { advances_logged_at(stop) } else { 2 };
            let after_next_pass = generation + if waiting { 2 } else { 0 };

            let (engine, mut heap) = recover_heap(&tmp);
            if waiting {
                assert_untouched(&engine, &heap, &pages, generation, &label);
                // The next pass does the work as if nothing had happened.
                heap.set_page_allocator(Arc::clone(engine.page_allocator()));
                let dead = heap
                    .scan_dead_tuples(rel(pages.first_page), HORIZON, &NoOpClogAccessor)
                    .unwrap();
                let stats = heap
                    .reclaim_with_stats(rel(pages.first_page), &dead)
                    .unwrap();
                assert_eq!(stats.freed_pages, 1, "{label}");
            }
            assert_page_released(&engine, &heap, &pages, &label);
            assert_generation(&heap, after_next_pass, &label);
            engine.shutdown();
            drop(engine);

            let (engine, heap) = recover_heap(&tmp);
            assert_page_released(&engine, &heap, &pages, &label);
            assert_generation(&heap, after_next_pass, &label);
            assert_eq!(
                heap.create_heap(OTHER_OID).unwrap(),
                pages.page_b,
                "{label}: the released page is handed out"
            );
            assert_eq!(freelist_entries(&engine, pages.page_b), 0, "{label}");
            engine.shutdown();
        }
    }
}

/// How many `GcGenerationUpdate` records the WAL holds, after everything
/// appended so far is flushed.
fn generation_records(tmp: &TempDir) -> usize {
    wal_record_types(tmp)
        .iter()
        .filter(|kind| **kind == WalRecordType::GcGenerationUpdate)
        .count()
}

/// The WAL names no page release: neither record of a pair is in it.
fn assert_no_unlink_logged(tmp: &TempDir, label: &str) {
    let types = wal_record_types(tmp);
    assert!(
        !types.contains(&WalRecordType::HeapCleanup) && !types.contains(&WalRecordType::PageFree),
        "{label}: the WAL names a page release: {types:?}"
    );
}

/// A relation whose generation cannot move on cannot have a page unlinked.
/// The generation the release owes is logged first, so a refused advance
/// stops the unlink before anything names the page: nothing is half done, in
/// memory, in the WAL, or after a process loss.
#[test]
fn a_generation_that_cannot_be_published_leaves_the_page_untouched() {
    let tmp = TempDir::new().unwrap();
    let label = "generation at its maximum";
    let pages = {
        let fx = Fixture::new(&tmp);
        let pages = three_pages_with_the_middle_dead(&fx);
        fx.heap
            .generation_state()
            .lock()
            .unwrap()
            .insert(REL_OID, u64::MAX);
        let error = fx
            .heap
            .reclaim_with_stats(rel(fx.first_page), &fx.dead())
            .unwrap_err();
        assert!(
            error.to_string().contains("relation generation overflow"),
            "{error}"
        );
        assert_untouched(&fx.engine, &fx.heap, &pages, u64::MAX, label);
        fx.engine.wal_writer().flush().unwrap();
        assert_no_unlink_logged(&tmp, label);
        fx.engine.trigger_checkpoint().unwrap();
        fx.engine.release_data_dir_lock_for_test();
        std::mem::forget(fx.engine); // kill -9
        pages
    };

    let (engine, heap) = recover_heap(&tmp);
    assert_untouched(&engine, &heap, &pages, u64::MAX, label);
    engine.shutdown();
}

/// The first advance lands and the second is refused. The page must then be
/// exactly where an unlink that never started leaves it — in its chain, the
/// allocator unaware of it — in memory, in the WAL and after a process loss.
/// A page is only ever released together with the generation its release
/// owes, so there is nothing for recovery to make up: logging the pair first
/// and advancing afterwards released this page for good, owing a generation
/// it could never publish.
#[test]
fn a_second_generation_advance_that_fails_leaves_nothing_half_done() {
    let tmp = TempDir::new().unwrap();
    let label = "second advance refused";
    let pages = {
        let fx = Fixture::new(&tmp);
        let pages = three_pages_with_the_middle_dead(&fx);
        fx.engine.wal_writer().flush().unwrap();
        let logged = generation_records(&tmp);
        fx.heap
            .generation_state()
            .lock()
            .unwrap()
            .insert(REL_OID, u64::MAX - 1);
        let error = fx
            .heap
            .reclaim_with_stats(rel(fx.first_page), &fx.dead())
            .unwrap_err();
        assert!(
            error.to_string().contains("relation generation overflow"),
            "{error}"
        );
        assert_untouched(&fx.engine, &fx.heap, &pages, u64::MAX, label);
        fx.engine.wal_writer().flush().unwrap();
        assert_no_unlink_logged(&tmp, label);
        assert_eq!(
            generation_records(&tmp),
            logged + 1,
            "{label}: the first advance is logged, the second refused"
        );
        fx.engine.trigger_checkpoint().unwrap();
        fx.engine.release_data_dir_lock_for_test();
        std::mem::forget(fx.engine); // kill -9
        pages
    };

    let (engine, heap) = recover_heap(&tmp);
    assert_untouched(&engine, &heap, &pages, u64::MAX, label);
    engine.shutdown();
}

/// What recovery lands on when the released page was taken by another
/// relation before the loss: the first relation as after any unlink, and the
/// page with its new owner — not back with the allocator.
fn assert_recovered_unlink_with_page_reused(
    engine: &StorageEngine,
    heap: &HeapAM,
    pages: &ThreePages,
    other_first: PageId,
    label: &str,
) {
    assert_eq!(
        heap.relation_pages(&rel(pages.first_page)).unwrap(),
        vec![pages.page_a, pages.page_c],
        "{label}: the chain skips the unlinked page"
    );
    let guard = engine.buffer_pool().pin(pages.page_a).unwrap();
    let page: &[u8; PAGE_SIZE] = guard.page().try_into().unwrap();
    assert_eq!(
        SlottedPage::next_page(page).unwrap(),
        Some(pages.page_c),
        "{label}"
    );
    drop(guard);
    assert_eq!(
        visible_ids(heap, pages.first_page),
        vec![0, 1, 4, 5],
        "{label}"
    );
    assert_eq!(
        freelist_entries(engine, pages.page_b),
        0,
        "{label}: the reused page belongs to its new relation"
    );
    assert_eq!(
        heap.relation_pages(&other(other_first)).unwrap(),
        vec![other_first],
        "{label}"
    );
    assert_eq!(
        visible_ids_in(heap, OTHER_OID, other_first),
        vec![7],
        "{label}: the later relation's row survives the replay"
    );
}

/// A pair that a checkpoint copied for an unlink that then completed, or a
/// record replayed after its page was handed to a later relation, must not
/// take that page back: the replay leaves a reused page with its new owner.
#[test]
fn heap_unlink_replay_never_frees_a_reused_page() {
    for checkpoint in [false, true] {
        let tmp = TempDir::new().unwrap();
        let label = format!("checkpoint={checkpoint}");
        let (pages, other_first) = {
            let fx = Fixture::new(&tmp);
            let pages = three_pages_with_the_middle_dead(&fx);
            reclaim_stopped_at(&fx, Stop::AfterFree);
            // Finish what the stopped operation still owed, then reuse its
            // page as another relation's first page before the original WAL
            // is replayed.
            fx.heap.advance_relation_generation(REL_OID).unwrap();
            if checkpoint {
                fx.engine.trigger_checkpoint().unwrap();
            }
            let other_first = fx.heap.create_heap(OTHER_OID).unwrap();
            assert_eq!(other_first, pages.page_b, "the freed page is reused");
            let xo = fx.mgr.begin_txn();
            fx.insert_into(OTHER_OID, other_first, xo, 7, 100);
            fx.mgr.commit_txn(xo).unwrap();
            fx.engine.release_data_dir_lock_for_test();
            std::mem::forget(fx.engine); // kill -9
            (pages, other_first)
        };

        let (engine, heap) = recover_heap(&tmp);
        assert_recovered_unlink_with_page_reused(&engine, &heap, &pages, other_first, &label);
        engine.shutdown();
        drop(engine);

        let (engine, heap) = recover_heap(&tmp);
        assert_recovered_unlink_with_page_reused(&engine, &heap, &pages, other_first, &label);
        engine.shutdown();
    }
}

/// The unlink logs its `PageFree` itself and hands the page over later, so
/// the checks `free_page` used to make run first: a page that is already
/// free, or was never allocated, is refused before anything reaches the WAL.
#[test]
fn unlink_of_a_page_the_allocator_cannot_release_is_refused_before_logging() {
    let tmp = TempDir::new().unwrap();
    let fx = Fixture::new(&tmp);
    let pages = three_pages_with_the_middle_dead(&fx);
    fx.heap.reclaim(rel(fx.first_page), &fx.dead()).unwrap();
    assert_eq!(freelist_entries(&fx.engine, pages.page_b), 1);
    let never_allocated = {
        let allocator = fx.engine.page_allocator().lock();
        allocator.next_page_id()
    };
    let lsn_before = fx.engine.wal_writer().current_lsn();

    for page in [pages.page_b, never_allocated, PageId::INVALID] {
        let error = fx
            .heap
            .unlink_and_release_page(REL_OID, page, &[], pages.page_a, pages.page_c)
            .expect_err("the allocator cannot release this page");
        assert!(
            matches!(error, pg_am_heap::HeapError::Storage(_)),
            "{error}"
        );
    }
    assert_eq!(
        fx.engine.wal_writer().current_lsn(),
        lsn_before,
        "nothing was logged"
    );
    assert_eq!(freelist_entries(&fx.engine, pages.page_b), 1);
    assert_eq!(
        fx.heap.relation_pages(&rel(fx.first_page)).unwrap(),
        vec![pages.page_a, pages.page_c]
    );
}

/// An unlink hands its page over and unregisters under the
/// `page_allocator` lock; a checkpoint snapshots the freelist and copies the
/// registered pairs under the same lock. Whatever the interleaving, every
/// page must end up exactly once — in a chain or on the freelist — before
/// the loss and after recovery from whichever checkpoint was last to finish.
#[test]
fn concurrent_heap_unlinks_and_checkpoints_keep_every_page_accounted_for() {
    use std::sync::atomic::{AtomicBool, Ordering};

    const RELATIONS: [Oid; 2] = [REL_OID, OTHER_OID];
    /// Pages per relation, two rows each.
    const PAGES: usize = 40;
    let tmp = TempDir::new().unwrap();
    let fx = Fixture::new(&tmp);
    let other_first = fx.heap.create_heap(OTHER_OID).unwrap();
    let first_pages = [fx.first_page, other_first];
    let xa = fx.mgr.begin_txn();
    let mut tids: Vec<(usize, Tid)> = Vec::new();
    for (which, rel_oid) in RELATIONS.iter().enumerate() {
        for page in 0..PAGES {
            for row in 0..2 {
                tids.push((
                    which,
                    fx.insert_into(
                        *rel_oid,
                        first_pages[which],
                        xa,
                        page as i32 * 2 + row,
                        3500,
                    ),
                ));
            }
        }
    }
    fx.mgr.commit_txn(xa).unwrap();
    // Every row off the first page of each relation: every other page is
    // emptied.
    let emptied = PAGES - 1;
    let xd = fx.mgr.begin_txn();
    for (which, tid) in &tids {
        if tid.page_id != first_pages[*which] {
            fx.delete(xd, *tid);
        }
    }
    fx.mgr.commit_txn(xd).unwrap();

    // Every page the allocator ever handed out belongs to one of the two
    // chains, so the two chains and the freelist must account for all of
    // them at any time.
    let allocated = {
        let allocator = fx.engine.page_allocator().lock();
        (1..allocator.next_page_id().0)
            .map(PageId)
            .collect::<Vec<PageId>>()
    };
    assert_eq!(allocated.len(), 2 * PAGES, "{allocated:?}");

    fn live_pages(heap: &HeapAM, first_pages: &[PageId; 2]) -> Vec<PageId> {
        let mut pages = Vec::new();
        for (rel_oid, first_page) in RELATIONS.iter().zip(first_pages) {
            pages.extend(
                heap.relation_pages(&relation(*rel_oid, *first_page))
                    .unwrap(),
            );
        }
        pages.sort_unstable();
        pages
    }

    fn assert_accounted_for(
        engine: &StorageEngine,
        heap: &HeapAM,
        first_pages: &[PageId; 2],
        allocated: &[PageId],
        label: &str,
    ) {
        let live = live_pages(heap, first_pages);
        let mut free = engine.page_allocator().lock().freelist().to_vec();
        free.sort_unstable();
        assert!(
            free.windows(2).all(|pair| pair[0] != pair[1]),
            "{label}: a page is on the freelist twice: {free:?}"
        );
        assert!(
            live.windows(2).all(|pair| pair[0] != pair[1]),
            "{label}: a page is live twice"
        );
        assert!(
            live.iter().all(|page| !free.contains(page)),
            "{label}: a page is both live and free"
        );
        let mut accounted: Vec<PageId> = live.iter().copied().chain(free).collect();
        accounted.sort_unstable();
        assert_eq!(accounted, allocated, "{label}: a page was lost");
        for (rel_oid, first_page) in RELATIONS.iter().zip(first_pages) {
            assert_eq!(
                visible_ids_in(heap, *rel_oid, *first_page).len(),
                2,
                "{label}: the surviving rows of {rel_oid}"
            );
        }
    }
    assert_accounted_for(
        &fx.engine,
        &fx.heap,
        &first_pages,
        &allocated,
        "before reclaim",
    );

    let clog = Arc::clone(&fx.clog);
    let done = AtomicBool::new(false);
    let unlinked = std::thread::scope(|scope| {
        {
            let engine = &fx.engine;
            let done = &done;
            scope.spawn(move || {
                while !done.load(Ordering::Relaxed) {
                    engine.trigger_checkpoint().unwrap();
                }
            });
        }
        let mut unlinked = Vec::new();
        for (rel_oid, first_page) in RELATIONS.iter().zip(first_pages) {
            let (heap, clog) = (&fx.heap, &clog);
            unlinked.push(scope.spawn(move || {
                let rel = relation(*rel_oid, first_page);
                let dead = heap.scan_dead_tuples(rel, HORIZON, clog.as_ref()).unwrap();
                assert_eq!(dead.len(), emptied * 2, "{rel_oid}");
                let stats = heap.reclaim_with_stats(rel, &dead).unwrap();
                assert_eq!(stats.freed_pages, emptied, "{rel_oid}");
                stats.freed_pages
            }));
        }
        done.store(true, Ordering::Relaxed);
        unlinked
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .sum::<usize>()
    });
    assert_eq!(unlinked, 2 * emptied);
    assert_accounted_for(
        &fx.engine,
        &fx.heap,
        &first_pages,
        &allocated,
        "after reclaim",
    );

    // Lost without a further checkpoint: recovery starts from whichever
    // racing checkpoint was last to complete.
    fx.engine.release_data_dir_lock_for_test();
    std::mem::forget(fx.engine);

    let (engine, heap) = recover_heap(&tmp);
    assert_accounted_for(&engine, &heap, &first_pages, &allocated, "after recovery");
    assert_eq!(live_pages(&heap, &first_pages), first_pages);
    engine.shutdown();
}

/// Compact-mid-crash convergence, multi-page: an online `reclaim` that
/// compacts two pages and unlinks+frees a third, crashed right after the WAL
/// flush, must be replayed by recovery to BYTE-IDENTICAL pages (the Stage B
/// single-page convergence guarantee extended across a whole vacuum pass).
#[test]
fn reclaim_mid_crash_redo_converges_multi_page() {
    let tmp = TempDir::new().unwrap();

    let (first_page, page_a, page_b, page_c, image_a, image_c) = {
        let fx = Fixture::new(&tmp);
        // Two ~3.5 KiB rows per page: A(0,1) B(2,3) C(4,5).
        let xa = fx.mgr.begin_txn();
        let mut tids = Vec::new();
        for i in 0..6 {
            tids.push(fx.insert(xa, i, 3500));
        }
        fx.mgr.commit_txn(xa).unwrap();
        let page_a = tids[0].page_id;
        let page_b = tids[2].page_id;
        let page_c = tids[4].page_id;
        assert_eq!(tids[1].page_id, page_a);
        assert_eq!(tids[3].page_id, page_b);
        assert_eq!(tids[5].page_id, page_c);

        // Kill row 0 (page A keeps row 1), ALL of page B, row 4 (page C
        // keeps row 5): reclaim will compact A and C in place and
        // unlink+free B (A's next pointer is relinked straight to C).
        let xd = fx.mgr.begin_txn();
        for &t in &[tids[0], tids[2], tids[3], tids[4]] {
            fx.delete(xd, t);
        }
        fx.mgr.commit_txn(xd).unwrap();

        fx.heap.reclaim(rel(fx.first_page), &fx.dead()).unwrap();
        assert_eq!(
            fx.heap.relation_pages(&rel(fx.first_page)).unwrap(),
            vec![page_a, page_c]
        );

        // Capture the surviving pages' post-reclaim bytes.
        let image_a = {
            let guard = fx.engine.buffer_pool().pin(page_a).unwrap();
            let page: &[u8; PAGE_SIZE] = guard.page().try_into().unwrap();
            *page
        };
        let image_c = {
            let guard = fx.engine.buffer_pool().pin(page_c).unwrap();
            let page: &[u8; PAGE_SIZE] = guard.page().try_into().unwrap();
            *page
        };

        fx.engine.wal_writer().flush().unwrap();
        fx.engine.release_data_dir_lock_for_test();
        std::mem::forget(fx.engine); // kill -9 mid-vacuum
        (fx.first_page, page_a, page_b, page_c, image_a, image_c)
    };

    let (engine, heap) = recover_heap(&tmp);

    // Byte-for-byte convergence on both surviving pages — including page A's
    // relinked next pointer (replayed from B's HeapCleanup unlink branch).
    {
        let guard = engine.buffer_pool().pin(page_a).unwrap();
        let page: &[u8; PAGE_SIZE] = guard.page().try_into().unwrap();
        assert_eq!(page, &image_a, "page A must replay byte-identically");
        assert_eq!(SlottedPage::next_page(page).unwrap(), Some(page_c));
    }
    {
        let guard = engine.buffer_pool().pin(page_c).unwrap();
        let page: &[u8; PAGE_SIZE] = guard.page().try_into().unwrap();
        assert_eq!(page, &image_c, "page C must replay byte-identically");
    }

    // Chain and heap scan are consistent with the online end state.
    assert_eq!(
        heap.relation_pages(&rel(first_page)).unwrap(),
        vec![page_a, page_c]
    );
    assert_eq!(visible_ids(&heap, first_page), vec![1, 5]);

    // Page B's PageFree WAS durable here (it preceded the flush), so the
    // rebuilt freelist hands it back out.
    let reused = heap.create_heap(Oid(16_385)).unwrap();
    assert_eq!(reused, page_b, "the freed page is back on the freelist");
    engine.shutdown();
}

/// F1/R2 regression: a checkpoint BETWEEN the fixture writes and the reclaim
/// makes the reclaim the predecessor page's FIRST touch in the new checkpoint
/// cycle, so `pin_mut(prev)` emits the PRE-unlink FPI. That FPI must sort
/// BEFORE the `HeapCleanup` record in the WAL — recovery replays FPIs
/// unconditionally, so the reverse order would roll the predecessor back to
/// "still linked to the spliced page" while the spliced page's `PageFree`
/// still replays onto the freelist: the chain then points at a page the
/// allocator can rehand to another relation (structural corruption).
///
/// Red-green: with the append-before-`pin_mut(prev)` order this test fails —
/// the recovered page A still points at the freed page B.
#[test]
fn unlink_prev_fpi_precedes_heap_cleanup_across_checkpoint() {
    let tmp = TempDir::new().unwrap();

    let (first_page, page_a, page_b, page_c, image_a, image_c) = {
        let fx = Fixture::new(&tmp);
        // Two ~3.5 KiB rows per page: A(0,1) B(2,3) C(4,5).
        let xa = fx.mgr.begin_txn();
        let mut tids = Vec::new();
        for i in 0..6 {
            tids.push(fx.insert(xa, i, 3500));
        }
        fx.mgr.commit_txn(xa).unwrap();
        let page_a = tids[0].page_id;
        let page_b = tids[2].page_id;
        let page_c = tids[4].page_id;
        assert_eq!(tids[1].page_id, page_a);
        assert_eq!(tids[3].page_id, page_b);
        assert_eq!(tids[5].page_id, page_c);

        // All of page B dead; row 4 on page C dead (so C is also compacted —
        // its pin_mut emits a pre-compact FPI of its own, same cycle).
        let xd = fx.mgr.begin_txn();
        for &t in &[tids[2], tids[3], tids[4]] {
            fx.delete(xd, t);
        }
        fx.mgr.commit_txn(xd).unwrap();

        // Complete a checkpoint between the fixture and the reclaim: every
        // page's next pin_mut is its first touch of the new cycle and emits
        // an FPI. Page A (the unlink predecessor) is exactly the cold page
        // the F1 scenario needs.
        fx.engine.trigger_checkpoint().unwrap();

        fx.heap.reclaim(rel(fx.first_page), &fx.dead()).unwrap();
        assert_eq!(
            fx.heap.relation_pages(&rel(fx.first_page)).unwrap(),
            vec![page_a, page_c]
        );

        let image_a = {
            let guard = fx.engine.buffer_pool().pin(page_a).unwrap();
            let page: &[u8; PAGE_SIZE] = guard.page().try_into().unwrap();
            *page
        };
        let image_c = {
            let guard = fx.engine.buffer_pool().pin(page_c).unwrap();
            let page: &[u8; PAGE_SIZE] = guard.page().try_into().unwrap();
            *page
        };

        fx.engine.wal_writer().flush().unwrap();
        fx.engine.release_data_dir_lock_for_test();
        std::mem::forget(fx.engine); // kill -9 right after the vacuum
        (fx.first_page, page_a, page_b, page_c, image_a, image_c)
    };

    let (engine, heap) = recover_heap(&tmp);

    // The relink survived replay: the pre-unlink FPI of page A was ordered
    // BEFORE the HeapCleanup record, so replaying the FPI (unconditionally)
    // and then the unlink branch reproduces A's online bytes exactly.
    {
        let guard = engine.buffer_pool().pin(page_a).unwrap();
        let page: &[u8; PAGE_SIZE] = guard.page().try_into().unwrap();
        assert_eq!(page, &image_a, "page A must replay byte-identically");
        assert_eq!(
            SlottedPage::next_page(page).unwrap(),
            Some(page_c),
            "the unlink must survive replay — a rolled-back relink leaves the \
             chain pointing at the freed page"
        );
    }
    {
        let guard = engine.buffer_pool().pin(page_c).unwrap();
        let page: &[u8; PAGE_SIZE] = guard.page().try_into().unwrap();
        assert_eq!(page, &image_c, "page C must replay byte-identically");
    }

    assert_eq!(
        heap.relation_pages(&rel(first_page)).unwrap(),
        vec![page_a, page_c],
        "the spliced page is off the chain after recovery"
    );
    assert_eq!(visible_ids(&heap, first_page), vec![0, 1, 5]);

    // Page B is on the freelist (its PageFree replayed) — and, crucially,
    // NOT also on the chain.
    let reused = heap.create_heap(Oid(16_385)).unwrap();
    assert_eq!(reused, page_b);
    engine.shutdown();
}
