//! Incremental multi-AM garbage collection and its single-worker coordinator.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use pg_am_btree::{BTreeError, DeleteHint};
use pg_am_heap::access_method::RelationDesc;
use pg_am_heap::tuple::ColumnType;
use pg_am_heap::Vacuumable;
use pg_storage::error::StorageError;
use pg_storage::gc::{GcPageWork, GcParticipant, GcRelation, GcRequest, GcStats, GcWork};
use pg_storage::types::{Oid, PageId, Tid, TxnId};
use pg_txn::LockMode;

use crate::engine::{column_types, relation_desc, Engine, TableEntry};
use crate::planner::AmKind;
use crate::{EngineError, Result};

const GC_IDLE_BACKOFF: Duration = Duration::from_millis(25);
const GC_MAX_IDLE_BACKOFF: Duration = Duration::from_secs(1);
const GC_RETRY_BACKOFF: Duration = Duration::from_millis(100);
const GC_LOCK_RETRY: Duration = Duration::from_millis(10);
const GC_ESTIMATED_BYTES_PER_PAGE: u64 = 1;
const GC_ESTIMATED_BYTES_PER_TID: u64 = 64;
const GC_MERGE_WINDOW_HISTORY: usize = 4096;
const GC_BATCH_WINDOW_HISTORY: usize = 1024;
const GC_MAX_MERGES_PER_RELATION_PER_BATCH: usize = 16;

/// One successful B+Tree empty-leaf merge executed by the coordinator.
/// Timing includes relation-lock acquisition, collection, and batch work up to
/// this merge. Use [`GcBatchWindow`] for post-merge cycle-final work and commit.
#[derive(Debug, Clone)]
pub struct GcMergeWindow {
    /// Heap relation whose batch owned the merge.
    pub table_oid: Oid,
    /// B+Tree relation (ordinary index, Graph index, or HNSW sidecar map).
    pub index_oid: Oid,
    /// Wall time from batch start (first merge) or the previous merge's
    /// completion (subsequent merges) to this merge's completion.
    pub elapsed: Duration,
}

/// One complete successful coordinator batch, including every work item.
#[derive(Debug, Clone)]
pub struct GcBatchWindow {
    /// Heap relation processed by this batch.
    pub table_oid: Oid,
    /// Relations still queued after this batch was dequeued.
    pub queue_remaining: usize,
    /// Wall time from before relation-lock acquisition through batch commit.
    /// This includes collection, index cleanup, heap reclaim, merges,
    /// cycle-final TOAST/HNSW work, and the commit's WAL flush.
    pub elapsed: Duration,
}

#[derive(Debug, Clone)]
struct GcWorkItem {
    relation: GcRelation,
    table: String,
    horizon: TxnId,
    next_page: Option<PageId>,
    retry_after: Option<Instant>,
}

#[derive(Debug, Clone)]
struct GcFailedWork {
    error: String,
}

#[derive(Debug, Clone)]
pub(crate) struct GcDropUndo {
    failed: Option<GcFailedWork>,
    last_error: Option<String>,
}

#[derive(Debug)]
struct GcBatchOutcome {
    next_page: Option<PageId>,
    stats: GcStats,
    error: Option<EngineError>,
}

struct ManualActiveGuard {
    inner: Arc<GcInner>,
}

impl Drop for ManualActiveGuard {
    fn drop(&mut self) {
        self.inner.state.lock().manual_active = false;
        self.inner.cv.notify_all();
    }
}

struct WorkerBatchGuard {
    inner: Arc<GcInner>,
    work: Option<GcWorkItem>,
}

impl WorkerBatchGuard {
    fn new(inner: Arc<GcInner>, work: GcWorkItem) -> Self {
        Self {
            inner,
            work: Some(work),
        }
    }

    fn disarm(&mut self) {
        self.work = None;
    }
}

impl Drop for WorkerBatchGuard {
    fn drop(&mut self) {
        let Some(work) = self.work.take() else {
            return;
        };
        // If a batch unwinds, do not leave `processing` stuck or make a later
        // start_gc a no-op. Quarantine the relation because its invariants are
        // unknown; other relations can still make progress after a restart.
        let mut state = self.inner.state.lock();
        state.processing = state.processing.saturating_sub(1);
        let oid = work.relation.rel_oid;
        if !GcCoordinator::settle(&mut state, oid) {
            state
                .last_errors
                .insert(oid, "GC worker exited during a batch".to_string());
            state.queue.remove(&oid);
            state.failed.insert(
                oid,
                GcFailedWork {
                    error: "GC worker exited during a batch".to_string(),
                },
            );
        }
        self.inner.cv.notify_all();
    }
}

const GC_DROP_REASON: &str = "relation dropped; GC is permanently quarantined";

#[cfg(test)]
thread_local! {
    pub(crate) static AFTER_GC_BATCH_HOOK: std::cell::Cell<Option<fn()>> =
        const { std::cell::Cell::new(None) };
}

/// Seed the heap relation-generation map from the last checkpoint's snapshot.
///
/// Runs before storage recovery, whose `GcGenerationUpdate` replay merges the
/// same way (higher generation wins), so the snapshot may legitimately be
/// newer than the replay window's start. A missing file simply means no
/// checkpoint has run yet. A corrupt file is logged and skipped: WAL replay
/// still restores every generation inside the window, and no GC work item
/// survives a restart, so a lower generation is safe — only monotonicity
/// across the restart is lost.
pub(crate) fn load_heap_generations(
    data_dir: &std::path::Path,
    generations: &Arc<std::sync::Mutex<std::collections::HashMap<Oid, u64>>>,
) {
    let path = pg_storage::freelist_meta::HeapGenerationsMeta::path(data_dir);
    match pg_storage::freelist_meta::HeapGenerationsMeta::read(&path) {
        Ok(snapshot) => {
            let mut map = generations.lock().expect("heap generation map poisoned");
            for (rel_oid, generation) in snapshot.entries {
                map.entry(rel_oid)
                    .and_modify(|current| *current = (*current).max(generation))
                    .or_insert(generation);
            }
        }
        Err(StorageError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => tracing::warn!(
            %error,
            path = %path.display(),
            "heap-generations snapshot is unreadable; restoring generations from WAL only"
        ),
    }
}

#[derive(Debug, Default)]
struct GcState {
    queue: BTreeMap<Oid, GcWorkItem>,
    failed: BTreeMap<Oid, GcFailedWork>,
    last_errors: BTreeMap<Oid, String>,
    processing: usize,
    manual_active: bool,
    shutting_down: bool,
    /// Per relation, how many of its dequeued batches have not been settled.
    in_flight: BTreeMap<Oid, usize>,
    /// Dropped relations whose state is erased once no batch of theirs is in
    /// flight any more.
    forget_when_settled: BTreeSet<Oid>,
}

#[derive(Debug)]
struct GcInner {
    state: Mutex<GcState>,
    cv: Condvar,
    execute: Mutex<()>,
    worker: Mutex<Option<JoinHandle<()>>>,
    merge_windows: Mutex<VecDeque<GcMergeWindow>>,
    dropped_merge_windows: std::sync::atomic::AtomicU64,
    batch_windows: Mutex<VecDeque<GcBatchWindow>>,
    dropped_batch_windows: std::sync::atomic::AtomicU64,
    max_pages: usize,
    max_estimated_bytes: u64,
}

/// Engine-owned coordinator. `gc_once` and the background worker share the
/// exact same collect/reclaim path, and collection never materializes a whole
/// relation's dead set.
#[derive(Debug, Clone)]
pub(crate) struct GcCoordinator {
    inner: Arc<GcInner>,
}

impl GcCoordinator {
    pub(crate) fn new(max_pages: usize, max_estimated_bytes: u64) -> Self {
        Self {
            inner: Arc::new(GcInner {
                state: Mutex::new(GcState::default()),
                cv: Condvar::new(),
                execute: Mutex::new(()),
                worker: Mutex::new(None),
                merge_windows: Mutex::new(VecDeque::new()),
                dropped_merge_windows: std::sync::atomic::AtomicU64::new(0),
                batch_windows: Mutex::new(VecDeque::new()),
                dropped_batch_windows: std::sync::atomic::AtomicU64::new(0),
                max_pages,
                max_estimated_bytes,
            }),
        }
    }

    fn dropped_merge_windows(&self) -> u64 {
        self.inner
            .dropped_merge_windows
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn record_merge_window(&self, window: GcMergeWindow) {
        let mut windows = self.inner.merge_windows.lock();
        if windows.len() == GC_MERGE_WINDOW_HISTORY {
            windows.pop_front();
            self.inner
                .dropped_merge_windows
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        windows.push_back(window);
    }

    fn dropped_batch_windows(&self) -> u64 {
        self.inner
            .dropped_batch_windows
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn record_batch_window(&self, window: GcBatchWindow) {
        let mut windows = self.inner.batch_windows.lock();
        if windows.len() == GC_BATCH_WINDOW_HISTORY {
            windows.pop_front();
            self.inner
                .dropped_batch_windows
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        windows.push_back(window);
    }

    /// Quarantine a relation being dropped until its physical cleanup is
    /// complete ([`Self::forget_relation`]). The table lock acquired by DROP
    /// then drains the current batch, while no new work can be queued.
    pub(crate) fn cancel_relation(&self, relation_oid: Oid) -> GcDropUndo {
        let mut state = self.inner.state.lock();
        let undo = GcDropUndo {
            failed: state.failed.get(&relation_oid).cloned(),
            last_error: state.last_errors.get(&relation_oid).cloned(),
        };
        state.queue.remove(&relation_oid);
        state
            .last_errors
            .insert(relation_oid, GC_DROP_REASON.to_string());
        state.failed.insert(
            relation_oid,
            GcFailedWork {
                error: GC_DROP_REASON.to_string(),
            },
        );
        self.inner.cv.notify_all();
        undo
    }

    /// Undo only DROP's own quarantine when its catalog operation fails and
    /// the relation is still live. Pre-existing permanent failures stay intact.
    pub(crate) fn restore_relation(&self, relation_oid: Oid, undo: GcDropUndo) {
        let mut state = self.inner.state.lock();
        let is_drop = state
            .failed
            .get(&relation_oid)
            .is_some_and(|failed| failed.error == GC_DROP_REASON);
        if is_drop {
            match undo.failed {
                Some(failed) if failed.error != GC_DROP_REASON => {
                    state.failed.insert(relation_oid, failed);
                }
                _ => {
                    state.failed.remove(&relation_oid);
                }
            }
            match undo.last_error {
                Some(error) if error != GC_DROP_REASON => {
                    state.last_errors.insert(relation_oid, error);
                }
                _ => {
                    state.last_errors.remove(&relation_oid);
                }
            }
        }
        self.inner.cv.notify_all();
    }

    /// The physical cleanup of a dropped relation is complete. The relation
    /// is gone from every registry and its OID is never reused, so nothing
    /// can queue work for it again and its quarantine entry has nothing left
    /// to block: erase it instead of keeping one entry per dropped relation
    /// for the life of the engine.
    ///
    /// A batch dequeued before [`Self::cancel_relation`] may still be running
    /// past its table lock. Until it settles the quarantine stays, because it
    /// is what keeps that batch from requeueing a cursor or re-quarantining
    /// the relation; the entries go when the batch does.
    pub(crate) fn forget_relation(&self, relation_oid: Oid) {
        let mut state = self.inner.state.lock();
        if state.in_flight.contains_key(&relation_oid) {
            state.forget_when_settled.insert(relation_oid);
        } else {
            Self::erase(&mut state, relation_oid);
        }
        self.inner.cv.notify_all();
    }

    fn erase(state: &mut GcState, relation_oid: Oid) {
        state.forget_when_settled.remove(&relation_oid);
        state.queue.remove(&relation_oid);
        state.failed.remove(&relation_oid);
        state.last_errors.remove(&relation_oid);
    }

    /// A dequeued batch of `relation_oid` has been settled. Returns true when
    /// a DROP of the relation was waiting for exactly that: the relation's
    /// state is erased here and the batch's outcome must be dropped.
    fn settle(state: &mut GcState, relation_oid: Oid) -> bool {
        if let Some(batches) = state.in_flight.get_mut(&relation_oid) {
            *batches = batches.saturating_sub(1);
            if *batches == 0 {
                state.in_flight.remove(&relation_oid);
            }
        }
        // While another batch of the relation is still in flight the
        // quarantine stays, for the reason in [`Self::forget_relation`].
        if state.forget_when_settled.contains(&relation_oid)
            && !state.in_flight.contains_key(&relation_oid)
        {
            Self::erase(state, relation_oid);
            return true;
        }
        false
    }

    fn queue_relation(&self, relation: GcRelation, table: String, horizon: TxnId, reset: bool) {
        let mut state = self.inner.state.lock();
        if state.failed.contains_key(&relation.rel_oid) {
            // Fail-stop quarantine lasts for this engine lifetime. Automatic
            // full-registry scans and explicit queue calls must not revive it.
            return;
        }
        match state.queue.get_mut(&relation.rel_oid) {
            Some(item) => {
                if reset {
                    // An explicit reset starts a fresh cycle at the new
                    // horizon; the queued older cycle must not hide deletes
                    // committed after it started.
                    item.next_page = None;
                    item.retry_after = None;
                    item.horizon = horizon;
                } else if horizon < item.horizon {
                    // Non-reset merges keep the oldest horizon and therefore
                    // must recollect rather than append independent dead sets.
                    item.next_page = None;
                    item.horizon = horizon;
                }
            }
            None => {
                state.queue.insert(
                    relation.rel_oid,
                    GcWorkItem {
                        relation,
                        table,
                        horizon,
                        next_page: None,
                        retry_after: None,
                    },
                );
            }
        }
        self.inner.cv.notify_one();
    }

    fn next_work(&self, manual: bool) -> Option<GcWorkItem> {
        let now = Instant::now();
        let mut state = self.inner.state.lock();
        if !manual && (state.shutting_down || state.manual_active) {
            return None;
        }
        let oid = state
            .queue
            .iter()
            .find(|(_, item)| item.retry_after.is_none_or(|deadline| deadline <= now))
            .map(|(oid, _)| *oid);
        let work = oid.and_then(|oid| state.queue.remove(&oid));
        if let Some(work) = &work {
            state.processing += 1;
            *state.in_flight.entry(work.relation.rel_oid).or_default() += 1;
        }
        work
    }

    fn finish_work(&self, work: GcWorkItem, next_page: Option<PageId>, error: Option<EngineError>) {
        let mut state = self.inner.state.lock();
        state.processing = state.processing.saturating_sub(1);
        if Self::settle(&mut state, work.relation.rel_oid) {
            // The relation was dropped while this batch was in flight. Its
            // cursor, and any error naming it, belong to nothing now.
            self.inner.cv.notify_all();
            return;
        }
        if let Some(error) = error {
            let oid = work.relation.rel_oid;
            let message = error.to_string();
            state.last_errors.insert(oid, message.clone());
            if Self::is_retryable_gc_failure(&error) {
                Self::requeue(
                    &mut state,
                    GcWorkItem {
                        retry_after: Some(Instant::now() + GC_RETRY_BACKOFF),
                        ..work
                    },
                );
            } else {
                state.queue.remove(&oid);
                state.failed.insert(oid, GcFailedWork { error: message });
            }
        } else {
            state.last_errors.remove(&work.relation.rel_oid);
            if let Some(next_page) = next_page {
                Self::requeue(
                    &mut state,
                    GcWorkItem {
                        next_page: Some(next_page),
                        ..work
                    },
                );
            }
        }
        self.inner.cv.notify_all();
    }

    fn requeue(state: &mut GcState, work: GcWorkItem) {
        let oid = work.relation.rel_oid;
        if state.failed.contains_key(&oid) {
            // DROP may quarantine a relation while its last batch is in flight.
            return;
        }
        // A request queued while this batch was in flight is newer. Keep its
        // complete horizon, cursor, and retry state: its horizon was captured
        // after the in-flight request and execute_gc_work already clamps it to
        // the current oldest snapshot on every batch.
        state.queue.entry(oid).or_insert(work);
    }

    fn fail_work(&self, work: GcWorkItem, error: EngineError) {
        self.finish_work(work, None, Some(error));
    }

    fn discard_work(&self, work: GcWorkItem) {
        let mut state = self.inner.state.lock();
        state.processing = state.processing.saturating_sub(1);
        Self::settle(&mut state, work.relation.rel_oid);
        self.inner.cv.notify_all();
    }

    fn is_idle(&self) -> bool {
        let state = self.inner.state.lock();
        state.queue.is_empty() && state.processing == 0 && !state.manual_active
    }

    fn manual_active_guard(&self) -> ManualActiveGuard {
        self.inner.state.lock().manual_active = true;
        ManualActiveGuard {
            inner: Arc::clone(&self.inner),
        }
    }

    fn is_retryable_gc_failure(error: &EngineError) -> bool {
        match error {
            EngineError::Lock(_) => true,
            EngineError::Storage(error) => Self::is_retryable_storage(error),
            EngineError::Heap(error) => Self::is_retryable_heap(error),
            EngineError::BTree(BTreeError::Storage(error)) => Self::is_retryable_storage(error),
            EngineError::BTree(BTreeError::Heap(error)) => Self::is_retryable_heap(error),
            EngineError::Hnsw(pg_am_hnsw::HnswError::Io(_)) => true,
            EngineError::Hnsw(pg_am_hnsw::HnswError::Storage { source, .. }) => {
                Self::is_retryable_storage(source)
            }
            _ => false,
        }
    }

    fn is_retryable_heap(error: &pg_am_heap::HeapError) -> bool {
        match error {
            pg_am_heap::HeapError::DeadlockVictim
            | pg_am_heap::HeapError::TupleConcurrentlyUpdated(_) => true,
            pg_am_heap::HeapError::Storage(error) => Self::is_retryable_storage(error),
            _ => false,
        }
    }

    fn is_retryable_storage(error: &StorageError) -> bool {
        matches!(
            error,
            StorageError::Io(_)
                | StorageError::BufferPoolFull
                | StorageError::WalWriteFailed(_)
                | StorageError::WalReadFailed(_)
                | StorageError::LsnNotAvailable(_)
                | StorageError::RecoveryRequired(_)
        )
    }

    fn start(self: &GcCoordinator, engine: &Arc<Engine>) {
        let mut worker = self.inner.worker.lock();
        if worker.as_ref().is_some_and(|handle| !handle.is_finished()) {
            return;
        }
        if let Some(handle) = worker.take() {
            // Reap a worker that exited (including a panic) before restarting.
            let _ = handle.join();
        }
        self.inner.state.lock().shutting_down = false;
        engine.queue_all_gc_relations(false);
        let coordinator = self.clone();
        let engine = Arc::downgrade(engine);
        *worker = Some(std::thread::spawn(move || {
            coordinator.worker_main(engine);
        }));
    }

    pub(crate) fn stop(&self) {
        // Hold the worker gate through join and the execution guard so a
        // concurrent start_gc cannot restart a worker midway through stop.
        let mut worker = self.inner.worker.lock();
        self.inner.state.lock().shutting_down = true;
        self.inner.cv.notify_all();
        let on_worker_thread = worker
            .as_ref()
            .is_some_and(|handle| handle.thread().id() == std::thread::current().id());
        if !on_worker_thread {
            if let Some(handle) = worker.take() {
                let _ = handle.join();
            }
        }
        // If the worker dropped the last Arc<Engine>, Engine::drop runs on
        // this very thread. Leave its handle for start_gc to reap instead of
        // joining ourselves; shutting_down ends the next loop iteration.
        // A synchronous gc_once can outlive the worker. Wait for its
        // execution guard as well before storage starts shutting down.
        let _execute = self.inner.execute.lock();
        drop(worker);
    }

    fn wait(&self, timeout: Duration) {
        let mut state = self.inner.state.lock();
        self.inner.cv.wait_for(&mut state, timeout);
    }

    fn worker_main(self, engine: Weak<Engine>) {
        let mut backoff = GC_IDLE_BACKOFF;
        loop {
            if self.inner.state.lock().shutting_down {
                break;
            }
            let Some(engine) = engine.upgrade() else {
                break;
            };
            // Work is discovered by start_gc and queue_gc. Do not enqueue the
            // whole database on every iteration: a completed relation must be
            // allowed to become idle instead of being reclaimed forever.
            let Some(work) = self.next_work(false) else {
                self.wait(backoff);
                backoff = (backoff * 2).min(GC_MAX_IDLE_BACKOFF);
                continue;
            };
            backoff = GC_IDLE_BACKOFF;
            let mut batch_guard = WorkerBatchGuard::new(Arc::clone(&self.inner), work.clone());
            // Serialize every worker batch with gc_once. Concurrent GC
            // snapshots otherwise pin each other's horizon and can advance
            // cursors past deletes that only a later snapshot would see.
            let _execute = self.inner.execute.lock();
            match engine.execute_gc_work(work.clone(), true) {
                Ok(outcome) => self.finish_work(work, outcome.next_page, outcome.error),
                Err(EngineError::GcStopping) => {
                    self.discard_work(work);
                    batch_guard.disarm();
                    break;
                }
                Err(EngineError::TableNotFound(_) | EngineError::GraphNotFound(_)) => {
                    self.discard_work(work);
                }
                Err(error) => {
                    tracing::warn!(%error, relation = ?work.relation, "GC batch failed; retaining work for retry");
                    self.fail_work(work, error);
                    batch_guard.disarm();
                    self.wait(GC_RETRY_BACKOFF);
                }
            }
            batch_guard.disarm();
        }
        self.inner.cv.notify_all();
    }
}

impl Engine {
    /// Start the engine's single GC worker. Repeated calls are idempotent.
    pub fn start_gc(self: &Arc<Self>) {
        self.gc.start(self);
    }

    /// Stop and join the GC worker. Queued work remains available for a later
    /// `start_gc` or `gc_once` call.
    pub fn stop_gc(&self) {
        self.gc.stop();
    }

    /// Return whether no queued or actively executing GC work remains.
    pub fn gc_is_idle(&self) -> bool {
        self.gc.is_idle()
    }

    /// Latest GC error per relation, collected by manual and background cycles.
    pub fn gc_last_cycle_errors(&self) -> Vec<String> {
        self.gc
            .inner
            .state
            .lock()
            .last_errors
            .values()
            .cloned()
            .collect()
    }

    /// Relations quarantined after a fail-stop GC error and no longer retried.
    pub fn gc_failed_relations(&self) -> Vec<Oid> {
        self.gc.inner.state.lock().failed.keys().copied().collect()
    }

    /// Quarantined relation OIDs and their persistent fail-stop reasons.
    pub fn gc_failed_errors(&self) -> Vec<(Oid, String)> {
        self.gc
            .inner
            .state
            .lock()
            .failed
            .iter()
            .map(|(oid, failure)| (*oid, failure.error.clone()))
            .collect()
    }

    /// Drain successful B+Tree merge windows recorded by the coordinator.
    /// The first window in a batch starts before relation-lock acquisition;
    /// later windows start at the previous merge's completion. This includes
    /// lock and coordinator work without charging earlier merges twice. At
    /// most the most recent 4096 windows are retained; older ones are dropped.
    pub fn gc_take_merge_windows(&self) -> Vec<GcMergeWindow> {
        self.gc.inner.merge_windows.lock().drain(..).collect()
    }

    /// Total number of merge windows discarded from the bounded history.
    /// A non-zero value means a percentile over retained windows is not a
    /// whole-history percentile and must be reported as such.
    pub fn gc_dropped_merge_windows(&self) -> u64 {
        self.gc.dropped_merge_windows()
    }

    /// Drain all retained successful coordinator batch windows. Unlike merge
    /// windows, these include batches with no merge and run through commit.
    pub fn gc_take_batch_windows(&self) -> Vec<GcBatchWindow> {
        self.gc.inner.batch_windows.lock().drain(..).collect()
    }

    /// Total number of complete batch windows discarded from bounded history.
    pub fn gc_dropped_batch_windows(&self) -> u64 {
        self.gc.dropped_batch_windows()
    }

    /// Queue one relation using the oldest currently registered snapshot XID.
    pub fn queue_gc(&self, table: &str) -> Result<()> {
        let entry = self.table_entry(table)?;
        self.gc.queue_relation(
            GcRelation {
                rel_oid: entry.oid,
                first_page: entry.first_page,
            },
            table.to_string(),
            self.oldest_snapshot_xmin(),
            true,
        );
        Ok(())
    }

    /// Runs right after a batch released its table lock and before it is
    /// settled. Test-only: it is the one moment a DROP can complete in.
    #[cfg(test)]
    fn run_after_gc_batch_hook(&self) {
        AFTER_GC_BATCH_HOOK.with(|hook| {
            if let Some(hook) = hook.get() {
                hook();
            }
        });
    }

    /// Queue work for a relation without consulting any registry. Test-only:
    /// it builds the stale items that a real coordinator never queues.
    #[cfg(test)]
    pub(crate) fn queue_gc_for_test(&self, relation_oid: Oid, first_page: PageId, table: &str) {
        self.gc.queue_relation(
            GcRelation {
                rel_oid: relation_oid,
                first_page,
            },
            table.to_string(),
            self.oldest_snapshot_xmin(),
            true,
        );
    }

    /// Run one complete synchronous GC cycle over every live relation.
    pub fn gc_once(&self) -> Result<GcStats> {
        let _execute = self.gc.inner.execute.lock();
        let _manual_active = self.gc.manual_active_guard();
        self.queue_all_gc_relations(true);
        self.run_gc_once()
    }

    fn run_gc_once(&self) -> Result<GcStats> {
        self.gc.inner.state.lock().last_errors.clear();
        let mut total = GcStats::default();
        while let Some(work) = self.gc.next_work(true) {
            match self.execute_gc_work(work.clone(), false) {
                Ok(outcome) => {
                    add_gc_stats(&mut total, outcome.stats);
                    self.gc.finish_work(work, outcome.next_page, outcome.error);
                }
                Err(EngineError::TableNotFound(_) | EngineError::GraphNotFound(_)) => {
                    self.gc.discard_work(work);
                }
                Err(error) => {
                    self.gc.fail_work(work, error);
                }
            }
        }
        Ok(total)
    }

    fn queue_all_gc_relations(&self, reset: bool) {
        let horizon = self.oldest_snapshot_xmin();
        let tables = self
            .registry
            .read()
            .iter()
            .map(|(name, entry)| (name.clone(), entry.clone()))
            .collect::<Vec<_>>();
        for (name, entry) in tables {
            self.gc.queue_relation(
                GcRelation {
                    rel_oid: entry.oid,
                    first_page: entry.first_page,
                },
                name,
                horizon,
                reset,
            );
        }
    }

    fn lock_gc_table_entry(
        &self,
        xid: TxnId,
        table: &str,
        interruptible: bool,
    ) -> Result<TableEntry> {
        if !interruptible {
            return self.lock_table_entry(xid, table, LockMode::AccessExclusive);
        }
        loop {
            if self.gc.inner.state.lock().shutting_down {
                return Err(EngineError::GcStopping);
            }
            if let Some(entry) =
                self.lock_table_entry_timeout(xid, table, LockMode::AccessExclusive, GC_LOCK_RETRY)?
            {
                return Ok(entry);
            }
        }
    }

    fn execute_gc_work(&self, item: GcWorkItem, interruptible: bool) -> Result<GcBatchOutcome> {
        let table = item.table.clone();
        let relation_oid = item.relation.rel_oid;
        let batch_started = Instant::now();
        let queue_remaining = self.gc.inner.state.lock().queue.len();
        let (next_page, mut stats) = self.auto_commit_with_pre(
            |xid| self.lock_gc_table_entry(xid, &table, interruptible),
            |_snap, entry| {
                // Work is keyed by relation OID but locked by name. A batch
                // dequeued before its relation was dropped can outlive it
                // and find a new relation under the same name: it must not
                // run with that relation's entry and its own stale cursor.
                if entry.oid != relation_oid {
                    return Err(EngineError::TableNotFound(table.clone()));
                }
                // The lock is now held and the snapshot has only just been
                // registered. Use this fresh horizon directly; the queue item's
                // older horizon would hide deletes committed during the wait.
                let horizon = self.oldest_snapshot_xmin();
                let base_generation = self.heap.relation_generation(entry.oid);
                let mut participant = EngineGcParticipant {
                    engine: self,
                    entry,
                    horizon,
                    base_generation,
                    batch_started,
                    last_merge_completed: std::sync::Mutex::new(None),
                    generations: BTreeMap::new(),
                    next_page: item.next_page,
                };
                participant.generations = participant.btree_generations()?;
                let (work, resume_after) = participant.collect()?;
                let resume_after = if work.next_page.is_some() {
                    resume_after
                } else {
                    None
                };
                let stats = participant.reclaim(work)?;
                Ok((resume_after, stats))
            },
        )?;
        self.gc.record_batch_window(GcBatchWindow {
            table_oid: relation_oid,
            queue_remaining,
            elapsed: batch_started.elapsed(),
        });
        // The table lock is gone and the batch is not settled yet: the only
        // moment at which a DROP can complete while a batch is in flight.
        #[cfg(test)]
        self.run_after_gc_batch_hook();
        let error = if next_page.is_some() {
            // Inverted refresh is needed only after the final heap batch;
            // intermediate batches do not pay an extra WAL flush.
            None
        } else {
            match self.refresh_inverted_for_gc(&table) {
                Ok(removed) => {
                    stats.segment_files_removed = removed;
                    None
                }
                Err(error) => {
                    tracing::warn!(%error, %table, "inverted refresh failed after heap GC; retaining the completed heap batch");
                    Some(error)
                }
            }
        };
        stats.work_items = 1;
        Ok(GcBatchOutcome {
            next_page,
            stats,
            error,
        })
    }

    fn refresh_inverted_for_gc(&self, table: &str) -> Result<u64> {
        let entry = self.table_entry(table)?;
        let mut removed = 0u64;
        for (index, _) in self.indexes_of(&entry) {
            if index.kind != AmKind::Inverted {
                continue;
            }
            let handle = self.inverted_handle(index.index_oid)?;
            let before = handle.lock().active_segment_count();
            self.refresh_inverted(&index, &entry)?;
            let after = handle.lock().active_segment_count();
            removed = removed.saturating_add(before.saturating_sub(after) as u64);
        }
        Ok(removed)
    }
}

fn add_gc_stats(total: &mut GcStats, stats: GcStats) {
    total.dead_tuples += stats.dead_tuples;
    total.index_entries_removed += stats.index_entries_removed;
    total.index_entries_already_gone += stats.index_entries_already_gone;
    total.heap_pages_compacted += stats.heap_pages_compacted;
    total.heap_pages_merged += stats.heap_pages_merged;
    total.heap_pages_freed += stats.heap_pages_freed;
    total.btree_pages_merged += stats.btree_pages_merged;
    total.btree_pages_freed += stats.btree_pages_freed;
    total.toast_chunks_reclaimed += stats.toast_chunks_reclaimed;
    total.segment_files_removed += stats.segment_files_removed;
    total.work_items += stats.work_items;
}

struct EngineGcParticipant<'a> {
    engine: &'a Engine,
    entry: TableEntry,
    horizon: TxnId,
    base_generation: u64,
    batch_started: Instant,
    last_merge_completed: std::sync::Mutex<Option<Instant>>,
    /// Collect-time structural generation of each B+Tree relation. These are
    /// independent of the table's heap horizon and must not be conflated.
    generations: BTreeMap<Oid, u64>,
    next_page: Option<PageId>,
}

impl EngineGcParticipant<'_> {
    /// Collect a bounded batch and the last fully processed page. The latter
    /// is the strict `start_after` cursor for the next batch; `work.next_page`
    /// remains the first unprocessed page used to detect the final batch.
    fn collect(&self) -> Result<(GcWork, Option<PageId>)> {
        let request = GcRequest {
            relation: GcRelation {
                rel_oid: self.entry.oid,
                first_page: self.entry.first_page,
            },
            horizon: self.horizon,
            base_generation: self.base_generation,
            max_pages: self.engine.gc.inner.max_pages,
            max_estimated_bytes: self.engine.gc.inner.max_estimated_bytes,
            start_after: self.next_page,
            clog: self.engine.clog.as_ref(),
        };
        self.collect_with_request(request)
    }

    fn collect_with_request(&self, request: GcRequest<'_>) -> Result<(GcWork, Option<PageId>)> {
        request.validate()?;
        if request.relation.rel_oid != self.entry.oid
            || request.relation.first_page != self.entry.first_page
        {
            return Err(EngineError::Corrupted(format!(
                "GC relation {} no longer matches table {}",
                request.relation.rel_oid, self.entry.oid
            )));
        }
        let col_types = column_types(&self.entry);
        let rel = relation_desc(&self.entry, &col_types);
        let mut pages = self.engine.heap.relation_pages(&rel)?;
        pages.sort_unstable();
        pages.dedup();
        let mut work = GcWork::new(request.relation, request.horizon, request.base_generation);
        let mut estimated_bytes = 0u64;
        let mut scanned_pages = 0usize;
        let mut resume_after = request.start_after;
        for page_id in pages {
            if request.start_after.is_some_and(|cursor| page_id <= cursor) {
                continue;
            }
            // Clean pages consume scan budget too. Check before reading the
            // next page so max_pages bounds lock-held scan work even when no
            // dead tuple has been found yet.
            if scanned_pages >= request.max_pages
                || (scanned_pages > 0
                    && estimated_bytes.saturating_add(GC_ESTIMATED_BYTES_PER_PAGE)
                        > request.max_estimated_bytes)
            {
                work.next_page = Some(page_id);
                break;
            }

            let previous_page = resume_after;
            let dead = self.engine.heap.scan_dead_tuples_page_unchecked(
                page_id,
                request.horizon,
                request.clog,
            )?;
            scanned_pages += 1;
            let page_bytes =
                GC_ESTIMATED_BYTES_PER_PAGE + dead.len() as u64 * GC_ESTIMATED_BYTES_PER_TID;
            if scanned_pages > 1
                && estimated_bytes.saturating_add(page_bytes) > request.max_estimated_bytes
            {
                // This page was inspected but not processed. Resume after the
                // preceding page so its dead tuples cannot be skipped.
                work.next_page = Some(page_id);
                resume_after = previous_page;
                break;
            }

            // Always admit the first scanned page, even if its dead tuples
            // exceed the byte estimate, to guarantee forward progress.
            estimated_bytes = estimated_bytes.saturating_add(page_bytes);
            if !dead.is_empty() {
                work.insert_page(GcPageWork {
                    page_id,
                    dead_tids: dead,
                    estimated_bytes: page_bytes,
                })?;
            }
            resume_after = Some(page_id);
        }
        work.validate()?;
        Ok((work, resume_after))
    }

    fn reclaim(&self, work: GcWork) -> Result<GcStats> {
        work.validate()?;
        let col_types = column_types(&self.entry);
        let rel = relation_desc(&self.entry, &col_types);
        let dead = work
            .pages
            .values()
            .flat_map(|page| page.dead_tids.iter().copied())
            .collect::<Vec<_>>();
        let mut stats = GcStats {
            dead_tuples: dead.len() as u64,
            ..GcStats::default()
        };
        if !dead.is_empty() {
            let keys = self.engine.heap.collect_index_keys(rel, &dead)?;
            // Phase E 7a: eager DML no longer removes these entries, so GC
            // must reconstruct keys for external TOAST values too. The batch
            // helper performs at most one physical TOAST scan.
            let keys = self.engine.heap.detoast_many_physical(&rel, &keys)?;
            self.clean_indexes(&keys, rel, &mut stats)?;
        }

        // Index keys must be collected and removed before compaction makes the
        // dead tuple bytes unreadable. Reclaim exactly once and report the
        // actual HOT-classified compaction/free outcomes.
        let reclaim_stats = self.engine.heap.reclaim_with_stats(rel, &dead)?;
        stats.heap_pages_compacted = reclaim_stats.compacted_pages as u64;
        stats.heap_pages_freed = reclaim_stats.freed_pages as u64;
        stats.heap_pages_merged = reclaim_stats.freed_pages as u64;
        self.merge_btree_pages(&mut stats)?;

        if work.next_page.is_none() && (self.next_page.is_some() || !dead.is_empty()) {
            // The final batch can contain only clean pages after earlier
            // batches reclaimed dead tuples. Run cycle-level maintenance once
            // whenever this was a multi-batch scan or this batch had work.
            stats.toast_chunks_reclaimed = self.engine.heap.vacuum_toast(&rel)? as u64;
            self.redirect_hnsw_if_needed()?;
        }
        Ok(stats)
    }

    fn clean_indexes(
        &self,
        keys: &[(Tid, Vec<Option<pg_am_heap::tuple::Datum>>)],
        rel: RelationDesc<'_>,
        stats: &mut GcStats,
    ) -> Result<()> {
        for (index, _) in self.engine.indexes_of(&self.entry) {
            // Dead tuples arrive in heap order. Each index needs its own
            // encoded-key order so DeleteHint does not fall back to a full
            // descent (and an empty-leaf walk) whenever the key regresses.
            match index.kind {
                AmKind::Graph => {
                    let kind = crate::engine::graph::graph_key_kind_from_column(&index.column)
                        .ok_or_else(|| {
                            EngineError::Corrupted(format!(
                                "graph index {} has unknown key column {:?}",
                                index.index_oid, index.column
                            ))
                        })?;
                    let mut btree = self.engine.open_btree(&index)?;
                    let mut entries = Vec::with_capacity(keys.len());
                    for (tid, values) in keys {
                        let key = crate::engine::graph::graph_key_from_values(kind, values)?;
                        entries.push((key, *tid));
                    }
                    entries.sort_by(|(ka, ta), (kb, tb)| ka.cmp(kb).then(ta.cmp(tb)));
                    let mut pages = BTreeSet::new();
                    let mut hint = DeleteHint::default();
                    for (key, tid) in entries {
                        match btree.delete_with_hint(&key, tid, &mut hint) {
                            Ok(()) => {
                                stats.index_entries_removed += 1;
                                pages.insert(hint.leaf());
                            }
                            Err(BTreeError::EntryNotFound) => {
                                stats.index_entries_already_gone += 1;
                            }
                            Err(error) => return Err(error.into()),
                        }
                    }
                    for page_id in pages {
                        btree.compact_page(page_id)?;
                    }
                }
                AmKind::Inverted => {}
                _ if matches!(index.key_type, ColumnType::Vector(_)) => {
                    let Some(mut map) = self.engine.open_hnsw_map(index.index_oid)? else {
                        continue;
                    };
                    let handle = self.engine.hnsw_handle(&index)?;
                    let mut entries = Vec::with_capacity(keys.len());
                    for (tid, _) in keys {
                        let Some(node_id) = self.engine.read_node_id_by_tid(rel.columns, *tid)?
                        else {
                            continue;
                        };
                        let key = pg_am_btree::encode_key(&pg_am_heap::tuple::Datum::Int8(
                            i64::from(node_id),
                        ))?;
                        entries.push((key, *tid, node_id));
                    }
                    entries.sort_by(|(ka, ta, _), (kb, tb, _)| ka.cmp(kb).then(ta.cmp(tb)));
                    let mut pages = BTreeSet::new();
                    let mut hint = DeleteHint::default();
                    for (key, tid, node_id) in entries {
                        let mut live_version = false;
                        for ctid in map.lookup_all(&key)? {
                            if ctid == tid {
                                continue;
                            }
                            if !self.engine.tuple_dead_at_horizon(ctid, self.horizon)? {
                                live_version = true;
                                break;
                            }
                        }
                        if !live_version {
                            match handle.delete(
                                self.engine.storage.buffer_pool(),
                                self.engine.storage.wal_writer(),
                                pg_am_hnsw::NodeId(node_id),
                            ) {
                                Ok(()) => {}
                                Err(pg_am_hnsw::HnswError::InvalidOperation(_)) => {}
                                Err(error) => return Err(error.into()),
                            }
                        }
                        match map.delete_with_hint(&key, tid, &mut hint) {
                            Ok(()) => {
                                stats.index_entries_removed += 1;
                                pages.insert(hint.leaf());
                            }
                            Err(BTreeError::EntryNotFound) => {
                                stats.index_entries_already_gone += 1;
                            }
                            Err(error) => return Err(error.into()),
                        }
                    }
                    for page_id in pages {
                        map.compact_page(page_id)?;
                    }
                }
                _ => {
                    let mut btree = self.engine.open_btree(&index)?;
                    let mut entries = Vec::with_capacity(keys.len());
                    for (tid, values) in keys {
                        let Some(key) = crate::engine::encode_index_key_for_values(
                            &index,
                            &self.entry,
                            values,
                        )?
                        else {
                            continue;
                        };
                        entries.push((key, *tid));
                    }
                    entries.sort_by(|(ka, ta), (kb, tb)| ka.cmp(kb).then(ta.cmp(tb)));
                    let mut pages = BTreeSet::new();
                    let mut hint = DeleteHint::default();
                    for (key, tid) in entries {
                        match btree.delete_with_hint(&key, tid, &mut hint) {
                            Ok(()) => {
                                stats.index_entries_removed += 1;
                                pages.insert(hint.leaf());
                            }
                            Err(BTreeError::EntryNotFound) => {
                                stats.index_entries_already_gone += 1;
                            }
                            Err(error) => return Err(error.into()),
                        }
                    }
                    for page_id in pages {
                        btree.compact_page(page_id)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn btree_generations(&self) -> Result<BTreeMap<Oid, u64>> {
        let mut generations = BTreeMap::new();
        for (index, _) in self.engine.indexes_of(&self.entry) {
            match index.kind {
                AmKind::BTree | AmKind::Graph => {
                    let btree = self.engine.open_btree(&index)?;
                    generations.insert(index.index_oid, btree.relation_generation());
                }
                _ if matches!(index.key_type, ColumnType::Vector(_)) => {
                    if let Some(map) = self.engine.open_hnsw_map(index.index_oid)? {
                        generations.insert(index.index_oid, map.relation_generation());
                    }
                }
                _ => {}
            }
        }
        Ok(generations)
    }

    /// Merge a bounded number of empty leaves per B+Tree relation and account
    /// for the corresponding PageFreeV2. A generation mismatch simply skips
    /// this round; successful merges refresh it for the next leaf.
    fn merge_btree_pages(&self, stats: &mut GcStats) -> Result<()> {
        for (index, _) in self.engine.indexes_of(&self.entry) {
            let Some(mut expected) = self.generations.get(&index.index_oid).copied() else {
                continue;
            };
            let mut merges = 0usize;
            while merges < GC_MAX_MERGES_PER_RELATION_PER_BATCH {
                let merge_started = self
                    .last_merge_completed
                    .lock()
                    .expect("merge window lock poisoned")
                    .unwrap_or(self.batch_started);
                let merged = match index.kind {
                    AmKind::BTree | AmKind::Graph => {
                        let mut btree = self.engine.open_btree(&index)?;
                        btree.merge_next_empty_leaf(expected)?
                    }
                    _ if matches!(index.key_type, ColumnType::Vector(_)) => {
                        let Some(mut map) = self.engine.open_hnsw_map(index.index_oid)? else {
                            break;
                        };
                        map.merge_next_empty_leaf(expected)?
                    }
                    _ => false,
                };
                if !merged {
                    break;
                }
                self.engine.gc.record_merge_window(GcMergeWindow {
                    table_oid: self.entry.oid,
                    index_oid: index.index_oid,
                    elapsed: merge_started.elapsed(),
                });
                *self
                    .last_merge_completed
                    .lock()
                    .expect("merge window lock poisoned") = Some(Instant::now());
                stats.btree_pages_merged += 1;
                stats.btree_pages_freed += 1;
                merges += 1;
                expected = match index.kind {
                    AmKind::BTree | AmKind::Graph => {
                        self.engine.open_btree(&index)?.relation_generation()
                    }
                    _ if matches!(index.key_type, ColumnType::Vector(_)) => {
                        let Some(map) = self.engine.open_hnsw_map(index.index_oid)? else {
                            break;
                        };
                        map.relation_generation()
                    }
                    _ => expected,
                };
            }
        }
        Ok(())
    }

    fn redirect_hnsw_if_needed(&self) -> Result<()> {
        for (index, _) in self.engine.indexes_of(&self.entry) {
            if !matches!(index.key_type, ColumnType::Vector(_)) {
                continue;
            }
            let handle = self.engine.hnsw_handle(&index)?;
            handle.redirect_tombstoned_in_edges(
                self.engine.storage.buffer_pool(),
                self.engine.storage.wal_writer(),
            )?;
        }
        Ok(())
    }
}

impl GcParticipant for EngineGcParticipant<'_> {
    fn collect(&self, request: GcRequest<'_>) -> pg_storage::error::Result<GcWork> {
        gc_storage_result(self.collect_with_request(request).map(|(work, _)| work))
    }

    fn reclaim(&self, work: GcWork) -> pg_storage::error::Result<GcStats> {
        gc_storage_result(self.reclaim(work))
    }
}

fn gc_storage_result<T>(result: Result<T>) -> pg_storage::error::Result<T> {
    result.map_err(|error| match error {
        EngineError::Storage(error) => error,
        other => StorageError::MetadataCorrupted(other.to_string()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn work() -> GcWorkItem {
        GcWorkItem {
            relation: GcRelation {
                rel_oid: Oid(42),
                first_page: PageId(7),
            },
            table: "t".to_string(),
            horizon: TxnId(9),
            next_page: None,
            retry_after: None,
        }
    }

    #[test]
    fn failure_classification_is_conservative_and_errors_are_per_relation() {
        for error in [
            EngineError::BTree(BTreeError::Corrupted("bad page".to_string())),
            EngineError::Hnsw(pg_am_hnsw::HnswError::Corrupted("bad graph".to_string())),
            EngineError::Hnsw(pg_am_hnsw::HnswError::Storage {
                context: "pin".to_string(),
                source: StorageError::MetadataCorrupted("bad meta".to_string()),
            }),
            EngineError::Storage(StorageError::MetadataCorrupted("bad meta".to_string())),
            EngineError::Storage(StorageError::WalCorrupted(pg_storage::types::Lsn(7))),
            EngineError::InvalidArgument("bad call".to_string()),
        ] {
            assert!(!GcCoordinator::is_retryable_gc_failure(&error));
        }
        assert!(GcCoordinator::is_retryable_gc_failure(
            &EngineError::Storage(StorageError::BufferPoolFull)
        ));
        assert!(GcCoordinator::is_retryable_gc_failure(&EngineError::Hnsw(
            pg_am_hnsw::HnswError::Storage {
                context: "pin".to_string(),
                source: StorageError::BufferPoolFull,
            }
        )));
        assert!(GcCoordinator::is_retryable_gc_failure(&EngineError::Lock(
            pg_txn::LockError::DeadlockVictim(TxnId(9))
        )));

        let coordinator = GcCoordinator::new(1, 1);
        coordinator.fail_work(
            work(),
            EngineError::BTree(BTreeError::Corrupted("bad page".to_string())),
        );
        coordinator.fail_work(
            work(),
            EngineError::BTree(BTreeError::Corrupted("bad page".to_string())),
        );
        let state = coordinator.inner.state.lock();
        assert_eq!(state.last_errors.len(), 1);
        assert!(state.failed.contains_key(&Oid(42)));
        assert!(state.failed[&Oid(42)].error.contains("bad page"));
        assert!(state.queue.is_empty());
        assert_eq!(state.processing, 0);
    }

    #[test]
    fn successful_batch_clears_a_retryable_error() {
        let coordinator = GcCoordinator::new(1, 1);
        coordinator.fail_work(work(), EngineError::Storage(StorageError::BufferPoolFull));
        assert_eq!(coordinator.inner.state.lock().last_errors.len(), 1);
        coordinator.finish_work(work(), None, None);
        assert!(coordinator.inner.state.lock().last_errors.is_empty());
    }

    #[test]
    fn in_flight_completion_preserves_a_newer_full_rescan_request() {
        let coordinator = GcCoordinator::new(1, 1);
        let item = work();
        coordinator.queue_relation(item.relation, item.table.clone(), TxnId(9), true);
        let in_flight = coordinator.next_work(true).unwrap();
        coordinator.queue_relation(item.relation, item.table.clone(), TxnId(10), true);
        coordinator.finish_work(in_flight, Some(PageId(8)), None);

        let state = coordinator.inner.state.lock();
        let pending = state.queue.get(&Oid(42)).unwrap();
        assert_eq!(pending.next_page, None);
        assert_eq!(pending.horizon, TxnId(10));
        assert_eq!(state.processing, 0);
    }

    #[test]
    fn worker_batch_guard_quarantines_unfinished_work() {
        let coordinator = GcCoordinator::new(1, 1);
        let item = work();
        coordinator.queue_relation(item.relation, item.table.clone(), TxnId(9), true);
        let in_flight = coordinator.next_work(true).unwrap();
        {
            let _guard = WorkerBatchGuard::new(Arc::clone(&coordinator.inner), in_flight);
            // No disarm: model an unwind out of the worker batch.
        }

        let state = coordinator.inner.state.lock();
        assert_eq!(state.processing, 0);
        assert!(state.queue.is_empty());
        assert!(state.failed.contains_key(&Oid(42)));
        assert_eq!(state.last_errors.len(), 1);
        drop(state);
        assert!(coordinator.is_idle());
    }

    #[test]
    fn drop_quarantine_discards_in_flight_requeue() {
        let coordinator = GcCoordinator::new(1, 1);
        let item = work();
        coordinator.queue_relation(item.relation, item.table.clone(), TxnId(9), true);
        let in_flight = coordinator.next_work(true).unwrap();
        coordinator.cancel_relation(Oid(42));
        coordinator.finish_work(in_flight, Some(PageId(8)), None);

        let state = coordinator.inner.state.lock();
        assert!(state.queue.is_empty());
        assert!(state.failed.contains_key(&Oid(42)));
        assert_eq!(state.processing, 0);
        drop(state);
        assert!(coordinator.is_idle());
    }

    /// A DROP that completes while a batch of its relation is in flight
    /// erases nothing yet: the quarantine is what makes that batch settle
    /// without requeueing its cursor. Everything goes when the batch settles.
    #[test]
    fn forget_waits_for_the_in_flight_batch_and_erases_on_settle() {
        let coordinator = GcCoordinator::new(1, 1);
        let item = work();
        coordinator.queue_relation(item.relation, item.table.clone(), TxnId(9), true);
        let in_flight = coordinator.next_work(true).unwrap();
        coordinator.cancel_relation(Oid(42));
        coordinator.forget_relation(Oid(42));
        {
            let state = coordinator.inner.state.lock();
            assert!(
                state.failed.contains_key(&Oid(42)),
                "the quarantine must outlast the batch"
            );
            assert!(state.forget_when_settled.contains(&Oid(42)));
        }
        coordinator.finish_work(in_flight, Some(PageId(8)), None);
        {
            let state = coordinator.inner.state.lock();
            assert!(state.queue.is_empty(), "the stale cursor was requeued");
            assert!(state.failed.is_empty());
            assert!(state.last_errors.is_empty());
            assert!(state.forget_when_settled.is_empty());
            assert!(!state.in_flight.contains_key(&Oid(42)));
        }
        assert!(coordinator.is_idle());
    }

    /// The batch a DROP waited for settles with an error: that error must
    /// not bring the forgotten relation back as quarantined.
    #[test]
    fn settled_batch_error_cannot_resurrect_a_forgotten_relation() {
        let coordinator = GcCoordinator::new(1, 1);
        let item = work();
        coordinator.queue_relation(item.relation, item.table.clone(), TxnId(9), true);
        let in_flight = coordinator.next_work(true).unwrap();
        coordinator.cancel_relation(Oid(42));
        coordinator.forget_relation(Oid(42));
        coordinator.finish_work(
            in_flight,
            None,
            Some(EngineError::BTree(BTreeError::Corrupted(
                "late error".to_string(),
            ))),
        );
        let state = coordinator.inner.state.lock();
        assert!(state.failed.is_empty(), "{:?}", state.failed);
        assert!(state.last_errors.is_empty());
        assert!(state.queue.is_empty());
        drop(state);
        assert!(coordinator.is_idle());
    }

    /// With no batch of the relation in flight there is nothing to wait for:
    /// the DROP's quarantine and its queued work go at once.
    #[test]
    fn forget_erases_at_once_without_an_in_flight_batch() {
        let coordinator = GcCoordinator::new(1, 1);
        coordinator.cancel_relation(Oid(42));
        coordinator.forget_relation(Oid(42));
        {
            let state = coordinator.inner.state.lock();
            assert!(state.failed.is_empty());
            assert!(state.last_errors.is_empty());
            assert!(state.forget_when_settled.is_empty());
            assert!(state.in_flight.is_empty());
        }
        // Nothing of the relation is left to refuse or revive later work.
        let item = work();
        coordinator.queue_relation(item.relation, item.table.clone(), TxnId(9), true);
        assert!(!coordinator.is_idle());
    }

    #[test]
    fn failed_drop_restores_preexisting_gc_failure() {
        let coordinator = GcCoordinator::new(1, 1);
        coordinator.fail_work(
            work(),
            EngineError::BTree(BTreeError::Corrupted("original corruption".to_string())),
        );
        let undo = coordinator.cancel_relation(Oid(42));
        coordinator.restore_relation(Oid(42), undo);
        {
            let state = coordinator.inner.state.lock();
            assert!(state.failed[&Oid(42)].error.contains("original corruption"));
            assert!(state.last_errors[&Oid(42)].contains("original corruption"));
        }

        let coordinator = GcCoordinator::new(1, 1);
        let undo = coordinator.cancel_relation(Oid(42));
        coordinator.restore_relation(Oid(42), undo);
        let state = coordinator.inner.state.lock();
        assert!(!state.failed.contains_key(&Oid(42)));
        assert!(!state.last_errors.contains_key(&Oid(42)));
    }

    #[test]
    fn last_engine_arc_drop_on_worker_does_not_join_itself() {
        let tmp = tempfile::TempDir::new().unwrap();
        let engine =
            Arc::new(Engine::open(tmp.path(), crate::EngineConfig::new(tmp.path())).unwrap());
        engine
            .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
            .unwrap();
        engine.exec(None, "INSERT INTO t VALUES (1, 'a')").unwrap();
        let txn = engine.begin_txn_arc().unwrap();
        engine
            .exec(Some(&txn), "INSERT INTO t VALUES (2, 'b')")
            .unwrap();
        engine.start_gc();
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            Arc::strong_count(&engine) >= 2,
            "the worker must hold the engine while waiting for the table lock"
        );

        let inner = Arc::clone(&engine.gc.inner);
        drop(engine);
        txn.abort().unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if inner
                .worker
                .lock()
                .as_ref()
                .is_some_and(JoinHandle::is_finished)
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "worker did not exit after Engine::drop"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let handle = inner.worker.lock().take().unwrap();
        assert!(handle.join().is_ok(), "worker panicked during Engine::drop");
    }

    #[test]
    fn merge_window_history_is_bounded() {
        let coordinator = GcCoordinator::new(1, 1);
        for index in 0..(GC_MERGE_WINDOW_HISTORY as u64 + 76) {
            coordinator.record_merge_window(GcMergeWindow {
                table_oid: Oid(1),
                index_oid: Oid(index),
                elapsed: Duration::from_nanos(1),
            });
        }
        assert_eq!(
            coordinator.inner.merge_windows.lock().len(),
            GC_MERGE_WINDOW_HISTORY
        );
        let windows = coordinator
            .inner
            .merge_windows
            .lock()
            .drain(..)
            .collect::<VecDeque<_>>();
        assert_eq!(windows.len(), GC_MERGE_WINDOW_HISTORY);
        assert_eq!(windows.front().unwrap().index_oid, Oid(76));
        assert_eq!(
            windows.back().unwrap().index_oid,
            Oid(GC_MERGE_WINDOW_HISTORY as u64 + 75)
        );
        assert_eq!(coordinator.dropped_merge_windows(), 76);
        assert!(coordinator.inner.merge_windows.lock().is_empty());
    }

    #[test]
    fn batch_window_history_is_bounded() {
        let coordinator = GcCoordinator::new(1, 1);
        for index in 0..1_100u64 {
            coordinator.record_batch_window(GcBatchWindow {
                table_oid: Oid(index),
                queue_remaining: index as usize,
                elapsed: Duration::from_nanos(1),
            });
        }
        assert_eq!(coordinator.inner.batch_windows.lock().len(), 1_024);
        let windows = coordinator
            .inner
            .batch_windows
            .lock()
            .drain(..)
            .collect::<VecDeque<_>>();
        assert_eq!(windows.len(), 1_024);
        assert_eq!(windows.front().unwrap().table_oid, Oid(76));
        assert_eq!(windows.back().unwrap().table_oid, Oid(1_099));
        assert_eq!(coordinator.dropped_batch_windows(), 76);
        assert!(coordinator.inner.batch_windows.lock().is_empty());
    }
}
