//! Phase E public API shapes and DDL crash-probe infrastructure.
//!
//! Stage 0 deliberately provides no new behavior: the methods below freeze the
//! signatures and return `Unsupported` until their owning Stage implements them.
//!
//! Frozen EXPLAIN shape: `BTreeScan` gains `index`, `prefix`, and `residual`
//! at Stage 8; `InvertedScan` gains `residual` at Stage 8; `FilteredKnn` and
//! [`FilteredKnnContract`] arrive at Stage 10. `ExtraWhere` is removed at
//! Stage 8, `SnapshotFallback` is reserved for inverted-WAL freshness, and
//! `OwnInvertedWrites` is introduced at Stage 7b.

use pg_am_heap::tuple::Datum;
use pg_storage::types::Tid;

use super::{Engine, TxnHandle, Value};
use crate::error::{EngineError, Result};

/// A comparison in a typed filter.
#[derive(Debug, Clone, PartialEq)]
pub enum Cmp {
    /// Column equals the value.
    Eq(Value),
    /// Column is less than the value.
    Lt(Value),
    /// Column is less than or equal to the value.
    Le(Value),
    /// Column is greater than the value.
    Gt(Value),
    /// Column is greater than or equal to the value.
    Ge(Value),
    /// Closed interval `[lo, hi]`.
    Between(Value, Value),
}

/// One typed predicate. A filter is a conjunction of these predicates.
/// The name is distinct from the legacy index-based `Predicate` enum.
#[derive(Debug, Clone, PartialEq)]
pub struct FilterPredicate {
    /// Column name.
    pub column: String,
    /// Comparison against the column.
    pub cmp: Cmp,
}

/// A conjunctive typed filter. An empty filter accepts every row.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Filter {
    /// Predicates joined by `AND`.
    pub predicates: Vec<FilterPredicate>,
}

/// Closed or open-ended bounds on a sort column.
#[derive(Debug, Clone, PartialEq)]
pub enum Bounds {
    /// No lower or upper bound.
    Unbounded,
    /// Inclusive lower bound `[lo, +∞)`.
    From(Value),
    /// Inclusive upper bound `(-∞, hi]`.
    To(Value),
    /// Inclusive lower and upper bounds `[lo, hi]`.
    Between(Value, Value),
}

/// Keyset-pagination cursor: the sort value and primary key of the last row.
#[derive(Debug, Clone, PartialEq)]
pub struct Cursor {
    /// Last row's value in the range sort column.
    pub sort_value: Value,
    /// Last row's primary key.
    pub key: Vec<Value>,
}

/// One range query, ordered by `column` and then by primary key.
/// The table is supplied separately to `Engine::range_in`.
#[derive(Debug, Clone, PartialEq)]
pub struct RangeQuery {
    /// Range sort column.
    pub column: String,
    /// Inclusive range bounds.
    pub bounds: Bounds,
    /// Additional conjunctive filter.
    pub filter: Filter,
    /// Optional keyset cursor from the previous page.
    pub cursor: Option<Cursor>,
    /// Maximum number of rows in this page.
    pub limit: usize,
    /// Whether to scan in descending order.
    pub desc: bool,
}

/// A set of partial-column updates.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Updates {
    /// `(column, new value)` pairs.
    pub sets: Vec<(String, Value)>,
}

/// A delete target: one key, several keys, or a filter.
#[derive(Debug, Clone, PartialEq)]
pub enum Target {
    /// One primary key.
    Key(Vec<Value>),
    /// Several primary keys.
    Keys(Vec<Vec<Value>>),
    /// Rows accepted by a filter.
    Filter(Filter),
}

/// A search hit with its primary key and score.
#[derive(Debug, Clone, PartialEq)]
pub struct Hit {
    /// Primary key of the hit row.
    pub key: Vec<Value>,
    /// Search score; larger is better within one query.
    pub score: f64,
}

/// The contract selected for a filtered nearest-neighbor search.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilteredKnnContract {
    /// Exact ranking over every visible row passing the filter.
    Exact,
    /// Explicitly requested approximate HNSW search with a recall gate.
    Approx,
}

/// Limits for an approximate filtered nearest-neighbor search.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApproxOptions {
    /// Maximum HNSW search breadth.
    pub max_ef: usize,
}

/// Result of a partial-column update.
#[derive(Debug, Clone, PartialEq)]
pub struct Updated {
    /// Number of affected rows.
    pub affected: u64,
    /// TIDs of the new row versions.
    pub tids: Vec<Tid>,
}

/// A column default: a constant or the sequence-backed `nextval`.
#[derive(Debug, Clone, PartialEq)]
pub enum DefaultValue {
    /// Materialize a constant datum on insert.
    Const(Datum),
    /// Materialize the column's sequence-backed next value.
    NextVal,
}

fn unsupported<T>(stage: &str) -> Result<T> {
    Err(EngineError::Unsupported(format!("Phase E Stage {stage}")))
}

impl Engine {
    /// Stage 9: insert a batch under an explicit transaction.
    pub fn insert_in(
        &self,
        _txn: &TxnHandle<'_>,
        _table: &str,
        _rows: &[Vec<Value>],
    ) -> Result<Vec<Tid>> {
        unsupported("9")
    }

    /// Stage 9: update selected columns by primary key.
    pub fn update_in(
        &self,
        _txn: &TxnHandle<'_>,
        _table: &str,
        _key: &[Value],
        _updates: &Updates,
    ) -> Result<Updated> {
        unsupported("9")
    }

    /// Stage 9: delete a key, keys, or a filtered set of rows.
    pub fn delete_in(&self, _txn: &TxnHandle<'_>, _table: &str, _target: Target) -> Result<u64> {
        unsupported("9")
    }

    /// Stage 9: increment a numeric column by primary key.
    pub fn increment_in(
        &self,
        _txn: &TxnHandle<'_>,
        _table: &str,
        _key: &[Value],
        _column: &str,
        _by: i64,
    ) -> Result<u64> {
        unsupported("9")
    }

    /// Stage 9: point-read one row using the transaction's snapshot.
    pub fn get_in(
        &self,
        _txn: &TxnHandle<'_>,
        _table: &str,
        _key: &[Value],
    ) -> Result<Option<Vec<Value>>> {
        unsupported("9")
    }

    /// Stage 9: point-read several rows using the transaction's snapshot.
    pub fn get_many_in(
        &self,
        _txn: &TxnHandle<'_>,
        _table: &str,
        _keys: &[Vec<Value>],
    ) -> Result<Vec<Option<Vec<Value>>>> {
        unsupported("9")
    }

    /// Stage 9: read one keyset page using the transaction's snapshot.
    pub fn range_in(
        &self,
        _txn: &TxnHandle<'_>,
        _table: &str,
        _query: &RangeQuery,
    ) -> Result<Vec<Vec<Value>>> {
        unsupported("9")
    }

    /// Stage 9: unordered filtered scan using the transaction's snapshot.
    pub fn scan_in(
        &self,
        _txn: &TxnHandle<'_>,
        _table: &str,
        _filter: Option<&Filter>,
    ) -> Result<Vec<(Tid, Vec<Value>)>> {
        unsupported("9")
    }

    /// Stage 9: count rows accepted by a filter using the transaction's snapshot.
    pub fn count_in(
        &self,
        _txn: &TxnHandle<'_>,
        _table: &str,
        _filter: Option<&Filter>,
    ) -> Result<u64> {
        unsupported("9")
    }

    /// Stage 9: run a filtered BM25 full-text search.
    pub fn fulltext_in(
        &self,
        _txn: &TxnHandle<'_>,
        _table: &str,
        _column: &str,
        _query: &str,
        _k: usize,
        _filter: Option<&Filter>,
    ) -> Result<Vec<Hit>> {
        unsupported("9")
    }

    /// Stage 9: run an unfiltered nearest-neighbor search.
    pub fn knn_in(
        &self,
        _txn: &TxnHandle<'_>,
        _table: &str,
        _column: &str,
        _query: &[f32],
        _k: usize,
    ) -> Result<Vec<Hit>> {
        unsupported("9")
    }

    /// Stage 10: run the exact filtered nearest-neighbor contract.
    pub fn knn_filtered_exact(
        &self,
        _txn: &TxnHandle<'_>,
        _table: &str,
        _column: &str,
        _query: &[f32],
        _k: usize,
        _filter: &Filter,
    ) -> Result<Vec<Hit>> {
        unsupported("10")
    }

    /// Stage 10: run the explicitly requested approximate filtered contract.
    #[allow(clippy::too_many_arguments)]
    pub fn knn_filtered_approx(
        &self,
        _txn: &TxnHandle<'_>,
        _table: &str,
        _column: &str,
        _query: &[f32],
        _k: usize,
        _filter: &Filter,
        _options: &ApproxOptions,
    ) -> Result<Vec<Hit>> {
        unsupported("10")
    }

    /// Stage 13: insert or update by a unique key and return the affected row.
    pub fn upsert_in(
        &self,
        _txn: &TxnHandle<'_>,
        _table: &str,
        _row: &[Value],
        _key_cols: &[&str],
    ) -> Result<Vec<Value>> {
        unsupported("13")
    }
}

/// Deterministic stop points for the transactional-DDL crash matrix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DdlProbeMark {
    /// Heap root page allocated.
    HeapRootAllocated,
    /// TOAST root page allocated.
    ToastRootAllocated,
    /// DDL in-progress manifest durably flushed.
    ManifestFlushed,
    /// A named catalog row written.
    CatalogRow(&'static str),
    /// HNSW directory page allocated.
    HnswDirAllocated,
    /// HNSW meta page allocated.
    HnswMetaAllocated,
    /// HNSW sidecar-map page allocated.
    HnswMapAllocated,
    /// B+Tree meta page allocated.
    BtreeMetaAllocated,
    /// One bulk-build chunk flushed.
    BtreeChunkFlushed,
    /// B+Tree root pointer published.
    BtreeRootPublished,
    /// Immediately before the commit record.
    BeforeCommit,
    /// Immediately after the commit record.
    AfterCommit,
    /// Rollback page release completed.
    AfterRollbackRelease,
    /// DROP page list staged.
    AfterDropStaged,
    /// One SERIAL-owned sequence was removed during DROP TABLE.
    SerialSequenceDropped,
    /// A SERIAL sequence's pg_class marker was written during DROP TABLE.
    SerialSequenceClassDropped,
    /// One backfill node was inserted, before its row and map were published.
    HnswBackfillNodeInserted,
}

#[cfg(any(test, feature = "test-harness"))]
#[derive(Debug, Default)]
struct DdlProbeInner {
    armed: Option<(DdlProbeMark, usize)>,
    triggered: bool,
    /// Rollback compactions run on this engine, for the discriminating tests.
    compactions: usize,
}

#[cfg(any(test, feature = "test-harness"))]
#[derive(Debug, Default)]
pub(crate) struct DdlProbeState {
    inner: parking_lot::Mutex<DdlProbeInner>,
}

#[cfg(any(test, feature = "test-harness"))]
impl DdlProbeState {
    /// Count one run of rollback compaction.
    pub(crate) fn note_catalog_compaction(&self) {
        self.inner.lock().compactions += 1;
    }

    pub(crate) fn compaction_count(&self) -> usize {
        self.inner.lock().compactions
    }

    /// Arm `mark` after skipping `after` occurrences of the same mark.
    fn arm(&self, mark: DdlProbeMark, after: usize) {
        let mut inner = self.inner.lock();
        inner.armed = Some((mark, after));
        inner.triggered = false;
    }

    /// Whether the armed stop point has already fired (non-consuming query).
    #[cfg(any(test, feature = "test-harness"))]
    pub(crate) fn fired(&self, mark: DdlProbeMark) -> bool {
        let inner = self.inner.lock();
        inner.triggered && inner.armed.is_some_and(|(armed, _)| armed == mark)
    }

    /// Return true exactly once when the armed stop point is reached.
    #[allow(dead_code)] // Stage 2 installs the production hit sites.
    pub(crate) fn hit(&self, mark: DdlProbeMark) -> bool {
        let mut inner = self.inner.lock();
        let Some((armed, remaining)) = inner.armed else {
            return false;
        };
        if armed != mark || inner.triggered {
            return false;
        }
        if remaining > 0 {
            inner.armed = Some((armed, remaining - 1));
            return false;
        }
        inner.triggered = true;
        true
    }
}

#[cfg(any(test, feature = "test-harness"))]
impl Engine {
    /// Arm one deterministic DDL crash stop point (tests only). The probe is
    /// single-slot: arming again replaces the previous mark, so compound
    /// failure scenarios must be tested separately.
    pub fn arm_ddl_probe(&self, mark: DdlProbeMark, after: usize) {
        self.ddl_probe.arm(mark, after);
    }

    /// Check whether the armed stop point has fired (tests only).
    #[doc(hidden)]
    pub fn ddl_probe_hit_for_test(&self, mark: DdlProbeMark) -> bool {
        self.ddl_probe.hit(mark)
    }

    /// Observe a production stop point without consuming another hit.
    #[doc(hidden)]
    pub fn ddl_probe_fired_for_test(&self, mark: DdlProbeMark) -> bool {
        self.ddl_probe.fired(mark)
    }
}

#[cfg(not(any(test, feature = "test-harness")))]
impl Engine {
    /// No-op outside test builds: production carries no probe state.
    pub fn arm_ddl_probe(&self, _mark: DdlProbeMark, _after: usize) {}
}

#[cfg(any(test, feature = "test-harness"))]
impl Engine {
    /// Simulate process death in crash tests: release only the directory lock,
    /// leaving every other engine subsystem in its current, un-cleaned state.
    #[doc(hidden)]
    pub fn release_data_dir_lock_for_test(&self) {
        self.storage.release_data_dir_lock_for_test();
    }
}

#[cfg(not(any(test, feature = "test-harness")))]
impl Engine {
    /// No-op outside test builds.
    #[doc(hidden)]
    pub fn release_data_dir_lock_for_test(&self) {}
}

#[cfg(any(test, feature = "test-harness"))]
impl Engine {
    /// Run a callback immediately before an auto-commit's commit record.
    #[doc(hidden)]
    pub fn set_before_auto_commit_hook_for_test(&self, hook: Option<fn(&Engine)>) {
        super::BEFORE_AUTO_COMMIT_HOOK_WITH_ENGINE.with(|slot| slot.set(hook));
    }
}

#[cfg(not(any(test, feature = "test-harness")))]
impl Engine {
    /// No-op outside test builds.
    pub fn set_before_auto_commit_hook_for_test(&self, _hook: Option<fn(&Engine)>) {}
}

#[cfg(any(test, feature = "test-harness"))]
impl Engine {
    /// Run a callback after a DROP has released pages but before manifest resolution.
    #[doc(hidden)]
    pub fn set_after_ddl_release_hook_for_test(&self, hook: Option<fn(&Engine)>) {
        super::AFTER_DDL_RELEASE_HOOK.with(|slot| slot.set(hook));
    }
}

#[cfg(not(any(test, feature = "test-harness")))]
impl Engine {
    /// No-op outside test builds.
    pub fn set_after_ddl_release_hook_for_test(&self, _hook: Option<fn(&Engine)>) {}
}

#[cfg(any(test, feature = "test-harness"))]
impl Engine {
    /// Run a callback each time rollback compaction has persisted the OID
    /// high-water mark and is about to reclaim dead catalog rows.
    #[doc(hidden)]
    pub fn set_after_abort_oid_persist_hook_for_test(&self, hook: Option<fn(&Engine)>) {
        super::AFTER_ABORT_OID_PERSIST_HOOK.with(|slot| slot.set(hook));
    }

    /// How many times rollback compaction has run on this engine (the scans
    /// count even when they find nothing to reclaim).
    #[doc(hidden)]
    pub fn catalog_compaction_count_for_test(&self) -> usize {
        self.ddl_probe.compaction_count()
    }
}

#[cfg(not(any(test, feature = "test-harness")))]
impl Engine {
    /// No-op outside test builds.
    pub fn set_after_abort_oid_persist_hook_for_test(&self, _hook: Option<fn(&Engine)>) {}
}

#[cfg(any(test, feature = "test-harness"))]
impl Engine {
    /// Catch an inverted index up for lifecycle tests.
    #[doc(hidden)]
    pub fn refresh_inverted_for_test(
        &self,
        index: &super::IndexEntry,
        entry: &super::TableEntry,
    ) -> Result<crate::planner::InvertedIndexMetadata> {
        self.refresh_inverted(index, entry)
    }

    /// Count committed deletions still waiting for the snapshot horizon.
    #[doc(hidden)]
    pub fn deferred_inverted_delete_count_for_test(
        &self,
        index_oid: pg_storage::types::Oid,
    ) -> usize {
        self.deferred_inverted
            .lock()
            .get(&index_oid)
            .map_or(0, |entries| entries.values().map(Vec::len).sum())
    }
}

#[cfg(any(test, feature = "test-harness"))]
impl Engine {
    /// Invoke catalog compaction directly for the Stage 1 discriminating test.
    #[doc(hidden)]
    pub fn compact_catalog_relation_for_test(
        &self,
        def: &pg_catalog::system_tables::SystemTableDef,
    ) -> Result<()> {
        self.compact_catalog_relation(def)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_fires_only_at_the_armed_mark() {
        let state = DdlProbeState::default();
        state.arm(DdlProbeMark::ManifestFlushed, 1);
        assert!(!state.hit(DdlProbeMark::HeapRootAllocated));
        assert!(!state.hit(DdlProbeMark::ManifestFlushed));
        assert!(state.hit(DdlProbeMark::ManifestFlushed));
        assert!(!state.hit(DdlProbeMark::ManifestFlushed));
    }

    #[test]
    fn rearming_resets_the_stop_point() {
        let state = DdlProbeState::default();
        state.arm(DdlProbeMark::BeforeCommit, 0);
        assert!(state.hit(DdlProbeMark::BeforeCommit));
        state.arm(DdlProbeMark::BeforeCommit, 0);
        assert!(state.hit(DdlProbeMark::BeforeCommit));
    }
}
