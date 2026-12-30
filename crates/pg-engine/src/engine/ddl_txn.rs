//! Transaction-local DDL state and its commit/abort resolution.
//!
//! The committed registries remain authoritative for other transactions. A
//! transaction sees its own created and dropped objects through this overlay;
//! physical page release is delegated to the existing generation-checked
//! `DropCleanup` protocol.

use std::collections::BTreeMap;
use std::sync::Arc;

use pg_am_hnsw::HnswIndex;
use pg_am_inverted::InvertedIndex;
use pg_storage::types::Oid;
use pg_storage::types::TxnId;

use crate::engine::gc::GcDropUndo;
use crate::engine::{IndexEntry, TableEntry};
use crate::sequence::SequenceState;

pub(crate) type SharedDdlStates = Arc<parking_lot::Mutex<BTreeMap<TxnId, DdlTxnState>>>;

#[derive(Default)]
pub(crate) struct DdlTxnState {
    /// Latest command counter, shared for fresh lock-after-wait snapshots.
    pub(crate) curcid: u32,
    /// A failed DDL compensation makes commit unsafe; dropping the handle or
    /// calling `abort` rolls the whole transaction back instead.
    pub(crate) abort_required: bool,
    /// A write statement failed and nothing undid what it wrote before
    /// failing (there is no statement-level rollback): the first such error
    /// is kept here, commit is refused, and dropping the handle or calling
    /// `abort` rolls the whole transaction back. A failed DROP whose
    /// compensation succeeded does not set it.
    pub(crate) failed_statement: Option<String>,
    pub(crate) created_tables: BTreeMap<Oid, DdlObject<TableEntry>>,
    pub(crate) dropped_tables: BTreeMap<Oid, DroppedTable>,
    pub(crate) created_indexes: BTreeMap<Oid, DdlObject<IndexEntry>>,
    pub(crate) dropped_indexes: BTreeMap<Oid, DdlObject<IndexEntry>>,
    pub(crate) created_sequences: BTreeMap<Oid, SequenceState>,
    pub(crate) dropped_sequences: BTreeMap<Oid, SequenceState>,
    pub(crate) created_hnsw_handles: BTreeMap<Oid, Arc<HnswIndex>>,
    pub(crate) created_inverted_handles: BTreeMap<Oid, Arc<parking_lot::Mutex<InvertedIndex>>>,
}

/// One generation of a transaction-local object. OID-keyed maps preserve every
/// generation when a transaction drops and recreates the same name repeatedly.
pub(crate) struct DdlObject<T> {
    pub(crate) name: String,
    pub(crate) value: T,
}

#[derive(Debug)]
pub(crate) struct DroppedTable {
    pub(crate) name: String,
    pub(crate) entry: TableEntry,
    pub(crate) heap_undo: GcDropUndo,
    pub(crate) toast_undo: Option<GcDropUndo>,
}

impl DdlTxnState {
    pub(crate) fn table_entry(&self, name: &str) -> Option<TableEntry> {
        self.created_tables
            .values()
            .find(|object| {
                object.name == name && !self.dropped_tables.contains_key(&object.value.oid)
            })
            .map(|object| object.value.clone())
    }

    pub(crate) fn table_is_dropped(&self, name: &str) -> bool {
        self.table_entry(name).is_none()
            && self
                .dropped_tables
                .values()
                .any(|object| object.name == name)
    }

    pub(crate) fn index_entry(&self, name: &str) -> Option<IndexEntry> {
        self.created_indexes
            .values()
            .find(|object| {
                object.name == name && !self.dropped_indexes.contains_key(&object.value.index_oid)
            })
            .map(|object| object.value.clone())
    }

    pub(crate) fn index_is_dropped(&self, name: &str) -> bool {
        self.index_entry(name).is_none()
            && self
                .dropped_indexes
                .values()
                .any(|object| object.name == name)
    }

    pub(crate) fn relation_name_is_created(&self, name: &str) -> bool {
        self.table_entry(name).is_some()
            || self.index_entry(name).is_some()
            || self.created_sequences.iter().any(|(oid, sequence)| {
                sequence.name == name && !self.dropped_sequences.contains_key(oid)
            })
    }

    pub(crate) fn indexes_of(&self, table_oid: Oid) -> Vec<IndexEntry> {
        self.created_indexes
            .values()
            .filter(|object| {
                object.value.table_oid == table_oid
                    && !self.dropped_indexes.contains_key(&object.value.index_oid)
            })
            .map(|object| object.value.clone())
            .collect()
    }
}
