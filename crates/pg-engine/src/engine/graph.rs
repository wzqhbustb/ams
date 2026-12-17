//! Phase 5b-1 graph registry, DML, derived indexes, and bounded traversal.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::Path;

use pg_am_btree::BTreeAM;
use pg_am_graph::{
    GraphDirection, GraphHit, GraphItem, GraphKeyCodec, GraphKeyKind, GraphMetadata, GraphStore,
    GraphTraversalAlgorithm, GraphTraversalOptions, GraphTraversalRequest, GRAPH_AM_OID,
    GRAPH_ITEM_COLUMNS, GRAPH_RECORD_EDGE, GRAPH_RECORD_NODE,
};
use pg_am_heap::access_method::{DeleteContext, InsertContext, UpdateContext};
use pg_am_heap::toast::{is_external, ToastPointer, TOAST_POINTER_SIZE, VARLENA_LEN_MASK};
use pg_am_heap::tuple::{ColumnType, Datum, HEAP_HASNULL, HEAP_HAS_NODEID, TUPLE_HEADER_SIZE};
use pg_am_heap::{AccessMethod, SlottedPage, TupleHeader, UpdatableAM};
use pg_catalog::builtin_types::BYTEA_OID;
use pg_catalog::system_tables::{
    SystemTableDef, PG_ATTRIBUTE, PG_CLASS, PG_INDEX, PG_RELPAGES, RELKIND_INDEX,
};
use pg_storage::types::{Oid, PageId, Tid, TxnId, PAGE_SIZE};
use pg_txn::{LockMode, Snapshot};

use crate::engine::{
    column_types, relation_desc, tuple_header, Engine, IndexEntry, TableEntry, Value,
    RELKIND_DROPPED,
};
use crate::planner::AmKind;
use crate::sequence::{sequence_class_row, SequenceManager, RELKIND_SEQUENCE};
use crate::sql::{Literal, Statement};
use crate::{EngineError, QueryResult, Result};

const GRAPH_KEY_KINDS: [GraphKeyKind; 3] =
    [GraphKeyKind::Identity, GraphKeyKind::Out, GraphKeyKind::In];
const GRAPH_ITEM_COLUMN_NAMES: [&str; 5] = ["record_type", "id", "src", "dst", "properties"];
/// Byte length of `record_type` + `id` + `src` + `dst` in the heap tuple.
const GRAPH_ITEM_FIXED_WIDTH: usize = 4 + 8 + 8 + 8;
/// One durable sequence reservation covers a typical adjacency block. Unused
/// values after rollback, shutdown, or crash are intentional, permitted holes.
const GRAPH_EDGE_SEQUENCE_RESERVATION: i64 = 64;

/// One live graph registration. The side file owns graph identity; the table
/// entry and indexes are recovered from the ordinary catalogs.
#[derive(Debug, Clone)]
pub struct GraphEntry {
    pub(crate) metadata: GraphMetadata,
    pub(crate) relation_name: String,
    pub(crate) table: TableEntry,
}

impl Engine {
    pub(crate) fn execute_graph_auto(
        &self,
        stmt: Statement,
        options: GraphTraversalOptions,
    ) -> Result<QueryResult> {
        if let Statement::CreateGraph { name, directed } = stmt {
            return self.create_graph(&name, directed).map(|_| QueryResult::Ok);
        }
        self.auto_commit(|snap| {
            let xid = snap.current_xid();
            self.execute_graph_dml(snap, xid, stmt, options, true)
        })
    }

    pub(crate) fn execute_graph_txn(
        &self,
        snap: &Snapshot,
        xid: TxnId,
        stmt: Statement,
        options: GraphTraversalOptions,
    ) -> Result<QueryResult> {
        // Graph integrity constraints must see the state after the table-lock
        // wait, including this transaction's own writes. Graph traversals are
        // reads and keep the explicit transaction's original SI snapshot.
        self.execute_graph_dml(snap, xid, stmt, options, false)
    }

    fn execute_graph_dml(
        &self,
        snap: &Snapshot,
        xid: TxnId,
        stmt: Statement,
        options: GraphTraversalOptions,
        refresh_traversal_snapshot: bool,
    ) -> Result<QueryResult> {
        match stmt {
            Statement::GraphAddNode {
                graph,
                node_id,
                properties,
            } => {
                let node_id = graph_i64(&node_id, "graph node ID")?;
                let properties = graph_json(&properties)?;
                let graph = self.lock_graph(xid, &graph, LockMode::AccessExclusive)?;
                let (snap, _re_guard) = self.graph_snapshot_after_lock(snap, xid);
                self.graph_add_node_inner(&snap, &graph, node_id, properties)
                    .map(QueryResult::Affected)
            }
            Statement::GraphAddEdge {
                graph,
                source_node_id,
                target_node_id,
                properties,
            } => {
                let source_node_id = graph_i64(&source_node_id, "graph source node ID")?;
                let target_node_id = graph_i64(&target_node_id, "graph target node ID")?;
                let properties = graph_json(&properties)?;
                let graph = self.lock_graph(xid, &graph, LockMode::AccessExclusive)?;
                let (snap, _re_guard) = self.graph_snapshot_after_lock(snap, xid);
                self.graph_add_edge_inner(&snap, &graph, source_node_id, target_node_id, properties)
                    .map(QueryResult::Affected)
            }
            Statement::GraphUpdateNode {
                graph,
                node_id,
                properties,
            } => {
                let node_id = graph_i64(&node_id, "graph node ID")?;
                let properties = graph_json(&properties)?;
                let graph = self.lock_graph(xid, &graph, LockMode::RowExclusive)?;
                let (snap, _re_guard) = self.graph_snapshot_after_lock(snap, xid);
                self.graph_update_node_inner(&snap, &graph, node_id, properties)
                    .map(QueryResult::Affected)
            }
            Statement::GraphDeleteNode { graph, node_id } => {
                let node_id = graph_i64(&node_id, "graph node ID")?;
                let graph = self.lock_graph(xid, &graph, LockMode::AccessExclusive)?;
                let (snap, _re_guard) = self.graph_snapshot_after_lock(snap, xid);
                self.graph_delete_node_inner(&snap, &graph, node_id)
                    .map(QueryResult::Affected)
            }
            Statement::GraphDeleteEdge { graph, edge_id } => {
                let edge_id = graph_i64(&edge_id, "graph edge ID")?;
                let graph = self.lock_graph(xid, &graph, LockMode::RowExclusive)?;
                let (snap, _re_guard) = self.graph_snapshot_after_lock(snap, xid);
                self.graph_delete_edge_inner(&snap, &graph, edge_id)
                    .map(QueryResult::Affected)
            }
            Statement::GraphBfs(traversal) => self.execute_graph_traversal(
                snap,
                xid,
                GraphTraversalAlgorithm::Bfs,
                traversal,
                options,
                refresh_traversal_snapshot,
            ),
            Statement::GraphDfs(traversal) => self.execute_graph_traversal(
                snap,
                xid,
                GraphTraversalAlgorithm::Dfs,
                traversal,
                options,
                refresh_traversal_snapshot,
            ),
            Statement::CreateGraph { .. } => Err(EngineError::InvalidArgument(
                "CREATE GRAPH must run as a standalone DDL statement".to_string(),
            )),
            _ => Err(EngineError::InvalidArgument(
                "not a graph statement".to_string(),
            )),
        }
    }

    fn graph_snapshot_after_lock(
        &self,
        snap: &Snapshot,
        xid: TxnId,
    ) -> (Snapshot, Option<pg_txn::SnapshotGuard>) {
        let (mut snapshot, guard) = self.txn.snapshot(xid);
        // Refresh the visibility horizon without rewinding the command counter:
        // earlier writes in the same explicit transaction must remain visible.
        snapshot.set_curcid(snap.curcid());
        (snapshot, Some(guard))
    }

    /// Create an empty graph, its three byte-key indexes, edge sequence, and
    /// side-file registration in one DDL transaction.
    pub(crate) fn create_graph(&self, name: &str, directed: bool) -> Result<()> {
        if self.graphs.read().contains_key(name) {
            return Err(EngineError::GraphExists(name.to_string()));
        }
        let _ddl = self.ddl_lock.lock();
        if self.graphs.read().contains_key(name) {
            return Err(EngineError::GraphExists(name.to_string()));
        }

        let graph_oid = self.catalog.oid_allocator().alloc();
        let toast_oid = self.catalog.oid_allocator().alloc();
        let sequence_oid = self.catalog.oid_allocator().alloc();
        let index_oids = [
            self.catalog.oid_allocator().alloc(),
            self.catalog.oid_allocator().alloc(),
            self.catalog.oid_allocator().alloc(),
        ];
        let relation_name = graph_relation_name(graph_oid);
        let sequence_name = graph_sequence_name(graph_oid);
        let sequence_def = self.sequence_relation()?;
        for (index_oid, kind) in index_oids.into_iter().zip(GRAPH_KEY_KINDS) {
            self.ensure_graph_index_catalog_room(graph_oid, index_oid, kind)?;
        }
        for (def, row) in [
            (&PG_CLASS, sequence_class_row(sequence_oid, &sequence_name)),
            (
                &sequence_def,
                vec![
                    Some(Datum::Int8(sequence_oid.0 as i64)),
                    Some(Datum::Text(sequence_name.clone())),
                    Some(Datum::Int8(0)),
                ],
            ),
        ] {
            let columns = def.column_types();
            let tuple = pg_am_heap::tuple::encode_tuple(tuple_header(0), &columns, &row)?;
            self.ensure_catalog_room(def, tuple.len())?;
        }

        let created = RefCell::new(None);
        let result = self.auto_commit_with_hooks(
            |snap| {
                self.lock_oid(snap.current_xid(), graph_oid, LockMode::AccessExclusive)?;
                let schema = GRAPH_ITEM_COLUMN_NAMES
                    .into_iter()
                    .zip(GRAPH_ITEM_COLUMNS)
                    .map(|(name, col_type)| crate::ColumnDef {
                        name: name.to_string(),
                        col_type,
                        ..Default::default()
                    })
                    .collect::<Vec<_>>();
                let (first_page, toast) = self.create_table_inner(
                    snap,
                    graph_oid,
                    Some(toast_oid),
                    &relation_name,
                    &schema,
                )?;
                let toast = toast.ok_or_else(|| {
                    EngineError::Corrupted("graph TOAST relation was not created".to_string())
                })?;
                self.heap.register_toast_relation(graph_oid, toast)?;
                let table = TableEntry {
                    oid: graph_oid,
                    first_page,
                    columns: schema,
                    defaults: vec![None; GRAPH_ITEM_COLUMNS.len()],
                    toast: Some(toast),
                };

                let btree = BTreeAM::new(
                    std::sync::Arc::clone(self.storage.buffer_pool()),
                    std::sync::Arc::clone(self.storage.wal_writer()),
                );
                for (index_oid, kind) in index_oids.into_iter().zip(GRAPH_KEY_KINDS) {
                    let index = btree.create_index(index_oid, ColumnType::Bytea)?;
                    let meta_page = index.meta_page();
                    self.create_graph_index_catalog_rows(
                        snap, graph_oid, index_oid, kind, meta_page,
                    )?;
                    self.indexes.write().push(IndexEntry {
                        kind: AmKind::Graph,
                        inverted: None,
                        index_oid,
                        table_oid: graph_oid,
                        column: graph_key_column(kind).to_string(),
                        key_type: ColumnType::Bytea,
                        meta_page,
                        map_page: None,
                    });
                }

                self.insert_catalog_row(
                    snap,
                    &PG_CLASS,
                    &sequence_class_row(sequence_oid, &sequence_name),
                )?;
                self.insert_catalog_row(
                    snap,
                    &sequence_def,
                    &[
                        Some(Datum::Int8(sequence_oid.0 as i64)),
                        Some(Datum::Text(sequence_name.clone())),
                        Some(Datum::Int8(0)),
                    ],
                )?;
                let metadata =
                    GraphMetadata::new(graph_oid, name, directed, first_page, sequence_oid)
                        .map_err(graph_error)?;
                GraphStore::create(self.storage.data_dir(), metadata.clone())
                    .map_err(graph_error)?;
                *created.borrow_mut() = Some(GraphEntry {
                    metadata,
                    relation_name: relation_name.clone(),
                    table,
                });
                Ok(())
            },
            || {
                let graph = created
                    .borrow_mut()
                    .take()
                    .expect("successful graph creation installs registry metadata");
                self.sequences.states.lock().insert(
                    sequence_oid,
                    crate::sequence::SequenceState {
                        name: sequence_name.clone(),
                        high_water: 0,
                        reserved_high_water: 0,
                    },
                );
                self.registry
                    .write()
                    .insert(relation_name.clone(), graph.table.clone());
                self.graphs.write().insert(name.to_string(), graph);
                Ok(())
            },
            || {
                self.heap.unregister_toast_relation(graph_oid);
                self.heap.drop_relation(graph_oid);
                self.heap.drop_relation(toast_oid);
                self.indexes
                    .write()
                    .retain(|index| !index_oids.contains(&index.index_oid));
                self.registry.write().remove(&relation_name);
                self.graphs.write().remove(name);
                self.sequences.states.lock().remove(&sequence_oid);
                remove_graph_directory(self.storage.data_dir(), graph_oid);
            },
        );
        result
    }

    /// Drop a graph and every derived index, sequence and side file. GC is
    /// quarantined before the AccessExclusive wait, so no work can race the
    /// physical cleanup or resurrect the relation on reopen.
    pub fn drop_graph(&self, name: &str) -> Result<()> {
        let graph = self.graph_entry(name)?;
        let _ddl = self.ddl_lock.lock();
        let heap_undo = self.gc.cancel_relation(graph.metadata.oid);
        let toast_undo = graph
            .table
            .toast
            .map(|toast| self.gc.cancel_relation(toast.rel_oid));
        self.auto_commit_with_hooks(
            |snap| {
                let graph = self.lock_graph(snap.current_xid(), name, LockMode::AccessExclusive)?;
                // Retire the edge sequence in the same transaction as the graph.
                let sequence_def = self.sequence_relation()?;
                let (sequence_tid, _) =
                    self.find_sequence_row(snap, &sequence_def, graph.metadata.edge_sequence_oid)?;
                let sequence_class_tid = self.find_live_class_row(
                    snap,
                    graph.metadata.edge_sequence_oid,
                    RELKIND_SEQUENCE,
                )?;
                let mut sequence_class = sequence_class_row(
                    graph.metadata.edge_sequence_oid,
                    &graph_sequence_name(graph.metadata.oid),
                );
                sequence_class[2] = Some(Datum::Text(RELKIND_DROPPED.to_string()));
                self.update_catalog_row(snap, &PG_CLASS, sequence_class_tid, &sequence_class)?;
                self.delete_catalog_row(snap, &sequence_def, sequence_tid)?;
                // A dropped catalog row is required as well as removing the side
                // file: without it recovery would see a live graph with no metadata.
                self.drop_table_marker(snap, &graph.relation_name, &graph.table)?;
                // Phase one of the page release: with the graph locked and
                // the DROP still able to abort, make its page list durable.
                self.stage_relation_pages(&graph.table)?;
                Ok(())
            },
            || self.drop_graph_storage(name, &graph),
            || {
                // The marker did not commit: the staged list must release
                // nothing.
                self.drop_cleanup.unstage(graph.metadata.oid);
                self.gc.restore_relation(graph.metadata.oid, heap_undo);
                if let Some(undo) = toast_undo {
                    self.gc
                        .restore_relation(graph.table.toast.unwrap().rel_oid, undo);
                }
            },
        )
    }

    fn drop_graph_storage(&self, name: &str, graph: &GraphEntry) -> Result<()> {
        #[cfg(test)]
        Self::run_before_drop_cleanup_hook();
        let index_entries: Vec<IndexEntry> = self
            .indexes
            .read()
            .iter()
            .filter(|index| index.table_oid == graph.metadata.oid)
            .cloned()
            .collect();

        // The catalog marker is already durable and nothing below can fail
        // the DROP. Retire the generations while the indexes are still
        // registered, remove every live entry point, then release the pages
        // that were staged before the commit and let the GC coordinator let
        // go of the graph.
        self.retire_dropped_generations(&graph.table, &index_entries);
        self.graphs.write().remove(name);
        self.registry.write().remove(&graph.relation_name);
        self.indexes
            .write()
            .retain(|index| index.table_oid != graph.metadata.oid);
        self.heap.unregister_toast_relation(graph.metadata.oid);
        self.heap.drop_relation(graph.metadata.oid);
        if let Some(toast) = graph.table.toast {
            self.heap.drop_relation(toast.rel_oid);
        }
        self.sequences
            .states
            .lock()
            .remove(&graph.metadata.edge_sequence_oid);

        self.drop_cleanup.release(&self.storage, "graph DROP");
        self.forget_dropped_relation(&graph.table);
        remove_graph_directory(self.storage.data_dir(), graph.metadata.oid);
        Ok(())
    }

    pub(crate) fn graph_add_node_inner(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        node_id: i64,
        properties: String,
    ) -> Result<usize> {
        if self
            .graph_lookup_identity(snap, graph, GRAPH_RECORD_NODE, node_id)?
            .is_some()
        {
            return Err(EngineError::InvalidArgument(format!(
                "graph node {node_id} already exists"
            )));
        }
        let item = GraphItem::node(node_id, properties).map_err(graph_error)?;
        self.graph_insert_item(snap, graph, &item)?;
        Ok(1)
    }

    pub(crate) fn graph_add_edge_inner(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        source_node_id: i64,
        target_node_id: i64,
        properties: String,
    ) -> Result<usize> {
        for node_id in [source_node_id, target_node_id] {
            if self
                .graph_lookup_identity(snap, graph, GRAPH_RECORD_NODE, node_id)?
                .is_none()
            {
                return Err(EngineError::InvalidArgument(format!(
                    "graph edge endpoint {node_id} does not exist"
                )));
            }
        }
        let edge_id = self.nextval_oid_with_batch(
            graph.metadata.edge_sequence_oid,
            GRAPH_EDGE_SEQUENCE_RESERVATION,
        )?;
        let item = GraphItem::edge(edge_id, source_node_id, target_node_id, properties)
            .map_err(graph_error)?;
        self.graph_insert_item(snap, graph, &item)?;
        Ok(1)
    }

    pub(crate) fn graph_update_node_inner(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        node_id: i64,
        properties: String,
    ) -> Result<usize> {
        let (tid, old_item) = self
            .graph_lookup_identity(snap, graph, GRAPH_RECORD_NODE, node_id)?
            .ok_or_else(|| {
                EngineError::InvalidArgument(format!("graph node {node_id} does not exist"))
            })?;
        let new_item = GraphItem::node(node_id, properties).map_err(graph_error)?;
        self.graph_update_item(snap, graph, tid, &old_item, &new_item)?;
        Ok(1)
    }

    pub(crate) fn graph_delete_edge_inner(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        edge_id: i64,
    ) -> Result<usize> {
        let (tid, item) = self
            .graph_lookup_identity(snap, graph, GRAPH_RECORD_EDGE, edge_id)?
            .ok_or_else(|| {
                EngineError::InvalidArgument(format!("graph edge {edge_id} does not exist"))
            })?;
        self.graph_delete_item(snap, graph, tid, &item)?;
        Ok(1)
    }

    pub(crate) fn graph_delete_node_inner(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        node_id: i64,
    ) -> Result<usize> {
        let (node_tid, node) = self
            .graph_lookup_identity(snap, graph, GRAPH_RECORD_NODE, node_id)?
            .ok_or_else(|| {
                EngineError::InvalidArgument(format!("graph node {node_id} does not exist"))
            })?;
        let mut edge_tids = BTreeMap::new();
        for kind in [GraphKeyKind::Out, GraphKeyKind::In] {
            edge_tids.extend(self.graph_adjacent_edges(snap, graph, kind, node_id)?);
        }
        for (tid, edge) in edge_tids {
            self.graph_delete_item(snap, graph, tid, &edge)?;
        }
        self.graph_delete_item(snap, graph, node_tid, &node)?;
        Ok(1)
    }

    fn graph_insert_item(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        item: &GraphItem,
    ) -> Result<()> {
        let col_types = column_types(&graph.table);
        let values = graph_values(item);
        let tuple =
            self.encode_row_with_toast(snap, &graph.table, &col_types, &values, None, None)?;
        let mut out_tid = Tid {
            page_id: PageId::INVALID,
            slot_id: 0,
        };
        self.heap.insert(InsertContext {
            rel: relation_desc(&graph.table, &col_types),
            snapshot: snap,
            tuple: &tuple,
            out_tid: Some(&mut out_tid),
        })?;
        for kind in GRAPH_KEY_KINDS {
            let key = GraphKeyCodec::encode(kind, item).map_err(graph_error)?;
            let entry = self.graph_index(graph, kind)?;
            self.open_btree(&entry)?.insert(&key, out_tid)?;
            self.record_index_undo(
                snap.current_xid(),
                &entry,
                key,
                out_tid,
                crate::engine::IndexUndoOp::Inserted,
            );
        }
        Ok(())
    }

    fn graph_update_item(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        old_tid: Tid,
        _old_item: &GraphItem,
        new_item: &GraphItem,
    ) -> Result<()> {
        let col_types = column_types(&graph.table);
        let (old_raw_values, _) =
            self.read_row_by_tid_with_node_id(&graph.table, &col_types, old_tid)?;
        let tuple = self.encode_row_with_toast(
            snap,
            &graph.table,
            &col_types,
            &graph_values(new_item),
            None,
            Some(&old_raw_values),
        )?;
        let mut out_tid = Tid {
            page_id: PageId::INVALID,
            slot_id: 0,
        };
        self.heap.update(UpdateContext {
            rel: relation_desc(&graph.table, &col_types),
            snapshot: snap,
            old_tid,
            new_tuple: &tuple,
            out_tid: Some(&mut out_tid),
            clog: self.clog.as_ref(),
            hot_eligible: true,
        })?;
        if out_tid.page_id != old_tid.page_id {
            // Keep the old entry so another transaction can still find the
            // committed version while this update is in flight. Visibility
            // filtering and later vacuum own retirement of dead entries.
            for kind in GRAPH_KEY_KINDS {
                let entry = self.graph_index(graph, kind)?;
                let new_key = GraphKeyCodec::encode(kind, new_item).map_err(graph_error)?;
                self.open_btree(&entry)?.insert(&new_key, out_tid)?;
                self.record_index_undo(
                    snap.current_xid(),
                    &entry,
                    new_key,
                    out_tid,
                    crate::engine::IndexUndoOp::Inserted,
                );
            }
        }
        Ok(())
    }

    fn graph_delete_item(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        tid: Tid,
        _item: &GraphItem,
    ) -> Result<()> {
        let col_types = column_types(&graph.table);
        // Logical deletion is already MVCC-filtered by graph lookups. Keep the
        // physical entry until vacuum so concurrent readers never lose the
        // last committed version of this row.
        self.heap.delete(DeleteContext {
            rel: relation_desc(&graph.table, &col_types),
            snapshot: snap,
            tid,
            clog: self.clog.as_ref(),
        })?;
        Ok(())
    }

    fn graph_lookup_identity(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        record_type: i32,
        id: i64,
    ) -> Result<Option<(Tid, GraphItem)>> {
        let key = GraphKeyCodec::identity(record_type, id);
        let entry = self.graph_index(graph, GraphKeyKind::Identity)?;
        for tid in self.open_btree(&entry)?.lookup_all(&key)? {
            let Some(visible_tid) = self.heap_tuple_visible(snap, tid)? else {
                continue;
            };
            let values =
                self.read_row_by_tid(snap, &graph.table, &column_types(&graph.table), visible_tid)?;
            let item = graph_item_from_values(&values)?;
            if item.record_type == record_type && item.id == id {
                return Ok(Some((visible_tid, item)));
            }
        }
        Ok(None)
    }

    fn graph_adjacent_edges(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        kind: GraphKeyKind,
        node_id: i64,
    ) -> Result<BTreeMap<Tid, GraphItem>> {
        let entry = self.graph_index(graph, kind)?;
        let start = match kind {
            GraphKeyKind::Out => GraphKeyCodec::out(GRAPH_RECORD_EDGE, node_id, i64::MIN),
            GraphKeyKind::In => GraphKeyCodec::inbound(GRAPH_RECORD_EDGE, node_id, i64::MIN),
            GraphKeyKind::Identity => {
                return Err(EngineError::InvalidArgument(
                    "identity is not an adjacency index".to_string(),
                ))
            }
        };
        let mut edges = BTreeMap::new();
        for (key, tid) in self.open_btree(&entry)?.range_scan(Some(&start), None)? {
            if key.len() != start.len() {
                return Err(EngineError::Corrupted(format!(
                    "graph adjacency index contains a malformed {}-byte key",
                    key.len()
                )));
            }
            if key[..12] != start[..12] {
                break;
            }
            let Some(visible_tid) = self.heap_tuple_visible(snap, tid)? else {
                continue;
            };
            let values =
                self.read_row_by_tid(snap, &graph.table, &column_types(&graph.table), visible_tid)?;
            let item = graph_item_from_values(&values)?;
            let matches = match kind {
                GraphKeyKind::Out => item.src == node_id,
                GraphKeyKind::In => item.dst == node_id,
                GraphKeyKind::Identity => unreachable!(),
            };
            if item.record_type == GRAPH_RECORD_EDGE && matches {
                edges.insert(visible_tid, item);
            }
        }
        Ok(edges)
    }

    pub(crate) fn lock_graph(&self, xid: TxnId, name: &str, mode: LockMode) -> Result<GraphEntry> {
        let relation_name = self.graph_entry(name)?.relation_name.clone();
        let table = self.lock_table_entry(xid, &relation_name, mode)?;
        let mut graph = self.graph_entry(name)?;
        graph.table = table;
        Ok(graph)
    }

    /// Return the live graph registration, including its side-file metadata,
    /// internal relation name and heap table entry.
    pub fn graph_entry(&self, name: &str) -> Result<GraphEntry> {
        self.graphs
            .read()
            .get(name)
            .cloned()
            .ok_or_else(|| EngineError::GraphNotFound(name.to_string()))
    }

    fn graph_index(&self, graph: &GraphEntry, kind: GraphKeyKind) -> Result<IndexEntry> {
        graph_index_from_slice(&self.indexes.read(), graph.metadata.oid, kind)
    }
}

pub(crate) fn is_graph_relation(engine: &Engine, entry: &TableEntry) -> bool {
    engine
        .indexes
        .read()
        .iter()
        .any(|index| index.table_oid == entry.oid && index.kind == AmKind::Graph)
}

pub(crate) fn graph_i64(literal: &Literal, operand: &str) -> Result<i64> {
    match literal {
        Literal::Int(value) => Ok(*value),
        _ => Err(EngineError::InvalidArgument(format!(
            "{operand} must be an INT8 literal"
        ))),
    }
}

pub(crate) fn graph_json(literal: &Literal) -> Result<String> {
    let Literal::Str(text) = literal else {
        return Err(EngineError::InvalidArgument(
            "graph properties must be a JSONB text literal, not SQL NULL".to_string(),
        ));
    };
    pg_am_graph::model::validate_json(text).map_err(graph_error)?;
    Ok(text.clone())
}

pub(crate) fn graph_item_from_values(values: &[Value]) -> Result<GraphItem> {
    let [Some(Datum::Int4(record_type)), Some(Datum::Int8(id)), Some(Datum::Int8(src)), Some(Datum::Int8(dst)), Some(Datum::Jsonb(properties))] =
        values
    else {
        return Err(EngineError::Corrupted(
            "GraphItem contains NULL, external, or mistyped attributes".to_string(),
        ));
    };
    let item = GraphItem {
        record_type: *record_type,
        id: *id,
        src: *src,
        dst: *dst,
        properties: properties.clone(),
    };
    item.validate()
        .map_err(|error| EngineError::Corrupted(format!("invalid GraphItem: {error}")))?;
    Ok(item)
}

pub(crate) fn graph_key_from_values(kind: GraphKeyKind, values: &[Value]) -> Result<Vec<u8>> {
    let item = graph_item_ids_from_values(values)?;
    Ok(match kind {
        GraphKeyKind::Identity => GraphKeyCodec::identity(item.record_type, item.id).to_vec(),
        GraphKeyKind::Out => GraphKeyCodec::out(item.record_type, item.src, item.id).to_vec(),
        GraphKeyKind::In => GraphKeyCodec::inbound(item.record_type, item.dst, item.id).to_vec(),
    })
}

pub(crate) fn graph_key_kind_from_column(column: &str) -> Option<GraphKeyKind> {
    match column {
        "id" => Some(GraphKeyKind::Identity),
        "src" => Some(GraphKeyKind::Out),
        "dst" => Some(GraphKeyKind::In),
        _ => None,
    }
}

pub(crate) fn recover_graph_registry(
    data_dir: &Path,
    tables: &HashMap<String, TableEntry>,
    indexes: &[IndexEntry],
    sequences: &SequenceManager,
) -> Result<HashMap<String, GraphEntry>> {
    let root = data_dir.join("graph");
    let entries = match std::fs::read_dir(&root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(error) => return Err(EngineError::Storage(error.into())),
    };
    let mut graphs = HashMap::new();
    for entry in entries {
        let entry = entry.map_err(|error| EngineError::Storage(error.into()))?;
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(oid) = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.parse::<u64>().ok())
            .map(Oid)
        else {
            continue;
        };
        let Some(store) = GraphStore::open(data_dir, oid).map_err(graph_error)? else {
            continue;
        };
        let metadata = store.metadata().clone();
        let Some((relation_name, table)) =
            tables.iter().find(|(_, table)| table.oid == metadata.oid)
        else {
            continue;
        };
        validate_graph_table(&metadata, relation_name, table)?;
        for kind in GRAPH_KEY_KINDS {
            graph_index_from_slice(indexes, metadata.oid, kind)?;
        }
        let sequence = sequences
            .states
            .lock()
            .get(&metadata.edge_sequence_oid)
            .cloned();
        let Some(sequence) = sequence else {
            return Err(EngineError::Corrupted(format!(
                "graph {} references missing edge sequence {}",
                metadata.oid, metadata.edge_sequence_oid
            )));
        };
        if sequence.name != graph_sequence_name(metadata.oid) {
            return Err(EngineError::Corrupted(format!(
                "graph {} edge sequence has unexpected name {:?}",
                metadata.oid, sequence.name
            )));
        }
        let graph = GraphEntry {
            relation_name: relation_name.clone(),
            table: table.clone(),
            metadata: metadata.clone(),
        };
        if graphs.insert(metadata.name.clone(), graph).is_some() {
            return Err(EngineError::Corrupted(format!(
                "duplicate graph name {:?}",
                metadata.name
            )));
        }
    }
    // A live Graph catalog relation without its side file is corruption, not
    // an empty registry. Only side files with no catalog owner are orphans.
    let expected = indexes
        .iter()
        .filter(|index| index.kind == AmKind::Graph)
        .map(|index| index.table_oid)
        .chain(tables.iter().filter_map(|(relation_name, table)| {
            let graph_oid = graph_oid_from_relation_name(relation_name)?;
            (table.oid == graph_oid && graph_schema_matches(table)).then_some(graph_oid)
        }))
        .collect::<HashSet<_>>();
    for graph_oid in expected {
        if !graphs.values().any(|graph| graph.metadata.oid == graph_oid) {
            return Err(EngineError::Corrupted(format!(
                "graph catalog relation {graph_oid} has no side file"
            )));
        }
    }
    Ok(graphs)
}

pub(crate) fn remove_orphan_graph_directories(
    data_dir: &Path,
    graphs: &HashMap<String, GraphEntry>,
) {
    let live = graphs
        .values()
        .map(|graph| graph.metadata.oid)
        .collect::<HashSet<_>>();
    let root = data_dir.join("graph");
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(oid) = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.parse::<u64>().ok())
            .map(Oid)
        else {
            continue;
        };
        if !live.contains(&oid) {
            remove_graph_directory(data_dir, oid);
        }
    }
}

fn graph_schema_matches(table: &TableEntry) -> bool {
    table
        .columns
        .iter()
        .map(|column| (column.name.as_str(), column.col_type))
        .eq(GRAPH_ITEM_COLUMN_NAMES.into_iter().zip(GRAPH_ITEM_COLUMNS))
}

fn validate_graph_table(
    metadata: &GraphMetadata,
    relation_name: &str,
    table: &TableEntry,
) -> Result<()> {
    let schema_matches = graph_schema_matches(table);
    if relation_name != graph_relation_name(metadata.oid)
        || table.first_page != metadata.first_page
        || !schema_matches
    {
        return Err(EngineError::Corrupted(format!(
            "graph {} side file disagrees with its heap relation",
            metadata.oid
        )));
    }
    Ok(())
}

fn graph_index_from_slice(
    indexes: &[IndexEntry],
    graph_oid: Oid,
    kind: GraphKeyKind,
) -> Result<IndexEntry> {
    let column = graph_key_column(kind);
    let mut matching = indexes.iter().filter(|index| {
        index.table_oid == graph_oid && index.kind == AmKind::Graph && index.column == column
    });
    let index = matching.next().ok_or_else(|| {
        EngineError::Corrupted(format!("graph {graph_oid} is missing its {column} index"))
    })?;
    if matching.next().is_some() || index.key_type != ColumnType::Bytea {
        return Err(EngineError::Corrupted(format!(
            "graph {graph_oid} has duplicate or mistyped {column} indexes"
        )));
    }
    Ok(index.clone())
}

fn graph_values(item: &GraphItem) -> Vec<Value> {
    vec![
        Some(Datum::Int4(item.record_type)),
        Some(Datum::Int8(item.id)),
        Some(Datum::Int8(item.src)),
        Some(Datum::Int8(item.dst)),
        Some(Datum::Jsonb(item.properties.clone())),
    ]
}

fn graph_key_column(kind: GraphKeyKind) -> &'static str {
    match kind {
        GraphKeyKind::Identity => "id",
        GraphKeyKind::Out => "src",
        GraphKeyKind::In => "dst",
    }
}

fn graph_key_name(kind: GraphKeyKind) -> &'static str {
    match kind {
        GraphKeyKind::Identity => "identity",
        GraphKeyKind::Out => "out",
        GraphKeyKind::In => "in",
    }
}

fn graph_relation_name(graph_oid: Oid) -> String {
    format!("__graph_{}", graph_oid.0)
}

fn graph_oid_from_relation_name(name: &str) -> Option<Oid> {
    let oid = name.strip_prefix("__graph_")?.parse::<u64>().ok()?;
    (oid != Oid::INVALID.0).then_some(Oid(oid))
}

fn graph_sequence_name(graph_oid: Oid) -> String {
    format!("__graph_{}_edges", graph_oid.0)
}

fn graph_error(error: pg_am_graph::GraphError) -> EngineError {
    use pg_am_graph::GraphError;
    match error {
        GraphError::Unsupported(message) => EngineError::Unsupported(message.to_string()),
        GraphError::Corrupted(message) => EngineError::Corrupted(message),
        GraphError::InvalidArgument(message) | GraphError::Capacity(message) => {
            EngineError::InvalidArgument(message)
        }
        GraphError::Storage(message) => EngineError::Storage(pg_storage::error::StorageError::Io(
            std::io::Error::other(message),
        )),
    }
}

fn remove_graph_directory(data_dir: &Path, graph_oid: Oid) {
    let path = data_dir.join("graph").join(graph_oid.0.to_string());
    if let Err(error) = std::fs::remove_dir_all(&path) {
        if error.kind() != std::io::ErrorKind::NotFound {
            tracing::warn!(%error, path = %path.display(), "failed to remove graph directory");
        }
    }
}

impl Engine {
    fn ensure_graph_index_catalog_room(
        &self,
        graph_oid: Oid,
        index_oid: Oid,
        kind: GraphKeyKind,
    ) -> Result<()> {
        for (def, row) in graph_index_catalog_rows(graph_oid, index_oid, kind, PageId(0)) {
            let columns = def.column_types();
            let tuple = pg_am_heap::tuple::encode_tuple(tuple_header(0), &columns, &row)?;
            self.ensure_catalog_room(def, tuple.len())?;
        }
        Ok(())
    }

    fn create_graph_index_catalog_rows(
        &self,
        snap: &Snapshot,
        graph_oid: Oid,
        index_oid: Oid,
        kind: GraphKeyKind,
        meta_page: PageId,
    ) -> Result<()> {
        for (def, row) in graph_index_catalog_rows(graph_oid, index_oid, kind, meta_page) {
            self.insert_catalog_row(snap, def, &row)?;
        }
        Ok(())
    }
}

fn graph_index_catalog_rows(
    graph_oid: Oid,
    index_oid: Oid,
    kind: GraphKeyKind,
    meta_page: PageId,
) -> [(&'static SystemTableDef, Vec<Value>); 4] {
    let key_name = graph_key_name(kind);
    [
        (
            &PG_CLASS,
            vec![
                Some(Datum::Int8(index_oid.0 as i64)),
                Some(Datum::Text(format!("{}_{key_name}_idx", graph_oid.0))),
                Some(Datum::Text(RELKIND_INDEX.to_string())),
                Some(Datum::Int4(1)),
                Some(Datum::Int8(0)),
                Some(Datum::Int8(GRAPH_AM_OID.0 as i64)),
            ],
        ),
        (
            &PG_ATTRIBUTE,
            vec![
                Some(Datum::Int8(index_oid.0 as i64)),
                Some(Datum::Text(graph_key_column(kind).to_string())),
                Some(Datum::Int8(BYTEA_OID.raw().0 as i64)),
                Some(Datum::Int4(-1)),
                Some(Datum::Int4(1)),
                Some(Datum::Int4(0)),
                Some(Datum::Int4(1)),
            ],
        ),
        (
            &PG_INDEX,
            vec![
                Some(Datum::Int8(index_oid.0 as i64)),
                Some(Datum::Int8(graph_oid.0 as i64)),
                Some(Datum::Int4(1)),
                Some(Datum::Int4(0)),
                Some(Datum::Int4(0)),
            ],
        ),
        (
            &PG_RELPAGES,
            vec![
                Some(Datum::Int8(index_oid.0 as i64)),
                Some(Datum::Int8(meta_page.0 as i64)),
                Some(Datum::Int8(meta_page.0 as i64)),
                Some(Datum::Int8(1)),
            ],
        ),
    ]
}

#[derive(Debug, Clone)]
struct GraphWork {
    source_tid: Tid,
    node_id: i64,
    depth: i32,
    path: Vec<i64>,
}

#[derive(Debug, Clone, Copy)]
struct GraphItemIds {
    record_type: i32,
    id: i64,
    src: i64,
    dst: i64,
}

impl Engine {
    fn execute_graph_traversal(
        &self,
        snap: &Snapshot,
        xid: TxnId,
        algorithm: GraphTraversalAlgorithm,
        traversal: crate::sql::GraphTraversal,
        options: GraphTraversalOptions,
        refresh_snapshot: bool,
    ) -> Result<QueryResult> {
        let direction = match traversal.direction {
            crate::sql::GraphDirection::Out => GraphDirection::Out,
            crate::sql::GraphDirection::In => GraphDirection::In,
            crate::sql::GraphDirection::Both => GraphDirection::Both,
        };
        let mut request = GraphTraversalRequest::new(
            algorithm,
            graph_i64(&traversal.start_node_id, "graph start node ID")?,
            direction,
            traversal.max_depth,
            options,
        )
        .map_err(graph_error)?;
        let graph = self.lock_graph(xid, &traversal.graph, LockMode::AccessShare)?;
        if !graph.metadata.directed {
            request.direction = GraphDirection::Both;
        }
        if refresh_snapshot {
            let (snap, _re_guard) = self.graph_snapshot_after_lock(snap, xid);
            self.graph_traverse(&snap, &graph, &request)
        } else {
            self.graph_traverse(snap, &graph, &request)
        }
    }

    fn graph_traverse(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        request: &GraphTraversalRequest,
    ) -> Result<QueryResult> {
        let Some(start) =
            self.graph_lookup_identity_ids(snap, graph, GRAPH_RECORD_NODE, request.start_node_id)?
        else {
            if self.graph_has_visible_nodes(snap, graph)? {
                return Err(EngineError::InvalidArgument(format!(
                    "graph start node {} does not exist",
                    request.start_node_id
                )));
            }
            return Ok(graph_rows(Vec::new()));
        };
        let work = GraphWork {
            source_tid: start.0,
            node_id: start.1.id,
            depth: 0,
            path: vec![start.1.id],
        };
        let mut hits = Vec::new();
        match request.algorithm {
            GraphTraversalAlgorithm::Bfs => {
                self.graph_bfs(snap, graph, request, work, &mut hits)?;
                hits.sort_by_key(|hit| (hit.depth, hit.node_id));
            }
            GraphTraversalAlgorithm::Dfs => {
                self.graph_dfs(snap, graph, request, work, &mut hits)?;
            }
        }
        Ok(graph_rows(hits))
    }

    fn graph_lookup_identity_ids(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        record_type: i32,
        id: i64,
    ) -> Result<Option<(Tid, GraphItemIds)>> {
        let key = GraphKeyCodec::identity(record_type, id);
        let entry = self.graph_index(graph, GraphKeyKind::Identity)?;
        for tid in self.open_btree(&entry)?.lookup_all(&key)? {
            let Some((visible_tid, item)) = self.graph_read_visible_item_ids(snap, graph, tid)?
            else {
                continue;
            };
            if item.record_type == record_type && item.id == id {
                return Ok(Some((visible_tid, item)));
            }
        }
        Ok(None)
    }

    fn graph_read_item_ids(&self, _graph: &GraphEntry, tid: Tid) -> Result<GraphItemIds> {
        // Traversal needs only the fixed-width identity fields. Read them
        // directly instead of validating and allocating the JSONB payload.
        let guard = self.storage.buffer_pool().pin(tid.page_id)?;
        let page: &[u8; PAGE_SIZE] = guard.page().try_into().expect("frame is PAGE_SIZE");
        let bytes = SlottedPage::tuple(page, tid.slot_id)?.ok_or_else(|| {
            EngineError::Corrupted(format!("no tuple at {tid} for graph item readback"))
        })?;
        graph_item_ids_from_tuple(bytes)
    }

    fn graph_read_visible_item_ids(
        &self,
        snap: &Snapshot,
        _graph: &GraphEntry,
        tid: Tid,
    ) -> Result<Option<(Tid, GraphItemIds)>> {
        let guard = self.storage.buffer_pool().pin(tid.page_id)?;
        let page: &[u8; PAGE_SIZE] = guard.page().try_into().expect("frame is PAGE_SIZE");
        let Some(visible_tid) = self.heap_tuple_visible_on_page(snap, page, tid)? else {
            return Ok(None);
        };
        let bytes = SlottedPage::tuple(page, visible_tid.slot_id)?.ok_or_else(|| {
            EngineError::Corrupted(format!(
                "no tuple at {visible_tid} for visible graph item readback"
            ))
        })?;
        Ok(Some((visible_tid, graph_item_ids_from_tuple(bytes)?)))
    }

    fn graph_has_visible_nodes(&self, snap: &Snapshot, graph: &GraphEntry) -> Result<bool> {
        let start = GraphKeyCodec::identity(GRAPH_RECORD_NODE, i64::MIN);
        let end = GraphKeyCodec::identity(GRAPH_RECORD_EDGE, i64::MIN);
        let entry = self.graph_index(graph, GraphKeyKind::Identity)?;
        let mut found = false;
        self.open_btree(&entry)?
            .try_for_each_range(Some(&start), Some(&end), |key, tid| {
                if key.len() != start.len() {
                    return Err(EngineError::Corrupted(format!(
                        "graph identity index contains a malformed {}-byte key",
                        key.len()
                    )));
                }
                let Some((_, item)) = self.graph_read_visible_item_ids(snap, graph, tid)? else {
                    return Ok(true);
                };
                if item.record_type == GRAPH_RECORD_NODE {
                    found = true;
                    return Ok(false);
                }
                Ok(true)
            })?;
        Ok(found)
    }

    fn graph_bfs(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        request: &GraphTraversalRequest,
        start: GraphWork,
        hits: &mut Vec<GraphHit>,
    ) -> Result<()> {
        let mut queue = VecDeque::from([start]);
        let mut discovered = HashSet::from([queue[0].node_id]);
        let mut response_bytes = 0usize;
        while let Some(work) = queue.pop_front() {
            self.push_graph_hit(
                hits,
                &work,
                discovered.len(),
                &mut response_bytes,
                request.options,
            )?;
            if work.depth as u32 >= request.max_depth {
                continue;
            }
            for (neighbor, _edge_id) in self.graph_neighbors(
                snap,
                graph,
                request.direction,
                work.node_id,
                &discovered,
                request.options,
            )? {
                Self::ensure_graph_discovery_budget(discovered.len(), request.options)?;
                Self::ensure_graph_response_budget(
                    response_bytes,
                    neighbor,
                    work.depth + 1,
                    &work.path,
                    request.options,
                )?;
                let Some(source_tid) = self.graph_node_tid(snap, graph, neighbor)? else {
                    continue;
                };
                let mut path = work.path.clone();
                path.push(neighbor);
                discovered.insert(neighbor);
                queue.push_back(GraphWork {
                    source_tid,
                    node_id: neighbor,
                    depth: work.depth + 1,
                    path,
                });
            }
        }
        Ok(())
    }

    fn graph_dfs(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        request: &GraphTraversalRequest,
        start: GraphWork,
        hits: &mut Vec<GraphHit>,
    ) -> Result<()> {
        let mut visited = HashSet::new();
        let mut response_bytes = 0usize;
        self.graph_dfs_visit(
            snap,
            graph,
            request,
            start,
            hits,
            &mut visited,
            &mut response_bytes,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn graph_dfs_visit(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        request: &GraphTraversalRequest,
        work: GraphWork,
        hits: &mut Vec<GraphHit>,
        visited: &mut HashSet<i64>,
        response_bytes: &mut usize,
    ) -> Result<()> {
        if !visited.insert(work.node_id) {
            return Ok(());
        }
        self.push_graph_hit(hits, &work, visited.len(), response_bytes, request.options)?;
        if work.depth as u32 >= request.max_depth {
            return Ok(());
        }
        for (neighbor, _edge_id) in self.graph_neighbors(
            snap,
            graph,
            request.direction,
            work.node_id,
            visited,
            request.options,
        )? {
            if visited.contains(&neighbor) {
                continue;
            }
            Self::ensure_graph_discovery_budget(visited.len(), request.options)?;
            Self::ensure_graph_response_budget(
                *response_bytes,
                neighbor,
                work.depth + 1,
                &work.path,
                request.options,
            )?;
            let Some(source_tid) = self.graph_node_tid(snap, graph, neighbor)? else {
                continue;
            };
            let mut path = work.path.clone();
            path.push(neighbor);
            self.graph_dfs_visit(
                snap,
                graph,
                request,
                GraphWork {
                    source_tid,
                    node_id: neighbor,
                    depth: work.depth + 1,
                    path,
                },
                hits,
                visited,
                response_bytes,
            )?;
        }
        Ok(())
    }

    fn graph_neighbors(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        direction: GraphDirection,
        node_id: i64,
        discovered: &HashSet<i64>,
        options: GraphTraversalOptions,
    ) -> Result<Vec<(i64, i64)>> {
        let mut neighbors: HashMap<i64, i64> = HashMap::new();
        for kind in match direction {
            GraphDirection::Out => vec![GraphKeyKind::Out],
            GraphDirection::In => vec![GraphKeyKind::In],
            GraphDirection::Both => vec![GraphKeyKind::Out, GraphKeyKind::In],
        } {
            self.graph_visit_adjacent_edges(snap, graph, kind, node_id, |item| {
                let neighbor = match direction {
                    GraphDirection::Out => item.dst,
                    GraphDirection::In => item.src,
                    GraphDirection::Both => {
                        if item.src == node_id {
                            item.dst
                        } else {
                            item.src
                        }
                    }
                };
                if discovered.contains(&neighbor) {
                    return Ok(true);
                }
                if let Some(edge_id) = neighbors.get_mut(&neighbor) {
                    *edge_id = (*edge_id).min(item.id);
                    return Ok(true);
                }
                Self::ensure_graph_discovery_budget(discovered.len() + neighbors.len(), options)?;
                neighbors.insert(neighbor, item.id);
                Ok(true)
            })?;
        }
        let mut neighbors = neighbors.into_iter().collect::<Vec<_>>();
        neighbors.sort_unstable_by_key(|(neighbor, _)| *neighbor);
        Ok(neighbors)
    }

    fn graph_visit_adjacent_edges<F>(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        kind: GraphKeyKind,
        node_id: i64,
        mut visit: F,
    ) -> Result<()>
    where
        F: FnMut(GraphItemIds) -> Result<bool>,
    {
        let entry = self.graph_index(graph, kind)?;
        let start = match kind {
            GraphKeyKind::Out => GraphKeyCodec::out(GRAPH_RECORD_EDGE, node_id, i64::MIN),
            GraphKeyKind::In => GraphKeyCodec::inbound(GRAPH_RECORD_EDGE, node_id, i64::MIN),
            GraphKeyKind::Identity => {
                return Err(EngineError::InvalidArgument(
                    "identity is not an adjacency index".to_string(),
                ))
            }
        };
        self.open_btree(&entry)?
            .try_for_each_range(Some(&start), None, |key, tid| {
                if key.len() != start.len() {
                    return Err(EngineError::Corrupted(format!(
                        "graph adjacency index contains a malformed {}-byte key",
                        key.len()
                    )));
                }
                if key[..12] != start[..12] {
                    return Ok(false);
                }
                let Some((_, item)) = self.graph_read_visible_item_ids(snap, graph, tid)? else {
                    return Ok(true);
                };
                let matches = match kind {
                    GraphKeyKind::Out => item.src == node_id,
                    GraphKeyKind::In => item.dst == node_id,
                    GraphKeyKind::Identity => unreachable!(),
                };
                if item.record_type == GRAPH_RECORD_EDGE && matches {
                    visit(item)
                } else {
                    Ok(true)
                }
            })
    }

    fn graph_node_tid(
        &self,
        snap: &Snapshot,
        graph: &GraphEntry,
        node_id: i64,
    ) -> Result<Option<Tid>> {
        if let Some((tid, _)) =
            self.graph_lookup_identity_ids(snap, graph, GRAPH_RECORD_NODE, node_id)?
        {
            return Ok(Some(tid));
        }
        if self.graph_identity_has_physical_entry(graph, node_id)? {
            // A visible edge may point to a node committed after this
            // transaction's snapshot. Skip that edge instead of treating the
            // snapshot's invisibility as physical corruption.
            return Ok(None);
        }
        Err(EngineError::Corrupted(format!(
            "graph adjacency references missing node {node_id}"
        )))
    }

    fn graph_identity_has_physical_entry(&self, graph: &GraphEntry, node_id: i64) -> Result<bool> {
        let key = GraphKeyCodec::identity(GRAPH_RECORD_NODE, node_id);
        let entry = self.graph_index(graph, GraphKeyKind::Identity)?;
        for tid in self.open_btree(&entry)?.lookup_all(&key)? {
            let item = self.graph_read_item_ids(graph, tid)?;
            if item.record_type == GRAPH_RECORD_NODE && item.id == node_id {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn ensure_graph_discovery_budget(
        discovered: usize,
        options: GraphTraversalOptions,
    ) -> Result<()> {
        if discovered >= options.max_results {
            return Err(graph_budget_error(
                "result",
                "max_results",
                options.max_results,
            ));
        }
        if discovered >= options.max_visited_nodes {
            return Err(graph_budget_error(
                "visited-node",
                "max_visited_nodes",
                options.max_visited_nodes,
            ));
        }
        Ok(())
    }

    fn ensure_graph_response_budget(
        current_bytes: usize,
        neighbor: i64,
        depth: i32,
        parent_path: &[i64],
        options: GraphTraversalOptions,
    ) -> Result<()> {
        let projected = current_bytes
            .checked_add(graph_response_bytes(
                neighbor,
                depth,
                parent_path,
                Some(neighbor),
            ))
            .ok_or_else(|| graph_budget_overflow("projected-value"))?;
        if projected > options.max_response_bytes {
            return Err(graph_budget_error(
                "projected-value",
                "max_response_bytes",
                options.max_response_bytes,
            ));
        }
        Ok(())
    }

    fn push_graph_hit(
        &self,
        hits: &mut Vec<GraphHit>,
        work: &GraphWork,
        visited_count: usize,
        response_bytes: &mut usize,
        options: GraphTraversalOptions,
    ) -> Result<()> {
        if hits.len() >= options.max_results {
            return Err(graph_budget_error(
                "result",
                "max_results",
                options.max_results,
            ));
        }
        if visited_count > options.max_visited_nodes {
            return Err(graph_budget_error(
                "visited-node",
                "max_visited_nodes",
                options.max_visited_nodes,
            ));
        }
        let next_response_bytes = response_bytes
            .checked_add(graph_work_response_bytes(work))
            .ok_or_else(|| graph_budget_overflow("projected-value"))?;
        if next_response_bytes > options.max_response_bytes {
            return Err(graph_budget_error(
                "projected-value",
                "max_response_bytes",
                options.max_response_bytes,
            ));
        }
        hits.push(
            GraphHit::new(work.source_tid, work.node_id, work.depth, &work.path)
                .map_err(graph_error)?,
        );
        *response_bytes = next_response_bytes;
        Ok(())
    }
}

fn graph_budget_error(kind: &str, key: &str, max: usize) -> EngineError {
    EngineError::Unsupported(format!(
        "graph traversal {kind} budget exceeded: {key}={max}; reduce MAX_DEPTH or increase the configured budget"
    ))
}

fn graph_budget_overflow(kind: &str) -> EngineError {
    EngineError::Unsupported(format!(
        "graph traversal {kind} budget overflow; reduce MAX_DEPTH or increase the configured budget"
    ))
}

fn graph_item_ids_from_values(values: &[Value]) -> Result<GraphItemIds> {
    let [Some(Datum::Int4(record_type)), Some(Datum::Int8(id)), Some(Datum::Int8(src)), Some(Datum::Int8(dst)), Some(properties)] =
        values
    else {
        return Err(EngineError::Corrupted(
            "GraphItem contains NULL or mistyped attributes".to_string(),
        ));
    };
    if !matches!(properties, Datum::Jsonb(_) | Datum::External(_)) {
        return Err(EngineError::Corrupted(
            "GraphItem properties are not JSONB or a TOAST pointer".to_string(),
        ));
    }
    graph_item_ids(*record_type, *id, *src, *dst)
}

/// Decode only GraphItem's four fixed-width identity fields and the varlena
/// envelope. JSONB syntax is validated at DML time and when properties are
/// actually read; traversal never detoasts or parses the payload.
fn graph_item_ids_from_tuple(bytes: &[u8]) -> Result<GraphItemIds> {
    let header = TupleHeader::read_from(bytes)?;
    if header.natts() != GRAPH_ITEM_COLUMNS.len() || header.t_infomask & HEAP_HASNULL != 0 {
        return Err(EngineError::Corrupted(
            "GraphItem contains NULL or an unexpected attribute count".to_string(),
        ));
    }
    let data = header.t_hoff as usize;
    if data < TUPLE_HEADER_SIZE || data % 8 != 0 {
        return Err(EngineError::Corrupted(format!(
            "GraphItem has invalid t_hoff {data}"
        )));
    }
    let fixed_end = data
        .checked_add(GRAPH_ITEM_FIXED_WIDTH + 4)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| {
            EngineError::Corrupted("GraphItem fixed-width fields are truncated".to_string())
        })?;
    let record_type = i32::from_le_bytes(bytes[data..data + 4].try_into().unwrap());
    let id = i64::from_le_bytes(bytes[data + 4..data + 12].try_into().unwrap());
    let src = i64::from_le_bytes(bytes[data + 12..data + 20].try_into().unwrap());
    let dst = i64::from_le_bytes(
        bytes[data + 20..data + GRAPH_ITEM_FIXED_WIDTH]
            .try_into()
            .unwrap(),
    );
    let vl_len = u32::from_le_bytes(
        bytes[data + GRAPH_ITEM_FIXED_WIDTH..fixed_end]
            .try_into()
            .unwrap(),
    );
    let property_end = if is_external(vl_len) {
        let end = data
            .checked_add(GRAPH_ITEM_FIXED_WIDTH + TOAST_POINTER_SIZE)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| {
                EngineError::Corrupted("GraphItem TOAST pointer is truncated".to_string())
            })?;
        ToastPointer::decode(&bytes[data + GRAPH_ITEM_FIXED_WIDTH..end])?;
        end
    } else {
        let total = (vl_len & VARLENA_LEN_MASK) as usize;
        if total < 4 {
            return Err(EngineError::Corrupted(format!(
                "GraphItem varlena length {total} is smaller than its header"
            )));
        }
        data.checked_add(GRAPH_ITEM_FIXED_WIDTH + total)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| {
                EngineError::Corrupted("GraphItem properties are truncated".to_string())
            })?
    };
    let trailing = bytes.len() - property_end;
    let expected_trailing = if header.t_infomask2 & HEAP_HAS_NODEID != 0 {
        4
    } else {
        0
    };
    if trailing != expected_trailing {
        return Err(EngineError::Corrupted(format!(
            "GraphItem has {trailing} trailing bytes, expected {expected_trailing}"
        )));
    }
    graph_item_ids(record_type, id, src, dst)
}

fn graph_item_ids(record_type: i32, id: i64, src: i64, dst: i64) -> Result<GraphItemIds> {
    match record_type {
        GRAPH_RECORD_NODE if id == src && id == dst => {}
        GRAPH_RECORD_NODE => {
            return Err(EngineError::Corrupted(
                "graph node requires id = src = dst".to_string(),
            ))
        }
        GRAPH_RECORD_EDGE => {}
        other => {
            return Err(EngineError::Corrupted(format!(
                "unknown graph record_type {other}"
            )))
        }
    }
    Ok(GraphItemIds {
        record_type,
        id,
        src,
        dst,
    })
}

fn graph_rows(hits: Vec<GraphHit>) -> QueryResult {
    QueryResult::Rows {
        columns: vec![
            "node_id".to_string(),
            "depth".to_string(),
            "path".to_string(),
        ],
        rows: hits
            .into_iter()
            .map(|hit| {
                vec![
                    Some(Datum::Int8(hit.node_id)),
                    Some(Datum::Int4(hit.depth)),
                    Some(Datum::Jsonb(hit.path)),
                ]
            })
            .collect(),
    }
}

fn graph_work_response_bytes(work: &GraphWork) -> usize {
    graph_response_bytes(work.node_id, work.depth, &work.path, None)
}

fn graph_response_bytes(node_id: i64, depth: i32, path: &[i64], suffix: Option<i64>) -> usize {
    node_id.to_string().len() + depth.to_string().len() + graph_path_json_bytes(path, suffix)
}

fn graph_path_json_bytes(path: &[i64], suffix: Option<i64>) -> usize {
    let count = path.len() + usize::from(suffix.is_some());
    2 + count.saturating_sub(1)
        + path
            .iter()
            .chain(suffix.iter())
            .map(|node_id| node_id.to_string().len())
            .sum::<usize>()
}

#[cfg(test)]
mod tests {
    use super::*;
    use pg_am_heap::tuple::{decode_tuple, encode_tuple, encode_tuple_with_node_id};

    fn assert_ids_eq(actual: GraphItemIds, expected: GraphItemIds) {
        assert_eq!(actual.record_type, expected.record_type);
        assert_eq!(actual.id, expected.id);
        assert_eq!(actual.src, expected.src);
        assert_eq!(actual.dst, expected.dst);
    }

    #[test]
    fn graph_item_ids_fast_path_matches_full_decode() {
        let item = GraphItem::node(7, "{\"a\":1}".to_string()).unwrap();
        let values = graph_values(&item);
        let inline =
            encode_tuple(crate::engine::tuple_header(0), &GRAPH_ITEM_COLUMNS, &values).unwrap();
        let (_, decoded) = decode_tuple(&inline, &GRAPH_ITEM_COLUMNS).unwrap();
        assert_ids_eq(
            graph_item_ids_from_tuple(&inline).unwrap(),
            graph_item_ids_from_values(&decoded).unwrap(),
        );

        let external_values = vec![
            values[0].clone(),
            values[1].clone(),
            values[2].clone(),
            values[3].clone(),
            Some(Datum::External(ToastPointer {
                va_rawsize: 16,
                va_extsize: 16,
                va_valueid: 42,
                va_toastrelid: 43,
            })),
        ];
        let external = encode_tuple(
            crate::engine::tuple_header(0),
            &GRAPH_ITEM_COLUMNS,
            &external_values,
        )
        .unwrap();
        let (_, decoded) = decode_tuple(&external, &GRAPH_ITEM_COLUMNS).unwrap();
        assert_ids_eq(
            graph_item_ids_from_tuple(&external).unwrap(),
            graph_item_ids_from_values(&decoded).unwrap(),
        );

        let with_node_id = encode_tuple_with_node_id(
            crate::engine::tuple_header(0),
            &GRAPH_ITEM_COLUMNS,
            &values,
            99,
        )
        .unwrap();
        let (_, decoded) = decode_tuple(&with_node_id, &GRAPH_ITEM_COLUMNS).unwrap();
        assert_eq!(
            pg_am_heap::tuple::tuple_node_id(&with_node_id, &GRAPH_ITEM_COLUMNS).unwrap(),
            Some(99)
        );
        assert_ids_eq(
            graph_item_ids_from_tuple(&with_node_id).unwrap(),
            graph_item_ids_from_values(&decoded).unwrap(),
        );

        let edge = GraphItem::edge(5, 11, 22, "{\"kind\":\"edge\"}".to_string()).unwrap();
        let edge_values = graph_values(&edge);
        let edge_inline = encode_tuple(
            crate::engine::tuple_header(0),
            &GRAPH_ITEM_COLUMNS,
            &edge_values,
        )
        .unwrap();
        let (_, decoded) = decode_tuple(&edge_inline, &GRAPH_ITEM_COLUMNS).unwrap();
        assert_ids_eq(
            graph_item_ids_from_tuple(&edge_inline).unwrap(),
            graph_item_ids_from_values(&decoded).unwrap(),
        );

        let edge_external_values = vec![
            edge_values[0].clone(),
            edge_values[1].clone(),
            edge_values[2].clone(),
            edge_values[3].clone(),
            Some(Datum::External(ToastPointer {
                va_rawsize: 16,
                va_extsize: 16,
                va_valueid: 42,
                va_toastrelid: 43,
            })),
        ];
        let edge_external = encode_tuple(
            crate::engine::tuple_header(0),
            &GRAPH_ITEM_COLUMNS,
            &edge_external_values,
        )
        .unwrap();
        let (_, decoded) = decode_tuple(&edge_external, &GRAPH_ITEM_COLUMNS).unwrap();
        assert_ids_eq(
            graph_item_ids_from_tuple(&edge_external).unwrap(),
            graph_item_ids_from_values(&decoded).unwrap(),
        );

        let edge_with_node_id = encode_tuple_with_node_id(
            crate::engine::tuple_header(0),
            &GRAPH_ITEM_COLUMNS,
            &edge_values,
            99,
        )
        .unwrap();
        let (_, decoded) = decode_tuple(&edge_with_node_id, &GRAPH_ITEM_COLUMNS).unwrap();
        assert_ids_eq(
            graph_item_ids_from_tuple(&edge_with_node_id).unwrap(),
            graph_item_ids_from_values(&decoded).unwrap(),
        );

        for truncated in [
            &inline[..inline.len() - 1],
            &external[..external.len() - 1],
            &with_node_id[..with_node_id.len() - 1],
            &edge_inline[..edge_inline.len() - 1],
            &edge_external[..edge_external.len() - 1],
            &edge_with_node_id[..edge_with_node_id.len() - 1],
        ] {
            assert!(graph_item_ids_from_tuple(truncated).is_err());
        }
    }
}
