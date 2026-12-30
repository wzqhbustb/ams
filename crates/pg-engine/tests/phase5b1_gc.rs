//! Phase 5b-1 Stage C: incremental multi-AM GC coordinator.

use std::path::Path;
use std::time::{Duration, Instant};

use pg_am_heap::access_method::{AccessMethod, RelationDesc};
use pg_am_heap::ColumnType;
use pg_engine::planner::AmKind;
use pg_engine::{Datum, Engine, EngineConfig, EngineError, QueryResult};
use pg_storage::types::PageId;
use pg_txn::Snapshot;
use tempfile::TempDir;

fn open(dir: &Path, max_pages: usize, max_estimated_bytes: u64) -> Engine {
    let mut config = EngineConfig::new(dir);
    config.gc_max_pages_per_batch = max_pages;
    config.gc_max_estimated_bytes_per_batch = max_estimated_bytes;
    config.inverted_seal_batch_size = 1;
    Engine::open(dir, config).unwrap()
}

fn rows(result: QueryResult) -> Vec<Vec<Option<Datum>>> {
    let QueryResult::Rows { rows, .. } = result else {
        panic!("expected rows")
    };
    rows
}

fn ids(result: QueryResult) -> Vec<i64> {
    rows(result)
        .into_iter()
        .map(|row| match &row[0] {
            Some(Datum::Int4(value)) => *value as i64,
            Some(Datum::Int8(value)) => *value,
            other => panic!("unexpected id: {other:?}"),
        })
        .collect()
}

#[test]
fn gc_reclaims_heap_in_batches_and_honors_oldest_horizon() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 1, 64);
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    engine.create_index(None, "t", "id").unwrap();
    let values = (1..=200)
        .map(|id| format!("({id}, 'payload-{id}')"))
        .collect::<Vec<_>>()
        .join(", ");
    engine
        .exec(None, &format!("INSERT INTO t VALUES {values}"))
        .unwrap();

    assert_eq!(
        ids(engine.exec(None, "SELECT id FROM t").unwrap()).len(),
        200
    );
    let old = engine.begin_txn().unwrap();
    assert!(matches!(
        engine.exec(None, "DELETE FROM t WHERE id >= 0"),
        Ok(QueryResult::Affected(200))
    ));
    assert_eq!(
        engine.gc_once().unwrap().dead_tuples,
        0,
        "the old snapshot must pin every deleted version"
    );
    old.abort().unwrap();
    let _ = engine.gc_take_batch_windows();

    // Merging the same relation twice must recollect from the oldest horizon,
    // not concatenate independently collected dead sets.
    engine.queue_gc("t").unwrap();
    engine.queue_gc("t").unwrap();
    let stats = engine.gc_once().unwrap();
    assert_eq!(stats.dead_tuples, 200);
    assert!(
        stats.work_items >= 2,
        "expected multiple batches: {stats:?}"
    );
    assert!(stats.index_entries_removed > 0, "{stats:?}");
    assert!(stats.heap_pages_compacted >= 2, "{stats:?}");
    let batch_windows = engine.gc_take_batch_windows();
    assert_eq!(batch_windows.len(), stats.work_items as usize);
    assert!(batch_windows
        .iter()
        .all(|window| window.table_oid == engine.describe_table("t").unwrap().oid));
    assert!(engine.gc_is_idle());
    assert!(ids(engine.exec(None, "SELECT id FROM t").unwrap()).is_empty());
    assert_eq!(engine.gc_once().unwrap().dead_tuples, 0);
    engine.shutdown();
}

#[test]
fn gc_sorts_dead_index_keys_for_shuffled_heap_layout() {
    fn gc_hits(shuffled: bool) -> u64 {
        let tmp = TempDir::new().unwrap();
        let engine = open(tmp.path(), 64, 1024 * 1024);
        engine
            .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
            .unwrap();
        let mut insert_ids = (1..=4_000i64).collect::<Vec<_>>();
        if shuffled {
            let mut state = 0x1234_5678_9abc_def0u64;
            for i in (1..insert_ids.len()).rev() {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let j = (state >> 33) as usize % (i + 1);
                insert_ids.swap(i, j);
            }
        }
        for chunk in insert_ids.chunks(100) {
            let values = chunk
                .iter()
                .map(|id| format!("({id}, 'payload-{id}')"))
                .collect::<Vec<_>>()
                .join(", ");
            engine
                .exec(None, &format!("INSERT INTO t VALUES {values}"))
                .unwrap();
        }
        // Bulk-build the same ordered index shape for both heap layouts. DML
        // leaves entries for GC (7a), which must enumerate its idempotent
        // cleanup in encoded-key order rather than random heap order.
        engine.create_index(None, "t", "id").unwrap();
        assert_eq!(
            engine.exec(None, "DELETE FROM t WHERE id <= 3000").unwrap(),
            QueryResult::Affected(3_000)
        );
        let hits_before = engine.storage().buffer_pool().hits();
        let stats = engine.gc_once().unwrap();
        let hits = engine.storage().buffer_pool().hits() - hits_before;
        assert_eq!(stats.dead_tuples, 3_000, "{stats:?}");
        assert_eq!(stats.index_entries_removed, 3_000, "{stats:?}");
        assert_eq!(
            ids(engine.exec(None, "SELECT id FROM t").unwrap()).len(),
            1_000
        );
        engine.validate_index("t", "id").unwrap();
        engine.shutdown();
        hits
    }

    let ordered_hits = gc_hits(false);
    let shuffled_hits = gc_hits(true);
    assert!(
        shuffled_hits <= ordered_hits + ordered_hits / 4 + 2_048,
        "shuffled heap layout must not multiply descents/empty-leaf scans: ordered={ordered_hits}, shuffled={shuffled_hits}"
    );
}

#[test]
fn gc_sorts_graph_keys_for_shuffled_heap_layout() {
    fn gc_hits(shuffled: bool) -> u64 {
        let tmp = TempDir::new().unwrap();
        let engine = open(tmp.path(), 64, 1024 * 1024);
        engine.exec(None, "CREATE GRAPH memory").unwrap();
        let mut node_ids = (1..=4_000i64).collect::<Vec<_>>();
        if shuffled {
            let mut state = 0x1234_5678_9abc_def0u64;
            for i in (1..node_ids.len()).rev() {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let j = (state >> 33) as usize % (i + 1);
                node_ids.swap(i, j);
            }
        }
        for chunk in node_ids.chunks(100) {
            let txn = engine.begin_txn().unwrap();
            for id in chunk {
                engine
                    .exec(
                        Some(&txn),
                        &format!("GRAPH ADD NODE memory {id} PROPERTIES '{{}}'"),
                    )
                    .unwrap();
            }
            txn.commit().unwrap();
        }
        // Delete the same key prefix in both trees; only the physical heap
        // order differs. Nodes have no edge fanout, so this isolates the Graph
        // branch while still exercising all three derived entries per node.
        for first in (1..=3_000i64).step_by(100) {
            let txn = engine.begin_txn().unwrap();
            for id in first..first + 100 {
                engine
                    .exec(Some(&txn), &format!("GRAPH DELETE NODE memory {id}"))
                    .unwrap();
            }
            txn.commit().unwrap();
        }
        let hits_before = engine.storage().buffer_pool().hits();
        let stats = engine.gc_once().unwrap();
        let hits = engine.storage().buffer_pool().hits() - hits_before;
        assert_eq!(stats.dead_tuples, 3_000, "{stats:?}");
        assert_eq!(
            stats.index_entries_removed + stats.index_entries_already_gone,
            9_000,
            "{stats:?}"
        );
        assert_eq!(
            ids(engine
                .exec(None, "GRAPH BFS memory 3001 OUT MAX_DEPTH 1")
                .unwrap()),
            vec![3_001]
        );
        for index in engine.indexes() {
            if index.kind == AmKind::Graph {
                pg_am_btree::BTreeIndex::open(
                    std::sync::Arc::clone(engine.storage().buffer_pool()),
                    std::sync::Arc::clone(engine.storage().wal_writer()),
                    index.index_oid,
                    index.meta_page,
                    ColumnType::Bytea,
                )
                .unwrap()
                .validate()
                .unwrap();
            }
        }
        engine.shutdown();
        hits
    }

    let ordered_hits = gc_hits(false);
    let shuffled_hits = gc_hits(true);
    assert!(
        shuffled_hits <= ordered_hits + ordered_hits / 4 + 2_048,
        "Graph GC must sort encoded keys rather than heap order: ordered={ordered_hits}, shuffled={shuffled_hits}"
    );
}

#[test]
fn gc_sorts_hnsw_map_keys_for_shuffled_heap_layout() {
    fn gc_hits(shuffled: bool) -> u64 {
        const ROWS: i64 = 4_000;
        const DELETED: i64 = 3_000;

        let tmp = TempDir::new().unwrap();
        let engine = open(tmp.path(), 64, 1024 * 1024);
        engine
            .exec(
                None,
                "CREATE TABLE docs (id INT8, payload TEXT, embedding VECTOR(2))",
            )
            .unwrap();
        engine
            .exec(
                None,
                "CREATE INDEX docs_embedding ON docs USING hnsw (embedding vector_l2_ops)",
            )
            .unwrap();
        let (hnsw_oid, map_page) = engine
            .indexes()
            .into_iter()
            .find(|index| index.kind == AmKind::Hnsw)
            .map(|index| (index.index_oid, index.map_page.unwrap()))
            .unwrap();
        let entry = engine.describe_table("docs").unwrap();
        let columns = entry
            .columns
            .iter()
            .map(|column| column.col_type)
            .collect::<Vec<_>>();
        let rel = RelationDesc {
            rel_oid: entry.oid,
            first_page: entry.first_page,
            columns: &columns,
        };
        let mut node_ids = (1..=ROWS).collect::<Vec<_>>();
        if shuffled {
            let mut state = 0x1234_5678_9abc_def0u64;
            for i in (1..node_ids.len()).rev() {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let j = (state >> 33) as usize % (i + 1);
                node_ids.swap(i, j);
            }
        }
        // Build the real heap rows and sidecar map directly, without spending
        // most of the test in HNSW graph construction. Every NodeId has a
        // second live version, so GC skips graph deletion and this fixture
        // isolates map-key ordering while preserving the real heap/map/WAL path.
        let mut tids = vec![
            pg_storage::types::Tid {
                page_id: PageId::INVALID,
                slot_id: 0,
            };
            ROWS as usize
        ];
        for chunk in node_ids.chunks(100) {
            let xid = engine.txn_manager().begin_txn();
            let mut snapshot = Snapshot::everything();
            snapshot.set_current_xid(xid);
            for id in chunk {
                let node_id = (*id - 1) as u32;
                for version in 0..2 {
                    let tuple = pg_am_heap::tuple::encode_tuple_with_node_id(
                        pg_am_heap::tuple::TupleHeader::new(
                            pg_storage::types::TxnId::INVALID,
                            pg_storage::types::TxnId::INVALID,
                            0,
                            [0; 16],
                            pg_storage::types::Tid {
                                page_id: PageId::INVALID,
                                slot_id: 0,
                            },
                            0,
                        ),
                        &columns,
                        &[
                            Some(Datum::Int8(*id)),
                            Some(Datum::Text("small".to_string())),
                            Some(Datum::Vector(vec![*id as f32, 0.0])),
                        ],
                        node_id,
                    )
                    .unwrap();
                    let mut tid = pg_storage::types::Tid {
                        page_id: PageId::INVALID,
                        slot_id: 0,
                    };
                    engine
                        .heap()
                        .insert(pg_am_heap::access_method::InsertContext {
                            rel,
                            snapshot: &snapshot,
                            tuple: &tuple,
                            out_tid: Some(&mut tid),
                        })
                        .unwrap();
                    engine.hnsw_map_put(hnsw_oid, node_id, tid).unwrap();
                    if version == 0 {
                        tids[node_id as usize] = tid;
                    }
                }
            }
            engine.txn_manager().commit_txn(xid).unwrap();
        }
        // Leave map entries behind on purpose so GC performs real deletions.
        for chunk in tids[..DELETED as usize].chunks(100) {
            let xid = engine.txn_manager().begin_txn();
            let mut snapshot = Snapshot::everything();
            snapshot.set_current_xid(xid);
            for tid in chunk {
                engine
                    .heap()
                    .delete(pg_am_heap::access_method::DeleteContext {
                        rel,
                        snapshot: &snapshot,
                        tid: *tid,
                        clog: engine.clog().as_ref(),
                    })
                    .unwrap();
            }
            engine.txn_manager().commit_txn(xid).unwrap();
        }
        engine.queue_gc("docs").unwrap();
        let hits_before = engine.storage().buffer_pool().hits();
        let stats = engine.gc_once().unwrap();
        let hits = engine.storage().buffer_pool().hits() - hits_before;
        let errors = engine.gc_last_cycle_errors();
        assert!(errors.is_empty(), "GC errors: {errors:?}");
        assert_eq!(stats.dead_tuples, DELETED as u64, "{stats:?}");
        assert_eq!(
            stats.index_entries_removed + stats.index_entries_already_gone,
            DELETED as u64,
            "{stats:?}"
        );
        assert_eq!(
            ids(engine.exec(None, "SELECT id FROM docs").unwrap()).len(),
            (2 * ROWS - DELETED) as usize
        );
        let map = pg_am_btree::BTreeIndex::open(
            std::sync::Arc::clone(engine.storage().buffer_pool()),
            std::sync::Arc::clone(engine.storage().wal_writer()),
            hnsw_oid,
            map_page,
            ColumnType::Int8,
        )
        .unwrap();
        let deleted_key = pg_am_btree::encode_key(&Datum::Int8(0)).unwrap();
        let surviving_key = pg_am_btree::encode_key(&Datum::Int8(DELETED)).unwrap();
        assert_eq!(map.lookup_all(&deleted_key).unwrap().len(), 1);
        assert_eq!(map.lookup_all(&surviving_key).unwrap().len(), 2);
        map.validate().unwrap();
        engine.shutdown();
        hits
    }

    let ordered_hits = gc_hits(false);
    let shuffled_hits = gc_hits(true);
    assert!(
        shuffled_hits <= ordered_hits + ordered_hits / 4 + 2_048,
        "HNSW map GC must sort encoded keys rather than heap order: ordered={ordered_hits}, shuffled={shuffled_hits}"
    );
}

#[test]
fn gc_toast_backed_btree_keys_detoast_and_remove() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 1, 64);
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    let payload = "x".repeat(2_500);
    let values = (1..=480)
        .map(|id| format!("({id}, '{payload}')"))
        .collect::<Vec<_>>()
        .join(", ");
    engine
        .exec(None, &format!("INSERT INTO t VALUES {values}"))
        .unwrap();
    engine.create_index(None, "t", "payload").unwrap();
    assert_eq!(
        engine.exec(None, "DELETE FROM t WHERE id >= 0").unwrap(),
        QueryResult::Affected(480)
    );

    let scans_before = engine.heap().physical_detoast_scan_count();
    let stats = engine.gc_once().unwrap();
    let scans = engine.heap().physical_detoast_scan_count() - scans_before;
    assert_eq!(stats.dead_tuples, 480);
    assert!(stats.work_items > 1, "{stats:?}");
    assert!(
        scans > 0,
        "external TOAST keys require physical detoast: {stats:?}"
    );
    assert_eq!(stats.index_entries_removed, 480, "{stats:?}");
    assert_eq!(stats.index_entries_already_gone, 0, "{stats:?}");
    assert!(ids(engine.exec(None, "SELECT id FROM t").unwrap()).is_empty());
    engine.shutdown();
}

#[test]
fn gc_scan_budget_counts_clean_pages_and_preserves_cursor() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 1, 1);
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    engine.create_index(None, "t", "id").unwrap();
    let values = (1..=200)
        .map(|id| format!("({id}, 'payload-{id}')"))
        .collect::<Vec<_>>()
        .join(", ");
    engine
        .exec(None, &format!("INSERT INTO t VALUES {values}"))
        .unwrap();
    engine.exec(None, "DELETE FROM t WHERE id = 200").unwrap();
    let stats = engine.gc_once().unwrap();
    assert_eq!(stats.dead_tuples, 1);
    assert!(stats.work_items >= 2, "{stats:?}");
    assert_eq!(
        ids(engine.exec(None, "SELECT id FROM t").unwrap()).len(),
        199
    );
    assert!(engine.gc_is_idle());
    assert_eq!(engine.gc_once().unwrap().dead_tuples, 0);
    engine.shutdown();
}

#[test]
fn gc_stats_count_only_actual_compactable_pages() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 1, 64);
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    engine.create_index(None, "t", "id").unwrap();
    engine
        .exec(None, "INSERT INTO t VALUES (1, 'old')")
        .unwrap();
    engine
        .exec(None, "UPDATE t SET payload = 'new' WHERE id = 1")
        .unwrap();
    let stats = engine.gc_once().unwrap();
    assert_eq!(stats.dead_tuples, 1);
    assert_eq!(stats.heap_pages_compacted, 0);
    assert_eq!(stats.heap_pages_freed, 0);
    assert_eq!(stats.heap_pages_merged, 0);
    engine.shutdown();
}

#[test]
fn gc_reclaims_graph_items_and_toast_without_reviving_edges() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 1, 64);
    engine.exec(None, "CREATE GRAPH memory").unwrap();
    let large = format!("{{\"pad\":\"{}\"}}", "x".repeat(3_000));
    for id in 1..=4 {
        engine
            .exec(
                None,
                &format!("GRAPH ADD NODE memory {id} PROPERTIES '{large}'"),
            )
            .unwrap();
    }
    for (src, dst) in [(1, 2), (2, 3), (3, 4), (1, 4)] {
        engine
            .exec(
                None,
                &format!("GRAPH ADD EDGE memory {src} {dst} PROPERTIES '{large}'"),
            )
            .unwrap();
    }
    engine.exec(None, "GRAPH DELETE NODE memory 2").unwrap();
    // Append clean pages after the dead work. The final batch therefore has no
    // dead TIDs, but must still run the cycle's TOAST/HNSW maintenance.
    for id in 5..=6 {
        engine
            .exec(
                None,
                &format!("GRAPH ADD NODE memory {id} PROPERTIES '{large}'"),
            )
            .unwrap();
    }
    let stats = engine.gc_once().unwrap();
    assert!(stats.dead_tuples >= 3, "{stats:?}");
    assert!(stats.toast_chunks_reclaimed > 0, "{stats:?}");
    assert_eq!(
        ids(engine
            .exec(None, "GRAPH BFS memory 1 OUT MAX_DEPTH 2")
            .unwrap()),
        vec![1, 4]
    );
    assert_eq!(
        ids(engine
            .exec(None, "GRAPH BFS memory 3 OUT MAX_DEPTH 1")
            .unwrap()),
        vec![3, 4]
    );
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path(), 1, 64);
    assert_eq!(
        ids(engine
            .exec(None, "GRAPH BFS memory 1 OUT MAX_DEPTH 2")
            .unwrap()),
        vec![1, 4]
    );
    engine.shutdown();
}

#[test]
fn gc_reclaims_inverted_hnsw_and_btree_together() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 1, 64);
    engine
        .exec(
            None,
            "CREATE TABLE docs (id INT8, content TEXT, embedding VECTOR(2))",
        )
        .unwrap();
    engine.create_index(None, "docs", "id").unwrap();
    engine
        .exec(
            None,
            "CREATE INDEX docs_content ON docs USING inverted (content)",
        )
        .unwrap();
    engine
        .exec(
            None,
            "CREATE INDEX docs_embedding ON docs USING hnsw (embedding vector_l2_ops)",
        )
        .unwrap();
    engine
        .exec(
            None,
            "INSERT INTO docs VALUES (1, 'rust graph', [1,0]), (2, 'rust graph', [2,0]), (3, 'rust graph', [3,0])",
        )
        .unwrap();
    engine.exec(None, "DELETE FROM docs WHERE id = 2").unwrap();
    engine
        .exec(None, "UPDATE docs SET content = 'graph' WHERE id = 3")
        .unwrap();
    engine
        .exec(None, "UPDATE docs SET embedding = [3,0] WHERE id = 3")
        .unwrap();

    let stats = engine.gc_once().unwrap();
    assert!(stats.dead_tuples >= 2, "{stats:?}");
    assert!(stats.work_items >= 1);
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM docs WHERE content @@ 'rust'")
            .unwrap()),
        vec![1]
    );
    let ann = engine
        .exec(
            None,
            "SELECT id FROM docs ORDER BY embedding <-> '[0,0]' LIMIT 2",
        )
        .unwrap();
    assert_eq!(ids(ann), vec![1, 3]);
    engine.shutdown();
}

#[test]
fn gc_joint_multi_am_snapshot_toast_empty_tokens_and_reuse() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 1, 64);
    engine
        .exec(
            None,
            "CREATE TABLE docs (id INT8, content TEXT, embedding VECTOR(2), payload TEXT)",
        )
        .unwrap();
    engine.create_index(None, "docs", "id").unwrap();
    engine
        .exec(
            None,
            "CREATE INDEX docs_content ON docs USING inverted (content)",
        )
        .unwrap();
    engine
        .exec(
            None,
            "CREATE INDEX docs_embedding ON docs USING hnsw (embedding vector_l2_ops)",
        )
        .unwrap();

    let initial_payload = |suffix: &str| format!("{}{suffix}", "x".repeat(2_500));
    let values = [
        format!("(1, 'rust graph', [1,0], '{}')", initial_payload("one")),
        format!("(2, 'rust graph', [2,0], '{}')", initial_payload("two")),
        format!("(3, 'rust graph', [30,0], '{}')", initial_payload("three")),
        "(4, '', [4,0], 'empty-token-source')".to_string(),
    ]
    .join(", ");
    engine
        .exec(None, &format!("INSERT INTO docs VALUES {values}"))
        .unwrap();

    let graph_properties = format!("{{\"pad\":\"{}\"}}", "g".repeat(3_000));
    engine.exec(None, "CREATE GRAPH memory").unwrap();
    for id in 1..=3 {
        engine
            .exec(
                None,
                &format!("GRAPH ADD NODE memory {id} PROPERTIES '{graph_properties}'"),
            )
            .unwrap();
    }
    for (src, dst) in [(1, 2), (2, 3)] {
        engine
            .exec(
                None,
                &format!("GRAPH ADD EDGE memory {src} {dst} PROPERTIES '{graph_properties}'"),
            )
            .unwrap();
    }

    let assert_state = |engine: &Engine, reinserted: bool| {
        let expected_rust = if reinserted {
            vec![1, 2, 4]
        } else {
            vec![1, 4]
        };
        assert_eq!(
            ids(engine
                .exec(None, "SELECT id FROM docs WHERE content @@ 'rust'")
                .unwrap()),
            expected_rust
        );
        let expected_ann = if reinserted {
            vec![1, 2, 3]
        } else {
            vec![1, 3, 4]
        };
        assert_eq!(
            ids(engine
                .exec(
                    None,
                    "SELECT id FROM docs ORDER BY embedding <-> '[0,0]' LIMIT 3",
                )
                .unwrap()),
            expected_ann
        );
        let payload = rows(
            engine
                .exec(None, "SELECT payload FROM docs WHERE id = 1")
                .unwrap(),
        );
        match &payload[0][0] {
            Some(Datum::Text(text)) => assert!(text.ends_with("hot-2")),
            other => panic!("surviving TOAST payload is not text: {other:?}"),
        }
        let payload_three = rows(
            engine
                .exec(None, "SELECT payload FROM docs WHERE id = 3")
                .unwrap(),
        );
        match &payload_three[0][0] {
            Some(Datum::Text(text)) => assert!(text.ends_with("three")),
            other => panic!("shared TOAST payload is not text: {other:?}"),
        }
        let graph_table = engine
            .indexes()
            .into_iter()
            .find(|index| index.kind == AmKind::Graph)
            .map(|index| format!("__graph_{}", index.table_oid.0))
            .unwrap();
        let graph_rows = engine.scan(&graph_table, None).unwrap();
        for node_id in [1, 3] {
            let (_, values) = graph_rows
                .iter()
                .find(|(_, values)| {
                    values[0] == Some(Datum::Int4(pg_am_graph::GRAPH_RECORD_NODE))
                        && values[1] == Some(Datum::Int8(node_id))
                })
                .unwrap_or_else(|| panic!("graph node {node_id} missing after GC"));
            match &values[4] {
                Some(Datum::Jsonb(properties)) => {
                    assert!(properties.contains("\"pad\""));
                    assert!(properties.len() > 1_000);
                }
                other => panic!("graph properties are not JSONB: {other:?}"),
            }
        }
        let expected_graph = if reinserted { vec![1, 2, 3] } else { vec![1] };
        assert_eq!(
            ids(engine
                .exec(None, "GRAPH BFS memory 1 OUT MAX_DEPTH 2")
                .unwrap()),
            expected_graph
        );
        engine.validate_index("docs", "id").unwrap();
        for index in engine.indexes() {
            if index.kind == AmKind::Graph {
                pg_am_btree::BTreeIndex::open(
                    std::sync::Arc::clone(engine.storage().buffer_pool()),
                    std::sync::Arc::clone(engine.storage().wal_writer()),
                    index.index_oid,
                    index.meta_page,
                    ColumnType::Bytea,
                )
                .unwrap()
                .validate()
                .unwrap();
            }
        }
    };

    // Register a real old snapshot without taking a table lock that would
    // deadlock the synchronous GC call below.
    let old = engine.begin_txn().unwrap();
    for suffix in ["hot-1", "hot-2"] {
        let payload = initial_payload(suffix);
        engine
            .exec(
                None,
                &format!("UPDATE docs SET payload = '{payload}' WHERE id = 1"),
            )
            .unwrap();
    }
    engine.exec(None, "DELETE FROM docs WHERE id = 2").unwrap();
    engine
        .exec(None, "UPDATE docs SET content = '' WHERE id = 3")
        .unwrap();
    engine
        .exec(None, "UPDATE docs SET embedding = [3,0] WHERE id = 3")
        .unwrap();
    engine
        .exec(None, "UPDATE docs SET content = 'rust graph' WHERE id = 4")
        .unwrap();
    engine.exec(None, "GRAPH DELETE NODE memory 2").unwrap();
    assert_state(&engine, false);

    let pinned = engine.gc_once().unwrap();
    assert_eq!(
        pinned.dead_tuples, 0,
        "the old snapshot must pin every joint-AM dead version: {pinned:?}"
    );
    assert_state(&engine, false);
    old.abort().unwrap();

    let stats = engine.gc_once().unwrap();
    assert!(stats.dead_tuples >= 9, "{stats:?}");
    assert!(stats.index_entries_removed > 0, "{stats:?}");
    assert!(stats.toast_chunks_reclaimed > 0, "{stats:?}");
    assert!(stats.work_items > 1, "{stats:?}");
    assert!(engine.gc_last_cycle_errors().is_empty());
    assert_state(&engine, false);
    // Simulate a process crash: redo must recover every AM without first
    // taking a clean checkpoint.
    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);

    let engine = open(tmp.path(), 1, 64);
    assert_state(&engine, false);
    engine
        .exec(
            None,
            &format!(
                "INSERT INTO docs VALUES (2, 'rust graph', [2,0], '{}')",
                initial_payload("two-reinserted")
            ),
        )
        .unwrap();
    engine
        .exec(
            None,
            &format!("GRAPH ADD NODE memory 2 PROPERTIES '{graph_properties}'"),
        )
        .unwrap();
    for (src, dst) in [(1, 2), (2, 3)] {
        engine
            .exec(
                None,
                &format!("GRAPH ADD EDGE memory {src} {dst} PROPERTIES '{graph_properties}'"),
            )
            .unwrap();
    }
    engine.gc_once().unwrap();
    assert_state(&engine, true);
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path(), 1, 64);
    assert_state(&engine, true);
    engine.shutdown();
}

#[test]
fn gc_joint_multi_am_concurrent_dml_and_gc() {
    let tmp = TempDir::new().unwrap();
    let engine = std::sync::Arc::new(open(tmp.path(), 1, 64));
    engine
        .exec(
            None,
            "CREATE TABLE docs (id INT8, content TEXT, embedding VECTOR(2), payload TEXT)",
        )
        .unwrap();
    engine.create_index(None, "docs", "id").unwrap();
    engine
        .exec(
            None,
            "CREATE INDEX docs_content ON docs USING inverted (content)",
        )
        .unwrap();
    engine
        .exec(
            None,
            "CREATE INDEX docs_embedding ON docs USING hnsw (embedding vector_l2_ops)",
        )
        .unwrap();
    engine
        .exec(
            None,
            "INSERT INTO docs VALUES (1, 'rust graph', [1,0], 'survivor')",
        )
        .unwrap();
    engine.exec(None, "CREATE GRAPH memory").unwrap();
    engine
        .exec(None, "GRAPH ADD NODE memory 1 PROPERTIES '{}'")
        .unwrap();

    engine.start_gc();
    let writer_engine = std::sync::Arc::clone(&engine);
    let writer = std::thread::spawn(move || {
        for offset in 0..12_i64 {
            let id = 100 + offset;
            writer_engine
                .exec(
                    None,
                    &format!(
                        "INSERT INTO docs VALUES ({id}, 'rust wave', [{id},0], 'payload-{id}')"
                    ),
                )
                .unwrap();
            writer_engine
                .exec(
                    None,
                    &format!("UPDATE docs SET content = '' WHERE id = {id}"),
                )
                .unwrap();
            writer_engine
                .exec(None, &format!("DELETE FROM docs WHERE id = {id}"))
                .unwrap();
            writer_engine
                .exec(
                    None,
                    &format!("GRAPH ADD NODE memory {id} PROPERTIES '{{}}'"),
                )
                .unwrap();
            writer_engine
                .exec(
                    None,
                    &format!("GRAPH ADD EDGE memory 1 {id} PROPERTIES '{{}}'"),
                )
                .unwrap();
            writer_engine
                .exec(None, &format!("GRAPH DELETE NODE memory {id}"))
                .unwrap();
        }
    });
    for _ in 0..3 {
        engine.gc_once().unwrap();
        std::thread::yield_now();
    }
    writer.join().unwrap();
    engine.stop_gc();
    engine.gc_once().unwrap();

    assert!(engine.gc_last_cycle_errors().is_empty());
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM docs WHERE content @@ 'rust'")
            .unwrap()),
        vec![1]
    );
    assert_eq!(
        ids(engine
            .exec(
                None,
                "SELECT id FROM docs ORDER BY embedding <-> '[0,0]' LIMIT 1",
            )
            .unwrap()),
        vec![1]
    );
    assert_eq!(
        ids(engine
            .exec(None, "GRAPH BFS memory 1 OUT MAX_DEPTH 3")
            .unwrap()),
        vec![1]
    );
    engine.validate_index("docs", "id").unwrap();
    for index in engine.indexes() {
        if index.kind == AmKind::Graph {
            pg_am_btree::BTreeIndex::open(
                std::sync::Arc::clone(engine.storage().buffer_pool()),
                std::sync::Arc::clone(engine.storage().wal_writer()),
                index.index_oid,
                index.meta_page,
                ColumnType::Bytea,
            )
            .unwrap()
            .validate()
            .unwrap();
        }
    }
    engine.shutdown();
}

#[test]
fn reader_gc_and_dml_are_concurrent() {
    let tmp = TempDir::new().unwrap();
    let engine = std::sync::Arc::new(open(tmp.path(), 1, 64));
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    engine.create_index(None, "t", "id").unwrap();
    let values = (1..=100)
        .map(|id| format!("({id}, 'payload-{id}')"))
        .collect::<Vec<_>>()
        .join(", ");
    engine
        .exec(None, &format!("INSERT INTO t VALUES {values}"))
        .unwrap();
    engine.start_gc();

    let writer_engine = std::sync::Arc::clone(&engine);
    let writer = std::thread::spawn(move || {
        for id in 101..=120 {
            writer_engine
                .exec(None, &format!("INSERT INTO t VALUES ({id}, 'new-{id}')"))
                .unwrap();
            writer_engine
                .exec(
                    None,
                    &format!("UPDATE t SET payload = 'updated' WHERE id = {id}"),
                )
                .unwrap();
            writer_engine
                .exec(None, &format!("DELETE FROM t WHERE id = {id}"))
                .unwrap();
        }
    });
    let mut readers = Vec::new();
    for _ in 0..4 {
        let engine = std::sync::Arc::clone(&engine);
        readers.push(std::thread::spawn(move || {
            for _ in 0..10 {
                assert_eq!(
                    engine.exec(None, "SELECT id FROM t WHERE id = 1").unwrap(),
                    QueryResult::Rows {
                        columns: vec!["id".to_string()],
                        rows: vec![vec![Some(Datum::Int8(1))]],
                    }
                );
            }
        }));
    }
    writer.join().unwrap();
    for reader in readers {
        reader.join().unwrap();
    }
    engine.stop_gc();
    assert!(engine.gc_last_cycle_errors().is_empty());
    assert!(engine.gc_failed_relations().is_empty());
    assert_eq!(
        ids(engine.exec(None, "SELECT id FROM t").unwrap()).len(),
        100
    );
    engine.validate_index("t", "id").unwrap();
    engine.shutdown();
}

#[test]
fn reader_merge_and_dml_are_concurrent() {
    let tmp = TempDir::new().unwrap();
    let engine = std::sync::Arc::new(open(tmp.path(), 1, 64));
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    engine.create_index(None, "t", "id").unwrap();
    let values = (1..=4000)
        .map(|id| format!("({id}, 'payload-{id}')"))
        .collect::<Vec<_>>()
        .join(", ");
    engine
        .exec(None, &format!("INSERT INTO t VALUES {values}"))
        .unwrap();
    engine.exec(None, "DELETE FROM t WHERE id <= 3000").unwrap();
    engine.start_gc();

    let writer_engine = std::sync::Arc::clone(&engine);
    let writer = std::thread::spawn(move || {
        for id in 4001..=4020 {
            writer_engine
                .exec(None, &format!("INSERT INTO t VALUES ({id}, 'new-{id}')"))
                .unwrap();
        }
    });
    let mut readers = Vec::new();
    for _ in 0..4 {
        let engine = std::sync::Arc::clone(&engine);
        readers.push(std::thread::spawn(move || {
            for _ in 0..10 {
                assert_eq!(
                    engine
                        .exec(None, "SELECT id FROM t WHERE id = 4000")
                        .unwrap(),
                    QueryResult::Rows {
                        columns: vec!["id".to_string()],
                        rows: vec![vec![Some(Datum::Int8(4000))]],
                    }
                );
                assert!(
                    ids(engine.exec(None, "SELECT id FROM t WHERE id = 1").unwrap()).is_empty()
                );
            }
        }));
    }
    writer.join().unwrap();
    for reader in readers {
        reader.join().unwrap();
    }
    engine.stop_gc();
    assert!(engine.gc_last_cycle_errors().is_empty());
    assert!(engine.gc_failed_relations().is_empty());
    assert_eq!(
        ids(engine.exec(None, "SELECT id FROM t").unwrap()).len(),
        1020
    );
    engine.validate_index("t", "id").unwrap();
    engine.shutdown();
}

#[test]
fn background_gc_and_gc_once_share_results_and_stop_cleanly() {
    let tmp = TempDir::new().unwrap();
    let engine = std::sync::Arc::new(open(tmp.path(), 1, 64));
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    let values = (1..=80)
        .map(|id| format!("({id}, 'payload-{id}')"))
        .collect::<Vec<_>>()
        .join(", ");
    engine
        .exec(None, &format!("INSERT INTO t VALUES {values}"))
        .unwrap();
    engine.exec(None, "DELETE FROM t WHERE id >= 0").unwrap();

    engine.start_gc();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !engine.gc_is_idle() {
        assert!(
            Instant::now() < deadline,
            "background GC did not become idle"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    engine.stop_gc();
    assert!(ids(engine.exec(None, "SELECT id FROM t").unwrap()).is_empty());
    engine
        .exec(None, "CREATE TABLE t2 (id INT8, payload TEXT)")
        .unwrap();
    engine
        .exec(
            None,
            "INSERT INTO t2 VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')",
        )
        .unwrap();
    engine.exec(None, "DELETE FROM t2 WHERE id >= 0").unwrap();
    assert_eq!(engine.gc_once().unwrap().dead_tuples, 5);

    engine.start_gc();
    engine.stop_gc();
    engine.shutdown();
}

#[test]
fn gc_start_stop_restarts_are_idempotent() {
    let tmp = TempDir::new().unwrap();
    let engine = std::sync::Arc::new(open(tmp.path(), 1, 64));
    for _ in 0..20 {
        engine.start_gc();
        engine.stop_gc();
    }
    assert!(engine.gc_is_idle());
    engine.shutdown();
}

#[test]
fn gc_stop_interrupts_lock_wait_while_caller_owns_conflicting_lock() {
    let tmp = TempDir::new().unwrap();
    let engine = std::sync::Arc::new(open(tmp.path(), 1, 64));
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    engine.exec(None, "INSERT INTO t VALUES (1, 'a')").unwrap();
    let txn = engine.begin_txn().unwrap();
    engine
        .exec(Some(&txn), "INSERT INTO t VALUES (2, 'b')")
        .unwrap();
    engine.start_gc();
    std::thread::sleep(Duration::from_millis(50));

    let (stopped_tx, stopped_rx) = std::sync::mpsc::channel();
    let stopper_engine = std::sync::Arc::clone(&engine);
    let stopper = std::thread::spawn(move || {
        stopper_engine.stop_gc();
        stopped_tx.send(()).unwrap();
    });
    if stopped_rx.recv_timeout(Duration::from_secs(2)).is_err() {
        // Let a broken implementation finish so the regression cannot leave a
        // permanently blocked test thread behind.
        txn.abort().unwrap();
        stopper.join().unwrap();
        panic!("stop_gc remained blocked behind the caller's table lock");
    }
    stopper.join().unwrap();
    txn.abort().unwrap();
    engine.shutdown();
}

#[test]
fn background_gc_makes_progress_with_back_to_back_writers() {
    let tmp = TempDir::new().unwrap();
    let engine = std::sync::Arc::new(open(tmp.path(), 1, 64));
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    let table_oid = engine.describe_table("t").unwrap().oid;
    let waiters = |engine: &Engine| {
        engine
            .table_lock_states()
            .into_iter()
            .find(|(oid, _)| *oid == table_oid)
            .map(|(_, state)| state.waiters)
            .unwrap_or_default()
    };

    // Hold the first writer's RowExclusive lock while GC queues behind it.
    let first = engine.begin_txn().unwrap();
    engine
        .exec(Some(&first), "INSERT INTO t VALUES (1, 'a')")
        .unwrap();
    engine.start_gc();
    let deadline = Instant::now() + Duration::from_secs(5);
    while waiters(&engine).len() != 1 {
        assert!(
            Instant::now() < deadline,
            "GC never queued for the table lock"
        );
        std::thread::sleep(Duration::from_millis(1));
    }

    // The second writer must queue behind GC, not bypass the FIFO queue.
    let second_engine = std::sync::Arc::clone(&engine);
    let second =
        std::thread::spawn(move || second_engine.exec(None, "INSERT INTO t VALUES (2, 'b')"));
    // The GC lock wait can time out and requeue. Wait for one consistent
    // snapshot instead of indexing into a queue that may have changed.
    while !matches!(
        waiters(&engine).as_slice(),
        [
            (_, pg_txn::LockMode::AccessExclusive),
            (_, pg_txn::LockMode::RowExclusive)
        ]
    ) {
        assert!(
            Instant::now() < deadline,
            "second writer never queued behind GC in FIFO order"
        );
        std::thread::sleep(Duration::from_millis(1));
    }

    first.commit().unwrap();
    assert_eq!(second.join().unwrap().unwrap(), QueryResult::Affected(1));
    engine.stop_gc();
    assert!(engine.gc_is_idle());
    assert!(engine.gc_last_cycle_errors().is_empty());
    assert!(engine.gc_failed_relations().is_empty());
    engine.shutdown();
}

#[test]
fn fresh_deletes_during_background_gc_are_reclaimed_in_one_cycle() {
    let tmp = TempDir::new().unwrap();
    let engine = std::sync::Arc::new(open(tmp.path(), 1, 64));
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    let values = (1..=200)
        .map(|id| format!("({id}, 'payload-{id}')"))
        .collect::<Vec<_>>()
        .join(", ");
    engine
        .exec(None, &format!("INSERT INTO t VALUES {values}"))
        .unwrap();
    let holder = engine.begin_txn().unwrap();
    engine.exec(Some(&holder), "SELECT id FROM t").unwrap();

    engine.start_gc();
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(
        engine.exec(None, "DELETE FROM t WHERE id <= 20").unwrap(),
        QueryResult::Affected(20)
    );
    let manual_engine = std::sync::Arc::clone(&engine);
    let (result_tx, result_rx) = std::sync::mpsc::channel();
    let manual = std::thread::spawn(move || {
        let stats = manual_engine.gc_once().unwrap();
        result_tx.send(stats.dead_tuples).unwrap();
    });
    std::thread::sleep(Duration::from_millis(50));
    holder.abort().unwrap();
    let first_manual = result_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    manual.join().unwrap();
    engine.stop_gc();

    let second_manual = engine.gc_once().unwrap().dead_tuples;
    assert_eq!(
        second_manual, 0,
        "fresh deletes were not reclaimed by the first concurrent cycle (first manual={first_manual})"
    );
    engine.shutdown();
}

#[test]
fn duplicate_key_reinsert_after_gc_preserves_descent_progress() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 64, 1024 * 1024);
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    let payload = "x".repeat(200);
    for start in (0..1_000).step_by(100) {
        let values = (start..start + 100)
            .map(|id| format!("({id}, '{payload}')"))
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .exec(None, &format!("INSERT INTO t VALUES {values}"))
            .unwrap();
    }
    engine.create_index(None, "t", "payload").unwrap();
    assert_eq!(
        engine.exec(None, "DELETE FROM t WHERE id >= 0").unwrap(),
        QueryResult::Affected(1_000)
    );
    engine.gc_once().unwrap();

    for start in (1_000..4_000).step_by(100) {
        let values = (start..start + 100)
            .map(|id| format!("({id}, '{payload}')"))
            .collect::<Vec<_>>()
            .join(", ");
        assert_eq!(
            engine
                .exec(None, &format!("INSERT INTO t VALUES {values}"))
                .unwrap(),
            QueryResult::Affected(100)
        );
    }
    assert_eq!(
        ids(engine.exec(None, "SELECT id FROM t").unwrap()).len(),
        3_000
    );
    assert_eq!(
        ids(engine
            .exec(
                None,
                &format!("SELECT id FROM t WHERE payload = '{payload}'")
            )
            .unwrap())
        .len(),
        3_000
    );
    engine.validate_index("t", "payload").unwrap();
    engine.shutdown();
}

#[test]
fn mixed_unique_and_duplicate_keys_reinsert_after_gc() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 64, 1024 * 1024);
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    let payload_for = |id: i64| {
        if id % 7 == 0 {
            format!("unique-{id}")
        } else {
            "x".repeat(200)
        }
    };
    for start in (0..1_000).step_by(100) {
        let values = (start..start + 100)
            .map(|id| format!("({id}, '{}')", payload_for(id)))
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .exec(None, &format!("INSERT INTO t VALUES {values}"))
            .unwrap();
    }
    engine.create_index(None, "t", "payload").unwrap();
    assert_eq!(
        engine.exec(None, "DELETE FROM t WHERE id >= 0").unwrap(),
        QueryResult::Affected(1_000)
    );
    engine.gc_once().unwrap();

    for start in (1_000..7_000).step_by(100) {
        let values = (start..start + 100)
            .map(|id| format!("({id}, '{}')", payload_for(id)))
            .collect::<Vec<_>>()
            .join(", ");
        assert_eq!(
            engine
                .exec(None, &format!("INSERT INTO t VALUES {values}"))
                .unwrap(),
            QueryResult::Affected(100)
        );
        engine.validate_index("t", "payload").unwrap();
    }
    assert_eq!(
        ids(engine.exec(None, "SELECT id FROM t").unwrap()).len(),
        6_000
    );
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM t WHERE payload = 'unique-5999'")
            .unwrap()),
        vec![5_999]
    );
    engine.validate_index("t", "payload").unwrap();
    engine.shutdown();
}

#[test]
fn large_duplicate_key_reinsert_after_gc() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 64, 1024 * 1024);
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    let payload = "x".repeat(2_500);
    for start in (0..1_000).step_by(100) {
        let values = (start..start + 100)
            .map(|id| format!("({id}, '{payload}')"))
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .exec(None, &format!("INSERT INTO t VALUES {values}"))
            .unwrap();
    }
    engine.create_index(None, "t", "payload").unwrap();
    assert_eq!(
        engine.exec(None, "DELETE FROM t WHERE id >= 0").unwrap(),
        QueryResult::Affected(1_000)
    );
    engine.gc_once().unwrap();

    for start in (1_000..3_000).step_by(100) {
        let values = (start..start + 100)
            .map(|id| format!("({id}, '{payload}')"))
            .collect::<Vec<_>>()
            .join(", ");
        assert_eq!(
            engine
                .exec(None, &format!("INSERT INTO t VALUES {values}"))
                .unwrap(),
            QueryResult::Affected(100)
        );
    }
    assert_eq!(
        ids(engine.exec(None, "SELECT id FROM t").unwrap()).len(),
        2_000
    );
    assert_eq!(
        ids(engine
            .exec(
                None,
                &format!("SELECT id FROM t WHERE payload = '{payload}'")
            )
            .unwrap())
        .len(),
        2_000
    );
    engine.validate_index("t", "payload").unwrap();
    engine.shutdown();
}

#[test]
fn duplicate_key_lookup_after_range_delete_sees_surviving_rows() {
    // Stage C review regression: no GC and no freed pages involved. A plain
    // bulk-built index on a low-cardinality column, one range delete of the
    // newest rows, then an indexed lookup of the surviving rows.
    for distinct_every in [0i64, 50] {
        let tmp = TempDir::new().unwrap();
        let engine = open(tmp.path(), 64, 1024 * 1024);
        engine
            .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
            .unwrap();
        let payload = "x".repeat(200);
        for start in (0..3_000).step_by(100) {
            let values = (start..start + 100)
                .map(|id| {
                    let tag = if distinct_every > 0 && id % distinct_every == 0 {
                        format!("y{id:04}")
                    } else {
                        payload.clone()
                    };
                    format!("({id}, '{tag}')")
                })
                .collect::<Vec<_>>()
                .join(", ");
            engine
                .exec(None, &format!("INSERT INTO t VALUES {values}"))
                .unwrap();
        }
        engine.create_index(None, "t", "payload").unwrap();
        assert_eq!(
            engine.exec(None, "DELETE FROM t WHERE id >= 2250").unwrap(),
            QueryResult::Affected(750)
        );

        // Ground truth: count the surviving rows by a full scan.
        let surviving = rows(engine.exec(None, "SELECT id, payload FROM t").unwrap())
            .into_iter()
            .filter(|row| matches!(&row[1], Some(Datum::Text(tag)) if *tag == payload))
            .count();
        assert!(surviving > 2_000, "{surviving}");
        assert_eq!(
            ids(engine
                .exec(
                    None,
                    &format!("SELECT id FROM t WHERE payload = '{payload}'")
                )
                .unwrap())
            .len(),
            surviving,
            "distinct_every={distinct_every}: the index lost surviving rows"
        );
        engine.validate_index("t", "payload").unwrap();
        engine.shutdown();
    }
}

#[test]
fn gc_merges_empty_btree_leaves_and_recovers() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 64, 1024 * 1024);
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    let payload = "x".repeat(200);
    for start in (0..3_000).step_by(100) {
        let values = (start..start + 100)
            .map(|id| format!("({id}, '{payload}')"))
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .exec(None, &format!("INSERT INTO t VALUES {values}"))
            .unwrap();
    }
    engine.create_index(None, "t", "payload").unwrap();
    assert_eq!(
        engine.exec(None, "DELETE FROM t WHERE id >= 2250").unwrap(),
        QueryResult::Affected(750)
    );

    let stats = engine.gc_once().unwrap();
    assert!(
        stats.btree_pages_merged > 0,
        "GC must merge an empty leaf: {stats:?}"
    );
    assert!(stats.btree_pages_freed >= stats.btree_pages_merged);
    engine.validate_index("t", "payload").unwrap();
    assert_eq!(
        ids(engine.exec(None, "SELECT id FROM t").unwrap()).len(),
        2_250
    );
    engine.gc_once().unwrap();
    engine.validate_index("t", "payload").unwrap();
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path(), 64, 1024 * 1024);
    engine.validate_index("t", "payload").unwrap();
    assert_eq!(
        ids(engine.exec(None, "SELECT id FROM t").unwrap()).len(),
        2_250
    );
    engine.shutdown();
}

/// Only the index has empty pages here. Every fourth row carries a key from
/// the low end of the key space, so deleting those rows drains whole leaves
/// while no heap page loses more than a quarter of its rows: the merges
/// must be reported as B+Tree merges alone, not folded into the heap
/// counters.
#[test]
fn gc_stats_report_index_merges_apart_from_heap_merges() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 64, 1024 * 1024);
    engine
        .exec(None, "CREATE TABLE t (id INT8, k INT8, payload TEXT)")
        .unwrap();
    let payload = "x".repeat(200);
    let values = (0..3_200)
        .map(|id| {
            let key = if id % 4 == 0 { id } else { 10_000 + id };
            format!("({id}, {key}, '{payload}')")
        })
        .collect::<Vec<_>>()
        .join(", ");
    engine
        .exec(None, &format!("INSERT INTO t VALUES {values}"))
        .unwrap();
    engine.create_index(None, "t", "k").unwrap();
    assert_eq!(
        engine.exec(None, "DELETE FROM t WHERE k < 10000").unwrap(),
        QueryResult::Affected(800)
    );

    let stats = engine.gc_once().unwrap();
    assert!(stats.btree_pages_merged > 0, "{stats:?}");
    assert!(stats.btree_pages_freed >= stats.btree_pages_merged);
    let windows = engine.gc_take_merge_windows();
    assert_eq!(windows.len(), stats.btree_pages_merged as usize);
    let table_oid = engine.describe_table("t").unwrap().oid;
    let index_oid = engine.indexes()[0].index_oid;
    assert!(windows.iter().all(|window| {
        window.table_oid == table_oid
            && window.index_oid == index_oid
            && window.elapsed.as_nanos() > 0
    }));
    assert!(engine.gc_take_merge_windows().is_empty());
    assert_eq!(stats.heap_pages_merged, 0, "{stats:?}");
    assert_eq!(stats.heap_pages_freed, 0, "{stats:?}");
    engine.validate_index("t", "k").unwrap();
    assert_eq!(
        ids(engine.exec(None, "SELECT id FROM t").unwrap()).len(),
        2_400
    );
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM t WHERE k >= 10000")
            .unwrap())
        .len(),
        2_400
    );
    engine.shutdown();
}

#[test]
fn drop_forgets_the_relation_gc_state() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 64, 1024 * 1024);
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    engine.exec(None, "INSERT INTO t VALUES (1, 'x')").unwrap();
    engine.create_index(None, "t", "payload").unwrap();
    let entry = engine.describe_table("t").unwrap();
    engine.queue_gc("t").unwrap();
    engine.drop_table(None, "t").unwrap();
    assert!(matches!(
        engine.queue_gc("t"),
        Err(EngineError::TableNotFound(_))
    ));
    // The DROP ran to the end of its cleanup: the coordinator holds nothing
    // of the relation any more — neither its queued work nor a quarantine
    // entry that would outlive the relation for the life of the engine.
    assert!(engine.gc_failed_relations().is_empty());
    assert!(engine.gc_is_idle());
    assert!(matches!(
        engine.scan("t", None),
        Err(EngineError::TableNotFound(_))
    ));
    assert!(engine.indexes().is_empty());
    engine.gc_once().unwrap();
    assert!(engine.gc_failed_relations().is_empty());
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path(), 64, 1024 * 1024);
    assert!(matches!(
        engine.scan("t", None),
        Err(EngineError::TableNotFound(_))
    ));
    engine.gc_once().unwrap();
    assert!(engine.indexes().is_empty());
    // The name is free again. The new table has a new OID and starts with
    // clean GC state.
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    assert_ne!(engine.describe_table("t").unwrap().oid, entry.oid);
    engine.queue_gc("t").unwrap();
    engine.gc_once().unwrap();
    assert!(engine.gc_failed_relations().is_empty());
    engine.shutdown();
}

#[test]
fn heap_generation_survives_reopen_and_tracks_structural_changes() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 64, 1024 * 1024);
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    let oid = engine.describe_table("t").unwrap().oid;
    let created = engine.heap().relation_generation(oid);
    assert!(created > 0, "create must publish a generation");

    engine
        .exec(None, "INSERT INTO t VALUES (1, 'small')")
        .unwrap();
    assert_eq!(engine.heap().relation_generation(oid), created);
    for start in (0..2_000).step_by(100) {
        let values = (start..start + 100)
            .map(|id| format!("({id}, '{}')", "x".repeat(200)))
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .exec(None, &format!("INSERT INTO t VALUES {values}"))
            .unwrap();
    }
    let extended = engine.heap().relation_generation(oid);
    assert!(extended > created, "chain extension must advance it");

    engine
        .exec(None, "UPDATE t SET payload = 'updated' WHERE id = 1")
        .unwrap();
    assert_eq!(engine.heap().relation_generation(oid), extended);
    assert_eq!(
        engine.exec(None, "DELETE FROM t WHERE id >= 0").unwrap(),
        QueryResult::Affected(2_001)
    );
    assert_eq!(engine.heap().relation_generation(oid), extended);
    let stats = engine.gc_once().unwrap();
    assert!(stats.heap_pages_freed > 0, "{stats:?}");
    let reclaimed = engine.heap().relation_generation(oid);
    assert!(reclaimed > extended, "unlink/free must advance it");
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path(), 64, 1024 * 1024);
    assert_eq!(engine.heap().relation_generation(oid), reclaimed);
    engine
        .exec(None, "INSERT INTO t VALUES (2001, 'after-reopen')")
        .unwrap();
    assert_eq!(engine.heap().relation_generation(oid), reclaimed);
    assert_eq!(ids(engine.exec(None, "SELECT id FROM t").unwrap()), [2001]);
    engine.shutdown();
}

/// Where a test stops the heap page unlink a GC pass runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnlinkStop {
    /// Before the relation generation moves on: nothing of the unlink is
    /// logged.
    BeforeGeneration,
    /// Between the two relation generation advances.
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

const UNLINK_STOPS: [UnlinkStop; 6] = [
    UnlinkStop::BeforeGeneration,
    UnlinkStop::BetweenGenerations,
    UnlinkStop::BeforeRecords,
    UnlinkStop::BetweenRecords,
    UnlinkStop::AfterRecords,
    UnlinkStop::AfterFree,
];

fn arm_unlink_stop(stop: UnlinkStop) {
    use pg_am_heap::heap_am::{
        UNLINK_AFTER_FREE_HOOK, UNLINK_AFTER_RECORDS_HOOK, UNLINK_BEFORE_GENERATION_HOOK,
        UNLINK_BEFORE_RECORDS_HOOK, UNLINK_BETWEEN_GENERATIONS_HOOK, UNLINK_BETWEEN_RECORDS_HOOK,
    };
    UNLINK_BEFORE_GENERATION_HOOK.with(|hook| hook.set(stop == UnlinkStop::BeforeGeneration));
    UNLINK_BETWEEN_GENERATIONS_HOOK.with(|hook| hook.set(stop == UnlinkStop::BetweenGenerations));
    UNLINK_BEFORE_RECORDS_HOOK.with(|hook| hook.set(stop == UnlinkStop::BeforeRecords));
    UNLINK_BETWEEN_RECORDS_HOOK.with(|hook| hook.set(stop == UnlinkStop::BetweenRecords));
    UNLINK_AFTER_RECORDS_HOOK.with(|hook| hook.set(stop == UnlinkStop::AfterRecords));
    UNLINK_AFTER_FREE_HOOK.with(|hook| hook.set(stop == UnlinkStop::AfterFree));
}

/// The relation generation of table `t`'s heap.
fn heap_generation(engine: &Engine) -> u64 {
    engine
        .heap()
        .relation_generation(engine.describe_table("t").unwrap().oid)
}

/// How far the generation of the stopped page's relation had moved on when
/// the process was lost: both advances precede the pair, so every stop from
/// `BeforeRecords` on carries them.
fn advances_logged_at(stop: UnlinkStop) -> u64 {
    match stop {
        UnlinkStop::BeforeGeneration => 0,
        UnlinkStop::BetweenGenerations => 1,
        _ => 2,
    }
}

/// The pages of table `t`'s heap chain, in chain order.
fn heap_chain(engine: &Engine) -> Vec<PageId> {
    let entry = engine.describe_table("t").unwrap();
    let columns = [ColumnType::Int8, ColumnType::Text];
    engine
        .heap()
        .relation_pages(&RelationDesc {
            rel_oid: entry.oid,
            first_page: entry.first_page,
            columns: &columns,
        })
        .unwrap()
}

fn freelist_entries(engine: &Engine, page: PageId) -> usize {
    engine
        .storage()
        .page_allocator()
        .lock()
        .freelist()
        .iter()
        .filter(|free| **free == page)
        .count()
}

/// A GC pass splices each empty heap page out as one logged operation.
/// Losing the process at any stop of the first one — with and without a
/// checkpoint in between — must reopen on the same state: a page nothing has
/// released still in its chain, a page that was released back with the
/// allocator exactly once AND on the generation its release owes (the
/// relation moved on twice for it), and no row lost either way. The pass then
/// goes on as if nothing had happened, each further page costing exactly two
/// advances, and a clean reopen after it changes nothing.
#[test]
fn gc_heap_unlink_survives_a_crash_at_every_stop() {
    for stop in UNLINK_STOPS {
        for checkpoint in [false, true] {
            let tmp = TempDir::new().unwrap();
            let label = format!("stop={stop:?} checkpoint={checkpoint}");
            let rows: Vec<i64> = (0..300).collect();
            let (pages_before, generation_before) = {
                let engine = open(tmp.path(), 64, 1024 * 1024);
                engine
                    .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
                    .unwrap();
                let values = (0..600)
                    .map(|id| format!("({id}, '{}')", "x".repeat(200)))
                    .collect::<Vec<_>>()
                    .join(", ");
                engine
                    .exec(None, &format!("INSERT INTO t VALUES {values}"))
                    .unwrap();
                let pages_before = heap_chain(&engine);
                assert!(pages_before.len() > 20, "{}", pages_before.len());
                // The tail of the chain is emptied; the pass splices those
                // pages out one by one.
                assert_eq!(
                    engine.exec(None, "DELETE FROM t WHERE id >= 300").unwrap(),
                    QueryResult::Affected(300)
                );
                let generation_before = heap_generation(&engine);

                // The process is lost at `stop`: the pass reports it, and a
                // registration it had taken stays up.
                arm_unlink_stop(stop);
                engine.gc_once().unwrap();
                let errors = engine
                    .gc_failed_errors()
                    .into_iter()
                    .map(|(_, error)| error)
                    .chain(engine.gc_last_cycle_errors())
                    .collect::<Vec<_>>();
                assert!(
                    errors.iter().any(|error| error.contains("injected crash")),
                    "{label}: {errors:?}"
                );
                if checkpoint {
                    engine.storage().trigger_checkpoint().unwrap();
                }
                engine.release_data_dir_lock_for_test();
                std::mem::forget(engine);
                (pages_before, generation_before)
            };

            let engine = open(tmp.path(), 64, 1024 * 1024);
            // Nothing has logged the release of the stopped page: only a
            // checkpoint's copy of a registered pair can.
            let waiting = matches!(
                stop,
                UnlinkStop::BeforeGeneration | UnlinkStop::BetweenGenerations
            ) || (stop == UnlinkStop::BeforeRecords && !checkpoint);
            let advances = advances_logged_at(stop);
            let pages = heap_chain(&engine);
            let spliced: Vec<PageId> = pages_before
                .iter()
                .copied()
                .filter(|page| !pages.contains(page))
                .collect();
            if waiting {
                // Nothing records the unlink: nothing is completed, and
                // nothing is lost — the page waits for the next pass.
                assert!(spliced.is_empty(), "{label}: {spliced:?}");
            } else {
                assert_eq!(
                    spliced.len(),
                    1,
                    "{label}: exactly the page the stopped operation names"
                );
                assert_eq!(
                    freelist_entries(&engine, spliced[0]),
                    1,
                    "{label}: back with the allocator exactly once"
                );
            }
            // A released page always comes back on the generation its release
            // owes; a waiting one on whatever the stop advanced.
            assert_eq!(
                heap_generation(&engine),
                generation_before + advances,
                "{label}: the relation generation recovered"
            );
            for page in &pages_before {
                if !spliced.contains(page) {
                    assert_eq!(
                        freelist_entries(&engine, *page),
                        0,
                        "{label}: {page} is still in use"
                    );
                }
            }
            assert_eq!(
                ids(engine.exec(None, "SELECT id FROM t").unwrap()),
                rows,
                "{label}"
            );
            assert!(engine.gc_failed_relations().is_empty(), "{label}");

            // The pass goes on from there and finishes the job.
            let stats = engine.gc_once().unwrap();
            assert!(stats.heap_pages_freed > 0, "{label}: {stats:?}");
            let pages = heap_chain(&engine);
            assert!(
                pages.len() < pages_before.len() - 1,
                "{label}: the emptied tail is gone: {}",
                pages.len()
            );
            assert_eq!(
                ids(engine.exec(None, "SELECT id FROM t").unwrap()),
                rows,
                "{label}"
            );
            // Every released page moved the relation on exactly twice. The
            // stopped page's two are the stopped attempt's own when it still
            // waited for this pass, and recovery's otherwise.
            let released_by_pass =
                (pages_before.len() - pages.len() - usize::from(!waiting)) as u64;
            let after_pass = generation_before + advances + 2 * released_by_pass;
            assert_eq!(
                heap_generation(&engine),
                after_pass,
                "{label}: each released page costs exactly two advances"
            );
            engine.shutdown();
            drop(engine);

            let engine = open(tmp.path(), 64, 1024 * 1024);
            assert_eq!(
                heap_chain(&engine),
                pages,
                "{label}: a clean reopen changes nothing"
            );
            assert_eq!(
                heap_generation(&engine),
                after_pass,
                "{label}: the generation survives a clean reopen"
            );
            assert_eq!(
                ids(engine.exec(None, "SELECT id FROM t").unwrap()),
                rows,
                "{label}"
            );
            for page in &pages_before {
                let expected = usize::from(!pages.contains(page));
                assert_eq!(
                    freelist_entries(&engine, *page),
                    expected,
                    "{label}: {page}"
                );
            }
            engine.shutdown();
        }
    }
}

#[test]
fn gc_budget_zero_is_rejected_at_open() {
    let tmp = TempDir::new().unwrap();
    let mut config = EngineConfig::new(tmp.path());
    config.gc_max_pages_per_batch = 0;
    assert!(matches!(
        Engine::open(tmp.path(), config),
        Err(EngineError::InvalidArgument(_))
    ));
    let mut config = EngineConfig::new(tmp.path());
    config.gc_max_estimated_bytes_per_batch = 0;
    assert!(matches!(
        Engine::open(tmp.path(), config),
        Err(EngineError::InvalidArgument(_))
    ));
}

fn freelist_len(engine: &Engine) -> usize {
    engine.storage().page_allocator().lock().freelist().len()
}

/// Stage D review P0: merging every empty leaf under an internal page removed
/// its last downlink. The tree then failed `validate` and every search through
/// that page returned `Corrupted("internal page with no entries")`.
#[test]
fn gc_merges_keep_the_index_searchable_when_whole_internal_pages_drain() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 64, 1024 * 1024);
    engine
        .exec(None, "CREATE TABLE t (id INT8, k TEXT)")
        .unwrap();
    // ~1500-byte keys: a handful of entries per leaf and per internal page.
    // Draining a range four times wider than one internal page's key span
    // empties every leaf under several internal pages, whatever the fill
    // alignment of the bulk-built tree.
    let key = |i: i64| format!("{i:06}{}", "k".repeat(1_494));
    for start in (0..130).step_by(13) {
        let values = (start..start + 13)
            .map(|i| format!("({i}, '{}')", key(i)))
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .exec(None, &format!("INSERT INTO t VALUES {values}"))
            .unwrap();
    }
    engine.create_index(None, "t", "k").unwrap();
    for i in 25..100 {
        engine
            .exec(None, &format!("DELETE FROM t WHERE id = {i}"))
            .unwrap();
    }

    let mut merged = 0u64;
    for _ in 0..64 {
        engine.queue_gc("t").unwrap();
        let stats = engine.gc_once().unwrap();
        engine.validate_index("t", "k").unwrap();
        if stats.btree_pages_merged == 0 {
            break;
        }
        merged += stats.btree_pages_merged;
    }
    assert!(
        merged >= 6,
        "the drained leaves must be reclaimed: {merged}"
    );

    let lookup = |engine: &Engine, i: i64| {
        ids(engine
            .exec(None, &format!("SELECT id FROM t WHERE k = '{}'", key(i)))
            .unwrap())
    };
    assert_eq!(
        ids(engine.exec(None, "SELECT id FROM t").unwrap()).len(),
        55
    );
    for i in (0..25).chain(100..130) {
        assert_eq!(lookup(&engine, i), [i], "surviving key {i}");
    }
    for i in 25..100 {
        assert!(lookup(&engine, i).is_empty(), "deleted key {i}");
    }
    // The drained range takes rows again.
    let reinserted = [30, 50, 70, 90];
    for i in reinserted {
        engine
            .exec(None, &format!("INSERT INTO t VALUES ({i}, '{}')", key(i)))
            .unwrap();
    }
    engine.validate_index("t", "k").unwrap();
    let survivors = (0..25).chain(100..130);
    for i in survivors.clone() {
        assert_eq!(lookup(&engine, i), [i], "surviving key {i}");
    }
    for i in reinserted {
        assert_eq!(lookup(&engine, i), [i], "reinserted key {i}");
    }
    for i in (25..100).filter(|i| !reinserted.contains(i)) {
        assert!(lookup(&engine, i).is_empty(), "still-deleted key {i}");
    }
    assert_eq!(
        ids(engine.exec(None, "SELECT id FROM t").unwrap()).len(),
        59
    );

    engine.shutdown();
    drop(engine);
    let engine = open(tmp.path(), 64, 1024 * 1024);
    engine.validate_index("t", "k").unwrap();
    for i in survivors {
        assert_eq!(lookup(&engine, i), [i], "surviving key {i} after reopen");
    }
    engine.shutdown();
}

/// Stage D review P1: `DROP GRAPH` released the node and edge heap chains but
/// never walked their TOAST chains, so every large property page leaked.
#[test]
fn drop_graph_frees_toast_pages() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 64, 1024 * 1024);
    engine.exec(None, "CREATE GRAPH memory").unwrap();
    let large = format!("{{\"pad\":\"{}\"}}", "x".repeat(20_000));
    for id in 1..=10 {
        engine
            .exec(
                None,
                &format!("GRAPH ADD NODE memory {id} PROPERTIES '{large}'"),
            )
            .unwrap();
    }
    let before = freelist_len(&engine);
    engine.drop_graph("memory").unwrap();
    let freelist = engine.storage().page_allocator().lock().freelist().to_vec();
    let mut sorted = freelist.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), freelist.len(), "a page was freed twice");
    assert!(
        freelist.len() >= before + 25,
        "TOAST pages must return to the allocator: {before} -> {}",
        freelist.len()
    );

    // The reclaimed pages are reusable, and the frees survive a reopen.
    engine.exec(None, "CREATE GRAPH notes").unwrap();
    let after_create = freelist_len(&engine);
    engine
        .exec(
            None,
            &format!("GRAPH ADD NODE notes 1 PROPERTIES '{large}'"),
        )
        .unwrap();
    let consumed = freelist.len() - freelist_len(&engine);
    assert!(
        consumed >= 10,
        "the new graph must draw its pages from the reclaimed ones: \
         {after_create} -> {}",
        freelist_len(&engine)
    );
    assert_eq!(
        ids(engine
            .exec(None, "GRAPH BFS notes 1 OUT MAX_DEPTH 1")
            .unwrap()),
        [1]
    );
    let before_shutdown = engine.storage().page_allocator().lock().freelist().to_vec();
    assert_eq!(
        before_shutdown.len(),
        freelist.len() - consumed,
        "the new graph must draw its pages from the reclaimed ones"
    );
    engine.shutdown();
    drop(engine);

    // Recovery rebuilds exactly the same freelist: no page lost, none twice.
    let engine = open(tmp.path(), 64, 1024 * 1024);
    let recovered = engine.storage().page_allocator().lock().freelist().to_vec();
    let mut expected = before_shutdown;
    expected.sort_unstable();
    let mut actual = recovered;
    actual.sort_unstable();
    assert_eq!(actual, expected);
    assert_eq!(
        ids(engine
            .exec(None, "GRAPH BFS notes 1 OUT MAX_DEPTH 1")
            .unwrap()),
        [1]
    );
    engine.shutdown();
}

/// Stage D review P1: the heap generation lived only in `GcGenerationUpdate`
/// WAL records. A checkpoint moves the recovery start past them, and the
/// generation came back as 0 — as if the relation had never been reclaimed.
#[test]
fn heap_generation_survives_a_checkpoint() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 64, 1024 * 1024);
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    let oid = engine.describe_table("t").unwrap().oid;
    for start in (0..2_000).step_by(100) {
        let values = (start..start + 100)
            .map(|id| format!("({id}, '{}')", "x".repeat(200)))
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .exec(None, &format!("INSERT INTO t VALUES {values}"))
            .unwrap();
    }
    assert_eq!(
        engine.exec(None, "DELETE FROM t WHERE id >= 0").unwrap(),
        QueryResult::Affected(2_000)
    );
    let stats = engine.gc_once().unwrap();
    assert!(stats.heap_pages_freed > 0, "{stats:?}");
    let reclaimed = engine.heap().relation_generation(oid);
    assert!(reclaimed > 1, "reclamation must have advanced it");
    let last_generation_record = engine.storage().wal_writer().current_lsn();

    // Unrelated work after the reclamation, so the checkpoint's redo point is
    // strictly past every generation record.
    engine
        .exec(None, "INSERT INTO t VALUES (1, 'small'), (2, 'small')")
        .unwrap();
    assert_eq!(engine.heap().relation_generation(oid), reclaimed);
    engine.checkpoint().unwrap();
    engine.shutdown();
    drop(engine);
    let engine = open(tmp.path(), 64, 1024 * 1024);
    let redo_start = engine.storage().recovered_redo_start();
    assert!(
        redo_start > last_generation_record,
        "the generation records must lie outside the replay window"
    );
    assert_eq!(engine.heap().relation_generation(oid), reclaimed);

    // The relation is intact and GC keeps advancing it from the restored value.
    assert_eq!(ids(engine.exec(None, "SELECT id FROM t").unwrap()), [1, 2]);
    for start in 0..6 {
        let values = (start * 100..start * 100 + 100)
            .map(|id| format!("({id}, '{}')", "y".repeat(200)))
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .exec(None, &format!("INSERT INTO t VALUES {values}"))
            .unwrap();
    }
    assert_eq!(
        engine.exec(None, "DELETE FROM t WHERE id >= 0").unwrap(),
        QueryResult::Affected(602)
    );
    let stats = engine.gc_once().unwrap();
    assert!(stats.heap_pages_freed > 0, "{stats:?}");
    let advanced = engine.heap().relation_generation(oid);
    assert!(
        advanced > reclaimed,
        "GC must continue from the restored value"
    );
    assert!(ids(engine.exec(None, "SELECT id FROM t").unwrap()).is_empty());
    engine.shutdown();
}

/// Stage D review P1 (found while fixing DROP GRAPH): `DROP TABLE` released
/// the heap chain but none of the B+Tree index pages.
#[test]
fn drop_table_frees_index_pages() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path(), 64, 1024 * 1024);
    engine
        .exec(None, "CREATE TABLE t (id INT8, payload TEXT)")
        .unwrap();
    for start in (0..2_000).step_by(100) {
        let values = (start..start + 100)
            .map(|id| format!("({id}, '{}')", "x".repeat(200)))
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .exec(None, &format!("INSERT INTO t VALUES {values}"))
            .unwrap();
    }
    engine.create_index(None, "t", "payload").unwrap();
    engine.create_index(None, "t", "id").unwrap();
    let index_meta_pages: Vec<pg_storage::types::PageId> = engine
        .indexes()
        .iter()
        .map(|index| index.meta_page)
        .collect();
    assert_eq!(index_meta_pages.len(), 2);
    let is_free = |page: &pg_storage::types::PageId| {
        engine
            .storage()
            .page_allocator()
            .lock()
            .freelist()
            .contains(page)
    };
    assert!(
        index_meta_pages.iter().all(|page| !is_free(page)),
        "index meta pages are allocated before the drop"
    );

    let before = freelist_len(&engine);
    engine.drop_table(None, "t").unwrap();
    // Index pages belong to the index alone: the heap chain never contains
    // them, so each one being on the freelist proves the index was reclaimed.
    for page in &index_meta_pages {
        assert!(is_free(page), "index meta page {page} must be freed");
    }
    // The payload index alone spans ~50 leaves plus its internal pages.
    let freed = freelist_len(&engine);
    assert!(
        freed >= before + 40,
        "index pages must return to the allocator: {before} -> {freed}"
    );
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path(), 64, 1024 * 1024);
    assert!(freelist_len(&engine) >= freed);
    assert!(engine.indexes().is_empty());
    engine.shutdown();
}
