//! Phase E Stage 4: HNSW backfill on populated tables.

mod common;

use common::{allocated_pages, assert_plan, crash};
use pg_am_heap::access_method::{RelationDesc, ScanContext};
use pg_am_heap::tuple::{tuple_node_id, ColumnType};
use pg_am_heap::{SlottedPage, Vacuumable};
use pg_engine::engine::phase_e::DdlProbeMark;
use pg_engine::{Datum, Engine, QueryResult};
use pg_storage::types::PAGE_SIZE;
use pg_txn::Snapshot;
use std::fmt::Write as _;

fn open(dir: &std::path::Path) -> Engine {
    common::open(dir)
}

fn create_vector_table(engine: &Engine, table: &str) {
    engine
        .exec(
            None,
            &format!("CREATE TABLE {table} (id INT4, v VECTOR(2))"),
        )
        .unwrap();
}

fn insert_fixture_rows(engine: &Engine, table: &str) {
    engine
        .exec(
            None,
            &format!("INSERT INTO {table} VALUES (1, [1,0]), (2, [0,1]), (3, NULL), (4, [1,1])"),
        )
        .unwrap();
}

fn create_l2_index(engine: &Engine, table: &str) {
    engine
        .exec(
            None,
            &format!("CREATE INDEX ann_{table} ON {table} USING hnsw (v vector_l2_ops)"),
        )
        .unwrap();
}

fn ann_ids(engine: &Engine, table: &str, query: &str, limit: usize) -> Vec<i32> {
    let result = engine
        .exec(
            None,
            &format!("SELECT id FROM {table} ORDER BY v <-> '{query}' ASC LIMIT {limit}"),
        )
        .unwrap();
    let QueryResult::Rows { rows, .. } = result else {
        panic!("ANN query returned a non-row result")
    };
    rows.into_iter()
        .map(|row| match row[0] {
            Some(Datum::Int4(id)) => id,
            ref other => panic!("unexpected ANN id: {other:?}"),
        })
        .collect()
}

fn exact_top10(engine: &Engine, table: &str, query: &[f32]) -> Vec<i32> {
    let mut distances = engine
        .scan(table, None)
        .unwrap()
        .into_iter()
        .filter_map(|(_, values)| {
            let (Some(Datum::Int4(id)), Some(Datum::Vector(vector))) = (&values[0], &values[1])
            else {
                return None;
            };
            let distance = pg_am_hnsw::distance::l2_squared(vector, query)
                .unwrap()
                .sqrt();
            Some((*id, distance))
        })
        .collect::<Vec<_>>();
    distances.sort_by(|(left_id, left), (right_id, right)| {
        left.total_cmp(right).then_with(|| left_id.cmp(right_id))
    });
    distances.into_iter().take(10).map(|(id, _)| id).collect()
}

fn recall_at_10(engine: &Engine, table: &str, query: &[f32], query_text: &str) -> f64 {
    let expected = exact_top10(engine, table, query);
    let actual = ann_ids(engine, table, query_text, 10);
    expected.iter().filter(|id| actual.contains(id)).count() as f64 / 10.0
}

fn scale_query_vector(id: usize, dim: usize) -> Vec<f32> {
    (0..dim)
        .map(|component| ((id + component) % 100) as f32 / 100.0)
        .collect()
}

fn tid_of(engine: &Engine, table: &str, id: i32) -> pg_engine::Tid {
    engine
        .scan(table, None)
        .unwrap()
        .into_iter()
        .find(|(_, values)| values[0] == Some(Datum::Int4(id)))
        .map(|(tid, _)| tid)
        .expect("fixture row exists")
}

#[test]
fn populated_backfill_matches_create_first_and_continued_writes() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    for table in ["backfill", "create_first"] {
        create_vector_table(&engine, table);
    }
    insert_fixture_rows(&engine, "backfill");
    let null_tid = tid_of(&engine, "backfill", 3);
    create_l2_index(&engine, "backfill");
    create_l2_index(&engine, "create_first");
    insert_fixture_rows(&engine, "create_first");

    assert_eq!(tid_of(&engine, "backfill", 3), null_tid);
    for query in ["[1,0]", "[0,1]", "[1,1]"] {
        assert_eq!(
            ann_ids(&engine, "backfill", query, 2),
            ann_ids(&engine, "create_first", query, 2),
            "query {query}"
        );
    }

    for table in ["backfill", "create_first"] {
        engine
            .exec_with_params(
                None,
                &format!("UPDATE {table} SET v = $1 WHERE id = 4"),
                &[Some(Datum::Vector(vec![0.0, 0.0]))],
            )
            .unwrap();
        engine
            .exec(None, &format!("DELETE FROM {table} WHERE id = 2"))
            .unwrap();
        engine
            .exec(None, &format!("INSERT INTO {table} VALUES (5, [1,0])"))
            .unwrap();
    }
    assert_eq!(
        ann_ids(&engine, "backfill", "[1,0]", 10),
        ann_ids(&engine, "create_first", "[1,0]", 10)
    );
}

#[test]
fn backfill_maintains_other_btree_indexes_before_and_after_gc() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    create_vector_table(&engine, "t");
    engine.create_index(None, "t", "id").unwrap();
    engine
        .exec(None, "INSERT INTO t VALUES (1, [1,0]), (2, [0,1])")
        .unwrap();
    create_l2_index(&engine, "t");

    for _ in 0..2 {
        let txn = engine.begin_txn().unwrap();
        assert_plan(
            &engine,
            &txn,
            "SELECT id FROM t WHERE id = 2",
            &["BTreeScan"],
            &["SeqScan"],
        );
        txn.abort().unwrap();
        // The plan alone proves nothing: the backfill moves every vector row
        // to a new TID, so id entries left at the old TIDs still plan as a
        // BTreeScan and then return no row.
        for id in 1..=2 {
            assert_eq!(
                engine
                    .exec(None, &format!("SELECT id FROM t WHERE id = {id}"))
                    .unwrap(),
                QueryResult::Rows {
                    rows: vec![vec![Some(Datum::Int4(id))]],
                    columns: vec!["id".to_string()],
                },
                "id lookup after the backfill, before GC"
            );
        }
        assert_eq!(ann_ids(&engine, "t", "[0,1]", 1), vec![2]);
        engine.vacuum("t").unwrap();
        for id in 1..=2 {
            assert_eq!(
                engine
                    .exec(None, &format!("SELECT id FROM t WHERE id = {id}"))
                    .unwrap(),
                QueryResult::Rows {
                    rows: vec![vec![Some(Datum::Int4(id))]],
                    columns: vec!["id".to_string()],
                },
                "id lookup after the backfill, after GC"
            );
        }
    }
}

#[test]
fn backfill_preserves_inverted_index_documents() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE t (id INT4, content TEXT, v VECTOR(2))")
        .unwrap();
    engine
        .exec(
            None,
            "CREATE INDEX content_idx ON t USING inverted (content)",
        )
        .unwrap();
    engine
        .exec(None, "INSERT INTO t VALUES (1, 'memory lives here', [1,0])")
        .unwrap();
    create_l2_index(&engine, "t");

    for _ in 0..2 {
        assert_eq!(
            engine
                .exec(None, "SELECT id FROM t WHERE content @@ 'memory'")
                .unwrap(),
            QueryResult::Rows {
                rows: vec![vec![Some(Datum::Int4(1))]],
                columns: vec!["id".to_string()],
            }
        );
        engine.vacuum("t").unwrap();
    }
}

#[test]
fn snapshot_before_backfill_cannot_use_the_new_index() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    create_vector_table(&engine, "t");
    engine
        .exec(
            None,
            "INSERT INTO t VALUES (1, [1,0]), (2, [0,1]), (3, [1,1])",
        )
        .unwrap();
    let old_row_tid = tid_of(&engine, "t", 1);
    let old = engine.begin_txn().unwrap();
    create_l2_index(&engine, "t");

    assert_plan(
        &engine,
        &old,
        "SELECT id FROM t ORDER BY v <-> '[1,0]' ASC LIMIT 1",
        &["SeqScan"],
        &["HnswScan"],
    );
    assert_eq!(
        engine
            .exec(
                Some(&old),
                "SELECT id FROM t ORDER BY v <-> '[1,0]' ASC LIMIT 1",
            )
            .unwrap(),
        QueryResult::Rows {
            rows: vec![vec![Some(Datum::Int4(1))]],
            columns: vec!["id".to_string()],
        }
    );
    let old_snapshot = old.snapshot();
    let old_hits = engine
        .hnsw_search_visible("t", &[1.0, 0.0], 1, Some(64), &old_snapshot)
        .unwrap();
    assert_eq!(old_hits.len(), 1);
    assert_eq!(old_hits[0].0, old_row_tid);
    old.abort().unwrap();

    let new = engine.begin_txn().unwrap();
    assert_plan(
        &engine,
        &new,
        "SELECT id FROM t ORDER BY v <-> '[1,0]' ASC LIMIT 1",
        &["HnswScan"],
        &["SeqScan"],
    );
    // The new index must also answer: both nearer rows, in distance order.
    assert_eq!(
        engine
            .exec(
                Some(&new),
                "SELECT id FROM t ORDER BY v <-> '[1,0]' ASC LIMIT 2",
            )
            .unwrap(),
        QueryResult::Rows {
            rows: vec![vec![Some(Datum::Int4(1))], vec![Some(Datum::Int4(3))],],
            columns: vec!["id".to_string()],
        }
    );
    new.abort().unwrap();
}

/// Round-9 review: `TxnHandle::snapshot()` copies the command counter of the
/// moment it is taken, and the backfill rewrites rows under the creating
/// statement's command id. A copy taken before the transaction's next
/// statement therefore still sees the pre-rewrite versions only — which carry
/// none of the new index's NodeIds. It must get the exact scan.
#[test]
fn snapshot_copied_inside_the_creating_transaction_takes_the_exact_scan() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    create_vector_table(&engine, "t");
    engine
        .exec(
            None,
            "INSERT INTO t VALUES (1, [1,0]), (2, [0,1]), (3, [1,1]), (4, NULL)",
        )
        .unwrap();
    let mut pre_rewrite_tids = [1, 2, 3].map(|id| tid_of(&engine, "t", id));
    pre_rewrite_tids.sort();
    let search_tids = |snapshot: &Snapshot| {
        let mut tids = engine
            .hnsw_search_visible("t", &[1.0, 0.0], 10, Some(64), snapshot)
            .unwrap()
            .into_iter()
            .map(|(tid, _distance)| tid)
            .collect::<Vec<_>>();
        tids.sort();
        tids
    };

    let txn = engine.begin_txn().unwrap();
    let before = txn.snapshot();
    engine
        .exec(
            Some(&txn),
            "CREATE INDEX ann_t ON t USING hnsw (v vector_l2_ops)",
        )
        .unwrap();
    let right_after = txn.snapshot();
    assert_eq!(before.curcid() + 1, right_after.curcid());
    for (label, snapshot) in [("before", &before), ("right after", &right_after)] {
        assert_eq!(
            search_tids(snapshot),
            pre_rewrite_tids,
            "a snapshot copied {label} the CREATE INDEX must see the pre-rewrite rows"
        );
    }

    // Once the next statement has run, the same transaction's snapshot sees
    // the rewritten versions and the index answers them.
    let sql = "SELECT id FROM t ORDER BY v <-> '[1,0]' ASC LIMIT 3";
    assert_plan(&engine, &txn, sql, &["HnswScan"], &["SeqScan"]);
    assert_eq!(
        engine.exec(Some(&txn), sql).unwrap(),
        QueryResult::Rows {
            rows: vec![
                vec![Some(Datum::Int4(1))],
                vec![Some(Datum::Int4(3))],
                vec![Some(Datum::Int4(2))],
            ],
            columns: vec!["id".to_string()],
        }
    );
    let later = txn.snapshot();
    let later_tids = search_tids(&later);
    assert_eq!(later_tids.len(), 3);
    assert!(
        later_tids.iter().all(|tid| !pre_rewrite_tids.contains(tid)),
        "the later copy must be answered from the rewritten versions: {later_tids:?}"
    );
    txn.abort().unwrap();
}

#[test]
fn crash_after_a_backfill_node_insert_rolls_back_the_whole_index() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    create_vector_table(&engine, "t");
    engine
        .exec(None, "INSERT INTO t VALUES (1, [1,0])")
        .unwrap();
    let before = allocated_pages(&engine);
    engine.arm_ddl_probe(DdlProbeMark::HnswBackfillNodeInserted, 0);
    let txn = engine.begin_txn().unwrap();
    assert!(
        engine
            .exec(
                Some(&txn),
                "CREATE INDEX ann ON t USING hnsw (v vector_l2_ops)",
            )
            .is_err(),
        "the backfill probe must interrupt CREATE INDEX"
    );
    assert!(engine.ddl_probe_fired_for_test(DdlProbeMark::HnswBackfillNodeInserted));
    std::mem::forget(txn);
    crash(engine);

    let engine = open(tmp.path());
    assert!(engine.indexes().is_empty());
    assert_eq!(engine.scan("t", None).unwrap().len(), 1);
    assert_eq!(allocated_pages(&engine), before);
    engine
        .exec(None, "INSERT INTO t VALUES (2, [0,1])")
        .unwrap();
    assert_eq!(engine.scan("t", None).unwrap().len(), 2);
}

#[test]
fn auto_commit_backfill_failure_rolls_back_the_index() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    create_vector_table(&engine, "t");
    engine
        .exec(None, "INSERT INTO t VALUES (1, [1,0])")
        .unwrap();
    let before = allocated_pages(&engine);
    for _ in 0..3 {
        engine.arm_ddl_probe(DdlProbeMark::HnswBackfillNodeInserted, 0);
        assert!(engine
            .exec(None, "CREATE INDEX ann ON t USING hnsw (v vector_l2_ops)",)
            .is_err());
        assert!(engine.indexes().is_empty());
        assert_eq!(engine.scan("t", None).unwrap().len(), 1);
        assert_eq!(allocated_pages(&engine), before);
    }
    engine.vacuum("t").unwrap();
    assert_eq!(allocated_pages(&engine), before);
    engine
        .exec(None, "INSERT INTO t VALUES (2, [0,1])")
        .unwrap();
}

#[test]
fn drop_update_and_backfill_recreate_work_in_one_transaction() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    create_vector_table(&engine, "t");
    create_l2_index(&engine, "t");
    engine
        .exec(None, "INSERT INTO t VALUES (1, [1,0])")
        .unwrap();

    let txn = engine.begin_txn().unwrap();
    engine.exec(Some(&txn), "DROP INDEX ann_t").unwrap();
    engine
        .exec_with_params(
            Some(&txn),
            "UPDATE t SET v = $1 WHERE id = 1",
            &[Some(Datum::Vector(vec![0.0, 1.0]))],
        )
        .unwrap();
    engine
        .exec(
            Some(&txn),
            "CREATE INDEX ann ON t USING hnsw (v vector_l2_ops)",
        )
        .unwrap();
    assert_eq!(
        engine
            .exec(
                Some(&txn),
                "SELECT id FROM t ORDER BY v <-> '[0,1]' ASC LIMIT 1",
            )
            .unwrap(),
        QueryResult::Rows {
            rows: vec![vec![Some(Datum::Int4(1))]],
            columns: vec!["id".to_string()],
        }
    );
    txn.commit().unwrap();

    assert_eq!(ann_ids(&engine, "t", "[0,1]", 1), vec![1]);
    let snapshot = Snapshot::everything();
    assert_eq!(
        engine
            .hnsw_search_visible("t", &[0.0, 1.0], 1, Some(64), &snapshot)
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn backfill_gc_reclaims_old_row_versions() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE t (id INT4, v VECTOR(256))")
        .unwrap();
    insert_scale_rows(&engine, "t", 1_000, 1_000, 256);
    let vectors = engine
        .scan("t", None)
        .unwrap()
        .into_iter()
        .filter(|(_, values)| values[1].is_some())
        .count();
    assert_eq!(
        vectors, 1_000,
        "fixture vectors unexpectedly decoded as NULL"
    );
    let before = heap_page_count(&engine, "t");
    create_l2_index(&engine, "t");
    assert_eq!(
        engine.hnsw_leak_report("t", None).unwrap().node_count,
        1_000
    );
    let entry = engine.describe_table("t").unwrap();
    let columns = [ColumnType::Int4, ColumnType::Vector(256)];
    let rel = RelationDesc {
        rel_oid: entry.oid,
        first_page: entry.first_page,
        columns: &columns,
    };
    let dead = engine
        .heap()
        .scan_dead_tuples(rel, engine.oldest_snapshot_xmin(), engine.clog().as_ref())
        .unwrap();
    let stats = engine.heap().reclaim_with_stats(rel, &dead).unwrap();
    let after = heap_page_count(&engine, "t");
    assert_eq!(dead.len(), 1_000);
    assert_eq!(stats.freed_pages, before as usize - 1);
    // The chain head is always retained, and backfill starts one fresh tail.
    assert!(
        after <= before + 2,
        "old versions were not reclaimed: {before} -> {after} ({stats:?})"
    );
}

fn physical_tuple_len(engine: &Engine, table: &str, id: i32) -> usize {
    let tid = tid_of(engine, table, id);
    let guard = engine.storage().buffer_pool().pin(tid.page_id).unwrap();
    let page: &[u8; PAGE_SIZE] = guard.page().try_into().expect("page is PAGE_SIZE");
    SlottedPage::tuple(page, tid.slot_id)
        .unwrap()
        .expect("row exists")
        .len()
}

#[test]
fn backfill_only_adds_the_node_id_to_tuple_bytes() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE t (id INT4, v VECTOR(256))")
        .unwrap();
    engine
        .exec_with_params(
            None,
            "INSERT INTO t VALUES (1, $1)",
            &[Some(Datum::Vector(vec![0.25; 256]))],
        )
        .unwrap();
    let before = physical_tuple_len(&engine, "t", 1);
    create_l2_index(&engine, "t");
    let after = physical_tuple_len(&engine, "t", 1);
    assert_eq!(after, before + 4);
}

/// Vectors of 512 dimensions or more exceed the 2 KB TOAST threshold and are
/// stored externally, unlike the inline vectors every other test here uses.
/// The rewritten version reuses the old external pointer: the value must read
/// back intact before and after GC, and GC must not reclaim the shared chunks.
#[test]
fn backfill_rewrites_toasted_vectors_without_copying_their_chunks() {
    const DIM: usize = 1024;
    const ROWS: i32 = 20;
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, &format!("CREATE TABLE t (id INT4, v VECTOR({DIM}))"))
        .unwrap();
    engine.create_index(None, "t", "id").unwrap();
    let mut originals = Vec::new();
    for id in 0..ROWS {
        let vector: Vec<f32> = (0..DIM)
            .map(|component| ((id as usize + component) % 97) as f32 / 97.0)
            .collect();
        engine
            .exec_with_params(
                None,
                "INSERT INTO t VALUES ($1, $2)",
                &[Some(Datum::Int4(id)), Some(Datum::Vector(vector.clone()))],
            )
            .unwrap();
        originals.push(vector);
    }
    let vectors = |engine: &Engine| {
        let mut rows = engine
            .scan("t", None)
            .unwrap()
            .into_iter()
            .map(|(_, values)| {
                let (Some(Datum::Int4(id)), Some(Datum::Vector(vector))) = (&values[0], &values[1])
                else {
                    panic!("unexpected row {values:?}")
                };
                (*id, vector.clone())
            })
            .collect::<Vec<_>>();
        rows.sort_by_key(|(id, _)| *id);
        rows.into_iter()
            .map(|(_, vector)| vector)
            .collect::<Vec<_>>()
    };
    assert_eq!(vectors(&engine), originals);

    create_l2_index(&engine, "t");
    assert_eq!(vectors(&engine), originals);
    for id in [0, ROWS / 2, ROWS - 1] {
        let hits = engine
            .hnsw_search_visible(
                "t",
                &originals[id as usize],
                1,
                Some(64),
                &Snapshot::everything(),
            )
            .unwrap();
        assert_eq!(hits.len(), 1, "row {id} must be its own nearest neighbour");
        assert_eq!(hits[0].0, tid_of(&engine, "t", id));
    }

    let stats = engine.vacuum("t").unwrap();
    assert_eq!(stats.dead_tuples, ROWS as usize);
    assert_eq!(
        stats.toast_chunks_reclaimed, 0,
        "the rewritten versions reuse the old chunks"
    );
    assert_eq!(
        vectors(&engine),
        originals,
        "GC must leave the chunks the new versions point at intact"
    );
}

/// The backfill collects its rows with `HeapAM::scan_tids` instead of
/// materializing every value. It must visit exactly the rows a full scan
/// returns: live rows, rows at the end of a HOT chain, and neither deleted
/// nor aborted ones.
#[test]
fn backfill_row_selection_matches_a_full_scan() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE t (id INT4, note TEXT, v VECTOR(2))")
        .unwrap();
    engine.create_index(None, "t", "id").unwrap();
    engine
        .exec(
            None,
            "INSERT INTO t VALUES (1, 'a', [1,0]), (2, 'b', [0,1]), (3, 'c', [1,1]), \
             (4, 'd', NULL), (5, 'e', [1,0]), (6, 'f', [0,0])",
        )
        .unwrap();
    // Only the unindexed column changes: same-page HOT updates.
    for pass in 0..2 {
        for id in [1, 2, 6] {
            engine
                .exec(
                    None,
                    &format!("UPDATE t SET note = 'pass {pass}' WHERE id = {id}"),
                )
                .unwrap();
        }
    }
    engine.exec(None, "DELETE FROM t WHERE id = 5").unwrap();
    let aborted = engine.begin_txn().unwrap();
    engine
        .exec(Some(&aborted), "INSERT INTO t VALUES (7, 'g', [1,1])")
        .unwrap();
    engine
        .exec(Some(&aborted), "UPDATE t SET note = 'gone' WHERE id = 3")
        .unwrap();
    aborted.abort().unwrap();

    let entry = engine.describe_table("t").unwrap();
    let columns = [ColumnType::Int4, ColumnType::Text, ColumnType::Vector(2)];
    let rel = RelationDesc {
        rel_oid: entry.oid,
        first_page: entry.first_page,
        columns: &columns,
    };
    let snapshot = Snapshot::everything();
    let mut selected = engine
        .heap()
        .scan_tids(ScanContext {
            rel,
            snapshot: &snapshot,
            clog: engine.clog().as_ref(),
        })
        .unwrap();
    selected.sort();
    let mut scanned = engine
        .scan("t", None)
        .unwrap()
        .into_iter()
        .map(|(tid, _)| tid)
        .collect::<Vec<_>>();
    scanned.sort();
    assert_eq!(scanned.len(), 5);
    assert_eq!(selected, scanned);
}

fn node_id_at_tid(engine: &Engine, tid: pg_engine::Tid) -> Option<u32> {
    let guard = engine.storage().buffer_pool().pin(tid.page_id).unwrap();
    let page: &[u8; PAGE_SIZE] = guard.page().try_into().expect("page is PAGE_SIZE");
    let bytes = SlottedPage::tuple(page, tid.slot_id)
        .unwrap()
        .expect("row exists");
    tuple_node_id(bytes, &[ColumnType::Int4, ColumnType::Vector(256)]).unwrap()
}

fn heap_page_count(engine: &Engine, table: &str) -> u64 {
    let entry = engine.describe_table(table).expect("table exists");
    let mut page_id = entry.first_page;
    let mut count = 0;
    loop {
        count += 1;
        let guard = engine.storage().buffer_pool().pin(page_id).unwrap();
        let page: &[u8; PAGE_SIZE] = guard.page().try_into().expect("page is PAGE_SIZE");
        let next = SlottedPage::next_page(page).unwrap();
        drop(guard);
        let Some(next) = next else {
            return count;
        };
        page_id = next;
    }
}

fn scale_vector(id: usize, dim: usize) -> String {
    let mut vector = String::with_capacity(dim * 8 + 2);
    vector.push('[');
    for component in 0..dim {
        if component > 0 {
            vector.push(',');
        }
        let value = ((id + component) % 100) as f32 / 100.0;
        write!(vector, "{value:.2}").unwrap();
    }
    vector.push(']');
    vector
}

fn insert_scale_rows(engine: &Engine, table: &str, rows: usize, vectors: usize, dim: usize) {
    const BATCH: usize = 250;
    // Put NULL rows first so old vector pages contain only backfill candidates.
    // Otherwise live NULL rows keep every mixed old page allocated and the GC
    // size gate measures the fixture layout rather than reclamation.
    let ids = (vectors..rows).chain(0..vectors).collect::<Vec<_>>();
    for batch in ids.chunks(BATCH) {
        let mut sql = format!("INSERT INTO {table} VALUES ");
        for (offset, id) in batch.iter().copied().enumerate() {
            if offset > 0 {
                sql.push(',');
            }
            if id < vectors {
                write!(sql, "({id}, {})", scale_vector(id, dim)).unwrap();
            } else {
                write!(sql, "({id}, NULL)").unwrap();
            }
        }
        engine.exec(None, &sql).unwrap();
    }
}

#[test]
#[ignore = "manual Stage 4 scale benchmark: 100k rows / 10k vectors at 256 dimensions"]
fn backfill_scale_time_heap_size_wal_and_recall() {
    const ROWS: usize = 100_000;
    const VECTORS: usize = 10_000;
    const DIM: usize = 256;

    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    for table in ["backfill", "create_first"] {
        engine
            .exec(
                None,
                &format!("CREATE TABLE {table} (id INT4, v VECTOR({DIM}))"),
            )
            .unwrap();
    }

    create_l2_index(&engine, "create_first");
    let create_first_started = std::time::Instant::now();
    insert_scale_rows(&engine, "create_first", ROWS, VECTORS, DIM);
    let create_first_elapsed = create_first_started.elapsed();

    insert_scale_rows(&engine, "backfill", ROWS, VECTORS, DIM);
    let old_vector_pages = engine
        .scan("backfill", None)
        .unwrap()
        .into_iter()
        .filter(|(_, values)| values[1].is_some())
        .map(|(tid, _)| tid.page_id)
        .collect::<std::collections::HashSet<_>>();
    let heap_before = heap_page_count(&engine, "backfill");
    let wal_before = engine.storage().wal_writer().synced_lsn().0;
    let backfill_started = std::time::Instant::now();
    create_l2_index(&engine, "backfill");
    let backfill_elapsed = backfill_started.elapsed();
    let wal_after = engine.storage().wal_writer().synced_lsn().0;
    let allocated_after_build = allocated_pages(&engine);
    let updated_on_old = engine
        .scan("backfill", None)
        .unwrap()
        .into_iter()
        .filter(|(tid, _)| old_vector_pages.contains(&tid.page_id))
        .filter(|(tid, _)| node_id_at_tid(&engine, *tid).is_some())
        .count();
    assert_eq!(
        updated_on_old, 0,
        "updated rows must land on fresh tail pages"
    );

    for id in [0, VECTORS - 1] {
        let query = scale_vector(id, DIM);
        assert_eq!(
            ann_ids(&engine, "backfill", &query, 1),
            ann_ids(&engine, "create_first", &query, 1),
            "recall mismatch for vector {id}"
        );
    }

    for table in ["backfill", "create_first"] {
        for id in 0..50 {
            engine
                .exec_with_params(
                    None,
                    &format!("UPDATE {table} SET v = $1 WHERE id = {id}"),
                    &[Some(Datum::Vector(scale_query_vector(id + 1_000, DIM)))],
                )
                .unwrap();
        }
        for id in 50..100 {
            engine
                .exec(None, &format!("DELETE FROM {table} WHERE id = {id}"))
                .unwrap();
        }
        for id in 10_000..10_100 {
            engine
                .exec_with_params(
                    None,
                    &format!("INSERT INTO {table} VALUES ({id}, $1)"),
                    &[Some(Datum::Vector(scale_query_vector(id, DIM)))],
                )
                .unwrap();
        }
    }
    for id in [0, 1, 42, 999, 5_000, 9_999, 10_000, 10_050] {
        let query = scale_query_vector(id, DIM);
        let query_text = scale_vector(id, DIM);
        let backfill_recall = recall_at_10(&engine, "backfill", &query, &query_text);
        let create_first_recall = recall_at_10(&engine, "create_first", &query, &query_text);
        assert!(backfill_recall >= 0.95, "recall@10 for vector {id}");
        assert_eq!(
            backfill_recall, create_first_recall,
            "recall regression for vector {id}"
        );
    }

    let vacuum_stats = engine.vacuum("backfill").unwrap();
    assert!(vacuum_stats.dead_tuples >= VECTORS);
    eprintln!("Stage 4 vacuum stats: {vacuum_stats:?}");
    let heap_after_gc = heap_page_count(&engine, "backfill");
    let allocated_after_gc = allocated_pages(&engine);
    eprintln!(
        "Stage 4 scale: create-first insert={create_first_elapsed:?}; \
         backfill create={backfill_elapsed:?}; WAL={} bytes; \
         allocated after build/GC={allocated_after_build}/{allocated_after_gc}; \
         heap before/GC={heap_before}/{heap_after_gc}",
        wal_after - wal_before
    );
    assert!(
        backfill_elapsed <= create_first_elapsed.saturating_mul(2),
        "backfill {backfill_elapsed:?} exceeds 2x create-first {create_first_elapsed:?}"
    );
    assert!(
        heap_after_gc * 10 <= heap_before * 11,
        "heap pages grew beyond 1.1x: {heap_before} -> {heap_after_gc}"
    );
}
