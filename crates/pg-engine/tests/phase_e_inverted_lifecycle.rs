//! Phase E Stage 7b: inverted-index deferred deletion and snapshot lifecycle.

use pg_engine::planner::AmKind;
use pg_engine::{Datum, Engine, EngineConfig, IndexEntry, QueryResult, TxnHandle, Value};
use pg_storage::types::Lsn;
use tempfile::TempDir;

fn open(dir: &std::path::Path) -> Engine {
    Engine::open(dir, EngineConfig::new(dir)).unwrap()
}

fn open_with_seal_batch(dir: &std::path::Path, batch_size: usize) -> Engine {
    let mut config = EngineConfig::new(dir);
    config.inverted_seal_batch_size = batch_size;
    Engine::open(dir, config).unwrap()
}

fn prepare(dir: &std::path::Path) -> Engine {
    let engine = open(dir);
    engine
        .exec(
            None,
            "CREATE TABLE docs (id INT8, content TEXT, scope TEXT)",
        )
        .unwrap();
    engine
        .exec(
            None,
            "CREATE INDEX docs_content_idx ON docs USING inverted (content)",
        )
        .unwrap();
    engine
        .exec(None, "CREATE INDEX docs_id_idx ON docs (id)")
        .unwrap();
    engine
}

fn prepare_with_seal_batch(dir: &std::path::Path, batch_size: usize) -> Engine {
    let engine = open_with_seal_batch(dir, batch_size);
    engine
        .exec(
            None,
            "CREATE TABLE docs (id INT8, content TEXT, scope TEXT)",
        )
        .unwrap();
    engine
        .exec(
            None,
            "CREATE INDEX docs_content_idx ON docs USING inverted (content)",
        )
        .unwrap();
    engine
        .exec(None, "CREATE INDEX docs_id_idx ON docs (id)")
        .unwrap();
    engine
}

fn index_entry(engine: &Engine) -> IndexEntry {
    engine
        .indexes()
        .into_iter()
        .find(|index| index.kind == AmKind::Inverted)
        .expect("inverted index entry")
}

fn refresh(engine: &Engine) {
    let index = index_entry(engine);
    let entry = engine.describe_table("docs").unwrap();
    engine.refresh_inverted_for_test(&index, &entry).unwrap();
}

fn rows(result: QueryResult) -> Vec<Vec<Value>> {
    let QueryResult::Rows { rows, .. } = result else {
        panic!("expected rows")
    };
    rows
}

fn ids(result: QueryResult) -> Vec<i64> {
    let mut ids = rows(result)
        .into_iter()
        .map(|row| match row[0] {
            Some(Datum::Int8(value)) => value,
            ref other => panic!("unexpected id {other:?}"),
        })
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids
}

fn plan(engine: &Engine, txn: Option<&TxnHandle<'_>>, sql: &str) -> String {
    let result = engine.exec(txn, &format!("EXPLAIN {sql}")).unwrap();
    let result = rows(result);
    let Some(Datum::Text(plan)) = &result[0][0] else {
        panic!("expected plan text")
    };
    plan.clone()
}

fn assert_inverted_plan(engine: &Engine, txn: Option<&TxnHandle<'_>>, sql: &str) {
    let plan = plan(engine, txn, sql);
    assert!(plan.contains("InvertedScan"), "{plan}");
    assert!(!plan.contains("SeqScan"), "{plan}");
}

fn deferred_count(engine: &Engine) -> usize {
    engine.deferred_inverted_delete_count_for_test(index_entry(engine).index_oid)
}

fn consumed_applied(engine: &Engine) -> Lsn {
    index_entry(engine)
        .inverted
        .expect("inverted metadata")
        .watermark
        .consumed_lsn
}

fn durable_applied(engine: &Engine) -> Lsn {
    index_entry(engine)
        .inverted
        .expect("inverted metadata")
        .watermark
        .durable_applied_lsn
}

#[test]
fn fulltext_read_transaction_keeps_inverted_scan_after_another_commit() {
    let tmp = TempDir::new().unwrap();
    let engine = prepare(tmp.path());
    let reader = engine.begin_txn().unwrap();
    engine
        .exec(
            None,
            "INSERT INTO docs (id, content, scope) VALUES (2, 'other', 'b')",
        )
        .unwrap();
    assert_inverted_plan(
        &engine,
        Some(&reader),
        "SELECT id FROM docs WHERE content @@ 'rust'",
    );
    reader.abort().unwrap();
    engine.shutdown();
}

#[test]
fn fulltext_after_own_writes_uses_named_fallback() {
    let tmp = TempDir::new().unwrap();
    let engine = prepare(tmp.path());
    let txn = engine.begin_txn().unwrap();
    engine
        .exec(
            Some(&txn),
            "INSERT INTO docs (id, content, scope) VALUES (2, 'writer', 'a')",
        )
        .unwrap();
    let plan = plan(
        &engine,
        Some(&txn),
        "SELECT id FROM docs WHERE content @@ 'rust'",
    );
    assert!(plan.contains("SeqScan"), "{plan}");
    assert!(plan.contains("OwnInvertedWrites"), "{plan}");
    assert!(!plan.contains("InvertedScan"), "{plan}");
    txn.abort().unwrap();
    engine.shutdown();
}

fn delayed_fulltext_reading(row_count: usize) {
    let tmp = TempDir::new().unwrap();
    let engine = prepare(tmp.path());
    for start in (0..row_count).step_by(1_000) {
        let end = (start + 1_000).min(row_count);
        let mut sql = "INSERT INTO docs VALUES ".to_string();
        for id in start..end {
            if id > start {
                sql.push(',');
            }
            sql.push_str(&format!("({id}, 'rust common', 'a')"));
        }
        engine.exec(None, &sql).unwrap();
    }
    let reader = engine.begin_txn().unwrap();
    for round in 0..5 {
        for id in 0..100 {
            engine
                .exec(
                    None,
                    &format!("UPDATE docs SET content = 'changed {round}' WHERE id = {id}"),
                )
                .unwrap();
        }
        let started = std::time::Instant::now();
        refresh(&engine);
        let query = "SELECT id FROM docs WHERE content @@ 'rust'";
        assert_inverted_plan(&engine, Some(&reader), query);
        let result = ids(engine.exec(Some(&reader), query).unwrap());
        eprintln!(
            "stage7b rows={row_count} round={round} deferred={} refresh_query_ms={:.3} result_rows={}",
            deferred_count(&engine),
            started.elapsed().as_secs_f64() * 1_000.0,
            result.len()
        );
    }
    reader.abort().unwrap();
    refresh(&engine);
    assert_eq!(deferred_count(&engine), 0);
    engine.shutdown();
}

#[test]
#[ignore = "manual Stage 7b scale reading: run with --release --ignored"]
fn delayed_fulltext_reading_100k() {
    delayed_fulltext_reading(100_000);
}

#[test]
#[ignore = "manual Stage 7b scale reading: run with --release --ignored"]
fn delayed_fulltext_reading_1m() {
    delayed_fulltext_reading(1_000_000);
}

#[test]
fn old_snapshot_keeps_deleted_and_updated_documents_until_horizon() {
    let tmp = TempDir::new().unwrap();
    let engine = prepare(tmp.path());
    engine
        .exec(
            None,
            "INSERT INTO docs VALUES (1, 'rust storage', 'a'), (2, 'rust engine', 'a'), (3, 'other', 'a')",
        )
        .unwrap();

    let reader = engine.begin_txn().unwrap();
    engine.exec(None, "DELETE FROM docs WHERE id = 1").unwrap();
    engine
        .exec(None, "UPDATE docs SET content = 'changed' WHERE id = 2")
        .unwrap();
    refresh(&engine);
    let deferred_before_gc = deferred_count(&engine);
    assert!(deferred_before_gc > 0);
    // GC takes AccessExclusive, so run it before the reader's first query
    // acquires AccessShare. The reader's snapshot is already registered.
    engine.gc_once().unwrap();
    assert_eq!(deferred_count(&engine), deferred_before_gc);
    assert_inverted_plan(
        &engine,
        Some(&reader),
        "SELECT id FROM docs WHERE content @@ 'rust'",
    );
    assert_eq!(
        ids(engine
            .exec(Some(&reader), "SELECT id FROM docs WHERE content @@ 'rust'")
            .unwrap()),
        [1, 2]
    );

    reader.commit().unwrap();
    refresh(&engine);
    assert_eq!(deferred_count(&engine), 0);
    assert!(ids(engine
        .exec(None, "SELECT id FROM docs WHERE content @@ 'rust'")
        .unwrap())
    .is_empty());
    engine.shutdown();
}

#[test]
fn durable_coverage_stops_before_unapplied_deletion() {
    let tmp = TempDir::new().unwrap();
    let engine = prepare_with_seal_batch(tmp.path(), 1);
    engine
        .exec(None, "INSERT INTO docs VALUES (1, 'rust storage', 'a')")
        .unwrap();
    let reader = engine.begin_txn().unwrap();
    engine.exec(None, "DELETE FROM docs WHERE id = 1").unwrap();
    refresh(&engine);
    let before = durable_applied(&engine);
    assert!(deferred_count(&engine) > 0);
    engine.checkpoint().unwrap();
    assert_eq!(durable_applied(&engine), before);

    reader.commit().unwrap();
    refresh(&engine);
    assert_eq!(deferred_count(&engine), 0);
    engine.checkpoint().unwrap();
    assert!(durable_applied(&engine) >= before);
    assert_eq!(durable_applied(&engine), consumed_applied(&engine));
    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);

    let engine = open(tmp.path());
    assert!(ids(engine
        .exec(None, "SELECT id FROM docs WHERE content @@ 'rust'")
        .unwrap())
    .is_empty());
    engine.shutdown();
}

#[test]
fn slot_reuse_inserts_only_the_new_document() {
    let tmp = TempDir::new().unwrap();
    let engine = prepare(tmp.path());
    let old_tid = engine
        .insert(
            "docs",
            &[
                Some(Datum::Int8(1)),
                Some(Datum::Text("rust storage".into())),
                None,
            ],
        )
        .unwrap();
    engine.exec(None, "DELETE FROM docs WHERE id = 1").unwrap();
    engine.gc_once().unwrap();
    let new_tid = engine
        .insert(
            "docs",
            &[
                Some(Datum::Int8(2)),
                Some(Datum::Text("new document".into())),
                None,
            ],
        )
        .unwrap();
    assert_eq!(old_tid, new_tid, "the heap slot must actually be reused");
    refresh(&engine);
    assert!(ids(engine
        .exec(None, "SELECT id FROM docs WHERE content @@ 'rust'")
        .unwrap())
    .is_empty());
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM docs WHERE content @@ 'document'")
            .unwrap()),
        [2]
    );
    refresh(&engine);
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM docs WHERE content @@ 'document'")
            .unwrap()),
        [2],
        "a later refresh must not delete the reused slot's new tenant"
    );
    engine.shutdown();
}

#[test]
fn own_non_text_non_hot_update_uses_named_heap_fallback() {
    let tmp = TempDir::new().unwrap();
    let engine = prepare(tmp.path());
    engine
        .exec(None, "INSERT INTO docs VALUES (1, 'rust storage', 'a')")
        .unwrap();
    let txn = engine.begin_txn().unwrap();
    engine
        .exec(Some(&txn), "UPDATE docs SET id = 4 WHERE id = 1")
        .unwrap();
    let plan = plan(
        &engine,
        Some(&txn),
        "SELECT id FROM docs WHERE content @@ 'rust'",
    );
    assert!(plan.contains("SeqScan"), "{plan}");
    assert!(plan.contains("OwnInvertedWrites"), "{plan}");
    assert!(!plan.contains("InvertedScan"), "{plan}");
    assert_eq!(
        ids(engine
            .exec(Some(&txn), "SELECT id FROM docs WHERE content @@ 'rust'")
            .unwrap()),
        [4]
    );
    txn.abort().unwrap();
    engine.shutdown();
}

#[test]
fn equal_snapshot_corpus_has_identical_top_k_and_scores() {
    let indexed_tmp = TempDir::new().unwrap();
    let indexed = prepare(indexed_tmp.path());
    indexed
        .exec(
            None,
            "INSERT INTO docs VALUES (1, 'rust', 'a'), (2, 'rust rust rust rust', 'a')",
        )
        .unwrap();
    refresh(&indexed);

    let exact_tmp = TempDir::new().unwrap();
    let exact = open(exact_tmp.path());
    exact
        .exec(
            None,
            "CREATE TABLE docs (id INT8, content TEXT, scope TEXT)",
        )
        .unwrap();
    exact
        .exec(
            None,
            "INSERT INTO docs VALUES (1, 'rust', 'a'), (2, 'rust rust rust rust', 'a')",
        )
        .unwrap();
    let query = "SELECT id, bm25_score(content, 'rust') FROM docs WHERE content @@ 'rust' ORDER BY bm25_score(content, 'rust') DESC LIMIT 2";
    assert_inverted_plan(&indexed, None, query);
    let indexed_rows = rows(indexed.exec(None, query).unwrap());
    let exact_rows = rows(exact.exec(None, query).unwrap());
    assert_eq!(indexed_rows, exact_rows);
    indexed.shutdown();
    exact.shutdown();
}

fn insert_batch(engine: &Engine, start: i64, end: i64) {
    let values = (start..end)
        .map(|id| format!("({id}, 'rust', 'a')"))
        .collect::<Vec<_>>()
        .join(",");
    engine
        .exec(None, &format!("INSERT INTO docs VALUES {values}"))
        .unwrap();
}

#[test]
fn deferred_limit_is_loud_and_bounded() {
    let tmp = TempDir::new().unwrap();
    let engine = prepare(tmp.path());
    insert_batch(&engine, 1, 1_001);
    refresh(&engine);
    insert_batch(&engine, 1_001, 1_026);
    refresh(&engine);

    let reader = engine.begin_txn().unwrap();
    engine
        .exec(None, "DELETE FROM docs WHERE id <= 1000")
        .unwrap();
    let index = index_entry(&engine);
    let entry = engine.describe_table("docs").unwrap();
    let error = engine
        .refresh_inverted_for_test(&index, &entry)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("inverted deferred deletion list exceeds 1024-entry write-view budget"),
        "{error}"
    );
    assert_eq!(deferred_count(&engine), 999);

    reader.abort().unwrap();
    refresh(&engine);
    assert_eq!(deferred_count(&engine), 0);
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM docs WHERE content @@ 'rust'")
            .unwrap()),
        (1_001..1_026).collect::<Vec<_>>()
    );
    engine.shutdown();
}

#[test]
fn pending_document_limit_seals_and_continues() {
    let tmp = TempDir::new().unwrap();
    let engine = prepare(tmp.path());
    insert_batch(&engine, 1, 1_001);
    insert_batch(&engine, 1_001, 1_026);

    refresh(&engine);
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM docs WHERE content @@ 'rust'")
            .unwrap())
        .len(),
        1_025
    );
    engine.shutdown();
}

#[test]
fn empty_duplicate_and_tied_documents_match_exact_scan() {
    let indexed_tmp = TempDir::new().unwrap();
    let indexed = prepare(indexed_tmp.path());
    indexed
        .exec(
            None,
            "INSERT INTO docs VALUES (1, '', 'a'), (2, 'rust', 'a'), (3, 'rust', 'a'), (4, 'other', 'a')",
        )
        .unwrap();
    refresh(&indexed);

    let exact_tmp = TempDir::new().unwrap();
    let exact = open(exact_tmp.path());
    exact
        .exec(
            None,
            "CREATE TABLE docs (id INT8, content TEXT, scope TEXT)",
        )
        .unwrap();
    exact
        .exec(
            None,
            "INSERT INTO docs VALUES (1, '', 'a'), (2, 'rust', 'a'), (3, 'rust', 'a'), (4, 'other', 'a')",
        )
        .unwrap();
    let query = "SELECT id, bm25_score(content, 'rust') FROM docs WHERE content @@ 'rust' ORDER BY bm25_score(content, 'rust') DESC LIMIT 2";
    assert_inverted_plan(&indexed, None, query);
    let indexed_rows = rows(indexed.exec(None, query).unwrap());
    let exact_rows = rows(exact.exec(None, query).unwrap());
    assert_eq!(indexed_rows.len(), 2, "the empty document must not match");
    assert_eq!(indexed_rows, exact_rows);
    indexed.shutdown();
    exact.shutdown();
}
