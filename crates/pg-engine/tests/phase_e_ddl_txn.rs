//! Phase E Stage 2: transactional DDL acceptance.

mod common;

use common::{allocated_pages, crash, open};
use pg_engine::engine::phase_e::DdlProbeMark;
use pg_engine::{ColumnDef, ColumnType, Engine, EngineConfig, EngineError, QueryResult};

fn id_column() -> [ColumnDef; 1] {
    [ColumnDef {
        name: "id".to_string(),
        col_type: ColumnType::Int8,
        ..Default::default()
    }]
}

fn row_count(result: QueryResult) -> usize {
    let QueryResult::Rows { rows, .. } = result else {
        panic!("expected rows")
    };
    rows.len()
}

#[test]
fn create_table_publishes_only_at_commit_and_allows_own_writes() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let txn = engine.begin_txn().unwrap();
    engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    engine.exec(Some(&txn), "INSERT INTO t VALUES (7)").unwrap();
    assert_eq!(
        row_count(engine.exec(Some(&txn), "SELECT * FROM t").unwrap()),
        1
    );

    let other = engine.begin_txn().unwrap();
    assert!(matches!(
        engine.exec(Some(&other), "SELECT * FROM t"),
        Err(EngineError::TableNotFound(name)) if name == "t"
    ));
    other.abort().unwrap();

    txn.commit().unwrap();
    assert_eq!(row_count(engine.exec(None, "SELECT * FROM t").unwrap()), 1);
}

#[test]
fn create_table_rollback_releases_pages_and_hides_the_table() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let before = allocated_pages(&engine);
    let txn = engine.begin_txn().unwrap();
    engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    txn.abort().unwrap();

    assert!(engine.describe_table("t").is_none());
    assert_eq!(allocated_pages(&engine), before);
}

#[test]
fn create_index_is_usable_inside_the_transaction_and_publishes_at_commit() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let txn = engine.begin_txn().unwrap();
    engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    engine.create_index(Some(&txn), "t", "id").unwrap();
    engine.exec(Some(&txn), "INSERT INTO t VALUES (7)").unwrap();
    assert_eq!(
        row_count(
            engine
                .exec(Some(&txn), "SELECT * FROM t WHERE id = 7")
                .unwrap()
        ),
        1
    );
    txn.commit().unwrap();
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM t WHERE id = 7").unwrap()),
        1
    );
}

#[test]
fn create_index_rollback_releases_pages() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let before = allocated_pages(&engine);
    let txn = engine.begin_txn().unwrap();
    engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    engine.create_index(Some(&txn), "t", "id").unwrap();
    txn.abort().unwrap();

    assert!(engine.describe_table("t").is_none());
    assert!(engine.indexes().is_empty());
    assert_eq!(allocated_pages(&engine), before);
}

#[test]
fn create_sequence_is_readable_inside_the_transaction_and_publishes_at_commit() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let txn = engine.begin_txn().unwrap();
    engine.create_sequence(Some(&txn), "s").unwrap();
    assert_eq!(
        row_count(engine.exec(Some(&txn), "SELECT nextval('s')").unwrap()),
        1
    );
    txn.commit().unwrap();

    let mut session = pg_engine::SqlSession::new(1);
    assert_eq!(engine.nextval(&mut session, "s").unwrap(), 2);
}

#[test]
fn drop_table_is_visible_only_at_commit_and_rollback_restores_it() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();

    let txn = engine.begin_txn().unwrap();
    engine.drop_table(Some(&txn), "t").unwrap();
    assert!(matches!(
        engine.exec(Some(&txn), "SELECT * FROM t"),
        Err(EngineError::TableNotFound(name)) if name == "t"
    ));
    assert_eq!(row_count(engine.exec(None, "SELECT * FROM t").unwrap()), 1);
    txn.abort().unwrap();
    assert_eq!(row_count(engine.exec(None, "SELECT * FROM t").unwrap()), 1);

    let txn = engine.begin_txn().unwrap();
    engine.drop_table(Some(&txn), "t").unwrap();
    txn.commit().unwrap();
    assert!(matches!(
        engine.exec(None, "SELECT * FROM t"),
        Err(EngineError::TableNotFound(name)) if name == "t"
    ));
}

#[test]
fn drop_index_commits_and_rolls_back_without_touching_the_parent_table() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    engine.create_index(None, "t", "id").unwrap();
    engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();

    let index_name = format!("{}_id_idx", engine.describe_table("t").unwrap().oid.0);
    let txn = engine.begin_txn().unwrap();
    engine.drop_index(Some(&txn), &index_name).unwrap();
    assert_eq!(
        row_count(
            engine
                .exec(Some(&txn), "SELECT * FROM t WHERE id = 7")
                .unwrap()
        ),
        1
    );
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM t WHERE id = 7").unwrap()),
        1
    );
    txn.abort().unwrap();
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM t WHERE id = 7").unwrap()),
        1
    );

    let index_name = format!("{}_id_idx", engine.describe_table("t").unwrap().oid.0);
    let txn = engine.begin_txn().unwrap();
    engine.drop_index(Some(&txn), &index_name).unwrap();
    txn.commit().unwrap();
    assert!(engine.indexes().is_empty());
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM t WHERE id = 7").unwrap()),
        1
    );
}

#[test]
fn create_hnsw_index_supports_ann_inside_the_transaction_and_after_commit() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let txn = engine.begin_txn().unwrap();
    engine
        .exec(
            Some(&txn),
            "CREATE TABLE vectors (id INT8, embedding VECTOR(2))",
        )
        .unwrap();
    engine
        .exec(
            Some(&txn),
            "CREATE INDEX ann ON vectors USING hnsw (embedding vector_l2_ops)",
        )
        .unwrap();
    engine
        .exec(Some(&txn), "INSERT INTO vectors VALUES (1, [1, 0])")
        .unwrap();
    assert_eq!(
        row_count(
            engine
                .exec(
                    Some(&txn),
                    "SELECT * FROM vectors ORDER BY embedding <-> '[1,0]' ASC LIMIT 1",
                )
                .unwrap()
        ),
        1
    );
    txn.commit().unwrap();
    assert_eq!(
        row_count(
            engine
                .exec(
                    None,
                    "SELECT * FROM vectors ORDER BY embedding <-> '[1,0]' ASC LIMIT 1",
                )
                .unwrap()
        ),
        1
    );
}

#[test]
fn create_inverted_index_supports_fulltext_inside_the_transaction_and_after_commit() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let txn = engine.begin_txn().unwrap();
    engine
        .exec(Some(&txn), "CREATE TABLE docs (id INT8, content TEXT)")
        .unwrap();
    engine
        .exec(
            Some(&txn),
            "CREATE INDEX inv ON docs USING inverted (content) WITH (fulltext_index = 'bm25')",
        )
        .unwrap();
    engine
        .exec(Some(&txn), "INSERT INTO docs VALUES (1, 'rust memory')")
        .unwrap();
    assert_eq!(
        row_count(
            engine
                .exec(Some(&txn), "SELECT id FROM docs WHERE content @@ 'rust'")
                .unwrap()
        ),
        1
    );
    txn.commit().unwrap();
    assert_eq!(
        row_count(
            engine
                .exec(None, "SELECT id FROM docs WHERE content @@ 'rust'")
                .unwrap()
        ),
        1
    );
}

#[test]
fn drop_and_recreate_index_rolls_back_to_the_old_index() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    engine.create_index(None, "t", "id").unwrap();
    engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();
    let old_oid = engine.describe_table("t").unwrap().oid;

    let txn = engine.begin_txn().unwrap();
    let index_name = format!("{}_id_idx", old_oid.0);
    engine.drop_index(Some(&txn), &index_name).unwrap();
    engine.create_index(Some(&txn), "t", "id").unwrap();
    txn.abort().unwrap();

    assert_eq!(engine.indexes().len(), 1);
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM t WHERE id = 7").unwrap()),
        1
    );
}

#[test]
fn drop_and_recreate_table_publishes_the_new_table() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();

    let txn = engine.begin_txn().unwrap();
    engine.drop_table(Some(&txn), "t").unwrap();
    engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    engine.exec(Some(&txn), "INSERT INTO t VALUES (8)").unwrap();
    txn.commit().unwrap();

    assert_eq!(row_count(engine.exec(None, "SELECT * FROM t").unwrap()), 1);
}

#[test]
fn drop_and_recreate_table_rolls_back_to_the_old_table() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();

    let txn = engine.begin_txn().unwrap();
    engine.drop_table(Some(&txn), "t").unwrap();
    engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    txn.abort().unwrap();

    assert_eq!(row_count(engine.exec(None, "SELECT * FROM t").unwrap()), 1);
}

#[test]
fn repeated_drop_and_recreate_index_publishes_only_the_live_generation() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    let old_oid = engine.create_index(None, "t", "id").unwrap();
    engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();
    let index_name = format!("{}_id_idx", engine.describe_table("t").unwrap().oid.0);

    let txn = engine.begin_txn().unwrap();
    engine.drop_index(Some(&txn), &index_name).unwrap();
    let intermediate_oid = engine.create_index(Some(&txn), "t", "id").unwrap();
    engine.drop_index(Some(&txn), &index_name).unwrap();
    let live_oid = engine.create_index(Some(&txn), "t", "id").unwrap();
    txn.commit().unwrap();

    let indexes = engine.indexes();
    assert_eq!(indexes.len(), 1);
    assert_eq!(indexes[0].index_oid, live_oid);
    assert_ne!(old_oid, intermediate_oid);
    assert_ne!(intermediate_oid, live_oid);
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM t WHERE id = 7").unwrap()),
        1
    );
}

#[test]
fn repeated_drop_and_recreate_table_resolves_every_generation() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();

    let txn = engine.begin_txn().unwrap();
    engine.drop_table(Some(&txn), "t").unwrap();
    engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    engine.exec(Some(&txn), "INSERT INTO t VALUES (8)").unwrap();
    engine.drop_table(Some(&txn), "t").unwrap();
    engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    engine.exec(Some(&txn), "INSERT INTO t VALUES (9)").unwrap();
    txn.commit().unwrap();
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM t WHERE id = 9").unwrap()),
        1
    );
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM t WHERE id = 7").unwrap()),
        0
    );
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM t WHERE id = 8").unwrap()),
        0
    );

    let txn = engine.begin_txn().unwrap();
    engine.drop_table(Some(&txn), "t").unwrap();
    engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    engine.drop_table(Some(&txn), "t").unwrap();
    engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    txn.abort().unwrap();
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM t WHERE id = 9").unwrap()),
        1
    );
}

#[test]
fn uncommitted_relation_names_are_reserved_by_their_owner() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let first = engine.begin_txn().unwrap();
    engine
        .create_table(Some(&first), "t", &id_column())
        .unwrap();
    let second = engine.begin_txn().unwrap();
    assert!(matches!(
        engine.create_table(Some(&second), "t", &id_column()),
        Err(EngineError::TableExists(name)) if name == "t"
    ));
    second.abort().unwrap();
    first.abort().unwrap();

    let third = engine.begin_txn().unwrap();
    engine
        .create_table(Some(&third), "t", &id_column())
        .unwrap();
    third.abort().unwrap();
}

#[test]
fn drop_table_with_serial_supports_created_sequences_and_does_not_block_others() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE TABLE s1 (id SERIAL)").unwrap();
    engine.exec(None, "CREATE TABLE s2 (id SERIAL)").unwrap();

    let txn = engine.begin_txn().unwrap();
    engine.drop_table(Some(&txn), "s1").unwrap();
    engine
        .exec(None, "INSERT INTO s2 VALUES (DEFAULT)")
        .unwrap();
    txn.abort().unwrap();

    let txn = engine.begin_txn().unwrap();
    engine
        .exec(Some(&txn), "CREATE TABLE temp (id SERIAL)")
        .unwrap();
    engine
        .exec(Some(&txn), "INSERT INTO temp VALUES (DEFAULT)")
        .unwrap();
    engine.drop_table(Some(&txn), "temp").unwrap();
    txn.commit().unwrap();
    assert!(engine.describe_table("temp").is_none());
}

#[test]
fn uncommitted_create_table_is_reclaimed_on_reopen() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let before = allocated_pages(&engine);
    engine.arm_ddl_probe(DdlProbeMark::ManifestFlushed, 0);
    let txn = engine.begin_txn().unwrap();
    let _ = engine.create_table(Some(&txn), "t", &id_column());
    assert!(engine.ddl_probe_fired_for_test(DdlProbeMark::ManifestFlushed));
    std::mem::forget(txn);
    crash(engine);

    let engine = open(tmp.path());
    assert!(engine.describe_table("t").is_none());
    assert_eq!(allocated_pages(&engine), before);
    assert_eq!(
        std::fs::read_dir(tmp.path().join("meta/ddl-in-progress"))
            .map(|entries| entries.count())
            .unwrap_or(0),
        0
    );
}

#[test]
fn committed_create_table_survives_crash_before_manifest_cleanup() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.arm_ddl_probe(DdlProbeMark::AfterCommit, 0);
    let txn = engine.begin_txn().unwrap();
    engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    txn.commit().unwrap();
    assert!(engine.ddl_probe_fired_for_test(DdlProbeMark::AfterCommit));
    crash(engine);

    let engine = open(tmp.path());
    assert!(engine.describe_table("t").is_some());
    assert_eq!(
        std::fs::read_dir(tmp.path().join("meta/ddl-in-progress"))
            .map(|entries| entries.count())
            .unwrap_or(0),
        0
    );
}

#[test]
fn uncommitted_drop_index_preserves_the_live_index_on_reopen() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    engine.create_index(None, "t", "id").unwrap();
    engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();
    let before = allocated_pages(&engine);
    let index_name = format!("{}_id_idx", engine.describe_table("t").unwrap().oid.0);
    let txn = engine.begin_txn().unwrap();
    engine.drop_index(Some(&txn), &index_name).unwrap();
    std::mem::forget(txn);
    crash(engine);

    let engine = open(tmp.path());
    assert_eq!(engine.indexes().len(), 1);
    assert_eq!(allocated_pages(&engine), before);
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM t WHERE id = 7").unwrap()),
        1
    );
}

#[test]
fn bulk_build_crash_reclaims_every_manifest_chunk() {
    let tmp = tempfile::TempDir::new().unwrap();
    let mut config = EngineConfig::new(tmp.path());
    config.ddl_manifest_chunk_pages = 2;
    let engine = Engine::open(tmp.path(), config).unwrap();
    engine.create_table(None, "t", &id_column()).unwrap();
    let values = (0..1_000)
        .map(|value| format!("({value})"))
        .collect::<Vec<_>>()
        .join(",");
    engine
        .exec(None, &format!("INSERT INTO t VALUES {values}"))
        .unwrap();
    let before = allocated_pages(&engine);
    engine.arm_ddl_probe(DdlProbeMark::BtreeChunkFlushed, 0);
    let txn = engine.begin_txn().unwrap();
    let _ = engine.create_index(Some(&txn), "t", "id");
    assert!(engine.ddl_probe_fired_for_test(DdlProbeMark::BtreeChunkFlushed));
    std::mem::forget(txn);
    crash(engine);

    let engine = open(tmp.path());
    assert!(engine.indexes().is_empty());
    assert_eq!(allocated_pages(&engine), before);
}

#[test]
fn committed_same_name_recreate_survives_crash_before_manifest_cleanup() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    engine.create_index(None, "t", "id").unwrap();
    engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();
    let index_name = format!("{}_id_idx", engine.describe_table("t").unwrap().oid.0);
    let txn = engine.begin_txn().unwrap();
    engine.drop_index(Some(&txn), &index_name).unwrap();
    let live_oid = engine.create_index(Some(&txn), "t", "id").unwrap();
    engine.arm_ddl_probe(DdlProbeMark::AfterCommit, 0);
    txn.commit().unwrap();
    crash(engine);

    let engine = open(tmp.path());
    assert_eq!(engine.indexes().len(), 1);
    assert_eq!(engine.indexes()[0].index_oid, live_oid);
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM t WHERE id = 7").unwrap()),
        1
    );
}

#[test]
fn uncommitted_hnsw_create_is_reclaimed_on_reopen() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let before = allocated_pages(&engine);
    let txn = engine.begin_txn().unwrap();
    engine
        .exec(
            Some(&txn),
            "CREATE TABLE vectors (id INT8, embedding VECTOR(2))",
        )
        .unwrap();
    engine
        .exec(
            Some(&txn),
            "CREATE INDEX ann ON vectors USING hnsw (embedding vector_l2_ops)",
        )
        .unwrap();
    std::mem::forget(txn);
    crash(engine);

    let engine = open(tmp.path());
    assert!(engine.describe_table("vectors").is_none());
    assert!(engine.indexes().is_empty());
    assert_eq!(allocated_pages(&engine), before);
}

#[test]
fn unreadable_manifest_uses_census_without_touching_live_relations() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "live", &id_column()).unwrap();
    engine.exec(None, "INSERT INTO live VALUES (7)").unwrap();
    let before = allocated_pages(&engine);
    let txn = engine.begin_txn().unwrap();
    engine
        .create_table(Some(&txn), "orphan", &id_column())
        .unwrap();
    std::mem::forget(txn);
    crash(engine);

    let directory = tmp.path().join("meta/ddl-in-progress");
    let manifest = std::fs::read_dir(&directory)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    std::fs::write(manifest, b"not a manifest").unwrap();

    let engine = open(tmp.path());
    assert!(engine.describe_table("orphan").is_none());
    assert_eq!(allocated_pages(&engine), before);
    assert_eq!(
        row_count(
            engine
                .exec(None, "SELECT * FROM live WHERE id = 7")
                .unwrap()
        ),
        1
    );
}

#[test]
fn sql_drop_and_conditional_ddl_work_in_both_transaction_modes() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE TABLE t (id INT8)").unwrap();
    engine.exec(None, "CREATE INDEX ON t (id)").unwrap();
    engine
        .exec(None, "CREATE INDEX IF NOT EXISTS ON t (id)")
        .unwrap();
    assert_eq!(engine.indexes().len(), 1);

    let index_name = format!("{}_id_idx", engine.describe_table("t").unwrap().oid.0);
    engine
        .exec(None, &format!("DROP INDEX IF EXISTS {index_name}"))
        .unwrap();
    engine
        .exec(None, &format!("DROP INDEX IF EXISTS {index_name}"))
        .unwrap();
    assert!(engine.indexes().is_empty());
    engine.exec(None, "CREATE INDEX ON t (id)").unwrap();

    let txn = engine.begin_txn().unwrap();
    engine.exec(Some(&txn), "DROP TABLE t").unwrap();
    assert!(matches!(
        engine.exec(Some(&txn), "DROP TABLE t"),
        Err(EngineError::TableNotFound(name)) if name == "t"
    ));
    engine.exec(Some(&txn), "DROP TABLE IF EXISTS t").unwrap();
    txn.abort().unwrap();
    assert!(engine.describe_table("t").is_some());

    engine.exec(None, "DROP TABLE IF EXISTS t").unwrap();
    engine.exec(None, "DROP TABLE IF EXISTS t").unwrap();
    assert!(engine.describe_table("t").is_none());
    assert!(matches!(
        engine.exec(None, "DROP TABLE t"),
        Err(EngineError::TableNotFound(name)) if name == "t"
    ));
}

#[test]
fn sql_create_index_if_not_exists_is_transaction_local() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let txn = engine.begin_txn().unwrap();
    engine.exec(Some(&txn), "CREATE TABLE t (id INT8)").unwrap();
    engine.exec(Some(&txn), "CREATE INDEX ON t (id)").unwrap();
    engine
        .exec(Some(&txn), "CREATE INDEX IF NOT EXISTS ON t (id)")
        .unwrap();
    txn.abort().unwrap();
    assert!(engine.indexes().is_empty());

    engine.exec(None, "CREATE TABLE t (id INT8)").unwrap();
    engine.exec(None, "CREATE INDEX ON t (id)").unwrap();
    engine
        .exec(None, "CREATE INDEX IF NOT EXISTS ON t (id)")
        .unwrap();
    assert_eq!(engine.indexes().len(), 1);
}

#[test]
fn create_index_uses_a_lock_after_snapshot_and_includes_own_writes() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    let txn = engine.begin_txn().unwrap();
    engine.exec(Some(&txn), "INSERT INTO t VALUES (1)").unwrap();
    engine.exec(None, "INSERT INTO t VALUES (2)").unwrap();
    engine.create_index(Some(&txn), "t", "id").unwrap();
    txn.commit().unwrap();

    assert!(engine
        .index_lookup("t", "id", &pg_engine::Datum::Int8(1))
        .unwrap()
        .is_some());
    assert!(engine
        .index_lookup("t", "id", &pg_engine::Datum::Int8(2))
        .unwrap()
        .is_some());
}

#[test]
fn minimal_hnsw_registration_commits_and_survives_reopen() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let txn = engine.begin_txn().unwrap();
    let (index_oid, meta_page) = engine
        .create_hnsw_index(
            Some(&txn),
            pg_am_hnsw::HnswParams::new(2, 4, 16, 16).unwrap(),
            2,
            pg_am_hnsw::Metric::L2,
            pg_am_hnsw::NeighborSelection::Heuristic,
            42,
        )
        .unwrap();
    txn.commit().unwrap();
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    assert_eq!(
        engine.hnsw_index_first_page(index_oid).unwrap(),
        Some(meta_page)
    );
}

#[test]
fn named_inverted_index_can_be_dropped_after_reopen() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE docs (content TEXT)")
        .unwrap();
    engine
        .exec(None, "CREATE INDEX inv ON docs USING inverted (content)")
        .unwrap();
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    assert_eq!(engine.indexes()[0].name, "inv");
    engine.exec(None, "DROP INDEX inv").unwrap();
    assert!(engine.indexes().is_empty());
}

#[test]
fn named_btree_index_can_be_created_and_dropped_after_reopen() {
    for explicit in [false, true] {
        let tmp = tempfile::TempDir::new().unwrap();
        let engine = open(tmp.path());
        engine.create_table(None, "t", &id_column()).unwrap();
        let mut txn = explicit.then(|| engine.begin_txn().unwrap());
        engine
            .exec(txn.as_ref(), "CREATE INDEX named_btree ON t (id)")
            .unwrap();
        if let Some(txn) = txn.take() {
            txn.commit().unwrap();
        }
        drop(txn);
        assert_eq!(engine.indexes().len(), 1, "explicit={explicit}");
        assert_eq!(engine.indexes()[0].name, "named_btree");
        engine.shutdown();
        drop(engine);

        let engine = open(tmp.path());
        assert_eq!(engine.indexes().len(), 1, "explicit={explicit}");
        assert_eq!(engine.indexes()[0].name, "named_btree");
        engine.exec(None, "DROP INDEX named_btree").unwrap();
        assert!(engine.indexes().is_empty(), "explicit={explicit}");
    }
}

#[test]
fn drop_and_recreate_inverted_index_uses_the_ddl_overlay() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE docs (content TEXT)")
        .unwrap();
    engine
        .exec(None, "CREATE INDEX inv ON docs USING inverted (content)")
        .unwrap();

    let txn = engine.begin_txn().unwrap();
    engine.exec(Some(&txn), "DROP INDEX inv").unwrap();
    engine
        .exec(
            Some(&txn),
            "CREATE INDEX inv ON docs USING inverted (content)",
        )
        .unwrap();
    txn.commit().unwrap();
    assert_eq!(engine.indexes().len(), 1);
    assert_eq!(engine.indexes()[0].name, "inv");
}

#[test]
fn duplicate_inverted_indexes_on_one_column_are_rejected() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let txn = engine.begin_txn().unwrap();
    engine
        .exec(Some(&txn), "CREATE TABLE docs (content TEXT)")
        .unwrap();
    engine
        .exec(
            Some(&txn),
            "CREATE INDEX inv1 ON docs USING inverted (content)",
        )
        .unwrap();
    assert!(matches!(
        engine.exec(
            Some(&txn),
            "CREATE INDEX inv2 ON docs USING inverted (content)"
        ),
        Err(EngineError::IndexExists(_))
    ));
    txn.abort().unwrap();
}

#[test]
fn atomic_temp_manifest_runs_the_orphan_census() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let before = allocated_pages(&engine);
    let txn = engine.begin_txn().unwrap();
    engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    std::mem::forget(txn);
    crash(engine);

    let directory = tmp.path().join("meta/ddl-in-progress");
    let manifest = std::fs::read_dir(&directory)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let temporary = manifest.with_extension("pg_rust_tmp");
    std::fs::rename(&manifest, &temporary).unwrap();

    let engine = open(tmp.path());
    assert!(engine.describe_table("t").is_none());
    assert_eq!(allocated_pages(&engine), before);
    assert!(!temporary.exists(), "temporary manifest was not cleaned up");
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    assert!(engine.describe_table("t").is_none());
    assert_eq!(allocated_pages(&engine), before);
}

#[test]
fn drop_never_reuses_stale_chain_pages_of_live_relations() {
    static OLD_ROOT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE TABLE old (id INT8)").unwrap();
    engine.exec(None, "CREATE TABLE filler (id INT8)").unwrap();
    engine.exec(None, "CREATE TABLE live (id INT8)").unwrap();
    let values = (0..2_000)
        .map(|id| format!("({id})"))
        .collect::<Vec<_>>()
        .join(",");
    engine
        .exec(None, &format!("INSERT INTO old VALUES {values}"))
        .unwrap();
    engine
        .exec(None, &format!("INSERT INTO live VALUES {values}"))
        .unwrap();

    OLD_ROOT.store(
        engine.describe_table("old").unwrap().first_page.0,
        std::sync::atomic::Ordering::SeqCst,
    );
    engine.set_after_ddl_release_hook_for_test(Some(|engine| {
        let values = (0..500)
            .map(|id| format!("({id})"))
            .collect::<Vec<_>>()
            .join(",");
        engine
            .exec(None, &format!("INSERT INTO live VALUES {values}"))
            .unwrap();
        let live_root = engine.describe_table("live").unwrap().first_page;
        let mut guard = engine
            .storage()
            .buffer_pool()
            .pin_mut(pg_storage::types::PageId(
                OLD_ROOT.load(std::sync::atomic::Ordering::SeqCst),
            ))
            .unwrap();
        let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
        pg_am_heap::SlottedPage::set_next_page(page, Some(live_root)).unwrap();
    }));
    engine.drop_table(None, "old").unwrap();
    engine.set_after_ddl_release_hook_for_test(None);
    let live_root = engine.describe_table("live").unwrap().first_page;
    assert!(
        !engine
            .storage()
            .page_allocator()
            .lock()
            .freelist()
            .contains(&live_root),
        "live root was incorrectly returned to the freelist"
    );
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM live").unwrap()),
        2_500
    );
}

fn create_table_with_toast(
    txn: &pg_engine::TxnHandle<'_>,
    engine: &pg_engine::Engine,
) -> pg_engine::Result<QueryResult> {
    engine.exec(Some(txn), "CREATE TABLE t (id INT8, payload TEXT)")
}

#[test]
fn heap_toast_manifest_and_catalog_stop_points_recover_exactly() {
    for (mark, allowed) in [
        (DdlProbeMark::HeapRootAllocated, 1),
        (DdlProbeMark::ToastRootAllocated, 2),
        (DdlProbeMark::ManifestFlushed, 0),
        (DdlProbeMark::CatalogRow("pg_class"), 0),
        (DdlProbeMark::CatalogRow("pg_attribute"), 0),
        (DdlProbeMark::CatalogRow("pg_rust_relpages"), 0),
    ] {
        let tmp = tempfile::TempDir::new().unwrap();
        let engine = open(tmp.path());
        let before = allocated_pages(&engine);
        engine.arm_ddl_probe(mark, 0);
        let txn = engine.begin_txn().unwrap();
        assert!(
            create_table_with_toast(&txn, &engine).is_err(),
            "stop {mark:?} did not interrupt CREATE TABLE"
        );
        assert!(engine.ddl_probe_fired_for_test(mark), "stop {mark:?}");
        std::mem::forget(txn);
        crash(engine);

        let engine = open(tmp.path());
        assert!(engine.describe_table("t").is_none(), "stop {mark:?}");
        assert_eq!(allocated_pages(&engine), before + allowed, "stop {mark:?}");
    }
}

#[test]
fn hnsw_stop_points_leak_only_unmanifested_pages() {
    for (mark, allowed) in [
        (DdlProbeMark::HnswDirAllocated, 1),
        (DdlProbeMark::HnswMetaAllocated, 2),
        (DdlProbeMark::HnswMapAllocated, 4),
    ] {
        let tmp = tempfile::TempDir::new().unwrap();
        let engine = open(tmp.path());
        let before = allocated_pages(&engine);
        engine.arm_ddl_probe(mark, 0);
        let txn = engine.begin_txn().unwrap();
        engine
            .exec(
                Some(&txn),
                "CREATE TABLE vectors (id INT8, embedding VECTOR(2))",
            )
            .unwrap();
        assert!(
            engine
                .exec(
                    Some(&txn),
                    "CREATE INDEX ann ON vectors USING hnsw (embedding vector_l2_ops)",
                )
                .is_err(),
            "stop {mark:?} did not interrupt CREATE INDEX"
        );
        assert!(engine.ddl_probe_fired_for_test(mark), "stop {mark:?}");
        std::mem::forget(txn);
        crash(engine);

        let engine = open(tmp.path());
        assert!(engine.describe_table("vectors").is_none(), "stop {mark:?}");
        assert!(engine.indexes().is_empty(), "stop {mark:?}");
        assert_eq!(allocated_pages(&engine), before + allowed, "stop {mark:?}");
    }
}

#[test]
fn btree_stop_points_recover_exactly() {
    for (mark, allowed) in [
        (DdlProbeMark::BtreeMetaAllocated, 1),
        (DdlProbeMark::BtreeChunkFlushed, 0),
        (DdlProbeMark::BtreeRootPublished, 0),
    ] {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut config = pg_engine::EngineConfig::new(tmp.path());
        config.ddl_manifest_chunk_pages = 2;
        let engine = pg_engine::Engine::open(tmp.path(), config).unwrap();
        engine.create_table(None, "t", &id_column()).unwrap();
        let values = (0..1_000)
            .map(|id| format!("({id})"))
            .collect::<Vec<_>>()
            .join(",");
        engine
            .exec(None, &format!("INSERT INTO t VALUES {values}"))
            .unwrap();
        let before = allocated_pages(&engine);
        engine.arm_ddl_probe(mark, 0);
        let txn = engine.begin_txn().unwrap();
        assert!(
            engine.create_index(Some(&txn), "t", "id").is_err(),
            "stop {mark:?} did not interrupt CREATE INDEX"
        );
        assert!(engine.ddl_probe_fired_for_test(mark), "stop {mark:?}");
        std::mem::forget(txn);
        crash(engine);

        let engine = open(tmp.path());
        assert!(engine.indexes().is_empty(), "stop {mark:?}");
        assert_eq!(allocated_pages(&engine), before + allowed, "stop {mark:?}");
    }
}

#[test]
fn before_commit_stop_recovers_uncommitted_ddl() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let before = allocated_pages(&engine);
    engine.arm_ddl_probe(DdlProbeMark::BeforeCommit, 0);
    let txn = engine.begin_txn().unwrap();
    engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    let _ = txn.commit();
    crash(engine);

    let engine = open(tmp.path());
    assert!(engine.describe_table("t").is_none());
    assert_eq!(allocated_pages(&engine), before);
}

#[test]
fn after_rollback_release_stop_keeps_manifest_for_reopen() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let before = allocated_pages(&engine);
    engine.arm_ddl_probe(DdlProbeMark::AfterRollbackRelease, 0);
    let txn = engine.begin_txn().unwrap();
    engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    let _ = txn.abort();
    assert!(!std::fs::read_dir(tmp.path().join("meta/ddl-in-progress"))
        .unwrap()
        .next()
        .is_none());
    crash(engine);

    let engine = open(tmp.path());
    assert!(engine.describe_table("t").is_none());
    assert_eq!(allocated_pages(&engine), before);
    assert_eq!(
        std::fs::read_dir(tmp.path().join("meta/ddl-in-progress"))
            .map(|entries| entries.count())
            .unwrap_or(0),
        0
    );
}

#[test]
fn after_drop_staged_stop_preserves_the_live_index() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    engine.create_index(None, "t", "id").unwrap();
    engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();
    let before = allocated_pages(&engine);
    let index_name = format!("{}_id_idx", engine.describe_table("t").unwrap().oid.0);
    engine.arm_ddl_probe(DdlProbeMark::AfterDropStaged, 0);
    let txn = engine.begin_txn().unwrap();
    assert!(engine.drop_index(Some(&txn), &index_name).is_err());
    assert!(engine.ddl_probe_fired_for_test(DdlProbeMark::AfterDropStaged));
    std::mem::forget(txn);
    crash(engine);

    let engine = open(tmp.path());
    assert_eq!(engine.indexes().len(), 1);
    assert_eq!(allocated_pages(&engine), before);
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM t WHERE id = 7").unwrap()),
        1
    );
}

#[test]
fn plain_dml_abort_does_not_compact_or_checkpoint_catalogs() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    let txn = engine.begin_txn().unwrap();
    engine.exec(Some(&txn), "INSERT INTO t VALUES (1)").unwrap();
    let before = engine.storage().buffer_pool().checkpoint_lsn();
    txn.abort().unwrap();
    assert_eq!(engine.storage().buffer_pool().checkpoint_lsn(), before);
    // No catalog rows to reclaim, so the compaction (its four catalog scans)
    // must not run at all.
    assert_eq!(engine.catalog_compaction_count_for_test(), 0);
}

#[test]
fn auto_create_index_publishes_only_after_commit() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    engine.set_before_auto_commit_hook_for_test(Some(|engine| {
        assert!(
            engine.indexes().is_empty(),
            "index was published before commit"
        );
    }));
    engine.create_index(None, "t", "id").unwrap();
    engine.set_before_auto_commit_hook_for_test(None);
    assert_eq!(engine.indexes().len(), 1);
}

#[test]
fn failed_drop_table_cannot_release_live_pages_on_commit() {
    for explicit in [false, true] {
        let tmp = tempfile::TempDir::new().unwrap();
        let engine = open(tmp.path());
        engine
            .exec(None, "CREATE TABLE t (id SERIAL, note TEXT)")
            .unwrap();
        engine
            .exec(None, "INSERT INTO t (note) VALUES ('first')")
            .unwrap();
        let before = allocated_pages(&engine);
        engine.arm_ddl_probe(DdlProbeMark::AfterDropStaged, 0);
        let mut txn = explicit.then(|| engine.begin_txn().unwrap());
        assert!(matches!(
            engine.drop_table(txn.as_ref(), "t"),
            Err(EngineError::Unsupported(message)) if message == "DDL crash probe"
        ));
        if let Some(txn) = txn.take() {
            txn.commit().unwrap();
        }
        drop(txn);

        assert!(engine.describe_table("t").is_some(), "explicit={explicit}");
        assert_eq!(allocated_pages(&engine), before, "explicit={explicit}");
        engine
            .exec(None, "INSERT INTO t (note) VALUES ('second')")
            .unwrap();
        assert_eq!(
            row_count(engine.exec(None, "SELECT * FROM t").unwrap()),
            2,
            "explicit={explicit}"
        );
        engine.shutdown();
        drop(engine);
        let engine = open(tmp.path());
        assert_eq!(
            row_count(engine.exec(None, "SELECT * FROM t").unwrap()),
            2,
            "explicit={explicit}"
        );
        assert_eq!(allocated_pages(&engine), before, "explicit={explicit}");
        engine
            .exec(None, "INSERT INTO t (note) VALUES ('third')")
            .unwrap();
        assert_eq!(
            row_count(engine.exec(None, "SELECT * FROM t").unwrap()),
            3,
            "explicit={explicit}"
        );
    }
}

#[test]
fn failed_drop_index_cannot_release_live_pages_on_commit() {
    for explicit in [false, true] {
        let tmp = tempfile::TempDir::new().unwrap();
        let engine = open(tmp.path());
        engine.create_table(None, "t", &id_column()).unwrap();
        engine.create_index(None, "t", "id").unwrap();
        engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();
        let index_name = format!("{}_id_idx", engine.describe_table("t").unwrap().oid.0);
        let before = allocated_pages(&engine);
        engine.arm_ddl_probe(DdlProbeMark::AfterDropStaged, 0);
        let mut txn = explicit.then(|| engine.begin_txn().unwrap());
        assert!(matches!(
            engine.drop_index(txn.as_ref(), &index_name),
            Err(EngineError::Unsupported(message)) if message == "DDL crash probe"
        ));
        if let Some(txn) = txn.take() {
            txn.commit().unwrap();
        }
        drop(txn);

        assert_eq!(engine.indexes().len(), 1, "explicit={explicit}");
        assert_eq!(allocated_pages(&engine), before, "explicit={explicit}");
        assert!(engine
            .index_lookup("t", "id", &pg_engine::Datum::Int8(7))
            .unwrap()
            .is_some());
        engine.shutdown();
        drop(engine);
        let engine = open(tmp.path());
        assert_eq!(engine.indexes().len(), 1, "explicit={explicit}");
        assert_eq!(allocated_pages(&engine), before, "explicit={explicit}");
        assert!(engine
            .index_lookup("t", "id", &pg_engine::Datum::Int8(7))
            .unwrap()
            .is_some());
    }
}

#[test]
fn drop_table_reclaims_an_index_created_in_the_same_transaction() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let before = allocated_pages(&engine);
    let txn = engine.begin_txn().unwrap();
    engine
        .exec(Some(&txn), "CREATE TABLE t (content TEXT)")
        .unwrap();
    engine.create_index(Some(&txn), "t", "content").unwrap();
    engine.drop_table(Some(&txn), "t").unwrap();
    txn.commit().unwrap();

    assert!(engine.describe_table("t").is_none());
    assert!(engine.indexes().is_empty());
    assert_eq!(allocated_pages(&engine), before);
    engine.shutdown();
    drop(engine);
    let engine = open(tmp.path());
    assert!(engine.describe_table("t").is_none());
    assert!(engine.indexes().is_empty());
    assert_eq!(allocated_pages(&engine), before);
}

#[test]
fn ddl_abort_releases_table_locks_before_catalog_compaction() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = std::sync::Arc::new(open(tmp.path()));
    engine.create_table(None, "t", &id_column()).unwrap();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (abort_tx, abort_rx) = std::sync::mpsc::channel();
    let (aborted_tx, aborted_rx) = std::sync::mpsc::channel();
    let rollback_engine = std::sync::Arc::clone(&engine);
    let rollback = std::thread::spawn(move || {
        let txn = rollback_engine.begin_txn().unwrap();
        rollback_engine
            .create_table(Some(&txn), "new_table", &id_column())
            .unwrap();
        rollback_engine.drop_table(Some(&txn), "t").unwrap();
        ready_tx.send(()).unwrap();
        abort_rx.recv().unwrap();
        txn.abort().unwrap();
        aborted_tx.send(()).unwrap();
    });
    ready_rx.recv().unwrap();

    let (dropped_tx, dropped_rx) = std::sync::mpsc::channel();
    let drop_engine = std::sync::Arc::clone(&engine);
    let dropping = std::thread::spawn(move || {
        drop_engine.drop_table(None, "t").unwrap();
        dropped_tx.send(()).unwrap();
    });
    assert!(matches!(
        dropped_rx.recv_timeout(std::time::Duration::from_millis(100)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));
    abort_tx.send(()).unwrap();
    aborted_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("rollback deadlocked before catalog compaction");
    dropped_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("concurrent DROP did not finish after lock release");
    rollback.join().unwrap();
    dropping.join().unwrap();
    assert!(engine.describe_table("new_table").is_none());
    assert!(engine.describe_table("t").is_none());
}

#[test]
fn ddl_abort_persists_oid_once_without_full_checkpoint() {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    static RUNS: AtomicUsize = AtomicUsize::new(0);
    static BURNED_OID: AtomicU64 = AtomicU64::new(0);

    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    RUNS.store(0, Ordering::SeqCst);
    engine.set_after_abort_oid_persist_hook_for_test(Some(|engine| {
        RUNS.fetch_add(1, Ordering::SeqCst);
        // The OID high-water mark is durable BEFORE any dead catalog row is
        // reclaimed: once the rows are gone the superblock is the only record
        // of the OIDs the aborted transaction burned, and a crash would let
        // startup issue them again.
        let superblock = pg_storage::superblock::Superblock::read(
            &pg_storage::superblock::Superblock::path(engine.storage().data_dir()),
        )
        .unwrap();
        let burned = BURNED_OID.load(Ordering::SeqCst);
        assert!(
            superblock.next_oid.0 > burned,
            "next_oid {:?} does not cover the aborted table {burned}",
            superblock.next_oid.0
        );
    }));
    let checkpoint_lsn = engine.storage().buffer_pool().checkpoint_lsn();
    let txn = engine.begin_txn().unwrap();
    let table_oid = engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    BURNED_OID.store(table_oid.0, Ordering::SeqCst);
    engine.create_index(Some(&txn), "t", "id").unwrap();
    txn.abort().unwrap();
    engine.set_after_abort_oid_persist_hook_for_test(None);

    assert_eq!(RUNS.load(Ordering::SeqCst), 1);
    assert_eq!(engine.catalog_compaction_count_for_test(), 1);
    assert_eq!(
        engine.storage().buffer_pool().checkpoint_lsn(),
        checkpoint_lsn
    );
    assert!(engine.describe_table("t").is_none());
    assert!(engine.indexes().is_empty());
}

/// The OID high-water mark must outlive the catalog rows that recorded the
/// aborted transaction's OIDs: make their removal durable (a later commit
/// flushes the WAL), crash without a checkpoint, and check that reopen does
/// not issue the burned OID again.
#[test]
fn aborted_oid_is_not_reissued_after_a_crash_without_checkpoint() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE TABLE base (id INT8)").unwrap();
    let txn = engine.begin_txn().unwrap();
    let burned = engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    txn.abort().unwrap();
    engine.exec(None, "INSERT INTO base VALUES (1)").unwrap();
    crash(engine);

    let engine = open(tmp.path());
    let fresh = engine.create_table(None, "fresh", &id_column()).unwrap();
    assert!(
        fresh.0 > burned.0,
        "reissued OID {fresh:?} of an aborted table"
    );
    assert!(engine.describe_table("t").is_none());
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM base").unwrap()),
        1
    );
}

#[test]
fn nested_sequence_flush_failure_returns_an_error_instead_of_panicking() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE t (id SERIAL, note TEXT)")
        .unwrap();
    let txn = engine.begin_txn().unwrap();
    pg_engine::sequence::test_hooks::set_fail_nextval_flush(true);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        engine.exec(Some(&txn), "INSERT INTO t (note) VALUES ('x')")
    }));
    pg_engine::sequence::test_hooks::set_fail_nextval_flush(false);

    assert!(result.is_ok(), "nested DDL failure panicked");
    assert!(result.unwrap().is_err());
    txn.abort().unwrap();
}

#[test]
fn failed_drop_table_allows_serial_multirow_insert_in_the_same_transaction() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE t (id SERIAL, note TEXT)")
        .unwrap();
    engine
        .exec(None, "INSERT INTO t (note) VALUES ('before')")
        .unwrap();
    let txn = engine.begin_txn().unwrap();
    engine.arm_ddl_probe(DdlProbeMark::AfterDropStaged, 0);
    assert!(engine.drop_table(Some(&txn), "t").is_err());

    engine
        .exec(
            Some(&txn),
            "INSERT INTO t (note) VALUES ('first'), ('second')",
        )
        .unwrap();
    txn.commit().unwrap();
    let result = engine.exec(None, "SELECT * FROM t").unwrap();
    assert_eq!(row_count(result), 3);
}

#[test]
fn drop_table_reclaims_hnsw_growth_allocated_in_the_same_transaction() {
    for _ in 0..2 {
        let tmp = tempfile::TempDir::new().unwrap();
        let engine = open(tmp.path());
        let before = allocated_pages(&engine);
        let txn = engine.begin_txn().unwrap();
        engine
            .exec(
                Some(&txn),
                "CREATE TABLE vectors (id INT8, embedding VECTOR(2))",
            )
            .unwrap();
        engine
            .exec(
                Some(&txn),
                "CREATE INDEX ann ON vectors USING hnsw (embedding vector_l2_ops)",
            )
            .unwrap();
        let values = (0..400)
            .map(|id| format!("({id}, [{id}, 0])"))
            .collect::<Vec<_>>()
            .join(",");
        engine
            .exec(Some(&txn), &format!("INSERT INTO vectors VALUES {values}"))
            .unwrap();
        engine.drop_table(Some(&txn), "vectors").unwrap();
        txn.commit().unwrap();

        assert!(engine.describe_table("vectors").is_none());
        assert!(engine.indexes().is_empty());
        let leaked = {
            let allocator = engine.storage().page_allocator();
            let allocator = allocator.lock();
            let free = allocator.freelist();
            (0..allocator.next_page_id().0)
                .map(pg_storage::types::PageId)
                .filter(|page| !free.contains(page))
                .collect::<Vec<_>>()
        };
        assert_eq!(allocated_pages(&engine), before, "leaked={leaked:?}");
        engine.shutdown();
        drop(engine);
        let engine = open(tmp.path());
        assert_eq!(allocated_pages(&engine), before);
    }
}

#[test]
fn failed_drop_restores_only_the_serial_sequences_already_processed() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE t (a SERIAL, b SERIAL)")
        .unwrap();
    engine
        .exec(None, "INSERT INTO t VALUES (DEFAULT, DEFAULT)")
        .unwrap();
    let txn = engine.begin_txn().unwrap();
    engine.arm_ddl_probe(DdlProbeMark::SerialSequenceDropped, 1);
    assert!(engine.drop_table(Some(&txn), "t").is_err());

    engine
        .exec(
            Some(&txn),
            "INSERT INTO t VALUES (DEFAULT, DEFAULT), (DEFAULT, DEFAULT)",
        )
        .unwrap();
    txn.commit().unwrap();
    assert_eq!(row_count(engine.exec(None, "SELECT * FROM t").unwrap()), 3);
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    engine
        .exec(None, "INSERT INTO t VALUES (DEFAULT, DEFAULT)")
        .unwrap();
    assert_eq!(row_count(engine.exec(None, "SELECT * FROM t").unwrap()), 4);
}

#[test]
fn failed_drop_compensation_forces_abort_instead_of_losing_the_index() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();
    engine.arm_ddl_probe(DdlProbeMark::CatalogRow("pg_index"), 1);
    engine.create_index(None, "t", "id").unwrap();
    let index = engine.indexes()[0].clone();
    {
        let mut guard = engine
            .storage()
            .buffer_pool()
            .pin_mut(index.meta_page)
            .unwrap();
        guard.page_mut().fill(0);
    }

    let txn = engine.begin_txn().unwrap();
    assert!(engine.drop_index(Some(&txn), &index.name).is_err());
    assert!(txn.commit().is_err());
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    assert_eq!(engine.indexes().len(), 1);
    assert!(engine
        .index_lookup("t", "id", &pg_engine::Datum::Int8(7))
        .unwrap()
        .is_some());
}

#[test]
fn failed_drop_restores_a_serial_sequence_processed_only_partially() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE t (a SERIAL, b SERIAL)")
        .unwrap();
    engine
        .exec(None, "INSERT INTO t VALUES (DEFAULT, DEFAULT)")
        .unwrap();
    let txn = engine.begin_txn().unwrap();
    engine.arm_ddl_probe(DdlProbeMark::SerialSequenceClassDropped, 0);
    assert!(engine.drop_table(Some(&txn), "t").is_err());

    engine
        .exec(
            Some(&txn),
            "INSERT INTO t VALUES (DEFAULT, DEFAULT), (DEFAULT, DEFAULT)",
        )
        .unwrap();
    txn.commit().unwrap();
    assert_eq!(row_count(engine.exec(None, "SELECT * FROM t").unwrap()), 3);
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    engine
        .exec(None, "INSERT INTO t VALUES (DEFAULT, DEFAULT)")
        .unwrap();
    assert_eq!(row_count(engine.exec(None, "SELECT * FROM t").unwrap()), 4);
}

#[test]
fn drop_table_reclaims_toast_and_inverted_index_in_the_same_transaction() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let before = allocated_pages(&engine);
    let txn = engine.begin_txn().unwrap();
    engine
        .exec(Some(&txn), "CREATE TABLE docs (content TEXT)")
        .unwrap();
    engine
        .exec(
            Some(&txn),
            "CREATE INDEX inv ON docs USING inverted (content)",
        )
        .unwrap();
    let payload = "x".repeat(5_000);
    engine
        .exec(
            Some(&txn),
            &format!("INSERT INTO docs VALUES ('{payload}')"),
        )
        .unwrap();
    engine.drop_table(Some(&txn), "docs").unwrap();
    txn.commit().unwrap();

    assert!(engine.describe_table("docs").is_none());
    assert!(engine.indexes().is_empty());
    assert_eq!(allocated_pages(&engine), before);
    engine.shutdown();
    drop(engine);
    let engine = open(tmp.path());
    assert!(engine.describe_table("docs").is_none());
    assert!(engine.indexes().is_empty());
    assert_eq!(allocated_pages(&engine), before);
}

#[test]
fn failed_drop_of_transaction_created_btree_preserves_manifest_and_keys() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let txn = engine.begin_txn().unwrap();
    let table_oid = engine.create_table(Some(&txn), "t", &id_column()).unwrap();
    engine.create_index(Some(&txn), "t", "id").unwrap();
    let values = (0..600)
        .map(|id| format!("({id})"))
        .collect::<Vec<_>>()
        .join(",");
    engine
        .exec(Some(&txn), &format!("INSERT INTO t VALUES {values}"))
        .unwrap();
    let before = allocated_pages(&engine);
    let index_name = format!("{}_id_idx", table_oid.0);
    engine.arm_ddl_probe(DdlProbeMark::AfterDropStaged, 0);
    assert!(engine.drop_index(Some(&txn), &index_name).is_err());
    txn.commit().unwrap();

    assert_eq!(allocated_pages(&engine), before);
    assert_eq!(engine.indexes().len(), 1);
    engine.exec(None, "CREATE TABLE other (id INT8)").unwrap();
    let values = (0..100)
        .map(|id| format!("({id})"))
        .collect::<Vec<_>>()
        .join(",");
    engine
        .exec(None, &format!("INSERT INTO other VALUES {values}"))
        .unwrap();
    for id in 0..600 {
        assert!(
            engine
                .index_lookup("t", "id", &pg_engine::Datum::Int8(id))
                .unwrap()
                .is_some(),
            "key {id} is missing"
        );
    }
    engine.shutdown();
    drop(engine);
    let engine = open(tmp.path());
    assert_eq!(engine.indexes().len(), 1);
    for id in 0..600 {
        assert!(engine
            .index_lookup("t", "id", &pg_engine::Datum::Int8(id))
            .unwrap()
            .is_some());
    }
}

#[test]
fn failed_drop_of_committed_hnsw_preserves_manifest_and_index() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE vectors (id INT8, embedding VECTOR(2))")
        .unwrap();
    engine
        .exec(
            None,
            "CREATE INDEX ann ON vectors USING hnsw (embedding vector_l2_ops)",
        )
        .unwrap();
    let values = (0..40)
        .map(|id| format!("({id}, [{id}, 0])"))
        .collect::<Vec<_>>()
        .join(",");
    engine
        .exec(None, &format!("INSERT INTO vectors VALUES {values}"))
        .unwrap();
    let before = allocated_pages(&engine);

    let txn = engine.begin_txn().unwrap();
    engine.arm_ddl_probe(DdlProbeMark::AfterDropStaged, 0);
    assert!(engine.drop_index(Some(&txn), "ann").is_err());
    txn.commit().unwrap();
    assert_eq!(allocated_pages(&engine), before);
    assert_eq!(engine.indexes().len(), 1);
    assert_eq!(
        row_count(
            engine
                .exec(
                    None,
                    "SELECT * FROM vectors ORDER BY embedding <-> '[0,0]' ASC LIMIT 1",
                )
                .unwrap()
        ),
        1
    );
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    assert_eq!(engine.indexes().len(), 1);
    assert_eq!(allocated_pages(&engine), before);
    assert_eq!(
        row_count(
            engine
                .exec(
                    None,
                    "SELECT * FROM vectors ORDER BY embedding <-> '[0,0]' ASC LIMIT 1",
                )
                .unwrap()
        ),
        1
    );
}

/// A CREATE TABLE that fails after writing its catalog rows leaves those rows
/// in the transaction, and the statement's error path releases the table's
/// pages. Committing it would make the rows durable while their pages are
/// free: after a reopen the table would come back on a page that now belongs
/// to someone else. Commit must be refused, and the rollback must leave
/// nothing behind.
#[test]
fn failed_create_table_in_explicit_txn_cannot_commit() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let before = allocated_pages(&engine);
    let txn = engine.begin_txn().unwrap();
    engine.arm_ddl_probe(DdlProbeMark::CatalogRow("pg_rust_relpages"), 0);
    assert!(engine
        .exec(Some(&txn), "CREATE TABLE t (id INT8, note TEXT)")
        .is_err());
    let error = txn.commit().unwrap_err().to_string();
    assert!(error.contains("the transaction must be aborted"), "{error}");

    assert!(engine.describe_table("t").is_none());
    assert_eq!(allocated_pages(&engine), before);
    // Hand the freed pages to a real table, then reopen.
    engine
        .exec(None, "CREATE TABLE junk (id INT8, note TEXT)")
        .unwrap();
    engine
        .exec(None, "INSERT INTO junk VALUES (1, 'a'), (2, 'b')")
        .unwrap();
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    assert!(engine.describe_table("t").is_none());
    assert_eq!(
        row_count(engine.exec(None, "SELECT * FROM junk").unwrap()),
        2
    );
}

/// The same for a CREATE INDEX that fails after its last catalog row.
#[test]
fn failed_create_index_in_explicit_txn_cannot_commit() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE TABLE t (id INT8)").unwrap();
    engine
        .exec(None, "INSERT INTO t VALUES (1), (2), (3)")
        .unwrap();
    let before = allocated_pages(&engine);
    let txn = engine.begin_txn().unwrap();
    engine.arm_ddl_probe(DdlProbeMark::CatalogRow("pg_rust_relpages"), 0);
    assert!(engine.create_index(Some(&txn), "t", "id").is_err());
    assert!(txn.commit().is_err());

    assert!(engine.indexes().is_empty());
    assert_eq!(allocated_pages(&engine), before);
    engine.exec(None, "INSERT INTO t VALUES (4)").unwrap();
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    // A resurrected index would be missing the row inserted while it did not
    // exist; there must be no index at all.
    assert!(engine.indexes().is_empty());
    assert_eq!(row_count(engine.exec(None, "SELECT * FROM t").unwrap()), 4);
}

/// A multi-row INSERT that fails on a later row has already written its
/// earlier rows. Nothing undoes them, so the transaction cannot commit.
#[test]
fn failed_multirow_insert_in_explicit_txn_cannot_commit() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE v (id INT8, embedding VECTOR(2))")
        .unwrap();
    let txn = engine.begin_txn().unwrap();
    assert!(engine
        .exec(
            Some(&txn),
            "INSERT INTO v VALUES (1, [1, 0]), (2, [1, 0, 0]), (3, [0, 1])"
        )
        .is_err());
    let error = txn.commit().unwrap_err().to_string();
    assert!(error.contains("the transaction must be aborted"), "{error}");
    assert_eq!(row_count(engine.exec(None, "SELECT * FROM v").unwrap()), 0);
}

/// Failures that wrote nothing — a duplicate name, a missing table in a
/// SELECT — leave the transaction usable; only a statement that failed after
/// it started writing makes commit refuse.
#[test]
fn failures_before_any_write_keep_the_transaction_committable() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE TABLE t (id INT8)").unwrap();
    let txn = engine.begin_txn().unwrap();
    assert!(matches!(
        engine.create_table(Some(&txn), "t", &id_column()),
        Err(EngineError::TableExists(name)) if name == "t"
    ));
    assert!(engine.exec(Some(&txn), "SELECT * FROM missing").is_err());
    engine.exec(Some(&txn), "INSERT INTO t VALUES (1)").unwrap();
    txn.commit().unwrap();
    assert_eq!(row_count(engine.exec(None, "SELECT * FROM t").unwrap()), 1);
}

/// After a compensated failed DROP the transaction still commits: the failed
/// statement did not poison it.
#[test]
fn compensated_failed_drop_keeps_the_transaction_committable() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_table(None, "t", &id_column()).unwrap();
    let txn = engine.begin_txn().unwrap();
    engine.arm_ddl_probe(DdlProbeMark::AfterDropStaged, 0);
    assert!(engine.drop_table(Some(&txn), "t").is_err());
    engine.exec(Some(&txn), "INSERT INTO t VALUES (1)").unwrap();
    txn.commit().unwrap();
    assert_eq!(row_count(engine.exec(None, "SELECT * FROM t").unwrap()), 1);
}
