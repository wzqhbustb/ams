//! Stage 0 target-behavior probes. Each test is ignored until its Stage lands.

mod common;

use common::{
    allocated_pages, assert_plan, assert_schema, exec_script, exec_script_auto, open,
    try_exec_script,
};
use pg_engine::engine::phase_e::DdlProbeMark;
use pg_engine::{ColumnDef, ColumnType, Datum, DefaultValue, EngineError};

// Stage 2a: rollback hides the table and reclaims its pages.
#[test]
fn transactional_create_table_can_roll_back() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let before = allocated_pages(&engine);
    let txn = engine.begin_txn().unwrap();
    engine
        .create_table(
            Some(&txn),
            "t",
            &[ColumnDef {
                name: "id".to_string(),
                col_type: ColumnType::Int8,
                ..Default::default()
            }],
        )
        .unwrap();
    txn.abort().unwrap();
    assert!(engine.describe_table("t").is_none());
    assert_eq!(allocated_pages(&engine), before);
}

// Stage 2: the full current schema commits as one transaction.
#[test]
fn ams_current_schema_runs_as_one_transaction() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let txn = engine.begin_txn().unwrap();
    exec_script(&engine, &txn, include_str!("fixtures/eam/ams_current.sql"));
    txn.commit().unwrap();
    engine.shutdown();
    drop(engine);
    let engine = open(tmp.path());
    assert_schema(&engine, include_str!("fixtures/eam/ams_current.sql"), 56);
}

// Baseline failure: the first NOT NULL clause is rejected by the parser.
#[test]
#[ignore = "Phase E Stage 13: the complete schema runs in one transaction"]
fn ams_complete_schema_runs_as_one_transaction() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let txn = engine.begin_txn().unwrap();
    exec_script(&engine, &txn, include_str!("fixtures/eam/ams_complete.sql"));
    txn.commit().unwrap();
    engine.shutdown();
    drop(engine);
    let engine = open(tmp.path());
    assert_schema(&engine, include_str!("fixtures/eam/ams_complete.sql"), 58);
}

// Baseline failure: TIMESTAMPTZ is not an indexable M2b key type.
#[test]
#[ignore = "Phase E Stage 6: TIMESTAMPTZ is an indexable key type"]
fn timestamptz_is_indexable() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .create_table(
            None,
            "events",
            &[ColumnDef {
                name: "at".to_string(),
                col_type: ColumnType::Timestamptz,
                ..Default::default()
            }],
        )
        .unwrap();
    engine.create_index(None, "events", "at").unwrap();
}

fn prepare_fulltext_table(dir: &std::path::Path) -> pg_engine::Engine {
    let engine = open(dir);
    engine
        .exec(
            None,
            "CREATE TABLE docs (id INT8, content TEXT, scope TEXT)",
        )
        .unwrap();
    engine
        .exec(None, "CREATE INDEX ON docs USING inverted (content)")
        .unwrap();
    engine
        .exec(
            None,
            "INSERT INTO docs (id, content, scope) VALUES (1, 'rust', 'a')",
        )
        .unwrap();
    engine
}

// Baseline failure: the planner returns SeqScan (reason=ExtraWhere).
#[test]
#[ignore = "Phase E Stage 8: full-text with a residual predicate uses the index"]
fn fulltext_with_extra_predicate_uses_inverted_index() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = prepare_fulltext_table(tmp.path());
    let txn = engine.begin_txn().unwrap();
    assert_plan(
        &engine,
        &txn,
        "SELECT id FROM docs WHERE content @@ 'rust' AND scope = 'a'",
        &["InvertedScan"],
        &["ExtraWhere", "SeqScan"],
    );
}

// Baseline failure: the read transaction returns SeqScan (reason=SnapshotFallback).
#[test]
#[ignore = "Phase E Stage 7b: another commit does not force a full-text SeqScan"]
fn fulltext_read_transaction_keeps_inverted_scan_after_another_commit() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = prepare_fulltext_table(tmp.path());
    let reader = engine.begin_txn().unwrap();
    engine
        .exec(
            None,
            "INSERT INTO docs (id, content, scope) VALUES (2, 'other', 'b')",
        )
        .unwrap();
    assert_plan(
        &engine,
        &reader,
        "SELECT id FROM docs WHERE content @@ 'rust'",
        &["InvertedScan"],
        &["SnapshotFallback", "SeqScan"],
    );
}

// Baseline failure: count(*) is not accepted by the parser.
#[test]
#[ignore = "Phase E Stage 8: count(*) and a parameter LIMIT parse"]
fn count_star_and_limit_parameter_parse() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = prepare_fulltext_table(tmp.path());
    engine
        .exec_with_params(
            None,
            "SELECT count(*) FROM docs LIMIT $1",
            &[Some(Datum::Int8(2))],
        )
        .unwrap();
}

// Baseline failure: PRIMARY KEY (and later ON CONFLICT) is not implemented.
#[test]
#[ignore = "Phase E Stage 12b/13: PRIMARY KEY enables ON CONFLICT and RETURNING"]
fn on_conflict_and_returning_parse() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(
            None,
            "CREATE TABLE conflicts (id INT8 PRIMARY KEY, content TEXT, scope TEXT)",
        )
        .unwrap();
    engine
        .exec(
            None,
            "INSERT INTO conflicts (id, content, scope) VALUES (1, 'old', 'a')",
        )
        .unwrap();
    engine
        .exec(
            None,
            "INSERT INTO conflicts (id, content, scope) VALUES (1, 'new', 'a') ON CONFLICT (id) DO UPDATE SET content = 'new' RETURNING id",
        )
        .unwrap();
}

// Stage 2: one failed statement rolls back the whole schema and its pages.
#[test]
fn ams_current_schema_rolls_back_after_a_statement_failure() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let before = allocated_pages(&engine);
    let txn = engine.begin_txn().unwrap();
    engine
        .create_table(
            Some(&txn),
            "probe_anchor",
            &[ColumnDef {
                name: "id".to_string(),
                col_type: ColumnType::Int8,
                ..Default::default()
            }],
        )
        .unwrap();
    let script = format!(
        "{}\nTHIS IS NOT SQL",
        include_str!("fixtures/eam/ams_current.sql")
    );
    let result = try_exec_script(&engine, &txn, &script);
    assert!(result.is_err(), "the final statement must fail: {result:?}");
    txn.abort().unwrap();
    assert!(engine.describe_table("probe_anchor").is_none());
    assert!(engine.describe_table("sessions").is_none());
    assert!(engine.describe_table("exchanges").is_none());
    assert_eq!(allocated_pages(&engine), before);
}

#[test]
fn ddl_probe_fires_in_integration_tests() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.arm_ddl_probe(DdlProbeMark::BeforeCommit, 0);
    assert!(engine.ddl_probe_hit_for_test(DdlProbeMark::BeforeCommit));
    assert!(!engine.ddl_probe_hit_for_test(DdlProbeMark::BeforeCommit));
}

// Baseline failure: HNSW indexes are currently accepted only on empty tables.
#[test]
#[ignore = "Phase E Stage 4: HNSW backfill accepts a populated table"]
fn hnsw_backfill_accepts_a_populated_table() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE vectors (id INT8, embedding VECTOR(2))")
        .unwrap();
    engine
        .insert(
            "vectors",
            &[Some(Datum::Int8(1)), Some(Datum::Vector(vec![1.0, 0.0]))],
        )
        .unwrap();
    engine
        .create_hnsw_index_on(
            None,
            "vectors",
            "embedding",
            pg_am_hnsw::HnswParams::new(2, 4, 16, 16).unwrap(),
            2,
            pg_am_hnsw::Metric::L2,
            pg_am_hnsw::NeighborSelection::Heuristic,
            42,
        )
        .unwrap();
}

// Baseline failure: BOOLEAN and BIGSERIAL are rejected by the type parser.
#[test]
#[ignore = "Phase E Stage 6: BOOLEAN and BIGSERIAL column types"]
fn boolean_and_bigserial_column_types_parse() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE typed (flag BOOLEAN, id BIGSERIAL)")
        .unwrap();
}

// Baseline failure: column DEFAULT is rejected by the parser.
#[test]
#[ignore = "Phase E Stage 6: a constant column DEFAULT is stored and applied"]
fn constant_column_default_is_applied() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(
            None,
            "CREATE TABLE defaults (id INT8, state TEXT DEFAULT 'pending')",
        )
        .unwrap();
    engine
        .exec(None, "INSERT INTO defaults (id) VALUES (1)")
        .unwrap();
    let result = engine.exec(None, "SELECT state FROM defaults").unwrap();
    let pg_engine::QueryResult::Rows { rows, .. } = result else {
        panic!("expected rows")
    };
    assert_eq!(rows[0][0], Some(Datum::Text("pending".to_string())));
}

// Baseline failure: a SELECT list containing only a literal is rejected.
#[test]
#[ignore = "Phase E Stage 8: SELECT with only a literal"]
fn select_literal_parses() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "SELECT 'literal'").unwrap();
}

// Baseline failure: IN and bm25_score ORDER BY are not implemented.
#[test]
#[ignore = "Phase E Stage 8: IN and bm25_score ORDER BY"]
fn in_and_bm25_score_order_by_parse() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = prepare_fulltext_table(tmp.path());
    engine
        .exec(
            None,
            "SELECT id FROM docs WHERE id IN (1, 2) ORDER BY bm25_score(content, 'rust') DESC, id",
        )
        .unwrap();
}

// Baseline failure: TIMESTAMPTZ does not accept ISO-8601 text binding.
#[test]
#[ignore = "Phase E Stage 6: TIMESTAMPTZ accepts an ISO-8601 string bind"]
fn timestamptz_accepts_iso_string_binding() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .create_table(
            None,
            "events",
            &[ColumnDef {
                name: "at".to_string(),
                col_type: ColumnType::Timestamptz,
                ..Default::default()
            }],
        )
        .unwrap();
    engine
        .exec_with_params(
            None,
            "SELECT at FROM events WHERE at = $1",
            &[Some(Datum::Text("2026-12-16T01:02:03.123456Z".to_string()))],
        )
        .unwrap();
}

// Baseline failure: own writes currently return SnapshotFallback, not OwnInvertedWrites.
#[test]
#[ignore = "Phase E Stage 7b: own writes force OwnInvertedWrites"]
fn fulltext_after_own_writes_uses_named_fallback() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = prepare_fulltext_table(tmp.path());
    let txn = engine.begin_txn().unwrap();
    engine
        .exec(
            Some(&txn),
            "INSERT INTO docs (id, content, scope) VALUES (2, 'writer', 'a')",
        )
        .unwrap();
    assert_plan(
        &engine,
        &txn,
        "SELECT id FROM docs WHERE content @@ 'rust'",
        &["SeqScan", "OwnInvertedWrites"],
        &["InvertedScan"],
    );
}

fn assert_stage(error: &EngineError, stage: &str) {
    let expected = format!("Phase E Stage {stage}");
    assert!(
        matches!(error, EngineError::Unsupported(message) if message == &expected),
        "unexpected error: {error:?}"
    );
}

#[test]
fn relational_ddl_entry_points_support_an_explicit_transaction() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let txn = engine.begin_txn().unwrap();
    let column = ColumnDef {
        name: "id".to_string(),
        col_type: ColumnType::Int8,
        ..Default::default()
    };
    engine
        .create_table(Some(&txn), "t", std::slice::from_ref(&column))
        .unwrap();
    engine.create_index(Some(&txn), "t", "id").unwrap();
    engine.create_sequence(Some(&txn), "s").unwrap();
    engine.drop_table(Some(&txn), "t").unwrap();
    txn.abort().unwrap();
    assert!(engine.describe_table("t").is_none());
}

#[test]
fn minimal_hnsw_registration_rolls_back_and_releases_pages() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let before = allocated_pages(&engine);
    let txn = engine.begin_txn().unwrap();
    engine
        .create_hnsw_index(
            Some(&txn),
            pg_am_hnsw::HnswParams::new(2, 4, 16, 16).unwrap(),
            2,
            pg_am_hnsw::Metric::L2,
            pg_am_hnsw::NeighborSelection::Heuristic,
            42,
        )
        .unwrap();
    txn.abort().unwrap();
    assert_eq!(allocated_pages(&engine), before);
}

#[test]
fn create_table_rejects_not_null() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let error = engine
        .create_table(
            None,
            "t",
            &[ColumnDef {
                name: "id".to_string(),
                col_type: ColumnType::Int8,
                not_null: true,
                ..Default::default()
            }],
        )
        .unwrap_err();
    assert_stage(&error, "12a");
}

#[test]
fn create_table_rejects_a_constant_default() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let error = engine
        .create_table(
            None,
            "t",
            &[ColumnDef {
                name: "id".to_string(),
                col_type: ColumnType::Int8,
                default: Some(DefaultValue::Const(Datum::Int8(0))),
                ..Default::default()
            }],
        )
        .unwrap_err();
    assert_stage(&error, "6");
}

#[test]
#[ignore = "manual Stage 2 timing gate: single transaction versus 78 auto-commits"]
fn ams_current_transaction_time_is_within_1_2x_auto_commit() {
    let auto_tmp = tempfile::TempDir::new().unwrap();
    let auto_engine = open(auto_tmp.path());
    let auto_started = std::time::Instant::now();
    exec_script_auto(&auto_engine, include_str!("fixtures/eam/ams_current.sql"));
    let auto_elapsed = auto_started.elapsed();
    auto_engine.shutdown();
    drop(auto_engine);

    let txn_tmp = tempfile::TempDir::new().unwrap();
    let txn_engine = open(txn_tmp.path());
    let txn_started = std::time::Instant::now();
    let txn = txn_engine.begin_txn().unwrap();
    exec_script(
        &txn_engine,
        &txn,
        include_str!("fixtures/eam/ams_current.sql"),
    );
    txn.commit().unwrap();
    let txn_elapsed = txn_started.elapsed();
    eprintln!("ams_current: auto-commit={auto_elapsed:?}, one-transaction={txn_elapsed:?}");
    assert!(
        txn_elapsed <= auto_elapsed.mul_f64(1.2),
        "single transaction {txn_elapsed:?} exceeds 1.2x auto-commit {auto_elapsed:?}"
    );
}
