//! Shared helpers for Phase E integration tests.
#![allow(dead_code)] // Stage files use different subsets of these helpers.

use pg_engine::engine::phase_e::DdlProbeMark;
use pg_engine::{Datum, Engine, EngineConfig, QueryResult, TxnHandle};

/// Open an engine with the repository's standard test configuration.
pub fn open(dir: &std::path::Path) -> Engine {
    Engine::open(dir, EngineConfig::new(dir)).expect("open test engine")
}

/// Number of allocated pages that are not currently on the freelist.
/// Phase E deliberately uses `next_page_id - freelist.len()`, not the raw
/// `next_page_id` returned by the older `m3_vacuum_e2e` helper.
pub fn allocated_pages(engine: &Engine) -> u64 {
    let allocator = engine.storage().page_allocator();
    let allocator = allocator.lock();
    allocator
        .next_page_id()
        .0
        .saturating_sub(allocator.freelist().len() as u64)
}

/// Assert that every fixture table and the expected number of indexes are
/// visible after reopening the database.
pub fn assert_schema(engine: &Engine, sql: &str, expected_indexes: usize) {
    let table_names = sql
        .lines()
        .filter_map(|line| line.strip_prefix("CREATE TABLE "))
        .filter_map(|rest| rest.split('(').next())
        .map(str::trim)
        .collect::<Vec<_>>();
    assert_eq!(table_names.len(), 22, "fixture table count changed");
    for table in table_names {
        assert!(
            engine.describe_table(table).is_some(),
            "table {table} is missing after reopen"
        );
    }
    assert_eq!(
        engine.indexes().len(),
        expected_indexes,
        "index count after reopen differs"
    );
}

/// Produce EXPLAIN output as text without executing the inner plan.
pub fn explain(engine: &Engine, txn: &TxnHandle<'_>, sql: &str) -> String {
    let result = engine
        .exec(Some(txn), &format!("EXPLAIN {sql}"))
        .expect("EXPLAIN must execute");
    let QueryResult::Rows { rows, .. } = result else {
        panic!("EXPLAIN returned a non-row result: {result:?}");
    };
    rows.into_iter()
        .map(|row| {
            assert_eq!(row.len(), 1, "EXPLAIN must return one text column");
            match &row[0] {
                Some(Datum::Text(plan)) => plan.clone(),
                other => panic!("EXPLAIN returned a non-text value: {other:?}"),
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Assert that a plan contains every required fragment and no forbidden one.
pub fn assert_plan(
    engine: &Engine,
    txn: &TxnHandle<'_>,
    sql: &str,
    required: &[&str],
    forbidden: &[&str],
) {
    let plan = explain(engine, txn, sql);
    for fragment in required {
        assert!(
            plan.contains(fragment),
            "plan must contain {fragment:?}: {plan}"
        );
    }
    for fragment in forbidden {
        assert!(
            !plan.contains(fragment),
            "plan must not contain {fragment:?}: {plan}"
        );
    }
}

/// Execute every statement in a SQL script on one explicit transaction.
///
/// The pinned EAM fixtures contain no semicolons inside strings or comments,
/// so splitting on `;` is sufficient for them.
pub fn try_exec_script(engine: &Engine, txn: &TxnHandle<'_>, sql: &str) -> pg_engine::Result<()> {
    for statement in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        engine.exec(Some(txn), statement)?;
    }
    Ok(())
}

/// [`try_exec_script`] with a descriptive panic on the first failure.
pub fn exec_script(engine: &Engine, txn: &TxnHandle<'_>, sql: &str) {
    try_exec_script(engine, txn, sql).expect("SQL script must execute")
}

/// Execute every statement in a SQL script in auto-commit mode.
pub fn exec_script_auto(engine: &Engine, sql: &str) {
    for statement in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        engine
            .exec(None, statement)
            .expect("auto-commit SQL statement must execute");
    }
}

/// Simulate kill -9: no checkpoint, cleanup, or destructor runs.
pub fn crash(engine: Engine) {
    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);
}

/// Arm one deterministic DDL crash stop point.
pub fn arm_ddl_probe(engine: &Engine, mark: DdlProbeMark, after: usize) {
    engine.arm_ddl_probe(mark, after);
}
