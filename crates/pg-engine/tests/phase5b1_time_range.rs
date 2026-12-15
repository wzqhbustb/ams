//! Phase 5b-1 Stage B: time-range BETWEEN normalization and execution.

use pg_engine::{Datum, Engine, EngineConfig, QueryResult};
use tempfile::TempDir;

fn open(dir: &std::path::Path) -> Engine {
    Engine::open(dir, EngineConfig::new(dir)).unwrap()
}

fn ids(result: QueryResult) -> Vec<i32> {
    let QueryResult::Rows { rows, .. } = result else {
        panic!("expected rows")
    };
    rows.into_iter()
        .map(|row| match &row[0] {
            Some(Datum::Int4(value)) => *value,
            Some(Datum::Int8(value)) => *value as i32,
            other => panic!("unexpected id value: {other:?}"),
        })
        .collect()
}

#[test]
fn between_normalizes_to_inclusive_bounds_and_executes_exactly() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(
            None,
            "CREATE TABLE events (id INT4, created_at TIMESTAMPTZ)",
        )
        .unwrap();
    for (id, created_at) in [(1, 5), (2, 10), (3, 15), (4, 20), (5, 25)] {
        engine
            .exec(
                None,
                &format!("INSERT INTO events VALUES ({id}, {created_at})"),
            )
            .unwrap();
    }
    let statement =
        pg_engine::sql::parse("SELECT * FROM events WHERE created_at BETWEEN 10 AND 20").unwrap();
    let pg_engine::sql::Statement::Select {
        filter: Some(lower),
        extra_filter: Some(upper),
        ..
    } = statement
    else {
        panic!("BETWEEN must normalize to two filters")
    };
    assert_eq!(lower.op, pg_engine::sql::CmpOp::GtEq);
    assert_eq!(upper.op, pg_engine::sql::CmpOp::LtEq);
    assert_eq!(
        ids(engine
            .exec(
                None,
                "SELECT * FROM events WHERE created_at BETWEEN 10 AND 20"
            )
            .unwrap()),
        vec![2, 3, 4]
    );
    assert_eq!(
        ids(engine
            .exec(
                None,
                "SELECT * FROM events WHERE created_at >= 10 AND created_at <= 20"
            )
            .unwrap()),
        vec![2, 3, 4]
    );
    assert_eq!(
        ids(engine
            .exec(
                None,
                "SELECT * FROM events WHERE created_at BETWEEN 20 AND 10"
            )
            .unwrap()),
        Vec::<i32>::new()
    );
    let (_, rows) = match engine
        .exec_with_params(
            None,
            "SELECT * FROM events WHERE created_at BETWEEN $1 AND $2",
            &[Some(Datum::Timestamptz(10)), Some(Datum::Timestamptz(20))],
        )
        .unwrap()
    {
        QueryResult::Rows { columns, rows } => (columns, rows),
        other => panic!("unexpected result: {other:?}"),
    };
    assert_eq!(
        rows.into_iter()
            .map(|row| match &row[0] {
                Some(Datum::Int4(value)) => *value,
                Some(Datum::Int8(value)) => *value as i32,
                other => panic!("unexpected id: {other:?}"),
            })
            .collect::<Vec<_>>(),
        vec![2, 3, 4]
    );
    engine.shutdown();
}

#[test]
fn between_with_additional_and_is_rejected_in_both_orders() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(
            None,
            "CREATE TABLE events (id INT4, created_at TIMESTAMPTZ)",
        )
        .unwrap();
    for (id, created_at) in [(1, 5), (2, 10), (3, 15), (4, 20), (5, 25)] {
        engine
            .exec(
                None,
                &format!("INSERT INTO events VALUES ({id}, {created_at})"),
            )
            .unwrap();
    }
    for sql in [
        "SELECT id FROM events WHERE created_at BETWEEN 10 AND 20 AND id > 2",
        "SELECT id FROM events WHERE id > 2 AND created_at BETWEEN 10 AND 20",
        "EXPLAIN SELECT id FROM events WHERE created_at BETWEEN 10 AND 20 AND id > 2",
    ] {
        let error = engine.exec(None, sql).unwrap_err();
        assert!(
            matches!(error, pg_engine::EngineError::InvalidArgument(_)),
            "unexpected error for {sql}: {error}"
        );
        assert!(
            error
                .to_string()
                .contains("AND predicates combined with BETWEEN are not supported"),
            "unexpected message for {sql}: {error}"
        );
    }
    engine.shutdown();
}
