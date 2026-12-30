//! Phase E Stage 6: scalar types, defaults, and composite B+Tree indexes.

use pg_engine::engine::phase_e::DdlProbeMark;
use pg_engine::{
    ColumnDef, ColumnType, Datum, DefaultValue, Engine, EngineConfig, QueryResult, Value,
};
use tempfile::TempDir;

fn open(dir: &std::path::Path) -> Engine {
    Engine::open(dir, EngineConfig::new(dir)).unwrap()
}

fn rows(result: QueryResult) -> Vec<Vec<Value>> {
    let QueryResult::Rows { rows, .. } = result else {
        panic!("expected rows")
    };
    rows
}

fn ids(result: QueryResult) -> Vec<i64> {
    rows(result)
        .into_iter()
        .map(|row| match row[0] {
            Some(Datum::Int8(value)) => value,
            Some(Datum::Int4(value)) => i64::from(value),
            ref other => panic!("unexpected id: {other:?}"),
        })
        .collect()
}

fn reopen(dir: &std::path::Path, engine: Engine) -> Engine {
    engine.shutdown();
    drop(engine);
    open(dir)
}

fn assert_btree_plan(engine: &Engine, sql: &str) {
    let plan = rows(engine.exec(None, &format!("EXPLAIN {sql}")).unwrap());
    let Some(Datum::Text(plan)) = &plan[0][0] else {
        panic!("expected plan text")
    };
    assert!(plan.contains("BTreeScan"), "{plan}");
}

#[test]
fn timestamptz_is_indexable() {
    let tmp = TempDir::new().unwrap();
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
    engine.shutdown();
}

#[test]
fn timestamptz_accepts_iso_string_binding() {
    let tmp = TempDir::new().unwrap();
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
    engine.shutdown();
}

#[test]
fn boolean_and_bigserial_column_types_parse() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE typed (flag BOOLEAN, id BIGSERIAL)")
        .unwrap();
    engine.shutdown();
}

#[test]
fn constant_column_default_is_applied() {
    let tmp = TempDir::new().unwrap();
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
    assert_eq!(
        rows(engine.exec(None, "SELECT state FROM defaults").unwrap())[0][0],
        Some(Datum::Text("pending".to_string()))
    );
    engine.shutdown();
}

#[test]
fn timestamptz_literals_binding_and_index_work() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE events (id INT8, at TIMESTAMPTZ)")
        .unwrap();
    engine
        .exec(None, "CREATE INDEX events_at_idx ON events (at)")
        .unwrap();
    engine
        .exec(
            None,
            "INSERT INTO events VALUES (1, '2026-12-16T01:02:03.123456Z'), (2, '2026-12-16T09:02:03.123456+08:00'), (3, '2026-12-16')",
        )
        .unwrap();

    let query = "SELECT id FROM events WHERE at = '2026-12-16T01:02:03.123456Z'";
    assert_btree_plan(&engine, query);
    assert_eq!(ids(engine.exec(None, query).unwrap()), [1, 2]);
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM events WHERE at = '2026-12-16'")
            .unwrap()),
        [3]
    );
    assert_eq!(
        ids(engine
            .exec_with_params(
                None,
                "SELECT id FROM events WHERE at = $1",
                &[Some(Datum::Text("2026-12-16T01:02:03.123456Z".to_string()))],
            )
            .unwrap()),
        [1, 2]
    );
    assert!(engine
        .exec(
            None,
            "INSERT INTO events VALUES (4, '2026-02-30T00:00:00Z')"
        )
        .is_err());
    let engine = reopen(tmp.path(), engine);
    assert_eq!(ids(engine.exec(None, query).unwrap()), [1, 2]);
    engine.shutdown();
}

#[test]
fn boolean_float4_and_bigserial_work_together() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(
            None,
            "CREATE TABLE typed (id BIGSERIAL, flag BOOLEAN, score FLOAT4)",
        )
        .unwrap();
    engine
        .exec(None, "CREATE INDEX typed_flag_idx ON typed (flag)")
        .unwrap();
    engine
        .exec(None, "CREATE INDEX typed_score_idx ON typed (score)")
        .unwrap();
    engine
        .exec(
            None,
            "INSERT INTO typed (flag, score) VALUES (TRUE, 1.25), (FALSE, 1), (TRUE, 0.5)",
        )
        .unwrap();
    assert_eq!(
        ids(engine.exec(None, "SELECT id FROM typed").unwrap()),
        [1, 2, 3]
    );
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM typed WHERE flag = TRUE")
            .unwrap()),
        [1, 3]
    );
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM typed WHERE score < 1")
            .unwrap()),
        [3]
    );
    assert!(engine
        .index_lookup("typed", "score", &Datum::Float4(1.25))
        .unwrap()
        .is_some());
    let engine = reopen(tmp.path(), engine);
    engine
        .exec(None, "INSERT INTO typed (flag, score) VALUES (FALSE, 2.5)")
        .unwrap();
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM typed WHERE flag = FALSE")
            .unwrap()),
        [2, 4]
    );
    engine.shutdown();
}

#[test]
fn float_index_keys_handle_zero_nan_and_integer_comparisons() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE floats (id INT8, score FLOAT8)")
        .unwrap();
    engine
        .exec(None, "CREATE INDEX floats_score_idx ON floats (score)")
        .unwrap();
    for (id, score) in [
        (1, f64::NAN),
        (2, -0.0),
        (3, 0.0),
        (4, f64::INFINITY),
        (5, f64::NEG_INFINITY),
    ] {
        engine
            .insert(
                "floats",
                &[Some(Datum::Int8(id)), Some(Datum::Float8(score))],
            )
            .unwrap();
    }
    let index = engine.btree_index("floats", "score").unwrap();
    for zero in [0.0, -0.0] {
        let key = pg_am_btree::encode_key(&Datum::Float8(zero)).unwrap();
        assert_eq!(index.lookup_all(&key).unwrap().len(), 2);
        assert!(engine
            .index_lookup("floats", "score", &Datum::Float8(zero))
            .unwrap()
            .is_some());
    }
    assert!(engine
        .index_lookup("floats", "score", &Datum::Float8(f64::NAN))
        .unwrap()
        .is_some());
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM floats WHERE score < 1")
            .unwrap()),
        [5, 2, 3]
    );
    assert_btree_plan(&engine, "SELECT id FROM floats WHERE score < 1");
    engine.shutdown();
}

#[test]
fn float4_out_of_range_literals_are_rejected() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE TABLE f (x FLOAT4)").unwrap();
    for (index, literal) in [
        "999999999999999999999999999999999999999.0",
        "0.0000000000000000000000000000000000000000000000001",
    ]
    .into_iter()
    .enumerate()
    {
        assert!(
            engine
                .exec(None, &format!("INSERT INTO f VALUES ({literal})"))
                .is_err(),
            "INSERT accepted out-of-range FLOAT4 {literal}"
        );
        assert!(
            engine
                .exec(None, &format!("SELECT * FROM f WHERE x < {literal}"))
                .is_err(),
            "WHERE accepted out-of-range FLOAT4 {literal}"
        );
        assert!(
            engine
                .exec(
                    None,
                    &format!("CREATE TABLE bad_default_{index} (x FLOAT4 DEFAULT {literal})")
                )
                .is_err(),
            "DEFAULT accepted out-of-range FLOAT4 {literal}"
        );
    }
    engine.exec(None, "INSERT INTO f VALUES (1.25)").unwrap();
    assert_eq!(
        rows(engine.exec(None, "SELECT * FROM f WHERE x < 2").unwrap()).len(),
        1
    );
    engine.shutdown();
}

#[test]
fn constant_defaults_materialize_validate_and_survive_reopen() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(
            None,
            "CREATE TABLE defaults (id BIGSERIAL, state TEXT DEFAULT 'pending', payload JSONB DEFAULT '{}', enabled BOOLEAN DEFAULT TRUE, score FLOAT4 DEFAULT 0, rank INT4 DEFAULT 1)",
        )
        .unwrap();
    engine
        .exec(None, "INSERT INTO defaults (id) VALUES (DEFAULT)")
        .unwrap();
    let first = rows(engine.exec(None, "SELECT * FROM defaults").unwrap());
    assert_eq!(first[0][0], Some(Datum::Int8(1)));
    assert_eq!(first[0][1], Some(Datum::Text("pending".to_string())));
    assert_eq!(first[0][2], Some(Datum::Jsonb("{}".to_string())));
    assert_eq!(first[0][3], Some(Datum::Bool(true)));
    assert_eq!(first[0][4], Some(Datum::Float4(0.0)));
    assert_eq!(first[0][5], Some(Datum::Int4(1)));
    assert!(engine
        .exec(None, "CREATE TABLE bad_default (id INT4 DEFAULT 'x')")
        .is_err());

    let engine = reopen(tmp.path(), engine);
    engine
        .exec(None, "INSERT INTO defaults (id) VALUES (DEFAULT)")
        .unwrap();
    let all = rows(engine.exec(None, "SELECT * FROM defaults").unwrap());
    assert_eq!(all.len(), 2);
    assert_eq!(all[1][0], Some(Datum::Int8(2)));
    assert_eq!(all[1][1], first[0][1]);
    assert_eq!(all[1][2], first[0][2]);
    engine.shutdown();
}

#[test]
fn dropped_constant_defaults_are_removed_and_failed_drop_restores_them() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(
            None,
            "CREATE TABLE drop_defaults (id INT8, state TEXT DEFAULT 'pending')",
        )
        .unwrap();
    let table_oid = engine.describe_table("drop_defaults").unwrap().oid;
    let txn = engine.begin_txn().unwrap();
    engine.arm_ddl_probe(DdlProbeMark::AfterDropStaged, 0);
    assert!(engine.drop_table(Some(&txn), "drop_defaults").is_err());
    txn.commit().unwrap();
    assert_eq!(engine.attrdefault_count_for_test(table_oid).unwrap(), 1);
    engine
        .exec(None, "INSERT INTO drop_defaults (id) VALUES (1)")
        .unwrap();
    assert_eq!(
        rows(
            engine
                .exec(None, "SELECT state FROM drop_defaults")
                .unwrap()
        )[0][0],
        Some(Datum::Text("pending".to_string()))
    );

    engine.drop_table(None, "drop_defaults").unwrap();
    assert_eq!(engine.attrdefault_count_for_test(table_oid).unwrap(), 0);
    let engine = reopen(tmp.path(), engine);
    assert_eq!(engine.attrdefault_count_for_test(table_oid).unwrap(), 0);
    engine.shutdown();
}

#[test]
fn programmatic_constant_default_is_supported() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .create_table(
            None,
            "programmatic_default",
            &[ColumnDef {
                name: "id".to_string(),
                col_type: ColumnType::Int8,
                default: Some(DefaultValue::Const(Datum::Int8(42))),
                ..Default::default()
            }],
        )
        .unwrap();
    engine
        .exec(None, "INSERT INTO programmatic_default VALUES (DEFAULT)")
        .unwrap();
    assert_eq!(
        rows(
            engine
                .exec(None, "SELECT * FROM programmatic_default")
                .unwrap()
        )[0][0],
        Some(Datum::Int8(42))
    );
    engine.shutdown();
}

#[test]
fn composite_named_unique_index_scans_prefix_and_null() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(
            None,
            "CREATE TABLE items (scope TEXT, at INT8, payload TEXT)",
        )
        .unwrap();
    engine
        .exec(
            None,
            "CREATE UNIQUE INDEX items_scope_at_idx ON items (scope, at)",
        )
        .unwrap();
    engine
        .exec(
            None,
            "INSERT INTO items VALUES ('a', 1, 'one'), ('a', NULL, 'null'), ('b', 2, 'two')",
        )
        .unwrap();
    let index = engine
        .indexes()
        .into_iter()
        .find(|index| index.name == "items_scope_at_idx")
        .unwrap();
    assert_eq!(index.columns, ["scope", "at"]);
    assert_eq!(index.key_types, [ColumnType::Text, ColumnType::Int8]);
    assert!(!index.unique, "indisunique stays clear until Stage 12b");

    let prefix = "SELECT payload FROM items WHERE scope = 'a'";
    assert_btree_plan(&engine, prefix);
    assert_eq!(rows(engine.exec(None, prefix).unwrap()).len(), 2);
    assert!(engine
        .index_lookup("items", "scope", &Datum::Text("a".to_string()))
        .unwrap()
        .is_some());
    for query in [
        "SELECT payload FROM items WHERE scope < 'b'",
        "SELECT payload FROM items WHERE scope <= 'a'",
    ] {
        assert_eq!(rows(engine.exec(None, query).unwrap()).len(), 2, "{query}");
    }
    assert_eq!(
        rows(
            engine
                .exec(None, "SELECT payload FROM items WHERE scope > 'a'")
                .unwrap()
        )
        .len(),
        1
    );
    assert_eq!(
        rows(
            engine
                .exec(None, "SELECT payload FROM items WHERE scope >= 'b'")
                .unwrap()
        )
        .len(),
        1
    );
    assert_eq!(
        rows(
            engine
                .exec(
                    None,
                    "SELECT payload FROM items WHERE scope = 'a' AND at = 1"
                )
                .unwrap()
        )
        .len(),
        1
    );

    let engine = reopen(tmp.path(), engine);
    assert_eq!(rows(engine.exec(None, prefix).unwrap()).len(), 2);
    engine.validate_index("items", "scope").unwrap();
    engine.shutdown();
}

#[test]
fn same_prefix_unnamed_composite_indexes_use_every_key_column() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE multi (a INT8, b INT8, c INT8)")
        .unwrap();
    engine.exec(None, "CREATE INDEX ON multi (a, b)").unwrap();
    engine.exec(None, "CREATE INDEX ON multi (a, c)").unwrap();
    let mut names = engine
        .indexes()
        .into_iter()
        .map(|index| index.name)
        .collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, ["multi_a_b_idx", "multi_a_c_idx"]);
    engine
        .exec(None, "INSERT INTO multi VALUES (1, 2, 3)")
        .unwrap();
    assert_btree_plan(&engine, "SELECT a FROM multi WHERE a = 1");
    assert_eq!(
        ids(engine
            .exec(None, "SELECT a FROM multi WHERE a = 1")
            .unwrap()),
        [1]
    );
    let engine = reopen(tmp.path(), engine);
    assert_eq!(engine.indexes().len(), 2);
    engine.shutdown();
}

#[test]
fn failed_composite_index_drop_restores_all_catalog_metadata() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE t (scope TEXT, at INT8)")
        .unwrap();
    engine
        .exec(None, "CREATE UNIQUE INDEX t_scope_at_idx ON t (scope, at)")
        .unwrap();
    engine
        .exec(None, "INSERT INTO t VALUES ('a', 1), ('a', NULL)")
        .unwrap();
    let txn = engine.begin_txn().unwrap();
    engine.arm_ddl_probe(DdlProbeMark::AfterDropStaged, 0);
    assert!(engine.drop_index(Some(&txn), "t_scope_at_idx").is_err());
    txn.commit().unwrap();

    let engine = reopen(tmp.path(), engine);
    let index = engine
        .indexes()
        .into_iter()
        .find(|index| index.name == "t_scope_at_idx")
        .unwrap();
    assert_eq!(index.columns, ["scope", "at"]);
    assert_eq!(index.key_types, [ColumnType::Text, ColumnType::Int8]);
    assert!(!index.unique, "indisunique stays clear until Stage 12b");
    assert_eq!(
        rows(
            engine
                .exec(None, "SELECT scope FROM t WHERE scope = 'a'")
                .unwrap()
        )
        .len(),
        2
    );
    engine.shutdown();
}

#[test]
fn composite_indexes_track_updates_deletes_and_gc() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE t (id INT8, scope TEXT, version INT8)")
        .unwrap();
    engine
        .exec(
            None,
            "CREATE INDEX t_scope_version_idx ON t (scope, version)",
        )
        .unwrap();
    engine
        .exec(
            None,
            "INSERT INTO t VALUES (1, 'a', 1), (2, 'a', NULL), (3, 'b', 1)",
        )
        .unwrap();
    engine
        .exec(None, "UPDATE t SET version = 2 WHERE id = 1")
        .unwrap();
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM t WHERE scope = 'a'")
            .unwrap()),
        [1, 2]
    );
    engine.exec(None, "DELETE FROM t WHERE id = 2").unwrap();
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM t WHERE scope = 'a'")
            .unwrap()),
        [1]
    );
    let txn = engine.begin_txn().unwrap();
    engine
        .exec(Some(&txn), "INSERT INTO t VALUES (4, 'c', 3)")
        .unwrap();
    txn.abort().unwrap();
    assert!(ids(engine
        .exec(None, "SELECT id FROM t WHERE scope = 'c'")
        .unwrap())
    .is_empty());
    engine.gc_once().unwrap();
    let index = engine.btree_index("t", "scope").unwrap();
    assert_eq!(index.range_scan(None, None).unwrap().len(), 2);
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM t WHERE scope = 'a'")
            .unwrap()),
        [1]
    );
    engine.shutdown();
}

#[cfg(feature = "datafusion")]
#[test]
fn datafusion_boolean_and_float4_roundtrip() {
    let tmp = TempDir::new().unwrap();
    let engine = std::sync::Arc::new(open(tmp.path()));
    engine
        .exec(None, "CREATE TABLE df_types (flag BOOLEAN, score FLOAT4)")
        .unwrap();
    engine
        .exec(
            None,
            "INSERT INTO df_types VALUES (TRUE, 1.25), (FALSE, 2.5)",
        )
        .unwrap();
    let result = rows(
        engine
            .exec_datafusion(None, "SELECT flag, score FROM df_types WHERE flag = TRUE")
            .unwrap(),
    );
    assert_eq!(result.len(), 1);
    assert_eq!(result[0][0], Some(Datum::Bool(true)));
    assert_eq!(result[0][1], Some(Datum::Float4(1.25)));
    engine.shutdown();
}

#[test]
fn eam_composite_indexes_build_and_answer_prefix_queries() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    for (table, columns, index, keys) in [
        (
            "exchanges",
            "id INT8, scope TEXT, at TIMESTAMPTZ",
            "exchanges_scope_at_idx",
            "scope, at",
        ),
        (
            "fact_history",
            "id INT8, scope TEXT, subject TEXT, predicate TEXT",
            "fact_history_scope_subject_predicate_idx",
            "scope, subject, predicate",
        ),
        (
            "lineage",
            "id INT8, owner_kind TEXT, owner_id INT8, source_kind TEXT, source_id INT8",
            "lineage_owner_idx",
            "owner_kind, owner_id",
        ),
        (
            "evolution_audit",
            "id INT8, target_kind TEXT, target_id INT8",
            "evolution_audit_target_idx",
            "target_kind, target_id",
        ),
    ] {
        engine
            .exec(None, &format!("CREATE TABLE {table} ({columns})"))
            .unwrap();
        engine
            .exec(None, &format!("CREATE INDEX {index} ON {table} ({keys})"))
            .unwrap();
    }
    engine
        .exec(
            None,
            "CREATE INDEX lineage_source_idx ON lineage (source_kind, source_id)",
        )
        .unwrap();
    engine
        .exec(
            None,
            "INSERT INTO exchanges VALUES (1, 's', '2026-12-16T00:00:00Z')",
        )
        .unwrap();
    engine
        .exec(
            None,
            "INSERT INTO fact_history VALUES (1, 's', 'subject', 'predicate')",
        )
        .unwrap();
    engine
        .exec(
            None,
            "INSERT INTO lineage VALUES (1, 'owner', 10, 'source', 20)",
        )
        .unwrap();
    engine
        .exec(None, "INSERT INTO evolution_audit VALUES (1, 'target', 30)")
        .unwrap();

    for (sql, expected) in [
        ("SELECT id FROM exchanges WHERE scope = 's'", 1),
        ("SELECT id FROM fact_history WHERE scope = 's'", 1),
        ("SELECT id FROM lineage WHERE owner_kind = 'owner'", 1),
        ("SELECT id FROM lineage WHERE source_kind = 'source'", 1),
        (
            "SELECT id FROM evolution_audit WHERE target_kind = 'target'",
            1,
        ),
    ] {
        assert_btree_plan(&engine, sql);
        assert_eq!(ids(engine.exec(None, sql).unwrap()), [expected]);
    }
    let engine = reopen(tmp.path(), engine);
    assert_eq!(engine.indexes().len(), 5);
    assert_eq!(
        ids(engine
            .exec(None, "SELECT id FROM lineage WHERE source_kind = 'source'")
            .unwrap()),
        [1]
    );
    engine.shutdown();
}
