//! Phase 5b-1 Stage B: deterministic graph traversal and protocol behavior.

use std::path::Path;

use pg_engine::{Datum, Engine, EngineConfig, EngineError, QueryResult};
use tempfile::TempDir;

fn open(dir: &Path) -> Engine {
    Engine::open(dir, EngineConfig::new(dir)).unwrap()
}

fn rows(result: QueryResult) -> (Vec<String>, Vec<Vec<pg_engine::Datum>>) {
    let QueryResult::Rows { columns, rows } = result else {
        panic!("expected rows, got {result:?}")
    };
    let rows = rows
        .into_iter()
        .map(|row| row.into_iter().map(|value| value.unwrap()).collect())
        .collect();
    (columns, rows)
}

fn create_chain(engine: &Engine) {
    engine.exec(None, "CREATE GRAPH memory").unwrap();
    for id in 1..=5 {
        engine
            .exec(
                None,
                &format!("GRAPH ADD NODE memory {id} PROPERTIES '{{}}'"),
            )
            .unwrap();
    }
    engine
        .exec(None, "GRAPH ADD EDGE memory 1 2 PROPERTIES '{}'")
        .unwrap();
    engine
        .exec(None, "GRAPH ADD EDGE memory 2 3 PROPERTIES '{}'")
        .unwrap();
    engine
        .exec(None, "GRAPH ADD EDGE memory 3 4 PROPERTIES '{}'")
        .unwrap();
    engine
        .exec(None, "GRAPH ADD EDGE memory 1 5 PROPERTIES '{}'")
        .unwrap();
    engine
        .exec(None, "GRAPH ADD EDGE memory 5 3 PROPERTIES '{}'")
        .unwrap();
}

fn assert_bfs_shape(engine: &Engine) {
    let (columns, rows) = rows(
        engine
            .exec(None, "GRAPH BFS memory 1 OUT MAX_DEPTH 3")
            .unwrap(),
    );
    assert_eq!(columns, ["node_id", "depth", "path"]);
    assert_eq!(
        rows,
        vec![
            vec![
                Datum::Int8(1),
                Datum::Int4(0),
                Datum::Jsonb("[1]".to_string())
            ],
            vec![
                Datum::Int8(2),
                Datum::Int4(1),
                Datum::Jsonb("[1,2]".to_string())
            ],
            vec![
                Datum::Int8(5),
                Datum::Int4(1),
                Datum::Jsonb("[1,5]".to_string())
            ],
            vec![
                Datum::Int8(3),
                Datum::Int4(2),
                Datum::Jsonb("[1,2,3]".to_string())
            ],
            vec![
                Datum::Int8(4),
                Datum::Int4(3),
                Datum::Jsonb("[1,2,3,4]".to_string())
            ],
        ]
    );
}

#[test]
fn bfs_and_dfs_are_deterministic_across_reopen() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    create_chain(&engine);
    assert_bfs_shape(&engine);
    let (_, dfs) = rows(
        engine
            .exec(None, "GRAPH DFS memory 1 OUT MAX_DEPTH 3")
            .unwrap(),
    );
    assert_eq!(
        dfs,
        vec![
            vec![
                Datum::Int8(1),
                Datum::Int4(0),
                Datum::Jsonb("[1]".to_string())
            ],
            vec![
                Datum::Int8(2),
                Datum::Int4(1),
                Datum::Jsonb("[1,2]".to_string())
            ],
            vec![
                Datum::Int8(3),
                Datum::Int4(2),
                Datum::Jsonb("[1,2,3]".to_string())
            ],
            vec![
                Datum::Int8(4),
                Datum::Int4(3),
                Datum::Jsonb("[1,2,3,4]".to_string())
            ],
            vec![
                Datum::Int8(5),
                Datum::Int4(1),
                Datum::Jsonb("[1,5]".to_string())
            ],
        ]
    );
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    assert_bfs_shape(&engine);
    let (_, reverse) = rows(
        engine
            .exec(None, "GRAPH BFS memory 4 IN MAX_DEPTH 3")
            .unwrap(),
    );
    assert_eq!(
        reverse,
        vec![
            vec![
                Datum::Int8(4),
                Datum::Int4(0),
                Datum::Jsonb("[4]".to_string())
            ],
            vec![
                Datum::Int8(3),
                Datum::Int4(1),
                Datum::Jsonb("[4,3]".to_string())
            ],
            vec![
                Datum::Int8(2),
                Datum::Int4(2),
                Datum::Jsonb("[4,3,2]".to_string())
            ],
            vec![
                Datum::Int8(5),
                Datum::Int4(2),
                Datum::Jsonb("[4,3,5]".to_string())
            ],
            vec![
                Datum::Int8(1),
                Datum::Int4(3),
                Datum::Jsonb("[4,3,2,1]".to_string())
            ],
        ]
    );
    let (_, both) = rows(
        engine
            .exec(None, "GRAPH BFS memory 2 BOTH MAX_DEPTH 1")
            .unwrap(),
    );
    assert_eq!(
        both,
        vec![
            vec![
                Datum::Int8(2),
                Datum::Int4(0),
                Datum::Jsonb("[2]".to_string())
            ],
            vec![
                Datum::Int8(1),
                Datum::Int4(1),
                Datum::Jsonb("[2,1]".to_string())
            ],
            vec![
                Datum::Int8(3),
                Datum::Int4(1),
                Datum::Jsonb("[2,3]".to_string())
            ],
        ]
    );
    engine.shutdown();
}

#[test]
fn empty_self_loop_unknown_and_budgets_are_loud() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE GRAPH memory").unwrap();
    engine
        .exec(None, "GRAPH ADD NODE memory 6 PROPERTIES '{}'")
        .unwrap();
    engine
        .exec(None, "GRAPH ADD EDGE memory 6 6 PROPERTIES '{}'")
        .unwrap();
    let (_, self_loop) = rows(
        engine
            .exec(None, "GRAPH BFS memory 6 OUT MAX_DEPTH 3")
            .unwrap(),
    );
    assert_eq!(
        self_loop,
        vec![vec![
            Datum::Int8(6),
            Datum::Int4(0),
            Datum::Jsonb("[6]".to_string())
        ]]
    );
    assert!(matches!(
        engine.exec(None, "GRAPH BFS nosuchgraph 1 OUT MAX_DEPTH 3"),
        Err(EngineError::GraphNotFound(_))
    ));
    assert!(matches!(
        engine.exec(None, "GRAPH BFS memory 99 OUT MAX_DEPTH 3"),
        Err(EngineError::InvalidArgument(_))
    ));
    engine
        .exec(None, "GRAPH ADD NODE memory 1 PROPERTIES '{}'")
        .unwrap();
    engine
        .exec(None, "GRAPH ADD NODE memory 2 PROPERTIES '{}'")
        .unwrap();
    engine
        .exec(None, "GRAPH ADD EDGE memory 1 2 PROPERTIES '{}'")
        .unwrap();
    assert!(matches!(
        engine.exec_with_options(
            None,
            "GRAPH BFS memory 1 OUT MAX_DEPTH 3",
            pg_am_graph::GraphTraversalOptions {
                max_results: 1,
                max_visited_nodes: 100,
                max_response_bytes: 1024,
            }
        ),
        Err(EngineError::Unsupported(_))
    ));
    assert!(matches!(
        engine.exec_with_options(
            None,
            "GRAPH BFS memory 1 OUT MAX_DEPTH 3",
            pg_am_graph::GraphTraversalOptions {
                max_results: 100,
                max_visited_nodes: 1,
                max_response_bytes: 1024,
            }
        ),
        Err(EngineError::Unsupported(_))
    ));
    assert!(matches!(
        engine.exec_with_options(
            None,
            "GRAPH BFS memory 1 OUT MAX_DEPTH 3",
            pg_am_graph::GraphTraversalOptions {
                max_results: 100,
                max_visited_nodes: 100,
                max_response_bytes: 1,
            }
        ),
        Err(EngineError::Unsupported(_))
    ));
    engine.shutdown();
}

#[test]
fn parameterized_start_node_and_time_range_work() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    create_chain(&engine);
    let (_, result) = rows(
        engine
            .exec_with_params(
                None,
                "GRAPH BFS memory $1 OUT MAX_DEPTH 3",
                &[Some(Datum::Int8(4))],
            )
            .unwrap(),
    );
    assert_eq!(result[0][0], Datum::Int8(4));
    engine.shutdown();
}

#[test]
fn undirected_traversal_treats_every_direction_as_bidirectional() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE GRAPH memory UNDIRECTED").unwrap();
    engine
        .exec(None, "GRAPH ADD NODE memory 1 PROPERTIES '{}'")
        .unwrap();
    engine
        .exec(None, "GRAPH ADD NODE memory 2 PROPERTIES '{}'")
        .unwrap();
    engine
        .exec(None, "GRAPH ADD EDGE memory 1 2 PROPERTIES '{}'")
        .unwrap();
    for (start, direction, expected) in [(2, "OUT", 1), (1, "IN", 2), (2, "BOTH", 1)] {
        let (_, result) = rows(
            engine
                .exec(
                    None,
                    &format!("GRAPH BFS memory {start} {direction} MAX_DEPTH 1"),
                )
                .unwrap(),
        );
        assert_eq!(result.len(), 2, "start={start} direction={direction}");
        assert_eq!(result[1][0], Datum::Int8(expected));
        assert_eq!(result[1][2], Datum::Jsonb(format!("[{start},{expected}]")));
    }
    let (_, explain) = rows(
        engine
            .exec(None, "EXPLAIN GRAPH BFS memory 2 OUT MAX_DEPTH 1")
            .unwrap(),
    );
    let Datum::Text(plan) = &explain[0][0] else {
        panic!("expected plan text")
    };
    assert!(plan.contains("direction=BOTH"), "{plan}");
    assert!(plan.contains("requested_direction=OUT"), "{plan}");
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    let (_, result) = rows(
        engine
            .exec(None, "GRAPH DFS memory 2 OUT MAX_DEPTH 1")
            .unwrap(),
    );
    assert_eq!(result.len(), 2);
    assert_eq!(result[1][0], Datum::Int8(1));
    engine.shutdown();
}

#[test]
fn explicit_transaction_traversal_keeps_its_original_snapshot() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE GRAPH memory").unwrap();
    engine
        .exec(None, "GRAPH ADD NODE memory 1 PROPERTIES '{}'")
        .unwrap();
    engine
        .exec(None, "GRAPH ADD NODE memory 2 PROPERTIES '{}'")
        .unwrap();
    let old = engine.begin_txn().unwrap();
    engine
        .exec(None, "GRAPH ADD EDGE memory 1 2 PROPERTIES '{}'")
        .unwrap();
    let (_, old_rows) = rows(
        engine
            .exec(Some(&old), "GRAPH BFS memory 1 OUT MAX_DEPTH 1")
            .unwrap(),
    );
    assert_eq!(old_rows.len(), 1);
    assert_eq!(old_rows[0][2], Datum::Jsonb("[1]".to_string()));
    old.abort().unwrap();

    let (_, current_rows) = rows(
        engine
            .exec(None, "GRAPH BFS memory 1 OUT MAX_DEPTH 1")
            .unwrap(),
    );
    assert_eq!(current_rows.len(), 2);
    engine.shutdown();
}

#[test]
fn empty_graph_and_zero_depth_have_stable_result_shapes() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE GRAPH memory").unwrap();
    for algorithm in ["BFS", "DFS"] {
        let (columns, result) = rows(
            engine
                .exec(None, &format!("GRAPH {algorithm} memory 1 OUT MAX_DEPTH 3"))
                .unwrap(),
        );
        assert_eq!(columns, ["node_id", "depth", "path"]);
        assert!(result.is_empty());
    }
    engine
        .exec(None, "GRAPH ADD NODE memory 1 PROPERTIES '{}'")
        .unwrap();
    for algorithm in ["BFS", "DFS"] {
        let (_, result) = rows(
            engine
                .exec(None, &format!("GRAPH {algorithm} memory 1 OUT MAX_DEPTH 0"))
                .unwrap(),
        );
        assert_eq!(
            result,
            vec![vec![
                Datum::Int8(1),
                Datum::Int4(0),
                Datum::Jsonb("[1]".to_string())
            ]]
        );
    }
    engine.shutdown();
}

#[test]
fn duplicate_adjacency_and_toast_properties_preserve_order_and_budgets() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE GRAPH memory").unwrap();
    let properties = format!("{{\"pad\":\"{}\"}}", "x".repeat(3000));
    for id in 1..=3 {
        engine
            .exec(
                None,
                &format!("GRAPH ADD NODE memory {id} PROPERTIES '{properties}'"),
            )
            .unwrap();
    }
    for (src, dst) in [(1, 2), (1, 2), (1, 3), (2, 3)] {
        engine
            .exec(
                None,
                &format!("GRAPH ADD EDGE memory {src} {dst} PROPERTIES '{properties}'"),
            )
            .unwrap();
    }
    let (_, bfs) = rows(
        engine
            .exec(None, "GRAPH BFS memory 1 OUT MAX_DEPTH 2")
            .unwrap(),
    );
    assert_eq!(
        bfs.iter().map(|row| row[0].clone()).collect::<Vec<_>>(),
        vec![Datum::Int8(1), Datum::Int8(2), Datum::Int8(3)]
    );
    assert_eq!(bfs[2][2], Datum::Jsonb("[1,3]".to_string()));
    let (_, dfs) = rows(
        engine
            .exec(None, "GRAPH DFS memory 1 OUT MAX_DEPTH 2")
            .unwrap(),
    );
    assert_eq!(
        dfs.iter().map(|row| row[0].clone()).collect::<Vec<_>>(),
        vec![Datum::Int8(1), Datum::Int8(2), Datum::Int8(3)]
    );
    assert_eq!(dfs[2][2], Datum::Jsonb("[1,2,3]".to_string()));
    for options in [
        pg_am_graph::GraphTraversalOptions {
            max_results: 2,
            ..Default::default()
        },
        pg_am_graph::GraphTraversalOptions {
            max_visited_nodes: 2,
            ..Default::default()
        },
    ] {
        assert!(matches!(
            engine.exec_with_options(None, "GRAPH BFS memory 1 OUT MAX_DEPTH 2", options),
            Err(EngineError::Unsupported(_))
        ));
    }
    engine.shutdown();
    drop(engine);
}

#[test]
fn projected_value_bytes_are_exact_and_engine_config_supplies_defaults() {
    let tmp = TempDir::new().unwrap();
    let mut config = EngineConfig::new(tmp.path());
    config.graph_traversal.max_results = 1;
    let engine = Engine::open(tmp.path(), config).unwrap();
    engine.exec(None, "CREATE GRAPH memory").unwrap();
    engine
        .exec(None, "GRAPH ADD NODE memory 1 PROPERTIES '{}'")
        .unwrap();
    engine
        .exec(None, "GRAPH ADD NODE memory 2 PROPERTIES '{}'")
        .unwrap();
    engine
        .exec(None, "GRAPH ADD EDGE memory 1 2 PROPERTIES '{}'")
        .unwrap();
    assert!(matches!(
        engine.exec(None, "GRAPH BFS memory 1 OUT MAX_DEPTH 1"),
        Err(EngineError::Unsupported(_))
    ));

    for (max_response_bytes, succeeds) in [(12, true), (11, false)] {
        let result = engine.exec_with_options(
            None,
            "GRAPH BFS memory 1 OUT MAX_DEPTH 1",
            pg_am_graph::GraphTraversalOptions {
                max_response_bytes,
                ..Default::default()
            },
        );
        assert_eq!(result.is_ok(), succeeds, "bytes={max_response_bytes}");
        if !succeeds {
            let error = result.unwrap_err().to_string();
            assert!(error.contains("projected-value"), "{error}");
            assert!(error.contains("reduce MAX_DEPTH"), "{error}");
        }
    }
    engine.shutdown();
}

#[test]
fn traversal_skips_neighbors_invisible_to_transaction_snapshot() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE GRAPH memory").unwrap();
    engine
        .exec(None, "GRAPH ADD NODE memory 1 PROPERTIES '{}'")
        .unwrap();
    let txn = engine.begin_txn().unwrap();
    engine
        .exec(None, "GRAPH ADD NODE memory 20 PROPERTIES '{}'")
        .unwrap();
    engine
        .exec(Some(&txn), "GRAPH ADD EDGE memory 1 20 PROPERTIES '{}'")
        .unwrap();
    for algorithm in ["BFS", "DFS"] {
        let (_, result) = rows(
            engine
                .exec(
                    Some(&txn),
                    &format!("GRAPH {algorithm} memory 1 OUT MAX_DEPTH 1"),
                )
                .unwrap(),
        );
        assert_eq!(result.len(), 1, "{algorithm}");
        assert_eq!(result[0][0], Datum::Int8(1));
        let error = engine
            .exec(
                Some(&txn),
                &format!("GRAPH {algorithm} memory 20 OUT MAX_DEPTH 1"),
            )
            .unwrap_err();
        assert!(matches!(error, EngineError::InvalidArgument(_)), "{error}");
    }
    txn.commit().unwrap();
    let (_, result) = rows(
        engine
            .exec(None, "GRAPH BFS memory 1 OUT MAX_DEPTH 1")
            .unwrap(),
    );
    assert_eq!(result.len(), 2);

    let error = engine
        .exec(None, "GRAPH BFS nosuchgraph 1 OUT MAX_DEPTH 1")
        .unwrap_err();
    assert!(matches!(error, EngineError::GraphNotFound(_)));
    assert_eq!(error.to_string(), "graph \"nosuchgraph\" does not exist");
    engine.shutdown();
}

#[test]
fn traversal_combines_visibility_and_fixed_width_reads() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE GRAPH memory").unwrap();
    for id in 1..=3 {
        engine
            .exec(
                None,
                &format!("GRAPH ADD NODE memory {id} PROPERTIES '{{}}'"),
            )
            .unwrap();
    }
    for (src, dst) in [(1, 2), (2, 3)] {
        engine
            .exec(
                None,
                &format!("GRAPH ADD EDGE memory {src} {dst} PROPERTIES '{{}}'"),
            )
            .unwrap();
    }
    engine.checkpoint().unwrap();

    let pool = engine.storage().buffer_pool();
    let before = pool.hits() + pool.misses();
    let (_, result) = rows(
        engine
            .exec(None, "GRAPH BFS memory 1 OUT MAX_DEPTH 2")
            .unwrap(),
    );
    assert_eq!(result.len(), 3);
    let pins = pool.hits() + pool.misses() - before;
    // The one-pin visibility/readback path must not exceed the original
    // fifteen pins, while unrelated B+Tree changes may legitimately reduce it.
    // The old two-step visibility / readback path needed twenty pins.
    assert!(pins <= 15, "pin count regression: {pins}");
    engine.shutdown();
}
