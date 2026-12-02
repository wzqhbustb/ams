//! Phase 5b-1 Stage C: incremental multi-AM GC coordinator.

use std::path::Path;
use std::time::{Duration, Instant};

use pg_engine::{Datum, Engine, EngineConfig, EngineError, QueryResult};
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
    engine.create_index("t", "id").unwrap();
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
    assert!(stats.index_entries_already_gone > 0, "{stats:?}");
    assert!(stats.heap_pages_compacted >= 2, "{stats:?}");
    assert!(engine.gc_is_idle());
    assert!(ids(engine.exec(None, "SELECT id FROM t").unwrap()).is_empty());
    assert_eq!(engine.gc_once().unwrap().dead_tuples, 0);
    engine.shutdown();
}

#[test]
fn gc_toast_backed_btree_keys_skip_physical_detoast() {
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
    engine.create_index("t", "payload").unwrap();
    assert_eq!(
        engine.exec(None, "DELETE FROM t WHERE id >= 0").unwrap(),
        QueryResult::Affected(480)
    );

    let scans_before = engine.heap().physical_detoast_scan_count();
    let stats = engine.gc_once().unwrap();
    let scans = engine.heap().physical_detoast_scan_count() - scans_before;
    assert_eq!(stats.dead_tuples, 480);
    assert!(stats.work_items > 1, "{stats:?}");
    assert_eq!(scans, 0, "{stats:?}");
    assert_eq!(stats.index_entries_removed, 0, "{stats:?}");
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
    engine.create_index("t", "id").unwrap();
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
    engine.create_index("t", "id").unwrap();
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
    engine.create_index("docs", "id").unwrap();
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
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut writers = Vec::new();
    for writer in 0..2_i64 {
        let engine = std::sync::Arc::clone(&engine);
        let stop = std::sync::Arc::clone(&stop);
        writers.push(std::thread::spawn(move || {
            let mut next_id = writer * 1_000_000;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let values = (next_id..next_id + 20)
                    .map(|id| format!("({id}, 'payload-{id}')"))
                    .collect::<Vec<_>>()
                    .join(", ");
                engine
                    .exec(None, &format!("INSERT INTO t VALUES {values}"))
                    .unwrap();
                next_id += 20;
            }
        }));
    }
    std::thread::sleep(Duration::from_millis(50));
    engine.start_gc();
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut completed = false;
    while Instant::now() < deadline {
        if engine.gc_is_idle() {
            completed = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for writer in writers {
        writer.join().unwrap();
    }
    engine.stop_gc();
    assert!(completed, "background GC starved behind two writers");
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
    engine.create_index("t", "payload").unwrap();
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
    engine.create_index("t", "payload").unwrap();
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
    engine.create_index("t", "payload").unwrap();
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
        engine.create_index("t", "payload").unwrap();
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
