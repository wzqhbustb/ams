//! Phase E Stage 7a: B+Tree entries are inserted with their row versions and
//! physically removed only after GC passes the oldest registered snapshot.

mod common;

use common::{assert_plan, explain, open};
use pg_engine::{Datum, Engine, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Engine) {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE t (id INT8, name TEXT)")
        .unwrap();
    engine.create_index(None, "t", "name").unwrap();
    (tmp, engine)
}

fn raw_tids(
    engine: &Engine,
    table: &str,
    column: &str,
    key: &Datum,
) -> Vec<pg_storage::types::Tid> {
    let key = pg_am_btree::encode_key(key).unwrap();
    engine
        .btree_index(table, column)
        .unwrap()
        .lookup_all(&key)
        .unwrap()
}

fn ids(result: QueryResult) -> Vec<i64> {
    let QueryResult::Rows { rows, .. } = result else {
        panic!("expected rows")
    };
    rows.into_iter()
        .map(|row| match &row[0] {
            Some(Datum::Int8(id)) => *id,
            other => panic!("expected INT8 id, got {other:?}"),
        })
        .collect()
}

fn row_values(result: QueryResult) -> Vec<(i64, String)> {
    let QueryResult::Rows { rows, .. } = result else {
        panic!("expected rows")
    };
    rows.into_iter()
        .map(|row| {
            let id = match &row[0] {
                Some(Datum::Int8(id)) => *id,
                other => panic!("expected INT8 id, got {other:?}"),
            };
            let name = match &row[1] {
                Some(Datum::Text(name)) => name.clone(),
                other => panic!("expected TEXT name, got {other:?}"),
            };
            (id, name)
        })
        .collect()
}

#[test]
fn old_snapshot_uses_btree_for_committed_delete_and_update_until_gc() {
    let (_tmp, engine) = setup();
    engine
        .exec(None, "INSERT INTO t VALUES (1, 'old'), (2, 'gone')")
        .unwrap();
    let reader = engine.begin_txn().unwrap();
    engine.exec(None, "DELETE FROM t WHERE id = 2").unwrap();
    engine
        .exec(None, "UPDATE t SET name = 'new' WHERE id = 1")
        .unwrap();

    assert_plan(
        &engine,
        &reader,
        "SELECT id FROM t WHERE name = 'old'",
        &["BTreeScan"],
        &["SnapshotFallback", "SeqScan"],
    );
    assert_eq!(
        ids(engine
            .exec(Some(&reader), "SELECT id FROM t WHERE name = 'old'")
            .unwrap()),
        [1]
    );
    assert_eq!(
        row_values(
            engine
                .exec(Some(&reader), "SELECT id, name FROM t")
                .unwrap()
        ),
        [(1, "old".to_string()), (2, "gone".to_string())],
        "the indexed result must equal the forced sequential result"
    );
    assert_eq!(
        raw_tids(&engine, "t", "name", &Datum::Text("old".into())).len(),
        1
    );
    assert_eq!(
        raw_tids(&engine, "t", "name", &Datum::Text("gone".into())).len(),
        1
    );
    assert_eq!(
        raw_tids(&engine, "t", "name", &Datum::Text("new".into())).len(),
        1
    );

    reader.abort().unwrap();
    let stats = engine.vacuum("t").unwrap();
    assert!(stats.index_entries_removed >= 2, "{stats:?}");
    assert_eq!(stats.index_entries_already_gone, 0, "{stats:?}");
    assert!(raw_tids(&engine, "t", "name", &Datum::Text("old".into())).is_empty());
    assert!(raw_tids(&engine, "t", "name", &Datum::Text("gone".into())).is_empty());
    assert_eq!(
        raw_tids(&engine, "t", "name", &Datum::Text("new".into())).len(),
        1
    );
}

#[test]
fn gc_reclaims_an_external_toast_index_key() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE docs (id INT8, content TEXT)")
        .unwrap();
    engine.create_index(None, "docs", "content").unwrap();
    let long = "x".repeat(2500);
    assert!(long.len() < pg_am_btree::MAX_INDEX_KEY_BYTES);
    engine
        .exec_with_params(
            None,
            "INSERT INTO docs (id, content) VALUES (1, $1)",
            &[Some(Datum::Text(long.clone()))],
        )
        .unwrap();
    let key = Datum::Text(long);
    assert_eq!(raw_tids(&engine, "docs", "content", &key).len(), 1);

    engine.exec(None, "DELETE FROM docs WHERE id = 1").unwrap();
    assert_eq!(
        raw_tids(&engine, "docs", "content", &key).len(),
        1,
        "committed delete must leave the entry until GC"
    );
    let stats = engine.vacuum("docs").unwrap();
    assert!(stats.index_entries_removed >= 1, "{stats:?}");
    assert!(
        raw_tids(&engine, "docs", "content", &key).is_empty(),
        "GC must physically detoast and remove the external key"
    );
}

#[test]
fn gc_coordinator_reclaims_an_external_toast_index_key() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE docs (id INT8, content TEXT)")
        .unwrap();
    engine.create_index(None, "docs", "content").unwrap();
    let long = "y".repeat(2500);
    engine
        .exec_with_params(
            None,
            "INSERT INTO docs (id, content) VALUES (1, $1)",
            &[Some(Datum::Text(long.clone()))],
        )
        .unwrap();
    let key = Datum::Text(long);
    engine.exec(None, "DELETE FROM docs WHERE id = 1").unwrap();
    assert_eq!(raw_tids(&engine, "docs", "content", &key).len(), 1);

    let stats = engine.gc_once().unwrap();
    assert!(stats.index_entries_removed >= 1, "{stats:?}");
    assert!(raw_tids(&engine, "docs", "content", &key).is_empty());
}

#[test]
fn creation_xid_gates_reads_but_not_index_maintenance() {
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.exec(None, "CREATE TABLE t (id INT8)").unwrap();
    engine.exec(None, "INSERT INTO t VALUES (1)").unwrap();
    let old_reader = engine.begin_txn().unwrap();
    let writer = engine.begin_txn().unwrap();
    engine.create_index(None, "t", "id").unwrap();

    let old_plan = explain(&engine, &old_reader, "SELECT id FROM t WHERE id = 1");
    assert!(old_plan.contains("SeqScan"), "{old_plan}");
    assert!(!old_plan.contains("BTreeScan"), "{old_plan}");
    let new_reader = engine.begin_txn().unwrap();
    assert_plan(
        &engine,
        &new_reader,
        "SELECT id FROM t WHERE id = 1",
        &["BTreeScan"],
        &["SeqScan"],
    );
    new_reader.abort().unwrap();

    // The writer began before CREATE INDEX. Its later inserts must still be
    // maintained into the new index or every fresh snapshot would miss them.
    engine
        .exec(Some(&writer), "INSERT INTO t VALUES (2)")
        .unwrap();
    writer.commit().unwrap();
    let fresh = engine.begin_txn().unwrap();
    assert_plan(
        &engine,
        &fresh,
        "SELECT id FROM t WHERE id = 2",
        &["BTreeScan"],
        &["SeqScan"],
    );
    assert_eq!(
        ids(engine
            .exec(Some(&fresh), "SELECT id FROM t WHERE id = 2")
            .unwrap()),
        [2]
    );
    fresh.abort().unwrap();
    old_reader.abort().unwrap();
}

#[test]
fn crash_after_aborted_delete_reopen_keeps_one_index_entry() {
    let tmp = TempDir::new().unwrap();
    {
        let engine = open(tmp.path());
        engine.exec(None, "CREATE TABLE t (id INT8)").unwrap();
        engine.create_index(None, "t", "id").unwrap();
        engine.exec(None, "INSERT INTO t VALUES (1)").unwrap();
        let txn = engine.begin_txn().unwrap();
        engine
            .exec(Some(&txn), "DELETE FROM t WHERE id = 1")
            .unwrap();
        engine.checkpoint().unwrap();
        std::mem::forget(txn);
        engine.release_data_dir_lock_for_test();
        std::mem::forget(engine);
    }

    let engine = open(tmp.path());
    assert_eq!(
        ids(engine.exec(None, "SELECT id FROM t WHERE id = 1").unwrap()),
        [1]
    );
    assert_eq!(raw_tids(&engine, "t", "id", &Datum::Int8(1)).len(), 1);
    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);
    let engine = open(tmp.path());
    assert_eq!(raw_tids(&engine, "t", "id", &Datum::Int8(1)).len(), 1);
}

#[derive(Clone, Copy, Debug)]
struct ScaleReading {
    entries: usize,
    pages: usize,
    point_p50_ms: f64,
    point_p99_ms: f64,
    range_ms: f64,
}

fn percentile(values: &mut [f64], quantile: f64) -> f64 {
    values.sort_by(f64::total_cmp);
    let index = ((values.len() - 1) as f64 * quantile).ceil() as usize;
    values[index]
}

fn measure_scale_reading(engine: &Engine, rows: usize) -> ScaleReading {
    // Warm the same lookup path before timing, then use enough samples for a
    // meaningful p99 instead of letting one cold page or GC cache effect
    // dominate the comparison.
    for i in 0..32 {
        let key = (i * rows / 32).max(1) as i64;
        let _ = engine.index_lookup("t", "k", &Datum::Int8(key)).unwrap();
    }
    let mut point = Vec::with_capacity(256);
    for i in 0..256 {
        let key = (i * rows / 256).max(1) as i64;
        let started = std::time::Instant::now();
        let _ = engine.index_lookup("t", "k", &Datum::Int8(key)).unwrap();
        point.push(started.elapsed().as_secs_f64() * 1_000.0);
    }
    let started = std::time::Instant::now();
    let entries = engine
        .btree_index("t", "k")
        .unwrap()
        .range_scan(None, None)
        .unwrap()
        .len();
    let range_ms = started.elapsed().as_secs_f64() * 1_000.0;
    let point_p50_ms = percentile(&mut point.clone(), 0.50);
    let point_p99_ms = percentile(&mut point, 0.99);
    let pages = engine
        .btree_index("t", "k")
        .unwrap()
        .relation_pages()
        .unwrap()
        .len();
    ScaleReading {
        entries,
        pages,
        point_p50_ms,
        point_p99_ms,
        range_ms,
    }
}

#[test]
#[ignore = "manual Stage 7a scale reading: run with --release --ignored"]
fn delete_heavy_mixed_workload_readings_100k() {
    scale_delete_heavy_mixed_workload(100_000);
}

#[test]
#[ignore = "manual Stage 7a scale reading: run with --release --ignored"]
fn delete_heavy_mixed_workload_readings_1m() {
    scale_delete_heavy_mixed_workload(1_000_000);
}

fn scale_delete_heavy_mixed_workload(rows: usize) {
    let seconds = std::env::var("PHASE_E7A_BENCH_SECONDS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(600);
    let tmp = TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE t (k INT8, v INT8)")
        .unwrap();
    engine.create_index(None, "t", "k").unwrap();
    for start in (0..rows).step_by(1_000) {
        let values = (start..(start + 1_000).min(rows))
            .map(|key| format!("({key}, 0)"))
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .exec(None, &format!("INSERT INTO t VALUES {values}"))
            .unwrap();
    }
    let baseline = measure_scale_reading(&engine, rows);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(seconds);
    let mut round = 0usize;
    while std::time::Instant::now() < deadline {
        for offset in 0..1_000 {
            let key = ((round * 1_000 + offset) % rows) as i64;
            if offset % 5 == 0 {
                let new_key = key + (round as i64 + 1) * 1_000_000;
                engine
                    .exec(None, &format!("UPDATE t SET k = {new_key} WHERE k = {key}"))
                    .unwrap();
            } else {
                engine
                    .exec(None, &format!("DELETE FROM t WHERE k = {key}"))
                    .unwrap();
            }
        }
        // Restore the deleted keys so the next round exercises the same
        // delete-majority shape instead of becoming a no-op.
        let values = (0..1_000)
            .map(|offset| {
                let key = ((round * 1_000 + offset) % rows) as i64;
                format!("({key}, 0)")
            })
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .exec(None, &format!("INSERT INTO t VALUES {values}"))
            .unwrap();
        round += 1;
    }
    assert!(
        round > 0,
        "the mixed workload must execute at least one round"
    );
    let before_gc = measure_scale_reading(&engine, rows);
    // Page merging lives only in the GC coordinator, not in legacy vacuum.
    engine.gc_once().unwrap();
    let after_gc = measure_scale_reading(&engine, rows);
    let measure_only = std::env::var("PHASE_E7A_MEASURE_ONLY").is_ok_and(|value| value == "1");
    let baseline_p99_ms = if measure_only {
        0.0
    } else {
        std::env::var("PHASE_E7A_BASELINE_P99_MS")
            .ok()
            .and_then(|value| value.parse::<f64>().ok())
            .expect("PHASE_E7A_BASELINE_P99_MS is required unless PHASE_E7A_MEASURE_ONLY=1")
    };
    let baseline_p50_ms = if measure_only {
        0.0
    } else {
        std::env::var("PHASE_E7A_BASELINE_P50_MS")
            .ok()
            .and_then(|value| value.parse::<f64>().ok())
            .expect("PHASE_E7A_BASELINE_P50_MS is required unless PHASE_E7A_MEASURE_ONLY=1")
    };
    let baseline_density = if measure_only {
        baseline.entries as f64 / baseline.pages as f64
    } else {
        std::env::var("PHASE_E7A_BASELINE_DENSITY")
            .ok()
            .and_then(|value| value.parse::<f64>().ok())
            .expect("PHASE_E7A_BASELINE_DENSITY is required unless PHASE_E7A_MEASURE_ONLY=1")
    };
    eprintln!(
        "PHASE_E7A rows={rows} seconds={seconds} rounds={round} \
         baseline={baseline:?} before_gc={before_gc:?} after_gc={after_gc:?} \
         before_change_p50_ms={baseline_p50_ms} before_change_p99_ms={baseline_p99_ms} \
         before_change_density={baseline_density}"
    );
    assert!(
        after_gc.entries <= before_gc.entries,
        "GC must reduce entries: {before_gc:?} -> {after_gc:?}"
    );
    assert!(
        after_gc.pages <= before_gc.pages,
        "GC must not grow the tree: {before_gc:?} -> {after_gc:?}"
    );
    let after_density = after_gc.entries as f64 / after_gc.pages as f64;
    assert!(
        after_density >= baseline_density * 0.9,
        "post-GC pages are not commensurate with live entries: \
         baseline_density={baseline_density}, after_density={after_density}",
    );
    assert!(after_gc.point_p50_ms.is_finite() && after_gc.range_ms.is_finite());
    if !measure_only {
        assert!(
            after_gc.point_p50_ms <= baseline_p50_ms * 1.2,
            "p50 regression exceeds 1.2x against the before-change build: \
             before={baseline_p50_ms}ms, after={}ms",
            after_gc.point_p50_ms
        );
        eprintln!(
            "PHASE_E7A p99 is a reference only, not a gate: before={}ms, after={}ms",
            baseline_p99_ms, after_gc.point_p99_ms
        );
    } else {
        eprintln!("PHASE_E7A before-change p50/p99 gates are measurement-only");
    }
}
