//! Phase 5b-1 Stage E GC pause and resource acceptance runner.
//!
//! Measures real coordinator-recorded empty-leaf merges and complete batches
//! across many relations, then validates a full heap/index GC cycle. Both p99
//! gates are 100 ms; the default is 4 × 50,000 rows with 64 heap pages/batch.
//!
//! ```sh
//! cargo run -p pg-engine --release --example phase5b1_gc_stage_e
//! PHASE5B1_GC_RELATIONS=4 PHASE5B1_GC_MIN_SAMPLES=1 \
//! cargo run -p pg-engine --release --example phase5b1_gc_stage_e
//! PHASE5B1_GC_SHUFFLE=1 PHASE5B1_GC_ROWS=200000 PHASE5B1_GC_RELATIONS=1 \
//! cargo run -p pg-engine --release --example phase5b1_gc_stage_e
//! ```

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::time::Instant;

use pg_engine::{Engine, EngineConfig, QueryResult};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Copy, Default)]
struct CpuTimes {
    user_ms: f64,
    system_ms: f64,
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("phase5b1_gc_stage_e: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), String> {
    let relations = env_usize("PHASE5B1_GC_RELATIONS", 4)?;
    let rows_per_relation = env_usize(
        "PHASE5B1_GC_ROWS_PER_RELATION",
        env_usize("PHASE5B1_GC_ROWS", 50_000)?,
    )?;
    let min_samples = env_usize("PHASE5B1_GC_MIN_SAMPLES", 30)?;
    let delete_percent = env_usize("PHASE5B1_GC_DELETE_PERCENT", 75)?;
    let target_ms = env_f64("PHASE5B1_GC_TARGET_MS", 100.0)?;
    let allow_slow = env_bool("PHASE5B1_GC_ALLOW_SLOW", false)?;
    let shuffled = env_bool("PHASE5B1_GC_SHUFFLE", false)?;
    if relations == 0
        || rows_per_relation < 4
        || min_samples == 0
        || delete_percent == 0
        || delete_percent >= 100
        || !target_ms.is_finite()
        || target_ms <= 0.0
    {
        return Err("relations/min_samples must be positive, rows >= 4, delete percent in 1..=99, target > 0".to_string());
    }
    let delete_per_relation = rows_per_relation * delete_percent / 100;
    let total_rows = relations * rows_per_relation;
    let total_deleted = relations * delete_per_relation;

    let tmp = tempfile::TempDir::new().map_err(|error| error.to_string())?;
    let mut config = EngineConfig::new(tmp.path());
    config.gc_max_pages_per_batch = env_usize("PHASE5B1_GC_MAX_PAGES", 64)?;
    config.gc_max_estimated_bytes_per_batch = 1024 * 1024;
    let engine = Engine::open(tmp.path(), config).map_err(|error| error.to_string())?;
    let tables = (0..relations)
        .map(|relation| format!("t_{relation}"))
        .collect::<Vec<_>>();
    for table in &tables {
        exec(
            &engine,
            &format!("CREATE TABLE {table} (id INT8, payload TEXT)"),
        )?;
        engine
            .create_index(None, table, "id")
            .map_err(|error| error.to_string())?;
    }

    let mut dataset_hasher = Sha256::new();
    let build_started = Instant::now();
    for (relation, table) in tables.iter().enumerate() {
        let mut ids = (1..=rows_per_relation).collect::<Vec<_>>();
        if shuffled {
            // Deterministic Fisher-Yates: the heap layout is deliberately not
            // index-key order, while remaining reproducible across runs.
            let mut state = 0x1234_5678_9abc_def0u64 ^ relation as u64;
            for i in (1..ids.len()).rev() {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let j = (state >> 33) as usize % (i + 1);
                ids.swap(i, j);
            }
        }
        for chunk in ids.chunks(100) {
            let values = chunk
                .iter()
                .map(|id| {
                    let payload = format!("payload-{relation}-{id}");
                    dataset_hasher.update((relation as u64).to_le_bytes());
                    dataset_hasher.update((*id as u64).to_le_bytes());
                    dataset_hasher.update(payload.as_bytes());
                    format!("({id}, '{payload}')")
                })
                .collect::<Vec<_>>()
                .join(", ");
            exec(&engine, &format!("INSERT INTO {table} VALUES {values}"))?;
        }
    }
    let build_ms = build_started.elapsed().as_secs_f64() * 1_000.0;
    let mut delete_hasher = Sha256::new();
    for table in &tables {
        let sql = format!("DELETE FROM {table} WHERE id <= {delete_per_relation}");
        delete_hasher.update(sql.as_bytes());
        delete_hasher.update(b";");
        exec(&engine, &sql)?;
    }

    let point_id = delete_per_relation.max(1);
    let point_low_present = delete_per_relation == 0;
    let point_low_before = point_lookup_ms(&engine, &tables[0], point_id, point_low_present)?;
    let point_survivor_before = point_lookup_ms(&engine, &tables[0], rows_per_relation, true)?;
    let _ = engine.gc_take_merge_windows();
    let _ = engine.gc_take_batch_windows();
    let cpu_before = cpu_times()?;
    let gc_started = Instant::now();
    let stats = engine.gc_once().map_err(|error| error.to_string())?;
    let gc_ms = gc_started.elapsed().as_secs_f64() * 1_000.0;
    let merge_windows = engine
        .gc_take_merge_windows()
        .into_iter()
        .map(|window| window.elapsed.as_secs_f64() * 1_000.0)
        .collect::<Vec<_>>();
    let batch_window_records = engine.gc_take_batch_windows();
    let batch_windows = batch_window_records
        .iter()
        .map(|window| window.elapsed.as_secs_f64() * 1_000.0)
        .collect::<Vec<_>>();
    if batch_windows.len() != stats.work_items as usize {
        return Err(format!(
            "recorded {} batch windows for {} successful work items",
            batch_windows.len(),
            stats.work_items
        ));
    }
    if merge_windows.len() < min_samples {
        return Err(format!(
            "only {} coordinator merge samples, expected at least {min_samples}",
            merge_windows.len()
        ));
    }
    let merge_count = merge_windows.len();
    let merge_p99 = percentile(&mut merge_windows.clone(), 99);
    let merge_max = merge_windows.iter().copied().fold(0.0_f64, f64::max);
    let dropped_windows = engine.gc_dropped_merge_windows();
    println!(
        "{}",
        serde_json::json!({
            "event": "single_leaf_merge",
            "samples": merge_count,
            "p99_ms": merge_p99,
            "max_ms": merge_max,
            "target_p99_ms": target_ms,
            "coordinator_recorded": true,
            "includes_relation_lock_and_batch_work_through_merge": true,
            "dropped_windows": dropped_windows,
            "full_history": dropped_windows == 0,
            "windows_ms": merge_windows,
        })
    );
    let batch_p99 = percentile(&mut batch_windows.clone(), 99);
    let batch_max = batch_windows.iter().copied().fold(0.0_f64, f64::max);
    let dropped_batch_windows = engine.gc_dropped_batch_windows();
    let max_queue_remaining = batch_window_records
        .iter()
        .map(|window| window.queue_remaining)
        .max()
        .unwrap_or(0);
    let mut by_relation: BTreeMap<_, Vec<f64>> = BTreeMap::new();
    for window in &batch_window_records {
        by_relation
            .entry(window.table_oid)
            .or_default()
            .push(window.elapsed.as_secs_f64() * 1_000.0);
    }
    let relation_windows = by_relation
        .into_iter()
        .map(|(oid, mut windows)| {
            let samples = windows.len();
            let max_ms = windows.iter().copied().fold(0.0_f64, f64::max);
            let p99_ms = percentile(&mut windows, 99);
            serde_json::json!({
                "table_oid": oid.0,
                "samples": samples,
                "p99_ms": p99_ms,
                "max_ms": max_ms,
            })
        })
        .collect::<Vec<_>>();
    println!(
        "{}",
        serde_json::json!({
            "event": "coordinator_batch",
            "samples": batch_windows.len(),
            "p99_ms": batch_p99,
            "max_ms": batch_max,
            "target_p99_ms": target_ms,
            "includes_commit_and_cycle_final_work": true,
            "dropped_windows": dropped_batch_windows,
            "full_history": dropped_batch_windows == 0,
            "max_queue_remaining_after_dequeue": max_queue_remaining,
            "relations": relation_windows,
            "windows_ms": batch_windows,
        })
    );
    let cpu_after = cpu_times()?;
    let cpu_user_ms = cpu_after.user_ms - cpu_before.user_ms;
    let cpu_system_ms = cpu_after.system_ms - cpu_before.system_ms;
    let errors = engine.gc_last_cycle_errors();
    if !errors.is_empty() {
        return Err(format!("GC cycle errors: {errors:?}"));
    }
    if !engine.gc_failed_relations().is_empty() {
        return Err(format!(
            "GC quarantined relations: {:?}",
            engine.gc_failed_relations()
        ));
    }
    if !engine.gc_is_idle() {
        return Err("GC coordinator is not idle after gc_once".to_string());
    }
    let mut survivors = 0usize;
    for table in &tables {
        survivors += engine
            .scan(table, None)
            .map_err(|error| error.to_string())?
            .len();
    }
    if survivors != total_rows - total_deleted {
        return Err(format!(
            "unexpected survivor count {survivors}, expected {}",
            total_rows - total_deleted
        ));
    }
    for table in &tables {
        engine
            .validate_index(table, "id")
            .map_err(|error| error.to_string())?;
    }
    let point_low_after = point_lookup_ms(&engine, &tables[0], point_id, point_low_present)?;
    let point_survivor_after = point_lookup_ms(&engine, &tables[0], rows_per_relation, true)?;
    println!(
        "{}",
        serde_json::json!({
            "event": "gc_cycle",
            "relations": relations,
            "rows_per_relation": rows_per_relation,
            "shuffled_heap_layout": shuffled,
            "total_rows": total_rows,
            "deleted_rows": total_deleted,
            "survivors": survivors,
            "build_ms": build_ms,
            "gc_wall_ms": gc_ms,
            "gc_user_cpu_ms": cpu_user_ms,
            "gc_system_cpu_ms": cpu_system_ms,
            "gc_cpu_ratio": (cpu_user_ms + cpu_system_ms) / gc_ms,
            "point_lookup_ms": {
                "low_id": point_id,
                "low_before": point_low_before,
                "low_after": point_low_after,
                "survivor_id": rows_per_relation,
                "survivor_before": point_survivor_before,
                "survivor_after": point_survivor_after,
            },
            "completed_work_items": stats.work_items,
            "queued_relations_at_start": relations,
            "queue_empty": engine.gc_is_idle(),
            "buffer_hits": engine.storage().buffer_pool().hits(),
            "buffer_misses": engine.storage().buffer_pool().misses(),
            "dataset_sha256": hex(&dataset_hasher.finalize()),
            "delete_sql_sha256": hex(&delete_hasher.finalize()),
            "stats": {
                "dead_tuples": stats.dead_tuples,
                "index_entries_removed": stats.index_entries_removed,
                "index_entries_already_gone": stats.index_entries_already_gone,
                "heap_pages_compacted": stats.heap_pages_compacted,
                "heap_pages_merged": stats.heap_pages_merged,
                "heap_pages_freed": stats.heap_pages_freed,
                "btree_pages_merged": stats.btree_pages_merged,
                "btree_pages_freed": stats.btree_pages_freed,
                "toast_chunks_reclaimed": stats.toast_chunks_reclaimed,
                "segment_files_removed": stats.segment_files_removed,
                "work_items": stats.work_items,
            },
        })
    );

    // Reuse reclaimed pages and prove every index remains writable.
    let first_table = &tables[0];
    let values = (rows_per_relation + 1..=rows_per_relation + 100)
        .map(|id| format!("({id}, 'reused-{id}')"))
        .collect::<Vec<_>>()
        .join(", ");
    exec(
        &engine,
        &format!("INSERT INTO {first_table} VALUES {values}"),
    )?;
    for table in &tables {
        engine
            .validate_index(table, "id")
            .map_err(|error| error.to_string())?;
    }
    engine.checkpoint().map_err(|error| error.to_string())?;
    engine.shutdown();

    println!(
        "{}",
        serde_json::json!({
            "event": "environment",
            "os": std::env::consts::OS,
            "arch": std::env::consts::ARCH,
            "rustc": rustc_version(),
            "gc_max_pages_per_batch": env_usize("PHASE5B1_GC_MAX_PAGES", 64)?,
        })
    );
    if (merge_p99 > target_ms || batch_p99 > target_ms) && !allow_slow {
        return Err(format!(
            "GC pause p99 exceeds {target_ms:.3} ms: single-leaf merge={merge_p99:.3} ms, complete batch={batch_p99:.3} ms (set PHASE5B1_GC_ALLOW_SLOW=1 to report without gating)"
        ));
    }
    Ok(())
}

fn point_lookup_ms(
    engine: &Engine,
    table: &str,
    id: usize,
    expect_present: bool,
) -> Result<f64, String> {
    let mut samples = Vec::new();
    for _ in 0..5 {
        let started = Instant::now();
        let result = exec(engine, &format!("SELECT id FROM {table} WHERE id = {id}"))?;
        samples.push(started.elapsed().as_secs_f64() * 1_000.0);
        let QueryResult::Rows { rows, .. } = result else {
            return Err("point lookup did not return rows".to_string());
        };
        if rows.len() != usize::from(expect_present) {
            return Err(format!(
                "point lookup {table} id={id} returned {} rows, expected {expect_present}",
                rows.len()
            ));
        }
    }
    Ok(percentile(&mut samples, 50))
}

fn exec(engine: &Engine, sql: &str) -> Result<QueryResult, String> {
    engine
        .exec(None, sql)
        .map_err(|error| format!("{sql}: {error}"))
}

fn percentile(values: &mut [f64], percentile: usize) -> f64 {
    values.sort_by(f64::total_cmp);
    let rank = (values.len() * percentile).div_ceil(100);
    values[rank.saturating_sub(1).min(values.len() - 1)]
}

#[cfg(unix)]
fn cpu_times() -> Result<CpuTimes, String> {
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `usage` points to writable, properly aligned storage of the exact
    // type required by getrusage(RUSAGE_SELF), and remains alive for the call.
    let result = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    if result != 0 {
        return Err(std::io::Error::last_os_error().to_string());
    }
    Ok(CpuTimes {
        user_ms: usage.ru_utime.tv_sec as f64 * 1_000.0 + usage.ru_utime.tv_usec as f64 / 1_000.0,
        system_ms: usage.ru_stime.tv_sec as f64 * 1_000.0 + usage.ru_stime.tv_usec as f64 / 1_000.0,
    })
}

#[cfg(not(unix))]
fn cpu_times() -> Result<CpuTimes, String> {
    Ok(CpuTimes::default())
}

fn rustc_version() -> String {
    std::process::Command::new("rustc")
        .arg("--version")
        .output()
        .ok()
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map_or_else(
            || "unknown".to_string(),
            |version| version.trim().to_string(),
        )
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn env_usize(name: &str, default: usize) -> Result<usize, String> {
    std::env::var(name).map_or(Ok(default), |value| {
        value
            .parse()
            .map_err(|error| format!("{name}={value:?}: {error}"))
    })
}

fn env_f64(name: &str, default: f64) -> Result<f64, String> {
    std::env::var(name).map_or(Ok(default), |value| {
        value
            .parse()
            .map_err(|error| format!("{name}={value:?}: {error}"))
    })
}

fn env_bool(name: &str, default: bool) -> Result<bool, String> {
    match std::env::var(name) {
        Ok(value) if value == "1" || value.eq_ignore_ascii_case("true") => Ok(true),
        Ok(value) if value == "0" || value.eq_ignore_ascii_case("false") => Ok(false),
        Ok(value) => Err(format!("{name}={value:?}: expected 0/1 or false/true")),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(format!("{name}: {error}")),
    }
}
