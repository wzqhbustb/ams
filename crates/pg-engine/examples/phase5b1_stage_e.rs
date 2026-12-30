//! Phase 5b-1 Stage E million-edge traversal acceptance runner.
//!
//! The default invocation builds 15,625 nodes × 64 edges = 1,000,000 edges,
//! then runs BFS/DFS × OUT/IN/BOTH × three deterministic starts. A completed
//! dataset can be reopened on later runs without paying the build cost.
//!
//! ```sh
//! cargo run -p pg-engine --release --example phase5b1_stage_e
//!
//! # Small smoke run in a separate directory:
//! PHASE5B1_DATA_DIR=target/stage-e-smoke \
//! PHASE5B1_NODES=128 PHASE5B1_DEGREE=8 PHASE5B1_QUERY_COUNT=2 \
//! cargo run -p pg-engine --release --example phase5b1_stage_e
//!
//! # Genuinely connected million-edge dataset (separate 500 ms gate):
//! PHASE5B1_DATA_DIR=target/stage-e-connected-v1 \
//! PHASE5B1_GRAPH_COMPONENT_NODES=15625 PHASE5B1_TARGET_MS=500 \
//! cargo run -p pg-engine --release --example phase5b1_stage_e
//! ```

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Instant;

use pg_am_heap::tuple::{decode_tuple, Datum};
use pg_am_heap::SlottedPage;
use pg_engine::{Engine, EngineConfig, QueryResult};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MANIFEST_NAME: &str = "phase5b1-stage-e-manifest.json";
const MANIFEST_VERSION: u32 = 4;
const DEFAULT_GRAPH_COMPONENT_NODES: u64 = 768;
const DEFAULT_TARGET_MS: f64 = 50.0;

fn default_component_nodes() -> u64 {
    DEFAULT_GRAPH_COMPONENT_NODES
}

#[derive(Debug, Clone)]
struct Config {
    data_dir: PathBuf,
    nodes: u64,
    degree: u64,
    component_nodes: u64,
    directed: bool,
    build_batch: usize,
    query_count: usize,
    buffer_bytes: usize,
    target_ms: f64,
    allow_slow: bool,
    concurrency: usize,
    reader_dml_iterations: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Manifest {
    format_version: u32,
    nodes: u64,
    degree: u64,
    #[serde(default = "default_component_nodes")]
    component_nodes: u64,
    directed: bool,
    build_batch: usize,
    query_count: usize,
    edge_count: u64,
    dataset_sha256: String,
    query_sha256: String,
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("phase5b1_stage_e: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), String> {
    let config = Config::from_env()?;
    let manifest_path = config.data_dir.join(MANIFEST_NAME);
    let existing = read_manifest(&manifest_path)?;
    let (manifest, build_ms) = match existing {
        Some(manifest) => {
            if manifest.format_version != MANIFEST_VERSION {
                return Err(format!(
                    "unsupported manifest version {} in {}",
                    manifest.format_version,
                    manifest_path.display()
                ));
            }
            if manifest.query_sha256 != query_hash(&manifest) {
                return Err(format!(
                    "query hash mismatch in {}; use a new data directory",
                    manifest_path.display()
                ));
            }
            println!(
                "{}",
                serde_json::json!({"event": "dataset_reused", "manifest": manifest})
            );
            (manifest, None)
        }
        None => {
            let (manifest, build_ms) = build_dataset(&config)?;
            println!(
                "{}",
                serde_json::json!({"event": "dataset_built", "build_ms": build_ms, "manifest": manifest})
            );
            (manifest, Some(build_ms))
        }
    };
    let _ = build_ms;
    let engine = open_engine(&config)?;
    let adjacency = validate_dataset(&engine, &manifest)?;
    engine.shutdown();
    println!(
        "{}",
        serde_json::json!({
            "event": "dataset_validated",
            "nodes": manifest.nodes,
            "edges": manifest.edge_count,
            "dataset_sha256": manifest.dataset_sha256,
        })
    );
    println!(
        "{}",
        serde_json::json!({
            "event": "environment",
            "os": std::env::consts::OS,
            "arch": std::env::consts::ARCH,
            "rustc": rustc_version(),
            "buffer_pool_bytes": config.buffer_bytes,
            "graph_component_nodes": manifest.component_nodes,
            "connected_graph": manifest.component_nodes >= manifest.nodes,
            "cold_cache_meaning": "new Engine and empty buffer pool; OS page cache is not flushed",
            "target_ms_per_query": config.target_ms,
        })
    );

    let mut violations = 0usize;
    for algorithm in ["BFS", "DFS"] {
        for direction in ["OUT", "IN", "BOTH"] {
            violations += run_combo(&config, &manifest, &adjacency, algorithm, direction)?;
        }
    }
    if config.reader_dml_iterations > 0 {
        run_reader_dml_smoke(config.reader_dml_iterations)?;
    }
    if violations > 0 && !config.allow_slow {
        return Err(format!(
            "{violations} single-thread traversal queries exceeded {:.3} ms (set PHASE5B1_ALLOW_SLOW=1 to report without gating)",
            config.target_ms
        ));
    }
    Ok(())
}

impl Config {
    fn from_env() -> Result<Self, String> {
        let data_dir = env_string(
            "PHASE5B1_DATA_DIR",
            "target/phase5b1-stage-e-graph".to_string(),
        );
        let data_dir = PathBuf::from(data_dir);
        let manifest = read_manifest(&data_dir.join(MANIFEST_NAME))?;
        let nodes = manifest
            .as_ref()
            .map_or_else(|| env_u64("PHASE5B1_NODES", 15_625), |m| Ok(m.nodes))?;
        let degree = manifest
            .as_ref()
            .map_or_else(|| env_u64("PHASE5B1_DEGREE", 64), |m| Ok(m.degree))?;
        let component_nodes = manifest.as_ref().map_or_else(
            || {
                env_u64(
                    "PHASE5B1_GRAPH_COMPONENT_NODES",
                    DEFAULT_GRAPH_COMPONENT_NODES,
                )
            },
            |m| Ok(m.component_nodes),
        )?;
        let directed = manifest
            .as_ref()
            .map_or_else(|| env_bool("PHASE5B1_DIRECTED", true), |m| Ok(m.directed))?;
        let build_batch = manifest.as_ref().map_or_else(
            || env_usize("PHASE5B1_BUILD_BATCH", 1_000),
            |m| Ok(m.build_batch),
        )?;
        let query_count = manifest.as_ref().map_or_else(
            || env_usize("PHASE5B1_QUERY_COUNT", 3),
            |m| Ok(m.query_count),
        )?;
        if nodes == 0
            || component_nodes == 0
            || !(2..=256).contains(&degree)
            || build_batch == 0
            || query_count == 0
        {
            return Err(
                "nodes/component_nodes/query_count/build_batch must be positive and degree in 2..=256"
                    .to_string(),
            );
        }
        nodes
            .checked_mul(degree)
            .ok_or_else(|| "nodes × degree overflows u64".to_string())?;
        let target_ms = env_f64("PHASE5B1_TARGET_MS", DEFAULT_TARGET_MS)?;
        if !target_ms.is_finite() || target_ms <= 0.0 {
            return Err("PHASE5B1_TARGET_MS must be finite and positive".to_string());
        }
        let concurrency = env_usize("PHASE5B1_CONCURRENCY", 1)?;
        if concurrency == 0 {
            return Err("PHASE5B1_CONCURRENCY must be positive".to_string());
        }
        let reader_dml_iterations = env_usize("PHASE5B1_READER_DML_ITERATIONS", 100)?;
        Ok(Self {
            data_dir,
            nodes,
            degree,
            component_nodes,
            directed,
            build_batch,
            query_count,
            buffer_bytes: env_usize("PHASE5B1_BUFFER_BYTES", 256 * 1024 * 1024)?,
            target_ms,
            allow_slow: env_bool("PHASE5B1_ALLOW_SLOW", false)?,
            concurrency,
            reader_dml_iterations,
        })
    }
}

fn build_dataset(config: &Config) -> Result<(Manifest, f64), String> {
    std::fs::create_dir_all(&config.data_dir)
        .map_err(|error| format!("create {}: {error}", config.data_dir.display()))?;
    let engine = open_engine(config)?;
    if engine.graph_entry("memory").is_ok() {
        return Err(format!(
            "{} contains a graph but no completed manifest; use a new data directory",
            config.data_dir.display()
        ));
    }
    let started = Instant::now();
    let create = if config.directed {
        "CREATE GRAPH memory"
    } else {
        "CREATE GRAPH memory UNDIRECTED"
    };
    exec(&engine, None, create)?;
    for first in (1..=config.nodes).step_by(config.build_batch) {
        let last = (first + config.build_batch as u64 - 1).min(config.nodes);
        let txn = engine.begin_txn().map_err(|error| error.to_string())?;
        for node in first..=last {
            exec(
                &engine,
                Some(&txn),
                &format!("GRAPH ADD NODE memory {node} PROPERTIES '{{}}'"),
            )?;
        }
        txn.commit().map_err(|error| error.to_string())?;
    }

    let edge_count = config.nodes * config.degree;
    let mut dataset_hasher = Sha256::new();
    for first in (0..edge_count).step_by(config.build_batch) {
        let last = (first + config.build_batch as u64 - 1).min(edge_count - 1);
        let txn = engine.begin_txn().map_err(|error| error.to_string())?;
        for linear in first..=last {
            let (src, dst) = edge_at(config.nodes, config.degree, config.component_nodes, linear);
            dataset_hasher.update(src.to_le_bytes());
            dataset_hasher.update(dst.to_le_bytes());
            exec(
                &engine,
                Some(&txn),
                &format!("GRAPH ADD EDGE memory {src} {dst} PROPERTIES '{{}}'"),
            )?;
        }
        txn.commit().map_err(|error| error.to_string())?;
        if first % (config.build_batch as u64 * 100) == 0 {
            eprintln!(
                "building: {}/{} edges ({:.1}%)",
                last + 1,
                edge_count,
                (last + 1) as f64 * 100.0 / edge_count as f64
            );
        }
    }
    let build_ms = started.elapsed().as_secs_f64() * 1_000.0;
    // Close the redo window so the next combo does not replay the entire
    // million-edge build WAL. Checkpoint time is deliberately outside query latency.
    engine.checkpoint().map_err(|error| error.to_string())?;
    engine.shutdown();
    let manifest = Manifest {
        format_version: MANIFEST_VERSION,
        nodes: config.nodes,
        degree: config.degree,
        component_nodes: config.component_nodes,
        directed: config.directed,
        build_batch: config.build_batch,
        query_count: config.query_count,
        edge_count,
        dataset_sha256: hex(&dataset_hasher.finalize()),
        query_sha256: String::new(),
    };
    let manifest = Manifest {
        query_sha256: query_hash(&manifest),
        ..manifest
    };
    write_manifest(&config.data_dir.join(MANIFEST_NAME), &manifest)?;
    Ok((manifest, build_ms))
}

fn run_combo(
    config: &Config,
    manifest: &Manifest,
    adjacency: &Adjacency,
    algorithm: &str,
    direction: &str,
) -> Result<usize, String> {
    let engine = std::sync::Arc::new(open_engine(config)?);
    let mut latencies = Vec::new();
    let mut throughputs = Vec::new();
    let mut hits = Vec::new();
    let mut violations = 0usize;
    for (index, start) in query_starts(manifest).into_iter().enumerate() {
        let sql = format!("GRAPH {algorithm} memory {start} {direction} MAX_DEPTH 3");
        let expected =
            expected_traversal(adjacency, algorithm, direction, start, manifest.directed);
        let batch_started = Instant::now();
        std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for _ in 0..config.concurrency {
                let engine = std::sync::Arc::clone(&engine);
                let expected = &expected;
                let sql = &sql;
                handles.push(scope.spawn(move || {
                    let result = exec(&engine, None, sql)?;
                    validate_hits(result, expected)
                }));
            }
            for handle in handles {
                handle
                    .join()
                    .map_err(|_| "graph reader thread panicked".to_string())??;
            }
            Ok::<(), String>(())
        })?;
        let elapsed_ms = batch_started.elapsed().as_secs_f64() * 1_000.0;
        let hit_count = expected.len();
        let throughput_qps = config.concurrency as f64 / (elapsed_ms / 1_000.0);
        let gate_exceeded = elapsed_ms > config.target_ms;
        latencies.push(elapsed_ms);
        throughputs.push(throughput_qps);
        hits.push(hit_count);
        // The 50 ms acceptance target is a single-thread latency metric.
        // Multi-thread runs are correctness/throughput stress, not a way to
        // smuggle a slower sequential baseline into the acceptance result.
        violations += usize::from(config.concurrency == 1 && gate_exceeded);
        println!(
            "{}",
            serde_json::json!({
                "event": "traversal",
                "algorithm": algorithm,
                "direction": direction,
                "start_node": start,
                "cache": if index == 0 { "engine-cold" } else { "warm" },
                "concurrency": config.concurrency,
                "ms": elapsed_ms,
                "throughput_qps": throughput_qps,
                "hits": hit_count,
                "over_target": gate_exceeded,
                "acceptance_gate": config.concurrency == 1,
                "stress_only": config.concurrency > 1,
            })
        );
    }
    let p99 = percentile(&mut latencies.clone(), 99);
    let max = latencies.iter().copied().fold(0.0_f64, f64::max);
    let cold_ms = latencies.first().copied();
    let mut warm_latencies = latencies.iter().skip(1).copied().collect::<Vec<_>>();
    let warm_p99 = (!warm_latencies.is_empty()).then(|| percentile(&mut warm_latencies, 99));
    let warm_max = warm_latencies.iter().copied().reduce(f64::max);
    let min_throughput = throughputs.iter().copied().reduce(f64::min);
    let max_throughput = throughputs.iter().copied().reduce(f64::max);
    println!(
        "{}",
        serde_json::json!({
            "event": "traversal_summary",
            "algorithm": algorithm,
            "direction": direction,
            "queries": latencies.len(),
            "p99_ms": p99,
            "max_ms": max,
            "engine_cold_ms": cold_ms,
            "warm_p99_ms": warm_p99,
            "warm_max_ms": warm_max,
            "min_throughput_qps": min_throughput,
            "max_throughput_qps": max_throughput,
            "hits_per_query": hits,
            "max_degree_out": manifest.degree,
            "max_degree_in": manifest.degree,
            "mean_degree": manifest.degree as f64,
        })
    );
    // Close the redo window so the next combo does not replay the entire
    // million-edge build WAL. Checkpoint time is deliberately outside query latency.
    engine.checkpoint().map_err(|error| error.to_string())?;
    engine.shutdown();
    drop(engine);
    Ok(violations)
}

fn run_reader_dml_smoke(iterations: usize) -> Result<(), String> {
    let tmp = tempfile::TempDir::new().map_err(|error| error.to_string())?;
    let engine = std::sync::Arc::new(
        Engine::open(tmp.path(), EngineConfig::new(tmp.path()))
            .map_err(|error| error.to_string())?,
    );
    exec(&engine, None, "CREATE GRAPH memory")?;
    exec(&engine, None, "GRAPH ADD NODE memory 1 PROPERTIES '{}'")?;
    exec(&engine, None, "GRAPH ADD NODE memory 2 PROPERTIES '{}'")?;
    exec(&engine, None, "GRAPH ADD EDGE memory 1 2 PROPERTIES '{}'")?;

    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for _ in 0..4 {
            let engine = std::sync::Arc::clone(&engine);
            handles.push(scope.spawn(move || {
                for _ in 0..iterations {
                    let result = exec(&engine, None, "GRAPH BFS memory 1 OUT MAX_DEPTH 3")?;
                    validate_concurrent_rows(result, 1)?;
                }
                Ok::<(), String>(())
            }));
        }
        let writer_engine = std::sync::Arc::clone(&engine);
        let writer = scope.spawn(move || {
            for offset in 0..iterations {
                let node_id = 100 + offset as i64;
                exec(
                    &writer_engine,
                    None,
                    &format!("GRAPH ADD NODE memory {node_id} PROPERTIES '{{}}'"),
                )?;
                exec(
                    &writer_engine,
                    None,
                    &format!("GRAPH ADD EDGE memory 1 {node_id} PROPERTIES '{{}}'"),
                )?;
                exec(
                    &writer_engine,
                    None,
                    &format!("GRAPH DELETE NODE memory {node_id}"),
                )?;
            }
            Ok::<(), String>(())
        });
        for handle in handles {
            handle
                .join()
                .map_err(|_| "concurrent graph reader panicked".to_string())??;
        }
        writer
            .join()
            .map_err(|_| "concurrent graph writer panicked".to_string())??;
        Ok::<(), String>(())
    })?;

    let result = exec(&engine, None, "GRAPH BFS memory 1 OUT MAX_DEPTH 3")?;
    validate_hits(
        result,
        &[(1, 0, "[1]".to_string()), (2, 1, "[1,2]".to_string())],
    )?;
    for entry in engine.indexes() {
        pg_am_btree::BTreeIndex::open(
            std::sync::Arc::clone(engine.storage().buffer_pool()),
            std::sync::Arc::clone(engine.storage().wal_writer()),
            entry.index_oid,
            entry.meta_page,
            pg_engine::ColumnType::Bytea,
        )
        .map_err(|error| error.to_string())?
        .validate()
        .map_err(|error| error.to_string())?;
    }
    engine.shutdown();
    println!(
        "{}",
        serde_json::json!({
            "event": "reader_dml",
            "readers": 4,
            "writers": 1,
            "iterations": iterations,
            "read_queries": 4 * iterations,
            "writer_nodes_inserted_and_deleted": iterations,
            "errors": 0,
            "final_result": "initial graph and indexes are valid",
        })
    );
    Ok(())
}

fn validate_concurrent_rows(result: QueryResult, start: i64) -> Result<(), String> {
    let QueryResult::Rows { rows, .. } = result else {
        return Err("concurrent traversal did not return rows".to_string());
    };
    let mut seen = BTreeSet::new();
    for row in rows {
        let Some(Some(pg_engine::Datum::Int8(node_id))) = row.first() else {
            return Err("concurrent traversal returned a non-node row".to_string());
        };
        if !seen.insert(*node_id) {
            return Err(format!("duplicate node {node_id} in concurrent traversal"));
        }
    }
    if !seen.contains(&start) {
        return Err(format!(
            "start node {start} disappeared during concurrent traversal"
        ));
    }
    Ok(())
}

#[derive(Debug, Default)]
struct Adjacency {
    out: BTreeMap<i64, Vec<(i64, i64)>>,
    inbound: BTreeMap<i64, Vec<(i64, i64)>>,
}

type ExpectedHit = (i64, i32, String);

fn expected_traversal(
    adjacency: &Adjacency,
    algorithm: &str,
    direction: &str,
    start: i64,
    directed: bool,
) -> Vec<ExpectedHit> {
    let direction = if directed { direction } else { "BOTH" };
    if algorithm == "BFS" {
        let mut queue = VecDeque::from([(start, 0, vec![start])]);
        let mut discovered = BTreeSet::from([start]);
        let mut hits = Vec::new();
        while let Some((node, depth, path)) = queue.pop_front() {
            hits.push((node, depth, json_path(&path)));
            if depth == 3 {
                continue;
            }
            for (neighbor, _) in model_neighbors(adjacency, direction, node) {
                if discovered.contains(&neighbor) {
                    continue;
                }
                let mut next_path = path.clone();
                next_path.push(neighbor);
                discovered.insert(neighbor);
                queue.push_back((neighbor, depth + 1, next_path));
            }
        }
        hits.sort_by_key(|(node, depth, _)| (*depth, *node));
        hits
    } else {
        let mut hits = Vec::new();
        let mut visited = BTreeSet::new();
        model_dfs_visit(
            adjacency,
            direction,
            start,
            0,
            &mut vec![start],
            &mut visited,
            &mut hits,
        );
        hits
    }
}

fn model_dfs_visit(
    adjacency: &Adjacency,
    direction: &str,
    node: i64,
    depth: i32,
    path: &mut Vec<i64>,
    visited: &mut BTreeSet<i64>,
    hits: &mut Vec<ExpectedHit>,
) {
    if !visited.insert(node) {
        return;
    }
    hits.push((node, depth, json_path(path)));
    if depth == 3 {
        return;
    }
    for (neighbor, _) in model_neighbors(adjacency, direction, node) {
        if visited.contains(&neighbor) {
            continue;
        }
        path.push(neighbor);
        model_dfs_visit(
            adjacency,
            direction,
            neighbor,
            depth + 1,
            path,
            visited,
            hits,
        );
        path.pop();
    }
}

fn model_neighbors(adjacency: &Adjacency, direction: &str, node: i64) -> Vec<(i64, i64)> {
    let mut deduplicated: BTreeMap<i64, i64> = BTreeMap::new();
    if direction == "OUT" || direction == "BOTH" {
        for (neighbor, edge_id) in adjacency.out.get(&node).into_iter().flatten() {
            deduplicated
                .entry(*neighbor)
                .and_modify(|current| *current = (*current).min(*edge_id))
                .or_insert(*edge_id);
        }
    }
    if direction == "IN" || direction == "BOTH" {
        for (neighbor, edge_id) in adjacency.inbound.get(&node).into_iter().flatten() {
            deduplicated
                .entry(*neighbor)
                .and_modify(|current| *current = (*current).min(*edge_id))
                .or_insert(*edge_id);
        }
    }
    deduplicated.into_iter().collect()
}

fn json_path(path: &[i64]) -> String {
    let body = path
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    format!("[{body}]")
}

fn validate_hits(result: QueryResult, expected: &[ExpectedHit]) -> Result<usize, String> {
    let QueryResult::Rows { columns, rows } = result else {
        return Err("traversal did not return rows".to_string());
    };
    if columns != ["node_id", "depth", "path"] {
        return Err(format!("unexpected traversal columns: {columns:?}"));
    }
    if rows.len() != expected.len() {
        return Err(format!(
            "traversal returned {} nodes, expected {}",
            rows.len(),
            expected.len()
        ));
    }
    for (row, expected_hit) in rows.iter().zip(expected.iter()) {
        let actual = match (&row[0], &row[1], &row[2]) {
            (
                Some(pg_engine::Datum::Int8(node)),
                Some(pg_engine::Datum::Int4(depth)),
                Some(pg_engine::Datum::Jsonb(path)),
            ) => (*node, *depth, path.clone()),
            other => return Err(format!("mistyped traversal row: {other:?}")),
        };
        if actual != *expected_hit {
            return Err(format!(
                "traversal row mismatch: got {actual:?}, expected {expected_hit:?}"
            ));
        }
    }
    Ok(rows.len())
}

fn query_starts(manifest: &Manifest) -> Vec<i64> {
    (0..manifest.query_count)
        .map(|index| ((index as u64 * 7_919) % manifest.nodes + 1) as i64)
        .collect()
}

fn query_hash(manifest: &Manifest) -> String {
    let mut hasher = Sha256::new();
    for algorithm in ["BFS", "DFS"] {
        for direction in ["OUT", "IN", "BOTH"] {
            for start in query_starts(manifest) {
                hasher.update(
                    format!("GRAPH {algorithm} memory {start} {direction} MAX_DEPTH 3\n")
                        .as_bytes(),
                );
            }
        }
    }
    hex(&hasher.finalize())
}

fn validate_dataset(engine: &Engine, manifest: &Manifest) -> Result<Adjacency, String> {
    let graph_oid = engine
        .indexes()
        .into_iter()
        .find(|entry| entry.kind == pg_engine::planner::AmKind::Graph)
        .map(|entry| entry.table_oid)
        .ok_or_else(|| "graph has no derived indexes".to_string())?;
    let store = pg_am_graph::GraphStore::open(engine.storage().data_dir(), graph_oid)
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "graph side file is missing".to_string())?;
    if store.metadata().directed != manifest.directed {
        return Err("graph directed flag disagrees with manifest".to_string());
    }

    let mut edges = BTreeMap::new();
    for kind in [
        pg_am_graph::GraphKeyKind::Out,
        pg_am_graph::GraphKeyKind::In,
    ] {
        stream_graph_keys(engine, kind, |key, tid| {
            let (record_type, neighbor, edge_id) = decode_adjacency_key(key)?;
            if record_type != pg_am_graph::GRAPH_RECORD_NODE
                && record_type != pg_am_graph::GRAPH_RECORD_EDGE
            {
                return Err(pg_am_btree::BTreeError::Corrupted(format!(
                    "adjacency key has unknown record_type {record_type}"
                )));
            }
            let item = read_heap_graph_item(engine, tid)?;
            if item.record_type != record_type || item.id != edge_id {
                return Err(pg_am_btree::BTreeError::Corrupted(format!(
                    "index key and heap row disagree for edge {edge_id}"
                )));
            }
            let heap_neighbor = if kind == pg_am_graph::GraphKeyKind::Out {
                item.src
            } else {
                item.dst
            };
            if heap_neighbor != neighbor {
                return Err(pg_am_btree::BTreeError::Corrupted(format!(
                    "index neighbor and heap row disagree for edge {edge_id}"
                )));
            }
            if record_type == pg_am_graph::GRAPH_RECORD_NODE {
                return Ok(());
            }
            let parts = edges.entry(edge_id).or_insert((None, None));
            let slot = if kind == pg_am_graph::GraphKeyKind::Out {
                &mut parts.0
            } else {
                &mut parts.1
            };
            if slot.is_some() {
                return Err(pg_am_btree::BTreeError::Corrupted(format!(
                    "duplicate {:?} entry for edge {edge_id}",
                    kind
                )));
            }
            *slot = Some(heap_neighbor);
            Ok(())
        })?;
    }

    let mut nodes = BTreeSet::new();
    stream_graph_keys(engine, pg_am_graph::GraphKeyKind::Identity, |key, tid| {
        if key.len() != pg_am_graph::key::GRAPH_IDENTITY_KEY_BYTES {
            return Err(pg_am_btree::BTreeError::Corrupted(format!(
                "identity key has {} bytes",
                key.len()
            )));
        }
        let record_type = pg_am_btree::key::decode_i32(key[..4].try_into().unwrap());
        let node_id = pg_am_btree::key::decode_i64(key[4..12].try_into().unwrap());
        if record_type != pg_am_graph::GRAPH_RECORD_NODE
            && record_type != pg_am_graph::GRAPH_RECORD_EDGE
        {
            return Err(pg_am_btree::BTreeError::Corrupted(format!(
                "identity key has unknown record_type {record_type}"
            )));
        }
        let item = read_heap_graph_item(engine, tid)?;
        if item.record_type != record_type || item.id != node_id {
            return Err(pg_am_btree::BTreeError::Corrupted(format!(
                "identity key and heap row disagree for id {node_id}"
            )));
        }
        if record_type == pg_am_graph::GRAPH_RECORD_NODE {
            if item.src != node_id || item.dst != node_id {
                return Err(pg_am_btree::BTreeError::Corrupted(format!(
                    "graph node {node_id} has mismatched identity fields"
                )));
            }
            nodes.insert(node_id);
        }
        Ok(())
    })?;
    if nodes.len() != manifest.nodes as usize
        || nodes
            .iter()
            .any(|node| *node < 1 || *node > manifest.nodes as i64)
        || (1..=manifest.nodes as i64).any(|node| !nodes.contains(&node))
    {
        return Err(format!(
            "physical node set differs from manifest: found {}, expected {}",
            nodes.len(),
            manifest.nodes
        ));
    }
    if edges.len() != manifest.edge_count as usize {
        return Err(format!(
            "physical edge count {} differs from manifest {}",
            edges.len(),
            manifest.edge_count
        ));
    }

    let mut adjacency = Adjacency::default();
    let mut out_degree = vec![0usize; manifest.nodes as usize + 1];
    let mut in_degree = vec![0usize; manifest.nodes as usize + 1];
    let mut hasher = Sha256::new();
    for (index, (edge_id, (src, dst))) in edges.into_iter().enumerate() {
        let expected_id = index as i64 + 1;
        if edge_id != expected_id {
            return Err(format!(
                "edge ID sequence diverges at position {index}: got {edge_id}, expected {expected_id}"
            ));
        }
        let src = src.ok_or_else(|| format!("edge {edge_id} is missing its out index entry"))?;
        let dst = dst.ok_or_else(|| format!("edge {edge_id} is missing its in index entry"))?;
        if src < 1 || src > manifest.nodes as i64 || dst < 1 || dst > manifest.nodes as i64 {
            return Err(format!("edge {edge_id} has an out-of-range endpoint"));
        }
        let expected = edge_at(
            manifest.nodes,
            manifest.degree,
            manifest.component_nodes,
            index as u64,
        );
        if (src, dst) != expected {
            return Err(format!(
                "edge {edge_id} endpoints ({src}, {dst}) diverge from the declared topology {expected:?}"
            ));
        }
        hasher.update(src.to_le_bytes());
        hasher.update(dst.to_le_bytes());
        out_degree[src as usize] += 1;
        in_degree[dst as usize] += 1;
        adjacency.out.entry(src).or_default().push((dst, edge_id));
        adjacency
            .inbound
            .entry(dst)
            .or_default()
            .push((src, edge_id));
    }
    if out_degree
        .iter()
        .skip(1)
        .any(|count| *count != manifest.degree as usize)
        || in_degree
            .iter()
            .skip(1)
            .any(|count| *count != manifest.degree as usize)
    {
        return Err("physical in/out degree distribution differs from manifest".to_string());
    }
    let actual_hash = hex(&hasher.finalize());
    if actual_hash != manifest.dataset_sha256 {
        return Err(format!(
            "physical dataset SHA256 {actual_hash} differs from manifest {}",
            manifest.dataset_sha256
        ));
    }
    Ok(adjacency)
}

fn stream_graph_keys(
    engine: &Engine,
    kind: pg_am_graph::GraphKeyKind,
    mut visit: impl FnMut(&[u8], pg_storage::types::Tid) -> Result<(), pg_am_btree::BTreeError>,
) -> Result<(), String> {
    let column = match kind {
        pg_am_graph::GraphKeyKind::Identity => "id",
        pg_am_graph::GraphKeyKind::Out => "src",
        pg_am_graph::GraphKeyKind::In => "dst",
    };
    let entry = engine
        .indexes()
        .into_iter()
        .find(|entry| entry.kind == pg_engine::planner::AmKind::Graph && entry.column == column)
        .ok_or_else(|| format!("graph {column} index is missing"))?;
    let index = pg_am_btree::BTreeIndex::open(
        std::sync::Arc::clone(engine.storage().buffer_pool()),
        std::sync::Arc::clone(engine.storage().wal_writer()),
        entry.index_oid,
        entry.meta_page,
        pg_engine::ColumnType::Bytea,
    )
    .map_err(|error| error.to_string())?;
    index
        .try_for_each_range(None, None, |key, tid| {
            visit(key, tid)?;
            Ok(true)
        })
        .map_err(|error: pg_am_btree::BTreeError| error.to_string())
}

#[derive(Debug)]
struct HeapGraphItem {
    record_type: i32,
    id: i64,
    src: i64,
    dst: i64,
}

fn read_heap_graph_item(
    engine: &Engine,
    tid: pg_storage::types::Tid,
) -> Result<HeapGraphItem, pg_am_btree::BTreeError> {
    let guard = engine.storage().buffer_pool().pin(tid.page_id)?;
    let page: &[u8; pg_storage::types::PAGE_SIZE] =
        guard.page().try_into().expect("frame is PAGE_SIZE");
    let bytes = SlottedPage::tuple(page, tid.slot_id)?
        .ok_or_else(|| pg_am_btree::BTreeError::Corrupted(format!("no GraphItem at {tid}")))?;
    let (_, values) = decode_tuple(bytes, &pg_am_graph::GRAPH_ITEM_COLUMNS)
        .map_err(|error| pg_am_btree::BTreeError::Corrupted(error.to_string()))?;
    let [Some(Datum::Int4(record_type)), Some(Datum::Int8(id)), Some(Datum::Int8(src)), Some(Datum::Int8(dst)), Some(properties)] =
        values.as_slice()
    else {
        return Err(pg_am_btree::BTreeError::Corrupted(
            "GraphItem has NULL or mistyped fields".to_string(),
        ));
    };
    if !matches!(properties, Datum::Jsonb(_) | Datum::External(_)) {
        return Err(pg_am_btree::BTreeError::Corrupted(
            "GraphItem properties are not JSONB or a TOAST pointer".to_string(),
        ));
    }
    if *record_type != pg_am_graph::GRAPH_RECORD_NODE
        && *record_type != pg_am_graph::GRAPH_RECORD_EDGE
    {
        return Err(pg_am_btree::BTreeError::Corrupted(format!(
            "GraphItem has unknown record_type {record_type}"
        )));
    }
    if *record_type == pg_am_graph::GRAPH_RECORD_NODE && (id != src || id != dst) {
        return Err(pg_am_btree::BTreeError::Corrupted(format!(
            "graph node {id} has inconsistent id/src/dst fields"
        )));
    }
    Ok(HeapGraphItem {
        record_type: *record_type,
        id: *id,
        src: *src,
        dst: *dst,
    })
}

fn decode_adjacency_key(key: &[u8]) -> Result<(i32, i64, i64), pg_am_btree::BTreeError> {
    if key.len() != pg_am_graph::key::GRAPH_ADJACENCY_KEY_BYTES {
        return Err(pg_am_btree::BTreeError::Corrupted(format!(
            "adjacency key has {} bytes",
            key.len()
        )));
    }
    Ok((
        pg_am_btree::key::decode_i32(key[..4].try_into().unwrap()),
        pg_am_btree::key::decode_i64(key[4..12].try_into().unwrap()),
        pg_am_btree::key::decode_i64(key[12..].try_into().unwrap()),
    ))
}

fn edge_at(nodes: u64, degree: u64, component_nodes: u64, linear: u64) -> (i64, i64) {
    let src = linear / degree + 1;
    let slot = linear % degree;
    if slot < 2 {
        // A self-loop and a duplicate self-loop exercise edge multiplicity.
        return (src as i64, src as i64);
    }
    if component_nodes >= nodes && slot == 2 {
        // The connected acceptance needs a proof of connectivity, not merely
        // one large component ID. Reserve one outgoing slot for a directed
        // ring through every node; the remaining slots keep the affine mix.
        return (src as i64, (src % nodes + 1) as i64);
    }
    // Each slot is an independent affine permutation inside one bounded
    // component. This preserves exact in/out record counts and makes the
    // 3-hop work substantial (~64K adjacency reads) without becoming a full
    // relation scan. The acceptance measures that work, not just index size.
    let component = (src - 1) / component_nodes;
    let component_start = component * component_nodes;
    let component_size = component_nodes.min(nodes - component_start);
    if component_size == 1 {
        return (src as i64, src as i64);
    }
    let local_src = src - 1 - component_start;
    let multiplier = coprime_with_nodes(slot - 1, component_size);
    let salt = (slot as u128 * 0x9E3779B97F4A7C15u128 % component_size as u128) as u64;
    let local_dst =
        ((multiplier as u128 * local_src as u128 + salt as u128) % component_size as u128) as u64;
    let dst = component_start + local_dst + 1;
    (src as i64, dst as i64)
}

fn coprime_with_nodes(mut candidate: u64, nodes: u64) -> u64 {
    while gcd(candidate, nodes) != 1 {
        candidate += 1;
    }
    candidate
}

fn gcd(mut left: u64, mut right: u64) -> u64 {
    while right != 0 {
        let remainder = left % right;
        left = right;
        right = remainder;
    }
    left
}

fn open_engine(config: &Config) -> Result<Engine, String> {
    let mut engine_config = EngineConfig::new(&config.data_dir);
    engine_config.storage.buffer_pool_size = config.buffer_bytes;
    engine_config.graph_traversal.max_results = 1_000_000;
    engine_config.graph_traversal.max_visited_nodes = 1_000_000;
    engine_config.graph_traversal.max_response_bytes = 64 * 1024 * 1024;
    Engine::open(&config.data_dir, engine_config).map_err(|error| error.to_string())
}

fn exec(
    engine: &Engine,
    txn: Option<&pg_engine::TxnHandle>,
    sql: &str,
) -> Result<QueryResult, String> {
    engine
        .exec(txn, sql)
        .map_err(|error| format!("{sql}: {error}"))
}

fn read_manifest(path: &Path) -> Result<Option<Manifest>, String> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("read {}: {error}", path.display())),
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|error| format!("decode {}: {error}", path.display()))
}

fn write_manifest(path: &Path, manifest: &Manifest) -> Result<(), String> {
    let bytes = serde_json::to_vec_pretty(manifest).map_err(|error| error.to_string())?;
    pg_storage::io::write_atomic(path, &bytes).map_err(|error| error.to_string())
}

fn percentile(values: &mut [f64], percentile: usize) -> f64 {
    values.sort_by(f64::total_cmp);
    let rank = (values.len() * percentile).div_ceil(100);
    values[rank.saturating_sub(1).min(values.len() - 1)]
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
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

fn env_string(name: &str, default: String) -> String {
    std::env::var(name).unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> Result<u64, String> {
    std::env::var(name).map_or(Ok(default), |value| {
        value
            .parse()
            .map_err(|error| format!("{name}={value:?}: {error}"))
    })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edge_stream_has_fixed_degree_self_loops_duplicates_and_hashes() {
        let nodes = 15_625;
        let degree = 64;
        let mut in_degree = vec![0usize; nodes as usize + 1];
        let mut out_degree = vec![0usize; nodes as usize + 1];
        let mut self_loops = 0usize;
        let mut seen = BTreeSet::new();
        let mut duplicates = 0usize;
        let mut hasher = Sha256::new();
        for linear in 0..nodes * degree {
            let (src, dst) = edge_at(nodes, degree, DEFAULT_GRAPH_COMPONENT_NODES, linear);
            out_degree[src as usize] += 1;
            in_degree[dst as usize] += 1;
            self_loops += usize::from(src == dst);
            if !seen.insert((src, dst)) {
                duplicates += 1;
            }
            hasher.update(src.to_le_bytes());
            hasher.update(dst.to_le_bytes());
        }
        assert!(out_degree
            .iter()
            .skip(1)
            .all(|count| *count == degree as usize));
        assert!(in_degree
            .iter()
            .skip(1)
            .all(|count| *count == degree as usize));
        assert!(self_loops >= nodes as usize * 2);
        assert!(duplicates >= nodes as usize);
        assert_eq!(hex(&hasher.finalize()).len(), 64);
    }

    #[test]
    fn result_validation_rejects_wrong_depth_or_path() {
        let result = QueryResult::Rows {
            columns: vec![
                "node_id".to_string(),
                "depth".to_string(),
                "path".to_string(),
            ],
            rows: vec![vec![
                Some(pg_engine::Datum::Int8(1)),
                Some(pg_engine::Datum::Int4(0)),
                Some(pg_engine::Datum::Jsonb("[1]".to_string())),
            ]],
        };
        assert!(validate_hits(result, &[(1, 1, "[1,2]".to_string())]).is_err());
    }

    #[test]
    fn three_hop_expansion_is_bounded_and_nontrivial() {
        let nodes = 15_625;
        let degree = 64;
        let mut adjacency = Adjacency::default();
        for linear in 0..nodes * degree {
            let (src, dst) = edge_at(nodes, degree, DEFAULT_GRAPH_COMPONENT_NODES, linear);
            adjacency
                .out
                .entry(src)
                .or_default()
                .push((dst, linear as i64 + 1));
            adjacency
                .inbound
                .entry(dst)
                .or_default()
                .push((src, linear as i64 + 1));
        }
        let hits = expected_traversal(&adjacency, "BFS", "OUT", 1, true);
        assert!(
            (700..=1_000).contains(&hits.len()),
            "unexpected bounded 3-hop expansion: {} nodes",
            hits.len()
        );
    }

    #[test]
    fn connected_component_has_ring_and_wide_three_hop_reach() {
        let nodes = 15_625;
        let degree = 64;
        let mut adjacency = Adjacency::default();
        for linear in 0..nodes * degree {
            let (src, dst) = edge_at(nodes, degree, nodes, linear);
            if linear % degree == 2 {
                assert_eq!(dst, (src as u64 % nodes + 1) as i64);
            }
            adjacency
                .out
                .entry(src)
                .or_default()
                .push((dst, linear as i64 + 1));
            adjacency
                .inbound
                .entry(dst)
                .or_default()
                .push((src, linear as i64 + 1));
        }
        let hits = expected_traversal(&adjacency, "BFS", "OUT", 1, true);
        assert!(
            hits.len() > nodes as usize / 2,
            "connected 3-hop expansion is unexpectedly small: {} nodes",
            hits.len()
        );
    }
}
