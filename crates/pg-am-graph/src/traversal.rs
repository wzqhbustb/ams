//! Traversal request and hard resource-budget contracts.

use crate::error::{GraphError, Result};
use crate::model::{GraphDirection, MAX_GRAPH_DEPTH};

/// Default maximum number of returned hits.
pub const DEFAULT_MAX_RESULTS: usize = 100_000;
/// Default maximum number of visited nodes.
pub const DEFAULT_MAX_VISITED_NODES: usize = 1_000_000;
/// Default maximum projected result-value payload size.
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

/// Traversal algorithm selected by SQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphTraversalAlgorithm {
    /// Breadth-first search with shortest-path output.
    Bfs,
    /// Depth-first search with deterministic preorder output.
    Dfs,
}

/// Hard budgets supplied by engine configuration, never SQL syntax. The
/// engine's typed `exec_with_options` API is an explicit per-call override for
/// tests and advanced callers; Wire always uses the engine configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphTraversalOptions {
    /// Maximum number of hits before returning `Capacity`.
    pub max_results: usize,
    /// Maximum number of visited nodes before returning `Capacity`.
    pub max_visited_nodes: usize,
    /// Maximum projected result-value payload bytes before returning
    /// `Capacity`: decimal `node_id` and `depth` text plus the JSON `path`.
    /// This is not a Wire-frame or allocator-memory byte limit.
    pub max_response_bytes: usize,
}

impl Default for GraphTraversalOptions {
    fn default() -> Self {
        Self {
            max_results: DEFAULT_MAX_RESULTS,
            max_visited_nodes: DEFAULT_MAX_VISITED_NODES,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
        }
    }
}

/// Fully typed BFS/DFS request executed by pg-engine's graph adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphTraversalRequest {
    /// BFS or DFS.
    pub algorithm: GraphTraversalAlgorithm,
    /// Existing node at which traversal starts.
    pub start_node_id: i64,
    /// Adjacency direction.
    pub direction: GraphDirection,
    /// Inclusive depth limit in `0..=3`.
    pub max_depth: u32,
    /// Hard resource budgets.
    pub options: GraphTraversalOptions,
}

impl GraphTraversalRequest {
    /// Construct a request after enforcing the frozen depth range.
    pub fn new(
        algorithm: GraphTraversalAlgorithm,
        start_node_id: i64,
        direction: GraphDirection,
        max_depth: u32,
        options: GraphTraversalOptions,
    ) -> Result<Self> {
        if max_depth > MAX_GRAPH_DEPTH {
            return Err(GraphError::InvalidArgument(format!(
                "graph depth {max_depth} exceeds {MAX_GRAPH_DEPTH}"
            )));
        }
        Ok(Self {
            algorithm,
            start_node_id,
            direction,
            max_depth,
            options,
        })
    }
}
