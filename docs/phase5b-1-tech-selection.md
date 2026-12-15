# Phase 5b-1 技术选型：Graph AM 与 multi-AM GC coordinator

版本：v1.51（2026-12-14）
状态：技术选型草案，供后续 coding plan 与 Stage 拆分直接引用
前置事实：Phase 1（存储/MVCC/B+Tree）、Phase 2（HNSW）、Phase 3（inverted）与 Phase 4a（SQL TP/ANN、Extended Query、TOAST、DataFusion AP、Sequence/SERIAL）已完成。当前已满足 Graph 所需的 SQL 层和 multi-AM GC 所需的 ≥2 AM 条件。Phase 2 的 24h 压测、CI coverage 与 `phase2-m6` tag 继续并行，不阻塞本阶段。

---

## §1 范围与非目标

### 1.1 本阶段交付

1. 新的 `pg-am-graph` crate：轻量邻接列表、节点/边 DML、稳定 ID、属性校验、BFS/DFS。
2. 有向图与无向图，节点属性和边属性均使用真实 `JSONB` 类型，最多 3 跳遍历。
3. `CREATE GRAPH`、Graph DML 与 `GRAPH BFS/DFS` 查询语句，复用现有事务、heap WAL、快照和 PG Wire。
4. multi-AM GC coordinator：以 `oldest_snapshot_xmin()` 为统一水位，协调 heap、B+Tree、HNSW、inverted 和 Graph 的回收。
5. online incremental vacuum：按页推进、工作去重、backpressure、后台 worker 启停，以及确定性的 `gc_once` 同步入口。
6. B+Tree 空页合并、页内 dead-space compaction、页链 generation 检查和带版本的 `PageFree` 恢复协议。
7. 百万边规模下的 3 跳基准、跨 AM 无悬空索引项、crash matrix、全量门禁和两轮对抗审查。

### 1.2 明确非目标

- Phase 5b-2 的遗忘曲线、记忆分层与 `mark_for_gc` SDK（在 GC coordinator 和 trait 稳定后开展）。
- Phase 4b 的 MultiIndexScan、RRF 与跨模态 planner。
- Phase 5a 的 TimeSeries AM，以及 Graph/Time-series into Fusion（Phase 5b-3）。
- 通用 Cypher、递归 SQL、可变长路径、图模式匹配、路径最优化、图算法库。
- 全协议 JSONB 二进制编解码、完整 JSONPath/JSON 查询算子（归 Phase 6 类型扩展）。
- 为 Graph 另建一套页面格式、WAL 事实源或 MVCC 实现；heap + WAL 仍是唯一事实源。
- 在首版实现完全无锁的 B+Tree 页合并。首版允许短的关系级写停止窗口，但必须增量、可测量，不能退回整表长时间停写。

### 1.3 与 ROADMAP 的顺序约定

本阶段严格按当前 ROADMAP 的实施序号执行：

```text
5b-1 Graph AM + multi-AM GC
  → 5b-2 forgetting/layering
  → Phase 6 protocol/isolation
  → Phase 5a TimeSeries
  → Phase 4b MultiIndexScan + planner
  → Phase 5b-3 Fusion integration + final acceptance
```

只有 5b-1 范围全部验收后，才进入 5b-2。Graph into Fusion 和 Time-series into Fusion 留到 5a 与 4b 都完成后。

---

## §2 现有扩展点与不可破坏的约束

| 已有能力 | 本阶段使用方式 | 硬约束 |
|---|---|---|
| `AccessMethod`（`pg-am-heap/src/access_method.rs`） | Graph AM 注册、build、恢复入口 | `build` 初始化 GraphStore；BFS/DFS 由拥有 heap 快照的 pg-engine adapter 执行，metadata-only `GraphStore::search` 保持响亮 `Unsupported`；`insert/delete/scan` 显式 `Unsupported`，Graph DML 只走 GraphStore API；`freshness()` 返回 `None`（同步 AM，不走 Tier 2）。禁止空 Ok、空 Vec 或伪造 heap tuple |
| heap AM、slotted page、HOT、TOAST | GraphItem 的持久化、属性外置、版本可见性 | Graph 与所有其他表共用同一 heap/WAL/MVCC 事实源 |
| B+Tree（`pg-am-btree`） | `src` / `dst` 邻接索引、空页合并与清理 | 不引入第二套邻接索引导航；先索引清理，再堆物理回收 |
| `pg-txn` Snapshot / SnapshotGuard / visibility | Graph 遍历和 GC 的旧快照保护 | 禁止 `Snapshot::everything()` 代替真实快照；Guard 覆盖完整执行流 |
| `WalTailReader` / inverted watermark | 不直接复用为 Graph 遍历；用于说明各 AM 新鲜度差异 | 同步 Graph DML 不另造 Tier 2 consumer |
| `HeapCleanup` / `PageFree` WAL family | online reclaim 的基础记录族 | 不复用无版本 free 来处理跨代页复用；需要扩展版本化 payload |
| `Engine::vacuum` / `oldest_snapshot_xmin()` | 离线算法、统一水位、确定性测试入口 | 在线与离线必须共用回收语义，不得出现两套答案 |
| SequenceManager / WAL-first sequences | Graph edge ID 分配与图级 sequence 生命周期 | 允许崩溃/回滚产生 ID 空洞，禁止重用 |
| `LogicalGraph=102` / AM OID 分配 | Graph AM 预留接口与注册 | `GRAPH_AM_OID=9880`；邻接 DML 仍走 heap WAL，不滥用 102 记录图行 |
| PG Wire Extended Query | Graph 查询、参数化 start ID 和结果描述 | JSONB 首版仅文本协议；二进制 JSONB 归 Phase 6 |
| Phase 4a `AccessExclusive` / DDL 回滚 | `CREATE GRAPH`、DROP 和目录发布 | 锁内发布、失败回滚，禁止幽灵 registry/handle |

**依赖方向**：

- `pg-am-graph` 可依赖 `pg-storage`、`pg-txn`、`pg-am-heap`、`pg-am-btree`，不得依赖 `pg-engine` 或 DataFusion。
- `pg-engine` 负责 Graph DDL、目录、事务编排、Graph DML 和 GC 调度。
- `pg-storage::gc` 只定义与具体 AM 无关的 GC 请求、工作项和统计，不能反向依赖任何 AM。
- `pg-am-hnsw` 继续保持对 `pg-am-heap` 的独立边界；GC trait 放在 `pg-storage`，不得借 GC 名义让 HNSW 依赖 heap。
- 生产依赖 `serde_json = "1"`（当前 lockfile 为 1.0.150）用于 JSONB 写入、解码和参数校验，分别登记在 `pg-am-heap`、`pg-engine`、`pg-wire`、`pg-am-graph` 的 Cargo.toml。

---

## §3 总体架构与数据流

### 3.1 Graph DML 与遍历

```text
CREATE GRAPH / GRAPH ADD NODE / GRAPH ADD EDGE
  → pg-engine 事务编排
  → GraphItem（heap relation）
  → src/dst B+Tree 邻接索引（同事务、同 WAL）
  → graph metadata + edge-ID sequence

GRAPH BFS/DFS
  → SQL parser / graph registry / snapshot
  → 邻接索引逐跳读取
  → visited + depth bound + deterministic order
  → (node_id, depth, path_json)
```

关键裁决：

- 邻接记录与索引必须同事务提交，遍历只读取当前快照可见版本。
- 遍历不得每跳全表扫描；`OUT` 走 `src`，`IN` 走 `dst`，`BOTH` 合并去重。
- 属性只在结果需要时 detoast，路径搜索本身只处理 ID，避免遍历中的大 JSON 读放大。

### 3.2 multi-AM GC

```text
DML / DDL / queries / snapshots
  → GC coordinator 获取一次 oldest_snapshot_xmin
  → per-AM collect（只读，生成 GcWork）
  → per-AM index cleanup（先 durable）
  → heap compaction / page merge / file GC（后执行）
  → relation/page generation 复核
  → 完成或按新水位重新排队
```

关键裁决：

- 水位在一次 cycle 内固定，不因新快照出现而提前回收。
- 任何 AM 的索引项清理必须先于使 TID 不可读/不可寻址的物理操作。
- 页链或关系 generation 变化时放弃本轮并重新收集，不得在旧工作项上继续回收。
- 后台与 `gc_once` 必须走同一套 collect/reclaim 实现，测试不能靠另一套简化路径通过。

---

## §4 Graph 数据模型与物理格式

### 4.1 单一 GraphItem 邻接关系

每个 graph 对应一个内部 heap relation 和 **identity/out/in 三个 B+Tree 邻接索引**：

```text
GraphItem {
    record_type: Int4,       // 1 = node, 2 = edge
    id: Int8,               // node_id 或 edge_id
    src: Int8,
    dst: Int8,
    properties: Jsonb
}

node:  record_type=1, id=src=dst=node_id
edge:  record_type=2, id=edge_id, src=source_node_id, dst=target_node_id
```

**GraphKeyCodec（当前 B+Tree 只支持单列 key，禁止假设 composite Datum）**：

```text
identity = record_type:u32 + id:u64
out      = record_type:u32 + src:u64 + id:u64
in       = record_type:u32 + dst:u64 + id:u64
```

- 字段继续使用既有 sign-flipped big-endian，保证字节序等于原生整数序。
- `identity` 同时服务 `record_type=node AND id=node_id` 的节点查重和 `record_type=edge AND id=edge_id` 的精确删除，不再依赖 src/dst 扫描。
- `out`/`in` 的物理索引序是 `(src/dst,edge_id)`，并不直接提供 `(neighbor_id,edge_id)` 顺序；遍历用受预算约束的 BTreeMap 按 `(neighbor_id,edge_id)` 归并去重。读取只取 `record_type=edge` 前缀，node 记录不会混入边结果。

选择单一 relation 而非 nodes/edges 两张表，原因：

- 节点、边和属性共享一个 WAL/快照/GC 生命周期，避免跨关系原子性协议。
- 节点删除可以在一个事务内级联删除全部关联边，杜绝 dangling edge。
- identity/out/in 三个 GraphKeyCodec 索引即可支持 OUT/IN/BOTH；`record_type` 区分节点和边，不与 HNSW 的 NodeId 或 heap TID 混用。**所有读取必须同时带 `record_type` 过滤**：节点查重/存在性用 `record_type=node AND id=node_id`，邻接与级联删除用 `record_type=edge AND (src=node_id OR dst=node_id)`，禁止把节点当成自环边。

**Graph 专用派生索引维护路径**：引擎现有 `collect_index_keys` 假设“一个索引对应一列的值”，不能直接复用于从整行派生字节键的三个 Graph 索引。Stage A 必须在 GraphStore 与 engine 的适配层提供独立维护入口，从完整 GraphItem 统一派生 identity/out/in key，并让建索引、DML 插入/更新/删除、失败补偿（loser cleanup）和 GC 清理全部复用同一 codec 与维护逻辑，禁止退化为按某一 Datum 列生成键。回收时先从尚未失效的 GraphItem 提取三套键，完成三个 B+Tree 的索引删除并 durable，之后才允许 heap compact、unlink 或 free；属性更新若三套键均未变化，HOT 同页更新不做索引删除/重插；非 HOT 更新与删除均只插入新 TID 项或保留旧项至 vacuum，避免未提交更新或删除让其他事务误判节点不存在。

`GRAPH_AM_OID=9880` 注册到 `pg_am`。Graph OID 同时是内部 heap relation OID；GraphEntry 至少包含 `oid/name/directed/first_page/edge_sequence_oid`。

### 4.2 Graph side file 与 edge ID

采用 **Graph side file** `graph/<oid>/metadata.bin`，复用 inverted analyzer/manifest 的 version+CRC+原子写入先例，**不新增 `pg_graphs` 系统表、不改 bootstrap/catalog**：

```text
GraphMetadata {
    format_version,
    oid,
    name,
    directed,
    first_page,
    edge_sequence_oid,
}
```

- `CREATE GRAPH <name> [DIRECTED|UNDIRECTED]` 在一个 DDL 事务内创建 heap relation、identity/out/in 三个邻接索引、GraphEntry、metadata.bin 和 edge-ID sequence。**graph name 必须唯一**，重名 CREATE 返回 `GraphExists`，DROP 后允许复名。
- **sequence high_water 是 edge ID 的唯一权威**，side file 不另存 `next_edge_id`，避免双事实源。GraphEntry 只引用 `edge_sequence_oid`；崩溃或回滚允许空洞，禁止重用。
- sequence 与 graph 同生命周期，DROP 时按现有 SERIAL ownership 规则清理。
- 节点 ID 由调用方提供并强制唯一；edge ID 由 engine 分配。自环合法，BFS/DFS 由 visited 防死循环。
- side file 不存在且没有对应 Graph catalog 时按无 Graph/孤儿处理；catalog 中存在 Graph relation 但 side file 缺失按 `Corrupted` fail-stop。损坏或格式版本不支持同样 fail-stop，不得从 `pg_class` 猜 Graph 类型。
- `pg_rust_relpages.first_page` 是 heap 页链权威；side file 的 `first_page` 只保存 Graph 注册快照。Stage A reopen 必须比对两处，不一致按 `Corrupted` 拒绝，禁止用 side file 覆盖目录。

这样避免改动 `SYSTEM_TABLES` 固定页 1–6 的 bootstrap 协议，也不把 Graph 元数据建立在首页读取/页链兼容性的不确定性之上。

### 4.3 JSONB 类型

新增 `ColumnType::Jsonb` 与 `Datum::Jsonb(String)`：

- 写入时通过 `serde_json::from_str` 校验，非法 JSON 响亮拒绝；保留原始合法 JSON 文本，不做键排序或数值重写。
- 作为 varlena 复用现有 TOAST，大属性值可外置。
- PG Wire 使用 JSONB OID **114** 的文本表示；二进制 JSONB 不在 5b-1 范围内。
- 参数化 Graph start ID 使用 INT8；Graph properties 使用 JSONB 文本参数。
- **DataFusion/Arrow（归 Stage B）**：在 `arrow_column`、`array_to_value`、`df_filter` 白名单注册 JSONB，仅以 **Utf8 作为 JSON 文本传输类型**；输入/输出仍做合法性校验，禁止在 engine SQL 层隐式 TEXT 转换。按 plan schema 的字段元数据识别 JSONB，只允许纯投影（含表别名、派生表、CTE）与 `IS [NOT] NULL`；比较、CAST、函数、排序、分组、窗口、JOIN key、DISTINCT/UNION/CASE 等一律返回 `Unsupported`，不得借 Utf8 偷换语义。
- **输入兼容边界**：使用 `serde_json` 默认递归深度与数值范围限制；超过限制的输入（如约 200 层嵌套或 `1e400`）即使符合 JSON 标准也会被拒绝，错误沿用 `invalid JSONB literal`，不承诺与 PostgreSQL JSONB 的全部合法输入兼容。
- **二进制结果边界**：客户端对 JSONB 列请求二进制结果格式时，整条查询返回 `Unsupported`；不像 PostgreSQL 对无二进制发送函数的类型回退文本。常用驱动的默认文本路径不受影响。
- **旧目录边界**：缺少 JSONB `pg_type` 行的旧目录不能创建存储 JSONB 列，本阶段没有补写该行的迁移路径；错误只报告该目录格式不支持 JSONB，不暗示已有迁移能力。
- `jsonb` 与 TEXT、VECTOR 一样保留为类型名关键字，不能作标识符；本阶段不额外做标识符上下文化。
- `path` 结果由 engine 生成确定性 JSON 数组，例如 `[1,4,9]`，不要求调用方重新解析节点属性。

不引入 JSONB 比较、下标、路径查询或隐式 TEXT 转换。

---

## §5 DDL、DML 与查询语法

### 5.1 最小语句集

```sql
CREATE GRAPH g DIRECTED;
GRAPH ADD NODE g 1 PROPERTIES '{"name":"A"}';
GRAPH ADD NODE g 2 PROPERTIES '{"name":"B"}';
GRAPH ADD EDGE g 1 2 PROPERTIES '{"kind":"order"}';
GRAPH UPDATE NODE g 1 PROPERTIES '{"name":"A2"}';
GRAPH DELETE EDGE g 7;
GRAPH DELETE NODE g 2;

GRAPH BFS g 1 OUT MAX_DEPTH 3;
GRAPH DFS g 1 BOTH MAX_DEPTH 2;
```

约束：

- `DIRECTED` 为默认；`UNDIRECTED` 在遍历时把边视为双向，但不复制物理边。
- 方向必须显式选择 `OUT`、`IN` 或 `BOTH`；`MAX_DEPTH` 必须显式指定为 0–3，缺省方向或深度均响亮拒绝。
- `GRAPH UPDATE NODE` 只更新节点属性；修改节点 ID 必须显式删除并重建，避免隐式级联更新。
- `GRAPH DELETE NODE` 同事务级联删除全部关联边；`GRAPH DELETE EDGE` 按 `edge_id` 精确定位。
- Graph DML 使用普通 auto-commit 或显式事务，遵守现有隐式/显式事务失败语义。

**QueryStats 与 EXPLAIN**：Graph 查询进入 SQL text path 统计，新增 `ExecutionPath::GraphTraversal`；`EXPLAIN GRAPH BFS` 输出有效 direction、requested_direction、max_depth、identity/out/in 索引及估计候选数，不得漏报或伪装成普通 SeqScan。无向图的有效方向必须为 BOTH；当前没有图统计，`est_candidates=unknown` 是明确的降级值，后续统计工作再替换为数值。

**Graph 完整性与锁协议**：`GRAPH ADD NODE`、`GRAPH ADD EDGE`、`GRAPH DELETE NODE` 在整个 DML 临界区使用 `AccessExclusive`，序列化所有同类写操作，不能只依赖 B+Tree 去重或事务隔离：

- `ADD NODE` 以 `record_type=node AND id=node_id` 查重再插入；发现重复 node ID 即返回 `InvalidArgument`，检查与插入不得离开该锁，不能把同名 edge 当成节点。
- `ADD EDGE` 以 `record_type=node AND id=node_id` 验证 `src`、`dst` 两端节点均存在，再插入；任何一端不存在都拒绝，检查与插入不得离开该锁。
- `DELETE NODE` 以 `record_type=edge AND (src=node_id OR dst=node_id)` 枚举并级联删除关联边，再删除节点；其他事务不能在其后补插新边。
- `GRAPH UPDATE NODE` 与 `GRAPH DELETE EDGE` 使用 `RowExclusive`；锁顺序统一为 **table lock → sequence lock**，禁止反向获取。`AccessExclusive` 已覆盖 Graph 完整性写临界区，不再引入未定义的 graph write gate。
- 该串行化是首版有意接受的写并发降级。必须补“并发重复节点”“ADD EDGE 对不存在节点”“DELETE NODE 与并发 ADD EDGE”三组回归，证明不会产生重复节点或 dangling edge。

### 5.2 遍历结果

内部统一返回 `GraphHit { source_tid: Tid, node_id: Int8, depth: Int4, path: Jsonb }`，当前 SQL 投影仍为 `(node_id,depth,path)`：

- `source_tid` 是 GraphItem 的 heap TID，供未来 Fusion 做统一可见性回表，不把 node_id 当作通用 TID；当前 PG Wire schema 不变。
- BFS：按 `(depth,node_id)` 输出最短路径；同层按节点 ID 升序。
- DFS：按前序输出，邻接按 `(neighbor_id,edge_id)` 升序，确保字节级可复现。
- `path` 是从 start 到当前节点的节点 ID 数组，包含 start 和当前节点。
- BFS 的 discovered 在入队前去重并限制队列规模；DFS 用最大深度为 3 的确定性递归前序，不积累重复 stack work。邻接索引用可提前停止的流式扫描，按 `(neighbor_id,edge_id)` 归并，且只读取固定宽度身份字段，不 detoast 未使用的 JSONB 属性。
- 不存在的 start、非法深度、非 Graph 名称均返回结构化错误；当前快照没有任何可见节点时按空图返回空结果集而非异常。**Stage B 必须在 engine 的执行与 EXPLAIN 两条路径都校验 graph 注册表，并把 wire 的 relation 存在性预检扩展到 `GraphBfs/GraphDfs` 及 EXPLAIN 包裹形态**；Stage 0 尚无注册表，只允许冻结计划形状，不得把当前 `EXPLAIN GRAPH ... nosuchgraph` 成功当作最终语义。
- auto-commit 遍历在锁后刷新语句快照；显式事务的只读遍历沿用原 SI 快照，锁后刷新只用于 Graph DML 的完整性检查。无向图把 OUT/IN/BOTH 都视为双向遍历，不复制物理边。

**遍历资源预算**：`GraphTraversalOptions { max_results, max_visited_nodes, max_response_bytes }` 是硬性预算，而不是“图有多大就能用多少内存”。默认上限分别为 100,000 条结果、1,000,000 个 visited 节点和 16 MiB 投影字段内容字节；构造 path、队列和响应前都先检查预算。为兼容冻结 API，`max_response_bytes` 保留原名，但它只计算十进制 `node_id`/`depth` 文本与 `path` JSON 的实际长度，**不是 Wire 帧字节或分配器内存字节**。超限返回 `Capacity`，错误消息提示减小 MAX_DEPTH 或增大配置预算，不把部分结果伪装成完整结果。预算由 engine config 提供，Wire 与普通 SQL 不开放 SQL 配置；typed `exec_with_options` 仅作为测试和高级调用方的显式逐调用覆盖。后续若支持分页，resume token 必须包含 `(direction,last_depth,last_node_id)`，且保持相同排序和去重语义。

### 5.3 Time-range query routing（接口预留）

ROADMAP 将 time-range routing 归为 Phase 4a 的 planner predicate routing。**规范化在 Stage B 实际落地**，不只是文档预留；但不提前实现 TimeSeries AM：

- `created_at BETWEEN low AND high` 规范化为 `created_at >= low AND created_at <= high`，两端均要求合法 TIMESTAMPTZ；开区间与 `NULL` 语义保持与现有 predicate 一致。
- 为未来的 `AmKind::TimeSeries` / `ScanSpec::TimeSeries` 保留注册位置，Phase 5a 落地前由精确 SeqScan 处理，不伪造 TimeSeries 路径、统计或索引结果。
- 当前 mini parser 只接受单个 `BETWEEN`，不与额外 AND 谓词组合；`BETWEEN ... AND ... AND ...` 与 `... AND ... BETWEEN ...` 两种顺序均响亮返回 `InvalidArgument`，避免双谓词 AST 静默丢弃上界。显式 `>=`/`<=` 继续支持，包括 B+Tree 路径与边界重复键；OR、跨列比较和复杂表达式沿用 Phase 4a 的精确回退，不提前扩展 planner。

---

## §6 multi-AM GC coordinator

### 6.1 合约类型（`pg-storage::gc`）

`pg-storage` 只定义与 AM 无关的类型，避免依赖倒置：

```text
GcRelation { rel_oid, first_page }
GcRequest<'a> {
    relation: GcRelation,
    horizon: TxnId,
    base_generation: u64,
    max_pages: usize,
    max_estimated_bytes: u64,
    start_after: Option<PageId>,
    clog: &'a dyn ClogAccessor,
}
GcPageWork {
    page_id: PageId,
    dead_tids: Vec<Tid>,     // 仅当前页、严格升序，受页内 slot 数硬上限约束
    estimated_bytes: u64,
}
GcWork {
    relation: GcRelation,
    horizon: TxnId,
    base_generation: u64,
    pages: BTreeMap<PageId,GcPageWork>,  // 按预算增量收集，page_id 唯一，禁止重复回收
    next_page: Option<PageId>,           // 下一批起点；None 表示收集完成
}
GcStats {
    dead_tuples,
    index_entries_removed,
    heap_pages_compacted,
    heap_pages_merged,
    heap_pages_freed,
    btree_pages_merged,                  // v1.44：只计 B+Tree 空叶合并
    btree_pages_freed,                   // v1.44：只计归还分配器的 B+Tree 页
    toast_chunks_reclaimed,
    segment_files_removed,
    work_items,
}
GcParticipant {
    fn collect(&self, request: GcRequest) -> Result<GcWork>;
    fn reclaim(&self, work: GcWork) -> Result<GcStats>;
}
```

- `collect` 只读，负责 dead-TID 与各 AM 的清理工作收集，不得修改页或索引。收集按页/字节预算增量进行，任何时刻只保留当前批次，禁止先构造全关系 `dead_tids`。`pages` 以 page_id 去重并复用同一页序执行 reclaim，禁止重复 compact/unlink/free。
- `reclaim` 执行物理操作，必须先完成对应索引清理并使其 durable，再做 heap/page/file 失效操作。
- AM 内部可以使用自己的 schema、Datum、page 格式和统计；trait 不暴露这些类型，因此 `pg-storage` 不依赖 AM。

Heap 的 `scan_dead_tuples` / `collect_index_keys` / `reclaim` 语义原样复用；`GcParticipant` 是调度外壳，不重写既有算法。

### 6.2 调度与 backpressure

- 每个 Engine 一个 GC worker，Condvar 唤醒；无任务时动态退避，关闭时停止并 join。
- 有界 `BTreeMap<relation_oid, GcWorkItem>` 去重排队。同关系工作合并时取 `min(old_horizon,new_horizon)`，**必须重新 collect，禁止直接拼接 dead set**；这样不会因采用较新 horizon 而误删旧快照仍需的版本。
- `gc_once` 与 worker 互斥执行，测试可精确驱动每个阶段。
- 大 work item 按页拆批，每批有最大页数/字节数；完成后让出执行权，避免长事务和锁等待。
- DROP、relation generation 改变或 Engine shutdown 时取消对应工作；DROP 后不得重新发布旧 handle。
- 后台异常只记日志并保留待重试状态，不能把未完成回收伪装成成功。

### 6.3 水位与 TOCTOU 复核

每轮固定一次 `oldest_snapshot_xmin()`：

1. collect 前取 horizon；所有 dead 判定使用该 horizon。
2. 索引清理前复核 relation/page generation 未变。
3. 物理回收前再次复核；若 generation 已变，丢弃该页/关系本轮工作并重新排队。
4. relation drop 时提升 generation 并取消队列；页复用必须同时通过 owner、generation 和链可达性检查。

`relation_generation` 仅在 DROP 和页链结构变化（新页入链、unlink、free）时单调递增，普通 INSERT/UPDATE/DELETE 不递增，避免持续写入让每批 GC 都作废。页复用还必须有独立 `page_generation`，不能只靠 PageId 判断新租户。

---

## §7 online heap/B+Tree 回收协议

### 7.1 通用顺序

每个页或页组遵循：

```text
collect dead + index keys
→ 各 AM 删除索引项并 durable
→ heap page compact
→ 必要时 merge empty leaf / unlink
→ generation + chain reachability 复核
→ versioned PageFree
```

此顺序同时满足 §4.1 的“索引清理先于 TID 失效”和崩溃时的可恢复性。不得先 compact 再提取 key。

### 7.2 B+Tree 空页合并的安全降级

直接删除父 downlink 与合并左右 sibling 会破坏既有 DOWN/RIGHT 锁序，因此首版采用明确的安全降级：

- 普通 dead-entry 清理和页内 compaction 按页短锁执行。
- **只有空 leaf 需要修改父 separator/downlink 时**，进入短的关系级 `AccessExclusive` 窗口，暂停该关系新写入，完成 sibling 复核、父项更新、unlink 和 `PageFreeV2`。
- 窗口按单页/单批次限制并记录最大等待与暂停时间；失败立即释放锁并保留未合并状态，不能形成半合并页。
- 空 root、目标非空、左 sibling 为空或不是精确左邻、父 downlink 缺失、目标缺少分配代际，或 relation/page generation 变化时，不做合并，只保留空 leaf。陈旧 `prev` 不允许绕过后来 split 的孪生页。
- **合并的硬前置（v1.40）**：目标为空叶且非 root；右邻与精确左邻均无 `SPLIT_INCOMPLETE`/`DELETED`；父页去掉该 downlink 后必须仍保留至少一条——**绝不删空内部页**（`find_child` 与 `validate` 都要求内部页非空）；被移除的不得是 `-infinity` 哨兵槽位。任一条不满足即返回“不可合并”（`Ok(false)`），不得报 `Corrupted`：非空目标、已变化的结构都不是损坏。
- 候选扫描沿叶链跳过当前不可合并的叶，不允许一个不可合并的叶阻塞其后的全部候选（队头阻塞）。
- **左邻只要求“存活的干净叶”**：无 `SPLIT_INCOMPLETE`/`DELETED`、level 0、`next` 精确指向目标；**允许左邻自身为空**。要求左邻非空时，某内部页合并到只剩最后一个空子叶后，它右侧所有内部页的空叶都不再有相邻的非空左邻，合并整体停摆。
- **分隔键继承（v1.40，P0）**：删除内部页 slot 0（非哨兵）的 downlink 时，被删项的分隔键必须交给顶替它的新 slot 0，即右邻向左扩展到本页的下界；online 与 redo 做同一编辑。否则剩下的首项键高于被合并的范围，该范围成为路由空隙——写下降把“内部页首键大于探针”视为 stale separator gap 而重启，向被排空范围重新插入会耗尽重启预算并以 `Unsupported` 失败。
- **锁序与右邻（v1.40，撤销 v1.39 的相反裁决）**：合并按既有 DOWN/RIGHT 顺序持锁 parent → 左邻 → 目标 → 右邻，右邻是锁序中最后一页，因此**同时修正右邻的 `prev`**不需要任何反向持锁。v1.39 “不更新右 prev”的裁决作废：被释放的 PageId 被其他关系复用后，从右邻向左的遍历会把这个外来页当作本树的叶来解析。
- 已知限制（登记）：本阶段只合并叶，不删除内部页。某内部页的子叶全部删空后，它保留最后一个空叶（承接整页范围、可正常读写、永久不可合并），内部页本身留作骨架。内部页回收留给后续 Stage。
- **`prev` 只是提示（v1.41，P0）**：split Prepare 只写孪生页的 `prev`，从不更新旧右邻的，所以合并只修复“紧邻右侧”的那一页。一个叶被分裂多次再合并之后，它其余的孪生页与原右邻都还指向这个已释放的 PageId；PageId 被其他关系复用后，凡以这些页为起点的左查——首键点查、从该叶起算的范围扫描、左边界插入、该叶自身的合并计划——都会把外来页当成本树的叶解析并以 `Corrupted` 失败，而 `validate` 通过。裁决：`prev` 只能当提示，必须能沿 `next` 走回目标才可采信；走不回去（外来页、断链、成环、超过跳数上限）一律降级为“经结构的可信查找”，不得报错。
- **可信查找（v1.41）**：从根经 downlink 定位指向目标的那张一层父页（代价是一层页数，不是全库页数），在它左侧的槽位里找一个**用键范围证明位于目标左侧**的非空叶：以目标自身（为空时取其右侧第一个非空叶）的首条目为界，只有最后一条**严格小于**界的候选才在目标左侧（`(key, tid)` 全链唯一；目标为空且右邻只有一条时，右邻恰好等于界，用 `<=` 会把它当成锚点而走到链尾）。再沿 `next` 走到目标。downlink 的槽位按 `(key, child PageId)` 排序，等值分隔键（重复键）或陈旧分隔键下与链序不一致，而被释放的 PageId 又会被下一次分裂立刻领走，所以“物理上的前一个槽位”不能直接当锚点：按它起步会走到链尾，健康树上报 `Corrupted`。
- **悲观写下降的“上交—解析—重入”（v1.41，P1）**：写下降持有根的写锁，不能自己做可信查找。遇到不可采信的提示时把请求上交，由调用方在无锁状态解析后重入。一次下降可能连续经过多个陈旧叶，解析结果必须跨重入累积（上限 16 个，超出按重启处理）；每个 pass 只记一个的话，每次都在同样的叶上重新上交，直到重启预算耗尽、插入以 `Unsupported` 失败。
- **合并计划的父页查找（v1.41）**：合并计划曾对每个空叶候选调用为崩溃恢复写的 `find_parent_page`（`for pid in 1..next_page_id` 扫全库）。现在每个被排空的内部页都留一个永久不可合并的空叶，GC 每轮都要为它们各扫一次全库；改用 `leaf_downlink`。
- 登记（不阻塞，面向后续在线合并）：叶级左跳在“放掉目标页 latch → 查左邻 → 重新 pin”之间不持有目标页。若将来合并不再由关系级 `AccessExclusive` 串行化，这个窗口里目标页可能被 unlink 甚至被别的关系复用；届时需要先引入页回收的宽限期（epoch / 延迟复用），仅靠重 pin 后再校验不够。

这是有意的正确性取舍：以可测的短停写换取父指针一致性，不在首版伪造“全锁-free B+Tree merge”。

### 7.3 `BTreePageCleanup=60` 与 `PageFreeV2` 版本化恢复

父 separator/downlink 不再放入 heap 专用 `HeapCleanup`。新增 **`BTreePageCleanup=60`**，专门承载 B+Tree 父页更新并避免混淆 redo 分派和 DPT 页分类：

```text
BTreePageCleanup {
    parent_page_id,
    parent_slot,
    new_separator_key,
    new_child_page_id,
    sibling_page_id,
    base_generation,
    post_unlink_generation,
    operation_id,
}
```

- 新占号 60 是有意的格式扩展，必须登记原因、golden bytes 和 redo 负例；既有判别值不得重编号。
- `parent_slot` 唯一定位父项，`new_child_page_id` 指定替代 downlink；`PageId::INVALID` 仅表示删除 downlink，此时 `new_separator_key` 必须为空。更新 separator 时允许空 key（最左 downlink），不得再用空 key 隐式表示删除。
- `sibling_page_id` 记录左 sibling 的 next 指针修改，Analysis/DPT 必须同时登记 parent 与 sibling，禁止只更新父页而遗漏 sibling。
- `HeapCleanup` 继续只负责 heap 页内 compact/unlink；B+Tree 父页更新只能走 `BTreePageCleanup`。
- `PageFreeV2` 仍只负责最终释放，不承担父 separator/downlink 修改。

**online 顺序（v1.40）**：

```text
注册 pending pair
→ 发布 base+1
→ 按序加锁 parent / 左邻 / 目标 / 右邻并复核计划
→ 先补齐 parent、左邻、右邻本 cycle 的 FPI（目标页不打 FPI）
→ 背靠背追加 BTreePageCleanup 与 PageFreeV2
→ 应用：摘 downlink、左邻 next、目标 DELETED、右邻 prev
→ 发布 base+2
→ 同一个 page_allocator 锁临界区内：归还页面 + 注销登记
```

- **FPI 必须先于 unlink 记录**（Stage C v1.27 的同一规则）：若 cycle FPI 落在 `BTreePageCleanup` 之后，恢复按 LSN 重放时会用摘链前的页像把父页/左邻盖回去，而页面已经归还——活树指向 freelist 上的页。
- **`BTreePageCleanup` 的 redo 完成整个 unlink**：按内容幂等摘除父 downlink；目标镜像早于记录则打 `DELETED`；若左邻仍指向目标（证明目标此刻确属本关系、尚未被复用），再从目标镜像读出右邻，重接左邻 `next` 与右邻 `prev`，并归还页面。这是“两条记录之间崩溃”不留半死页的保证——只摘 downlink 而不接回兄弟链，会让该叶永久留在链内且再也无法合并。
- **任何页只有 `pd_lsn < record.lsn` 才被解析或修改**。新于记录的镜像可能已属于后来的租户，既不能按 B+Tree 页解析，也不能据此判定损坏。父页曾是唯一的例外（v1.43 登记为“关系代际门使其不可达”）：`pd_lsn` 判断之前就遍历父页槽位并 decode downlink。v1.44 起父页的查找、编辑、盖戳与“父项是否仍存在”的复核全部在守卫内；父页镜像不早于记录时整段跳过，目标侧按其自身的守卫继续。

### 7.4 `PageFreeV2` 版本化恢复

新增版本化 payload（不改变旧 `PageFree=41` 判别值；版本写入 payload 自身）：

```text
PageFreeV2 {
    version: 2,
    relation_oid,
    page_id,
    prev_page_id,
    next_page_id,
    base_generation,
    post_unlink_generation,
    operation_id,
}
```

**operation_id 与 generation**：

- `operation_id = (relation_oid, base_generation, page_id)`，在 collect 开始时确定，不依赖额外高水位。它唯一标识同一代际、同一页的本次回收；失败重试复用同一 ID，成功后不会再次收集到已释放页。
- `base_generation` 是 collect 开始时的关系代际；`post_unlink_generation` 是 unlink 完成后的关系代际，无 unlink 时等于 `base_generation`。
- 这样 redo 能区分“compact 后的旧链状态”和“unlink 后的新链状态”，不会把本次操作自身推进的代际误判为其他写者。

**逐状态恢复协议**：

| 状态 | 崩溃后的恢复动作 |
|---|---|
| 尚未 collect | 按当前 horizon 重新 collect，不执行回收 |
| index cleanup 已 durable、compact 未 durable | 幂等重放索引清理，再 compact；不得 free |
| compact 已 durable、unlink 未 durable | 页仍在链内，只在 `base_generation` 匹配时继续 merge/unlink；不得 free |
| unlink 已 durable、PageFreeV2 未 durable | 链已跳过目标页，只有当前代际等于 `post_unlink_generation` 且 prev/next 匹配时才 free |
| PageFreeV2 已 durable | 以 `operation_id` 幂等跳过，不重复 free、不重复改链 |

补充规则：

- 若未完成操作的当前代际已不同于预期代际，说明存在其他写者或 DROP：放弃并重新 collect，不能继续 free；只有 metadata、CRC 或链结构本身矛盾时才报 `Corrupted`。
- `HeapCleanup` 先改页内容和索引，`PageFreeV2` 只做最终释放。redo 不得根据旧 payload 盲目改链，也不得把“不可达”当成“可直接 free”的唯一证据。
- heap 的 `prev_page_id` 指前驱页，`next_page_id` 指后继页；B+Tree 对应左右 sibling。父 separator/downlink 在 `BTreePageCleanup=60` 中先更新，`PageFreeV2` 只验证，不再承担父指针修改。
- compact 与 unlink 之间页仍在链内，unlink 与 free 之间页已不可达，因此任意崩溃点都只产生可重放的中间态，不会因单页提前释放而让整链断裂。
- online free 前必须复核目标 `page_generation`；redo 遇到更新的 relation generation 时按旧 operation 跳过，不得把已经复用给新租户的 PageId 再次 free。`BTreePageCleanup` 的 DPT 同时覆盖 parent、sibling 和 target 的 DELETED 标记。
- BufferPool 在 merge 首条 WAL 前注册 cleanup/free pair。Checkpoint 在 begin 后追加仍处于 pending 的 pair，保证 cleanup/free 跨越 checkpoint 时仍能补做 free 和 post-free generation；只有 post-free generation 持久化后才能注销。错误路径注销，完成路径幂等跳过，不回扫已回收 WAL 段。
- **补写与归还互斥（v1.40）**：Checkpoint 在 `page_allocator` 锁内完成“拍 freelist 快照、读 pending、补写 pair”；合并的“归还页面 + 注销登记”也在同一个锁临界区内。二者只会一前一后，checkpoint 看到的只能是“页已在快照里且登记已注销”或“登记仍在、pair 已补写且页尚未归还”之一。拆开两者会让页面落在“不在快照里、记录又在 begin 之前”的缝里，或让补写的 pair 排在该页下一次 `PageAlloc` 之后。
- `target.DELETED` 本身不是 free 的充分条件。Redo 必须同时按内容与 LSN 幂等修复父 downlink 和左 sibling next，并验证父页已无目标项、左 sibling 已跳过目标后才能 free；仅检查目标 prev/next 不足以免除新租户被旧链引用的风险。
- 连续空叶的左邻查找沿 next 正向穿越已 unlink 页，原始 prev 仅作提示。relation generation 的读取、next 计算与 meta 替换在同一写 latch 内完成，防止并发 split 丢失结构代际。
- **`PageFreeV2` 的 redo 只凭 payload 重接左右 sibling**，不从目标页读取链指针；目标页须是带 `DELETED` 的空叶且 `next` 与 payload 一致才归还，已在 freelist 上则只补发布代际。目标页新于记录直接跳过：合并只会把目标页打到 cleanup 的 LSN，更新的镜像必属后来租户。
- **关系已 DROP 的记录不过阻塞恢复（v1.40）**：redo 用 meta page 缓存定位关系；找不到 meta page（关系已 DROP、页已释放或复用）的 cleanup/free 记录视为过期直接跳过。每条记录全库扫页、或把“找不到 meta”当成硬错误，都会让恢复变慢或让库打不开。
- **代际随 checkpoint 落盘（v1.40）**：`page_generation` 与 heap relation generation 原先只在内存与 WAL 中，checkpoint 把恢复点推过那些记录后它们归零——checkpoint 之前分配的页永久不可合并并阻塞后续候选。现在 checkpoint 写 `meta/page-generations.meta` 与 `meta/heap-generations.meta`（带 checkpoint LSN），重开时与 superblock 匹配才播种；不匹配或缺失只告警，不阻塞打开。
- **代际快照的有效判据（v1.43）**：checkpoint 先写快照文件、后写 superblock，二者之间掉电会留下比 superblock 新的代际快照。要求精确相等会把它连同上个检查点之前所有页的来源一并丢掉——那些 `PageAlloc` 已不再重放，快照是唯一来源，丢了就永久不可合并。裁决：代际快照**不旧于** superblock 即可播种。更新的快照只能来自一次没走到 WAL 回收的 checkpoint，从重做点重放会把它已反映的分配器记录幂等地再放一遍。更旧的一律拒绝：期间的 WAL 可能已回收，过期的代际值还可能恰好匹配某个待重试 DROP 的备忘录。代际快照与 freelist 快照**各自独立校验**，二者先后写出，任一都可能单独缺失、损坏或滞后。`page-generations.meta` 写失败时 checkpoint 必须在推进 superblock 之前失败，否则 WAL 回收之后再无来源；它先于 freelist 文件写出，失败时磁盘上的每个文件仍与旧 superblock 一致，也不再有“freelist 已更新、代际未更新”这一掉电形态。v1.40“匹配才播种”的措辞据此作废；`heap-generations.meta` 的加载本就不校验 LSN，予以保留。
- 代际推进从 meta 记录读取权威 root/level；新 root 的发布走独立入口，不得把 handle 缓存的 root 写回 meta（Stage D 审查 P3）。
- DROP 的 GC 隔离保存并恢复提交前错误快照；失败 DROP 不得清除关系已有的 Corrupted 永久隔离。

旧 `PageFree` 继续用于历史记录；新 online merge 一律使用 V2。

### 7.5 heap 页出链与释放是一个操作（v1.45）

heap 空 page 的回收原先分两步：`HeapCleanup`（页内 compact + 前驱 `next_page` 重接）之后才 `free_page`（`PageFree`）。两步之间出错或掉电，页已不在链上却仍占着分配器的一个名额——每次命中泄漏一页（M3 §12.1 的崩溃窗口 ②，此前作为已知降级登记）。v1.45 起与 B+Tree 合并用同一套三层保证，页面只会“仍在链上”或“已出链且已归还”：

- **登记先于这对记录**：`HeapAM::unlink_and_release_page` 在写 `HeapCleanup`、`PageFree` 的任何一条之前向 BufferPool 登记；Checkpoint 在 `page_allocator` 锁内，把仍登记的 heap 出链与 B+Tree pending pair 一样在 begin 后成对补写（`HeapCleanup` + `PageFree`）。没有它，checkpoint 可能落在记录与内存释放之间：页既不在 freelist 快照里，重放窗口里又只有 `PageFree`——链上还挂着它，它却已被分配器交出去。两次代际推进此时已经落盘，登记不会活过它所欠的代际。
- **两条记录背靠背、先于任何内存生效**：两条记录都在登记之前构造好，`HeapCleanup` 与 `PageFree` 之间没有可失败步骤。
- **释放欠的代际先于这对记录落盘（v1.46）**：出链与归还各把关系代际推进一次（与 B+Tree 合并的 cleanup/free 相同），两次推进都先于这对记录写 WAL 并发布。`HeapCleanup` 一旦落盘，它的 redo 就会归还这一页——有没有 `PageFree` 都一样——所以归还所欠的代际必须已经在 WAL 里。v1.45 把两次推进排在移交之后：`HeapCleanup` 之后掉电，或移交之后、推进之前掉电，恢复出来的是“页已释放、代际还是旧值”，而登记已随移交注销，没有谁补写这两次推进。只把注销推迟到推进成功之后、并让 checkpoint 连代际一起补写，救不了没有 checkpoint 的情形——WAL 里根本没有代际记录。推进落了盘而出链没落地则无害：关系多前进一次，下一趟 GC 再推进。
- **移交之前没有可失败步骤**：这对记录之后、页交给分配器之前只有页内编辑，移交之后不再有任何步骤。出错返回不会把页留在“已出链却仍占用”的状态；代际推进失败则发生在任何东西点名这一页之前。
- **归还与注销同一锁临界区**：页进入 freelist 与注销登记在同一个 `page_allocator` 锁内完成，理由同 §7.3 的“补写与归还互斥”。
- **`HeapCleanup` 的 redo 自己归还页面**：出链一旦持久化，页就不可达，解开它的那条记录足以归还它。WAL 尾部撕裂只剩 `HeapCleanup`、或旧版本写下的单条记录，都不再留下“已出链却分配着”的页；随后的 `PageFree` 重放保持幂等。
- **redo 对补写副本幂等**：补写的 `HeapCleanup` 会遇到被第一份副本压实过的页（`pd_lsn` 低于补写记录）。所列槽位全部 `Unused` 即该状态，跳过 compact——交给 `compact` 会把这份 kill list 当成指向死空间而报错。
- **出链必空页**：在线只会出链被完全清空的页。记录的页像不新于记录、却仍有非 `Unused` 槽位，说明记录与页不一致：在重接前驱之前报 `Corrupted`，不释放仍装着元组的页。页像新于记录则已属后来租户（其 `PageAlloc` 在本记录之后），既不判定也不归还。
- **校验先于写日志**：出链路径自己写 `PageFree`，所以 `free_page` 原有的检查（无效页号、从未分配、重复释放）在登记和写 WAL 之前执行。

唯一的例外是“这对记录一条都还没写、其后也没有 checkpoint”：WAL 里没有任何点名这一页的记录，恢复什么都不做——页仍在链上、仍被占用，不泄漏，由下一趟 GC 回收。此前落盘的代际推进只是让关系多前进了至多两次。

`compact_page` 带前驱参数的调用即出链，走完整协议；没有只出链不归还的入口。

---

## §8 各 AM 的回收分工

| AM | collect/reclaim 方式 | 明确边界 |
|---|---|---|
| Heap | 复用 dead scan、HOT 分组、compact/unlink/free | 部分死亡 HOT 链不裁剪；索引清理先于 compact |
| B+Tree | 删除死 key、页内压缩、空 leaf merge | 父指针修改只走短 AccessExclusive；不做不安全的双向锁序 |
| HNSW | 复用 tombstone、redirect、dead-row channel、map 水位清理 | 不重建图、不改变既有 recall；不新增 HNSW→heap 依赖 |
| Inverted | segment merge 清除 tombstone、manifest 原子替换、水位门控回收 | 不把 posting 当 heap tuple vacuum；不跳过 durable coverage |
| Graph | 专用入口从死 GraphItem 派生 identity/out/in 三键，先令三个 B+Tree 删除 durable，再走 heap compact/unlink/free | 禁止复用普通单列 `collect_index_keys`；节点删除级联边；Graph metadata/sequence 同步回收 |

统一 coordinator 只负责调度和水位，不把各 AM 的专用回收算法扁平化成不安全的公共操作。

---

## §9 并发、DROP 与故障语义

### 9.1 快照与读者

- Graph 遍历与 GC 都使用真实 Snapshot/Guard；旧快照下被删除的节点和边仍需按该快照可见。
- 锁-free reader 在页链变化前后检查 generation，变化则重读或回退到精确路径，不能读取新租户的旧版本。
- GC 不用旧快照“帮助”新查询，所有物理删除只对最老快照之后的新读者可见。

### 9.2 DROP 生命周期

- `DROP GRAPH` 与 `DROP TABLE` 共用 commit marker → registry/handle 清理 → 文件/页面回收顺序。
- 先停止新工作并等待 in-flight traversal/GC，再清理 GraphEntry、identity/out/in 索引、GraphItem、metadata 和 sequence。
- 清理失败保持 `leak, never corruption`，以 warning 和后续 GC 重试处理；不得让旧 graph 重新出现在 registry。
- **提交后的清理不得让 DROP 失败（v1.43）**：标记一旦持久化，清理阶段的任何错误都只是告警。否则调用方拿到一个“失败”的 DROP，而表仍注册且可写：其间写入的行在下次重开时随表消失，重试 DROP 报 `pg_class` 没有 live 行，页备忘录从未写出所以整张表的页永不回收，GC 对这张活表保持隔离。提交之后的顺序固定为：移除全部活入口 → 推进关系代际 → 释放提交前已落盘的页清单（见下文“页清单两阶段落盘”）。
- **`DROP TABLE` 回收 HNSW 索引的全部页（v1.43）**：meta 页、目录链各页、目录项命名的节点页，以及 sidecar map B+Tree 的 meta 与树页。此前只回收 map 的 meta 页，3000 行向量表的 111 个相关页泄漏 77 个。页枚举由 `pg_am_hnsw::relation_pages` 提供并校验每页类型：损坏的目录项不得让 DROP 把外来页交还分配器。没有目录项命名的节点页（已登记的崩溃窗口残留）无法从结构到达，按泄漏处理。
- **`dropped-pages.bin`（v1.43）**：帧上限由 1 MiB 提到 64 MiB。此前约 8 万页就写不下，更大的表其页清单无法落盘。解码失败只告警并从空备忘录启动，不得阻塞打开。
- **页清单两阶段落盘（v1.44）**：`DROP TABLE`/`DROP GRAPH` 的页清单不再在提交后的清理里才首次落盘。**提交前**（持关系级 `AccessExclusive`）收集关系及其索引、TOAST 的页与各自 `page_generation`，连同目录 marker 一起把清单写进 `meta/dropped-pages.bin`；清单写不下则 DROP 失败，关系保持原样。**提交成功后**移除活入口、推进代际，按清单逐页核对 `page_generation` 释放，再把清单从备忘录移除并落盘。**提交失败**则丢弃清单（内存与磁盘）。**重开时**按关系 OID 是否仍在注册表裁决：仍在（marker 未提交）→ 丢弃清单，一页不释放；不在（已 DROP 而清理未完成）→ 释放。OID 永不复用，裁决不需要额外状态。目录 marker 必须与清单同在提交前写出：缺了它，当前进程里 DROP 看似成功，重开后关系以“有目录、无 side file”复活。
- **DROP 完成后清除 GC 条目（v1.44）**：物理清理结束后通知协调器清除该关系（及其 TOAST 关系）的排队、隔离与错误条目，`gc_failed_relations()` 不再把 DROP 过的关系报成 fail-stop。清除发生在仍持关系级 `AccessExclusive` 的提交后清理末尾——关系已从注册表移除，没有新批次能再为它排队——且必须等在途批次结清：已有批次出队未结清时先登记“结清后清除”，该关系已无在途批次时才清除，并丢弃批次结果——不重新入队、不重新隔离，迟到的批次错误也不再把关系隔离。批次在加锁后核对入口 OID 与工作项 OID 一致，不一致按 `TableNotFound` 丢弃，不再用新关系的入口执行旧游标。
- 新建 graph 不复用旧 OID，因此旧目录和旧 sequence 不得复活。

### 9.3 故障分类

- 可重试 I/O、锁等待和容量不足：保留工作项，按 backpressure 重试。
- 元数据、链、payload 或 generation 不一致：`Corrupted`，停止相应关系的回收，不继续扩大损坏。
- WAL 已被其他回收下界覆盖：响亮报恢复/重建错误，不能静默跳过。

---

## §10 性能与验收口径

### 10.1 必测场景

- 固定 **15,625 nodes × 64 edges = 1,000,000 edges** 的邻接图，包含自环、重复边和无向图；枢纽节点度数上限 **256**，同时记录平均/最大度数与数据/查询 SHA256，避免以无限 hub 改变验收口径。
- 同一规模分别测量 768 节点有界分量与 `component_nodes = nodes` 的连通图。连通数据集把每个节点的第 3 条出边保留为显式环边，保证最终可达性，不再仅凭较大的分量编号把多分量图误称为连通图；manifest 记录分量参数并逐边核对拓扑。
- BFS/DFS OUT/IN/BOTH、0/1/2/3 跳、空图、缺失 start、重复邻接与确定性输出；单节点零边不得出现自环，仅有 edge 记录不得误判 node 存在。
- 属性为 JSON `null`、空对象 `{}`、嵌套对象、大 JSON/TOAST、非法 JSON；SQL `NULL` 不是合法属性输入。
- 节点/边新增、更新、删除、级联删除、回滚、旧快照、DROP/重建。
- heap/B+Tree/HNSW/inverted/Graph 同时存在的跨 AM 回收。
- 长快照阻止回收、部分 HOT 链、页复用、父 separator 改变、崩溃于 compact/unlink/free 前后。
- worker 反复启停、队列上限、generation 改变、DROP 与回收竞争。

### 10.2 硬指标

| 项目 | 验收口径 |
|---|---|
| Graph 遍历 | release、固定机器与数据集 hash：768 节点有界分量的百万边存储，3 跳 **<50ms**；带显式环边的真正连通百万边图，单轮 3 跳 **<500ms**（复核后正式调整，分别报告，不得混称）。有向与无向都要测量；多轮复测按各轮最大值和全局最大值报告，任何越线都不得省略 |
| 正确性 | 无 TID 泄漏、无 dangling index entry、无跨 AM 重复回收 |
| 恢复 | crash matrix 无丢行、无重复、无半合并页、无错误页释放 |
| GC 停写 | 默认 64 页批次下，**单页合并窗口与完整 coordinator 批次窗口 p99 均 <100ms**；顺序与确定性乱序堆布局分别验收，每个索引的死键先按 `(编码键, TID)` 排序。完整批次含末批收尾和提交，记录所有 work item、关系窗口、队列长度与总回收时间，不得退化为整表长暂停 |
| 资源 | visited、队列、每批页数/字节数有界；无后台线程泄漏 |
| 一致性 | BFS/DFS 输出、目录恢复、图与索引 reopen 结果确定 |

性能数字必须记录硬件、OS、Rust 版本、数据/查询 hash、并发度和是否 warm cache。不能用微基准小图结果冒充百万边验收。

**Stage B 外部 review 性能登记（非百万边实测）**：2,000 nodes × 64 = 128,000 edges 的 release 3 跳 BFS 实测为 OUT 51ms、IN 64ms、BOTH 109ms；按相同度分布线性外推，百万边约 0.4–0.9s，是 <50ms 目标的 8–17 倍，且更大索引可能更慢。构建 128,000 边约 19 分钟（约 9ms/edge，sequence WAL+fsync 与 catalog 更新是主要成本），百万边构建可能需要约两小时。Stage E 开工前必须裁决：优化邻接读取（减少重复 pin 与未输出 `source_tid` 的 identity 点查）并为 sequence 增加批量预登记，或正式调整指标/数据集；不得把该外推当成百万边实测结果。

---

## §11 测试与 CI 注册

- 新 crate `pg-am-graph` 加入 workspace、test/clippy/rustdoc matrix 和 all-features 分支；首版不声明 loom feature。
- `JSONB` 加入 heap tuple、TOAST、pg-wire、DataFusion/Arrow 的穷尽消费面检查，不能只在 Graph 路径验证。
- Graph 测试覆盖 DDL、DML、遍历、属性、恢复、旧快照、DROP、索引一致性与百万边基准。
- GC 测试使用真实多 AM 组合，验证 `collect` 先于 `reclaim`、index cleanup durable 先于 heap invalidation、generation 复核、父指针和 PageFreeV2。
- 使用独立 coverage job（若注册），不得沿用 pg-am-hnsw 的 90% 结果。
- 最终执行 workspace 默认 feature debug/release、新 crate debug/release、DataFusion debug/release、全 feature check、逐 crate Clippy/rustdoc、MSRV 1.86、fmt 和 `git diff --check`。

---

## §12 建议 Stage 拆分

| Stage | 交付与退出条件 |
|---|---|
| Stage 0 | 冻结 GraphItem、GraphKeyCodec、JSONB、Graph side file、`GRAPH_AM_OID=9880`、SQL AST、GcRequest/GcWork、PageFreeV2、`BTreePageCleanup=60` 和 CI；golden tests 先行 |
| Stage A | Graph DDL、GraphItem 持久化、节点/边 DML、identity/out/in 索引、edge-ID sequence、事务与回滚 |
| Stage B | BFS/DFS、属性/TOAST、查询 AST 与 PG Wire、DataFusion/Arrow JSONB、GraphTraversal EXPLAIN、Time-range 规范化、确定性结果、基础 reopen |
| Stage C | GcCoordinator、`gc_once`、heap 与 B+Tree dead-entry 回收、统一水位、后台 worker |
| Stage D | 空 leaf merge、父 downlink、generation 复核、`BTreePageCleanup=60`、PageFreeV2、崩溃恢复与 DROP 生命周期 |
| Stage E | HNSW/inverted/Graph 联合回收、百万边与 3 跳基准、全 crash matrix、压力与资源测试 |
| Stage F | 全量门禁、两轮对抗审查、文档与基准归档 |

任何阶段不得用“后续再补”为由跳过索引清理顺序、快照保护、页复用校验、manifest/chain 原子性或 crash 测试。

---

## §13 备选方案与取舍

| 方案 | 选择 | 理由 |
|---|---|---|
| nodes/edges 两张表 | **否** | 级联删除和统一 GC 更复杂，需额外跨表事务不变量 |
| 单一 GraphItem relation | **是** | 节点/边/属性同事务、同快照、同 GC，邻接索引足够轻量 |
| 自研图页格式 | **否** | 现有 heap/WAL/MVCC 已提供事实源和恢复，没必要再写一套 |
| 每跳全表扫描 | **否** | 百万边 3 跳目标无法保证；src/dst B+Tree 是必要索引 |
| 全锁-free 父指针合并 | **否（首版）** | 既有 DOWN/RIGHT 锁序不支持，短 AccessExclusive 更容易证明正确 |
| 直接复用旧 PageFree | **否** | 跨代页复用需要 owner、generation、链和 operation_id 共同验证 |
| Graph DML 使用 LogicalGraph=102 | **否** | 邻接记录就是 heap 数据，102 仅保留给未来图元数据扩展 |
| Graph 与 GC 同一 crate | **否** | GC 合约必须在 `pg-storage`，避免 HNSW 被迫依赖 heap |

---

## §14 风险与开放问题（登记，不阻塞）

- **Graph DML 串行化**：三类完整性 DML 使用 `AccessExclusive`，写吞吐有明确上限；只有证明该协议正确后，才评估是否需要更细粒度的写锁，不在首版引入未定义的 graph write gate。
- **Graph 读写锁与升级死锁（v1.47 已裁决）**：显式事务的遍历持 `AccessShare` 至事务结束，`ADD NODE`、`ADD EDGE`、`DELETE NODE` 的 `AccessExclusive` 会等待；写者排队后，防饿死规则还会阻塞后续遍历、`UPDATE NODE` 和 `DELETE EDGE`。两个会话各自“先遍历再加边”会在锁升级时互等并形成死锁，检测器约 80–100ms 选出牺牲者，被杀方可重试，不是永久挂起。Stage E 选择不为该用法重写锁协议：多会话显式事务内“先查后写”明确不受支持，保留检测器与重试约束；自动提交读写及并发 DML × GC 的联合回归仍必须通过。
- **关系级短停写**：空 leaf merge 的父指针更新需要 `AccessExclusive`，这是首版明确接受的正确性降级；必须测量窗口，不能描述成完全 online/no-pause。
- **多关系 GC 头阻塞**：单 worker 简单可靠，但大关系可能拖慢其他关系；后续按公平调度和页预算优化，不提前引入多 worker 锁竞争。
- **GC 末批收尾预算边界**：页/字节预算只约束增量扫描与批内索引键处理，不包含末批 `vacuum_toast` 的主表/TOAST 全量物理扫描、随后的 chunk 物理删除及 WAL/fsync，也不包含 HNSW redirect 的全节点扫描与邻接表物化。这些收尾仍在 `AccessExclusive` 临界区内，停写时间可随表/图大小线性增长，不得宣称整个 GC 周期都是严格有界批次。
- **Graph 遍历资源**：已有结果数、visited 和投影字段内容字节硬预算，超限返回 `Capacity`，不静默截断；流式邻接只限制内存，不限制重复边/已访问边产生的 I/O，枢纽节点场景仍需确定性分页与 Stage E 重复边基准。`try_for_each_range` 在叶页读 guard 下执行回调，调用方禁止写入或重入同一 B+Tree，并保持 B+Tree→heap 的读取锁序。
- **JSONB 语义**：首版只做合法性校验和文本输出，不保证对象键序、数值精度比较或 JSONPath。
- **R2 行格式升级与多索引 backfill**：交叉引用 `docs/architecture-risks.md` R2。该 RFC 必须单独进行，不在 5b-1 顺手实施；当前 HNSW 的“仅空表可建、每表至多一个索引、不 backfill、行内单 NodeId”约束继续有效，GC coordinator 不得借此扩大范围。
- **超大图遍历**：百万边是验收规模，不是无限扩展承诺；分布式遍历、分页和更复杂图算法不在本阶段。
- **老目录兼容**：side file 不存在时按无 Graph 处理；side file 损坏或遇到未知 `GRAPH_AM_OID` 按未知 AM 处理，不能误认 B+Tree。
- **GC 批次的 `base_generation` 未复核（v1.43 登记，v1.44 裁决暂不改）**：§6.3/§7.4 要求 free 前复核，实现只在加锁后采集一次；当前合并全程持有关系级 `AccessExclusive`，且 GC 自己的释放会推进 heap 代际，直接复核会误报。放开在线合并时再设计“自己推进”与“他人推进”的区分。
- **可观测性（v1.43 登记，v1.44 部分收口）**：B+Tree 合并此前被计入 `heap_pages_merged/freed`，v1.44 起由 `btree_pages_merged/freed` 单独统计，heap 口径只记 heap 页。仍登记：`GC_ESTIMATED_BYTES_PER_PAGE = 1`；分析期 DPT 只作观测，不参与任何裁决。
- **时序回归 `background_gc_makes_progress_with_back_to_back_writers`（v1.47 已收口）**：旧回归要求后台 GC 在两个背靠背写入线程之间 10 秒内回到空闲，整套并行且机器负载较高时会把调度延迟误报为饿死。Stage E 改为直接检查锁队列顺序：GC 的 `AccessExclusive` 先排队，第二个写者的 `RowExclusive` 必须排在其后；5 秒期限仅用于挂起保护，不再用写入批次数或完成墙钟作为进度判据。该用例只做 INSERT，不经过页出链路径，不能单独当作整个 GC 周期始终有界或所有负载下性能不变的证据。
- **空叶段点查的残余代价（第四次 Stage E 复核登记）**：范围删除后，查询落在被排空叶段内的键，外部复核实测 GC 前约 21–791µs、GC 后约 6–58µs，普通点查约 4µs。GC 显著降低成本但不消除它；定位路径如何跨过连续空叶段是独立优化课题，不在本轮继续改引擎逻辑，也不得把 GC 后的点查描述为已恢复到普通键水平。
- **连通图 500ms 的负载敏感性（第四次 Stage E 复核登记）**：无测试负载串行复测时，有向五轮/无向四轮的全局最大值为 353.415/358.328ms，正式不放宽门禁也通过；外部复核有无向 519.6ms，本机并发测试与 Clippy 时有无向 653.776ms。500ms 只证明串行测量门禁，不得外推为多轮或高负载稳定保证；后续是否需要更大预算或继续优化另立裁决。
- **覆盖率**：若新增 `pg-am-graph` coverage job，需独立阈值与报告，不能借用其他 crate 的数字。

---

## §15 参考资料

- 需求与验收：`ROADMAP.md` Phase 5b（Graph AM、multi-AM GC、3 跳 <50ms、无 TID 泄漏与悬空索引项）。
- AM 接口：`crates/pg-am-heap/src/access_method.rs`。
- 邻接索引与页面：`crates/pg-am-btree/src/{index.rs,page.rs,am.rs}`。
- 堆/TOAST/MVCC：`crates/pg-am-heap/src/{heap_am.rs,slotted_page.rs,toast.rs}`。
- GC 基础：`crates/pg-engine/src/engine.rs` 的 `vacuum`、`oldest_snapshot_xmin`、HNSW dead-row channel，及 `crates/pg-am-inverted/src/segment.rs` 的 merge/coverage。
- WAL 契约：`crates/pg-storage/src/wal/record.rs`、`crates/pg-storage/src/tier2.rs`。
- Sequence/SERIAL：`crates/pg-engine/src/sequence.rs` 与 Phase 4a Stage F 验收记录。

---

## §16 修订记录

| 版本 | 日期 | 内容 |
|---|---|---|
| v1.0 | 2026-11-24 | 初稿：GraphItem、JSONB、Graph DML/BFS/DFS、multi-AM GC、online heap/B+Tree 回收、PageFreeV2、性能与 Stage 拆分。 |
| v1.1 | 2026-11-24 | 审查修复：Graph DML 增加 `AccessExclusive` 唯一性/引用完整性/级联删除临界区及锁顺序；sequence high_water 成为 edge ID 唯一权威，移除 `pg_graphs.next_edge_id` 双事实源。GC 合并改为 `min(horizon)` 后重新 collect，收集按页/字节预算增量进行，禁止全量 dead set 和拼接。遍历增加结果数、visited、响应字节硬预算及 `Capacity` 语义。PageFreeV2 改为 `base_generation`/`post_unlink_generation` 双代际模型，明确 compact、unlink、free 各崩溃点的恢复动作与 `operation_id` 派生。 |
| v1.2 | 2026-11-24 | coding plan 审查修复：GraphItem 全部读取增加 `record_type` 过滤，避免节点被当成自环边、同名 edge 被当成节点；补 Graph AM 的 `build/search/insert/delete/scan/freshness` 契约。`GcWork.pages` 改为 `BTreeMap<PageId,GcPageWork>`，collect/reclaim 共用去重页序，禁止重复回收。内部结果增加 `source_tid` 供未来 Fusion 回表，当前 SQL 投影不变。 |
| v1.3 | 2026-11-24 | 外部审查修复：以 `graph/<oid>/metadata.bin` 替代 `pg_graphs` 系统表，避开 bootstrap/catalog 改动；冻结 identity/out/in 三套 GraphKeyCodec 与 edge_id 精确删除路径。新增 `BTreePageCleanup=60` 隔离 B+Tree 父 separator/downlink 与 heap cleanup。补 JSONB Arrow 映射、Time-range Stage B 归属、Graph name 唯一性、GraphTraversal EXPLAIN、p99<100ms 合并窗口、百万边度数上限与 R2 交叉登记。 |
| v1.4 | 2026-11-24 | 深度审查修复：GC 增加页/字节预算、resume cursor 与 collect-time generation；`BTreePageCleanup` 增加 `parent_slot/new_child_page_id` 并区分空 separator 与 downlink 删除。GraphStore 创建/构建改为幂等且禁止覆盖既有 metadata；DataFusion 显式拒绝 JSONB 比较；Graph 关键字仅在 Graph 语句中保留，普通 SQL 标识符恢复兼容。 |
| v1.5 | 2026-11-24 | 裁决 generation 仅在 DROP、新页入链、unlink、free 时递增，普通 DML 不递增，页复用另用 `page_generation`，避免持续写入导致 GC 活锁。`BTreePageCleanup` 增加 `sibling_page_id` 并纳入 DPT。明确方向/MAX_DEPTH 必填及 JSON `null`/`{}` 属性语义；补 Stage 0 实现修订与依赖锁定。 |
| v1.6 | 2026-11-24 | Stage 0 复审修复：DataFusion JSONB 列判定改为按表限定，修复同名 TEXT 列被误拦并补回归；窗口 partition/order、`~`/`~~`、UNION/CASE 的 JSONB→TEXT 静默降级登记为 Stage B 遗留事项。 |
| v1.7 | 2026-11-25 | Stage 0 复审修复：放弃表名匹配与表达式形状黑名单，改为按 plan schema 字段元数据执行“纯投影 + `IS [NOT] NULL`”白名单；覆盖表别名、派生表、CTE 且保持同名 TEXT 列兼容。窗口 partition/order、`~`/`~~`、UNION/CASE 及其他 JSONB 运算统一响亮拒绝，并补端到端回归。 |
| v1.8 | 2026-11-25 | Stage 0 复审修复：inverted 清理识别共享 `.pg_rust_tmp` 与真实 spool 文件名；CreateGraph 纳入 wire DDL 规则；Stage B 明确 graph registry 对执行/EXPLAIN/wire 的存在性校验。登记 JSONB 递归/数值输入、二进制结果、旧目录和类型关键字边界；GcPageWork 要求 dead_tids 严格升序。Stage A 冻结 Graph 整行派生三键的独立索引维护路径及“索引删除 durable 先于堆失效”顺序。 |
| v1.9 | 2026-11-25 | Stage A 实现：Graph DDL、registry、DML、派生索引维护、TOAST 与恢复落地。内部关系和 sequence 命名固定，Graph 索引导用 `AmKind::Graph + Bytea`；Graph DML 锁后重取快照校验完整性，HOT 与跨页更新分别维护索引。补事务、并发、loser、vacuum crash、无向图、自环和旧快照回归，进程崩溃钩子归 `test-harness`。 |
| v1.10 | 2026-11-25 | Stage A 审查修复：补 registry 损坏负例（缺 side file、first_page 不一致、缺索引、缺 sequence），缺失 side file 的 live catalog 改为 `Corrupted` fail-stop；补并发 CREATE GRAPH 唯一性与参数化 DML/回滚。锁后重取快照保留原 curcid，修复显式事务内后续 DML 不可见先前写入的问题。 |
| v1.11 | 2026-11-25 | Stage A 深度审查修复：邻接扫描遇到非 20 字节 key 改为 `Corrupted`，避免级联删除静默漏边；side file 存在性校验同时从 Graph 索引和内部 Graph catalog relation 推导，覆盖全部索引与 side file 联合损坏。补对应回归。 |
| v1.12 | 2026-11-25 | Stage A 并发修复：非 HOT 更新只插入新 TID 项，删除也保留旧项至 vacuum，未提交操作不再隐藏已提交版本；补跨页更新与未提交删除的并发回归。图重名错误消息明确为 graph，移除恒真的 refresh_after_lock 死参数。 |
| v1.13 | 2026-11-25 | Stage A 审查收尾：新增 `GraphExists` 错误变体并保留 wire SQLSTATE 映射；并发回归改为两个事务删除同一条边，明确未提交删除的可见性语义；文档同步删除旧项保留至 vacuum。 |
| v1.14 | 2026-11-25 | Stage B 实现：BFS/DFS 确定性遍历、OUT/IN/BOTH 邻接去重、遍历预算、Graph registry 与 wire 存在性校验、Simple/Extended JSONB 结果形状、Time-range BETWEEN 归一化与 Timestamptz 参数绑定。 |
| v1.15 | 2026-11-26 | Stage B 审查修复：显式事务遍历保持原 SI 快照；无向图所有方向均双向遍历，快照空图返回固定 schema 空集。邻接改为可提前停止的流式扫描与 `(neighbor_id,edge_id)` 有界归并，BFS 入队前去重、DFS 深度受限递归，path/队列/响应预检预算并增量计数；读取不 detoast 未使用属性。预算接入 EngineConfig，typed per-call 覆盖登记为例外；校正 GraphStore/search 与邻接索引顺序契约，补真实 Simple/Extended 空/非空对拍。 |
| v1.16 | 2026-11-26 | Stage B 深度审查修复：`max_response_bytes` 明确为投影字段内容字节而非 Wire/分配器字节，错误消息补减小深度或增大预算提示；EXPLAIN 同时输出 requested/effective direction，无向图与执行一致。补 B+Tree 回调持锁契约、跨叶错误传播、删除 TOAST 块后遍历仍成功的判别性测试；登记邻接 I/O 与 est_candidates=unknown 降级。 |
| v1.17 | 2026-11-26 | Stage B 外部 review 修复：BETWEEN 与额外 AND 的两种顺序均响亮拒绝，修复上界被静默丢弃；邻居仅对事务快照不可见时跳过，物理缺失才报 Corrupted，消除 DML 锁后快照与事务原快照并存导致的误报。缺失 graph 统一为 GraphNotFound/42P01，解析器注释与 `>=`/`<=` SQL 面同步；登记 128k 边实测外推及 Stage E 前置性能裁决。 |
| v1.18 | 2026-11-26 | Stage B 二轮深度审查登记：显式事务遍历持 AccessShare 至结束会阻塞 AccessExclusive 写入，排队写者还会因防饿死阻塞后续读/RowExclusive；两会话“先遍历再加边”可形成升级死锁，检测器选牺牲者可重试。主场景影响有限，Stage B 不改代码；Stage E 前裁决细粒度锁/短读锁或明确不支持该用法。 |
| v1.19 | 2026-11-26 | Stage C 实现：落地增量 multi-AM coordinator、页/字节预算、horizon 合并重 collect、Weak 后台 worker 与 gc_once 同路径执行。Heap 页级 dead scan、Graph 三派生键、B+Tree 页内压缩（FPI）、inverted 提交后 merge、HNSW tombstone/redirect 接入；续游标区分最后已处理页与首个未处理页，避免漏页。 |
| v1.20 | 2026-11-26 | Stage C 审查修复：split-incomplete 页禁止压缩且预检查不触发 FPI，避免 pre-commit 图像覆盖 split；后台只消费显式队列以允许空闲，失败重试始终等待 100ms 背压，stop 同时等待 worker join 与手动 gc_once 互斥，避免 shutdown 竞态。 |
| v1.21 | 2026-11-26 | Stage C 深度审查修复：start/stop 通过 worker gate 串行化 join 与执行互斥，消除停止过程中重启 worker 的竞态；补 20 次反复启停回归。 |
| v1.22 | 2026-11-26 | Stage C 统计修复：`heap_pages_compacted` 改为按 HOT 分类后的真实 kill 集计数，不再把含 dead candidate 的页误报为已压缩；补部分 HOT 链回归。 |
| v1.23 | 2026-11-27 | Stage C 外部 review 修复：永久 `Corrupted` 关系在 engine 生命周期内隔离，暂时错误按 100ms 退避，`gc_once` 继续处理其他关系并汇总错误；倒排刷新失败不再回滚已提交 heap 批次。干净页计入扫描预算，显式返回最后已处理游标，避免漏页、重复末批与持锁扫描全表；索引键在 compact 前提取且 heap 只回收一次，统计使用真实结果，`manual_active` 改为 RAII，末批只有干净页时仍执行本轮 TOAST/HNSW 收尾，中间批次不做倒排刷新或全图 redirect。 |
| v1.24 | 2026-11-27 | Stage C 二轮深挖修复：普通 B+Tree 确需外部键时每批至多一次 TOAST 扫描，Graph/Inverted/HNSW 不再 detoast，离线 vacuum 同步批量化。后台锁等待可响应 stop，worker 内最后 Arc 释放跳过 self-join；暂时错误白名单重试，其余 fail-stop，错误按关系去重；在途完成不覆盖更新游标，worker unwind 隔离关系并允许重启。登记末批 TOAST/HNSW 全量收尾不受页预算约束的停写边界。 |
| v1.25 | 2026-11-30 | Stage C 三轮深挖修复：B+Tree LOCATE 直接跳最近非空左邻并缓存右侧链尾，真实重复页才报 cycle，600+ 空叶不再平方退化或假损坏。后台锁等待改回 FIFO `acquire_timeout`，保留 stop 中断且避免写者下饿死；在途请求完整保留新 horizon，HNSW 保留结构化 StorageError。批量 detoast 按 valueid 建索引并只复制目标 chunk，离线 vacuum 同样按需触发。成功批次清除暂时错误，隔离原因独立持久保存；auto_commit op unwind 增加 best-effort abort/undo/锁释放。末批边界补充实际 chunk 删除与 WAL/fsync 成本。 |
| v1.26 | 2026-11-30 | Stage C 四轮复核修复：GC 批次在表锁后注册快照并直接使用当前最老快照，worker 与 `gc_once` 真正互斥，消除并发 GC 快照相互钉住水位导致的新删除漏回收；reset 使用新 horizon。普通 B+Tree 外部键不再重建键值，GC 与离线 vacuum 都跳过无效 detoast。补并发一次回收和锁原语单测。 |
| v1.27 | 2026-11-30 | 历史边界修复（早于 Stage C）：大键叶被删到 0–1 个活条目后，死空间可能阻止再次插入并触发 `<2 entries` split 错误。pessimistic insert 在分配 split 右页前先利用现有写 guard 与 FPI 就地压缩并重试，避免把合法空叶当成损坏；2500 字节键全删后连续三次重插均通过。 |
| v1.28 | 2026-11-30 | P0 恢复与 split 空间复核：内联压缩、`compact_page` 和 SplitCopy 左页压缩统一在压缩后追加整页 FPI，禁止恢复先在旧布局重放后续插入导致 page full。SplitCopy 同时回收左页死空间；pending 分割点优先给右半保留一个 pending entry 的空间，避免右半立即再次 split。大键纯插入 200 行及 bulk build 后续插 400 行均呈对数树高，两个无 checkpoint 崩溃恢复场景通过。 |
| v1.29 | 2026-12-01 | 既有重复键页复用 P1 修复：freelist 复用后 child PageId 不再等于兄弟链顺序，写下降在右叶候选缺少 downlink 时沿父层双向 sibling 链定位实际父页，不再每次从根重试。保留既有查询候选顺序，不改变 on-disk downlink 格式。bulk build 重复键索引全删、GC 后连续重插 3000 行全部成功。 |
| v1.30 | 2026-12-01 | 重复键复核收尾：正常写路径改用 `find_child_for_insert` 选最左重复候选，避免正常插入依赖父层搜索；级联父页校验回退用右向 next 与 `nearest_nonempty_left_on` 跳陈旧 prev，左移先 drop 再取锁。覆盖 2500 字节重复键 2000 行、纯重复键 3000 行及唯一/重复混合键 6000 行重插，全部通过且不再触发 256 次重试或父节点校验失败。 |
| v1.31 | 2026-12-01 | 第三轮复核纠正：撤销最左候选和位置落边/槽位，恢复原有叶定位、父 split 落边及 lower_bound。`validate` 按真实 key 比较并允许重复 key 的 TID/child PageId 逆序，以真实兄弟链范围校验为准，避免把页复用造成的合法逆序当成损坏。保留 nearest_nonempty_left 回退。大键、纯重复及混合键重插均通过 validate。 |
| v1.32 | 2026-12-01 | loom 模型只检查锁编排，不检查崩溃耐久性；页分配器扩容 fsync 与其他 setup-path fsync 一样在 `cfg(loom)` 下跳过，避免每次交错执行真实 F_FULLFSYNC。该裁剪不减少锁调度点；preemption-2 两模型全绿，测试体约 217 秒。 |
| v1.33 | 2026-12-02 | 第四轮复核修复：叶层左走改用 `nearest_nonempty_left_chain`（跨过已删空的 prev 提示直至链头，并防 prev 成环），消除 bulk-built 重复键索引删尾段后查找返回 0 行的回归；`validate_page` 页内条目恢复严格 `(key, tid)` / `(key, child)` 全序，仅跨页范围检查允许页复用带来的 child PageId 与兄弟链顺序差异；两个直接构造页内逆序的负例确认校验不会重新放宽。`btree_loom` 在无 I/O 监控抢占时实测约 116 秒（并行）/169 秒（串行），高频 TempDir 抖动受 macOS `fseventsd`/安全扫描限速时耗时显著拉长。 |
| v1.34 | 2026-12-02 | 左链搜索返回的是非空页 ID 而非持续持有的 guard，调用方重新 pin 时该页可能已被并发删空。POSITION 遇此情况从空页继续重查，pessimistic 写下降返回 Retry；禁止对 0 条目页执行 `count - 1`，与既有 slot-0 路径的重试语义一致。 |
| v1.35 | 2026-12-02 | Stage D generation 持久化裁决：B+Tree meta V2 为 18 字节，追加 `relation_generation: u64`，旧 10 字节记录按 0 读取；根与结构变化共用最后一条 meta 的代际，不用进程启动 LSN 冒充关系代际。`page_generation` 不复用 `pd_lsn`，而取单调的 `PageAlloc` LSN，随 allocator 在线分配和 redo 恢复；free 清除，复用时获得新值。缺代际的历史页采取保守不合并。 |
| v1.36 | 2026-12-02 | Stage D meta 协议定稿：`BTreeMetaUpdate=61` 承载 `meta_page/root_page_id/tree_level/relation_generation`，redo 与在线路径都以一条 WAL 替换最新记录，DPT 跟踪 meta 页。replace 必须是 remove LP → `BtreePage::compact` → insert，不能只做删除后插入；`BTreeMetaUpdate` 先于对应 split Commit 发出，使崩溃只产生“代际超前而结构未提交”的保守中间态。 |
| v1.37 | 2026-12-02 | Stage D 最终恢复裁决：meta V2 扩为 26 字节并显式携带 relation OID；heap relation generation 使用 `GcGenerationUpdate=62`。空叶合并要求精确非空左邻，cleanup/free 分别推进代际；`BTreePageCleanup` 同时覆盖 parent、sibling 与 target DPT，redo 保持既有 checkpoint redo 起点；页复用后的旧 PageFreeV2 直接跳过。DROP 采用 catalog marker 提交后物理清理，派生索引整树页、GraphItem、sequence、side file 同步退役，在途 GC 完成时不得重新入队。 |
| v1.38 | 2026-12-03 | Stage D 审查恢复补充：pending merge 的 cleanup/free pair 由 Checkpoint 在 begin 后追加，不依赖 pre-begin WAL 回溯；cleanup 与 free 任一点跨 checkpoint 后都可完成，post-free generation 不丢失。DROP 先删活入口，物理页通过 `meta/dropped-pages.bin` 持久化并按 page generation 重试；已 free 页幂等移除，已复用页不释放，失败 DROP 解除其专属 GC 隔离。 |
| v1.39 | 2026-12-03 | Stage D 深度复核裁决：DELETED 标记不是 free 的充分条件，父 downlink 与 sibling next 必须按内容和 LSN 幂等修复、验证后才能释放；连续空叶通过 next 正向寻找非空左邻，不更新右 prev 也无需反向持锁。relation generation 的 next 在 meta 写锁内计算。DROP 使用 GC 错误快照恢复，永久错误不被失败 DROP 覆盖或删除。 |
| v1.40 | 2026-12-03 | Stage D 对抗审查修复裁决。**撤销 v1.39 “不更新右 prev 也无需反向持锁”**：合并按 DOWN/RIGHT 持锁 parent → 左邻 → 目标 → 右邻，同时修正右邻 `prev`。新增硬前置：绝不删空内部页、不移除 `-infinity` 哨兵、非空目标返回不可合并而非 `Corrupted`、候选扫描跳过不可合并叶。online 顺序固定为“加锁复核 → 先补 FPI → 背靠背追加 cleanup/free → 应用 → base+2 → 归销同锁”；`BTreePageCleanup` redo 在左邻仍指向目标时完成整条 unlink 并归还页面，`PageFreeV2` redo 只凭 payload 重接且对任何页先判 `pd_lsn`，目标新于记录即跳过。Checkpoint 在 `page_allocator` 锁内读 pending 并补写。redo 缓存 meta page，关系已 DROP 的记录直接跳过。`page_generation` 与 heap 代际随 checkpoint 写入 `meta/page-generations.meta`、`meta/heap-generations.meta` 并在重开时播种。DROP TABLE / DROP GRAPH 同时回收 B+Tree 索引页与 TOAST 链。新增裁决：删除内部页 slot 0 的 downlink 时分隔键交给顶替项，否则被合并范围成为路由空隙、重新插入耗尽重启预算；合并的左邻允许为存活的空叶，否则内部页仅剩的空子叶会卡住其右全部合并。登记限制：本阶段不删除内部页。 |
| v1.41 | 2026-12-04 | Stage D 复核补充裁决：`prev` 只是提示，必须能沿 `next` 走回目标才采信，否则降级为经 downlink 与 `next` 的可信查找（代价为一层页数），不得报 `Corrupted`。可信查找的锚点必须用键范围证明在目标左侧——downlink 槽位按 `(key, child PageId)` 排序，等值分隔键下与链序不一致。悲观写下降把不可采信的提示上交、无锁解析后重入，解析结果跨重入累积（一次下降可经过多个陈旧叶）。合并计划的父页查找由全库扫描改为 `leaf_downlink`。登记：叶级左跳的无 latch 窗口依赖合并的关系级 `AccessExclusive`，在线合并前需先引入页回收宽限期。 |
| v1.42 | 2026-12-04 | Stage D 深入审查：更正 v1.41 可信查找的锚点判据——候选的最后一条必须**严格小于**界（`(key, tid)` 全链唯一）。目标为空时界取其右侧第一个非空叶的首条目，该叶只有一条时恰等于界，`<=` 会把它当成锚点，走到链尾也回不到目标。 |
| v1.43 | 2026-12-04 | Stage D 深入审查修复（三个 P1 均已端到端复现）：**代际快照的有效判据**——不旧于 superblock 即可播种，与 freelist 快照各自独立校验，代际文件写失败时 checkpoint 在推进 superblock 之前失败。此前检查点第 8、9 步之间掉电（或 8a、8b 之间掉电、或代际文件一次写失败）会让上个检查点之前分配的页永久失去来源、从此不可合并。**提交后的清理不得让 DROP 失败**——`drop_table_storage` 改为先尽力争集页清单、再移除全部活入口、其后只告警；此前三个 `?` 位于注册表移除之前，DROP 报错但标记已持久化，表仍可写、其间写入的行在重开时丢失、重试报 `Corrupted`、页永不回收。**`DROP TABLE` 回收 HNSW 索引的全部页**——新增带类型校验的 `pg_am_hnsw::relation_pages`，此前 HNSW meta/目录/节点页与 map 树页全部泄漏。`dropped-pages.bin` 帧上限 64 MiB，解码失败不阻塞启动。登记未修：DROP 提交到备忘录落盘之间的窗口、GC 隔离表永久条目（及其与“按 OID 键控、按名字加锁”的关系）、heap 出链到释放之间无补写、`base_generation` 未复核、可观测性与 DPT。 |
| v1.44 | 2026-12-07 | Stage D 第三轮审查修复（两个 P2 与两项顺手修，各有回归与回退实验）：**页清单两阶段落盘**——DROP 在提交前持锁收集页与 `page_generation` 并落盘，提交后释放，提交失败丢弃，重开按 OID 是否仍在注册表裁决；此前清单在提交后才首次落盘，其间掉电整表页成孤儿。**redo 父页守卫**——`BTreePageCleanup` 对父页的槽位解析、编辑与“父项是否仍存在”的复核全部移入 `pd_lsn` 守卫，新于记录的父页镜像不再按本 operation 解析。**DROP 完成后清除 GC 条目**——在途批次结清后清除排队/隔离/错误条目并丢弃批次结果，批次加锁后核对入口 OID。**统计口径**——新增 `btree_pages_merged/freed`。接入两阶段时引入过一个回归并当场查清：`DROP GRAPH` 丢了目录 marker，当前进程不可见、重开后图以“有目录关系无 side file”复活；已补回并加图侧崩溃回归。按裁决不改、继续登记：heap 出链到释放之间无补写（Stage E 连同崩溃注入）、`base_generation` 未复核（放开在线合并前再设计）。 |
| v1.45 | 2026-12-09 | heap 页出链与释放补做（Stage D 第四轮，原 v1.43 登记的 P3 改为修复）：空 page 的出链与归还改为一个操作——`HeapAM::unlink_and_release_page` 先向 BufferPool 登记 `HeapCleanup`，两条记录（`HeapCleanup`、`PageFree`）背靠背追加且先于任何内存生效，Checkpoint 对仍登记的出链在 begin 后成对补写，页归还与注销在同一 `page_allocator` 锁内完成，关系代际的发布放在移交之后（两条记录之后、移交之前没有可失败步骤）；`HeapCleanup` 的 redo 自己归还它解开的页，并对补写副本幂等（已压实的页跳过 compact）。出链记录若仍留着非 `Unused` 槽位则报 `Corrupted`，不释放装着元组的页。此前“unlink 后未 free”每次命中泄漏一页。新增回归：AM 级崩溃窗口矩阵（4 个停点 × 有无 checkpoint）、复用页不被重放释放、校验先于写日志、代际发布失败不搁浅页面，以及引擎级 GC 出链的崩溃注入。另登记：时序回归 `background_gc_makes_progress_with_back_to_back_writers` 在负载均值 8 以上整套并行时会失败（单独、串行通过），Stage E 裁决。；代际与记录的先后由 v1.46 更正。 |
| v1.46 | 2026-12-09 | heap 出链的 post-free 代际先于记录落盘（Stage D 第四轮复核修复）：v1.45 把两次代际推进排在移交之后、且在推进之前就注销登记，`HeapCleanup` 落盘后其 redo 即归还页面，恢复会落在“页已释放、代际仍是旧值”，没有谁补写推进。现在两次推进（出链、归还各一次）在登记与两条记录之前写 WAL 并发布，恢复只会落在“页仍在链上”或“页已归还且代际恰为 base + 2”两种状态；登记因此不会活过它所欠的代际，checkpoint 的补写不变。只推迟注销并让 checkpoint 连代际一起补写不够：没有 checkpoint 时 WAL 里没有代际记录。新增两个停点，AM 级矩阵 12 格、引擎级 6 停点均同时断言页与代际。 |
| v1.47 | 2026-12-10 | Stage E 前置与首批裁决：不支持多会话显式事务“先遍历后写入”，保留死锁检测，不重写锁协议。Graph edge sequence 使用“已发行值 + 持久化预留上界”双高水位，每 64 个 ID 预留一次，崩溃/重开允许空洞但禁止复用；普通 sequence 不变。Graph 可见性/HOT/定宽读取共用一次 pin。倒排 WAL 刷新只有在非 HOT 旧版本时才跳过，HOT 链根文档不因后继版本被误删。后台 GC 防饿死断言改为确定性的 FIFO 锁队列顺序检查。新增可复现百万边与 GC 基准，128k 边 18 次 3 跳均低于 50ms，GC smoke 单叶合并 p99 0.084ms；有向与无向百万边共 36 次 3 跳全部低于 50ms，默认 10,000 行 GC 单叶合并 p99 为 0.087ms；workspace 全量回归、十个 crate 的 Clippy/rustdoc 与 MSRV 1.86 均通过，Stage E 完成。 |
| v1.48 | 2026-12-10 | Stage E 复核裁决：Graph edge sequence 的批量预留在上界处截断而非提前耗尽；manifest 复用必须重新核对物理节点、边、度数和 hash，遍历结果与独立 BFS/DFS 模型逐行一致。百万边使用 768 节点有界分量，避免过弱拓扑和全图扫描两种偏差。GC 合并窗口由 coordinator 记录，首页含锁与批次工作、后续页独立计时，历史容量 1,024；防饿死回归同时检查错误与隔离状态。最终 v4 有向与无向百万边验收及无放宽正式复跑均通过，相关回归与静态门禁全部通过。 |
| v1.49 | 2026-12-11 | Stage E 二次复核裁决：GC p99 必须来自足够的真实 coordinator 样本，并显式报告历史丢弃数；默认 4 个关系、单页批次，得到 60 个样本。Graph 验收必须支持并发 reader 和 reader×DML，manifest 复用必须交叉验证索引 key 与 GraphItem heap 行，未知 record_type 直接判损坏。最终有向与无向百万边单线程 3 跳全部低于 50ms，四线程压力与 reader×DML 无错误；GC 60 个真实样本 p99 为 7.888ms。相关回归与静态门禁全部通过，二次复核修复完成。 |
| v1.50 | 2026-12-11 | Stage E 三次性能复核：重新打开此前的“完成”结论。`DeleteHint` 在右跳后仍记录起始空叶，导致每个已不存在的索引键都重扫整段空叶；现记录实际检查页，且后续写锁与 WAL 也使用该页。默认 64 页批次增加完整 work-item 窗口（含末批收尾和提交）及队列/关系维度，每关系每批最多合并 16 个空叶；4×50,000 行实测 640 个单页合并样本 p99=5.372ms、40 个完整批次 p99=19.303ms，均无历史丢弃，低位点查中位数由 28.542µs 降至 7.667µs。Graph 遍历只解定宽身份字段与 varlena 信封，不再逐边解析 JSONB，并以哈希集合保持相同输出顺序。连通验收使用显式环边保证最终连通，不能再把 768 节点分量冒充无条件百万边指标；优化后连通 BFS 最大约 394ms，因此正式把该场景目标调整为 500ms，同时保留有界分量 50ms 门禁。4×200,000 行复测得到 2,368 个合并样本 p99=6.245ms、148 个完整批次 p99=17.857ms（最大值 27.033ms），队列最终为空且历史无丢弃。续跑又发现普通 DML 复用只读 hint 路径会在读锁升级写锁的窗口内产生 `EntryNotFound`，现普通 `delete()` 恢复写锁优先，仅 GC 幂等清理使用 hint；`m2c_deadlock_injection_stress` 已通过。 |
| v1.51 | 2026-12-14 | Stage E 第四次复核：普通 B+Tree、Graph 派生索引与 HNSW map 的死键均按 `(编码键, TID)` 排序后清理，避免乱序堆布局反复完整下降；`delete_with_hint` 的 WAL 与删除使用写锁下重算且越界检查的槽位，并要求关系级排他调用。补乱序布局 buffer-hits 判别回归与读锁升级窗口回归。§14 新登记空叶段点查残余代价；连通图验收改按多轮最大值报告，不把单轮 500ms 通过写成稳定保证。 |
