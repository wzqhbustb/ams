# Phase 5b-1 Coding Plan：Graph AM 与 multi-AM GC coordinator

版本：v1.53（2026-12-15）
依据：`docs/phase5b-1-tech-selection.md` v1.51（含 Graph side file、GraphKeyCodec、Graph 完整性、增量 GC 预算、双代际 PageFreeV2）
前置：Phase 1/2/3 与 Phase 4a 已完成并合入。Phase 2 的 24h 压测、CI coverage、`phase2-m6` tag 并行推进，不阻塞本计划。

---

## 硬约束（贯穿所有 Stage，违反即返工）

1. **heap + WAL 是唯一事实源**：GraphItem 与所有索引变更必须同事务、同 WAL；不得另建图专用事实源或绕过快照。
2. **Graph 完整性必须在锁内成立**：`ADD NODE` 查重、`ADD EDGE` 两端存在性校验、`DELETE NODE` 级联删除都必须在 `AccessExclusive` 临界区内完成，禁止依赖 B+Tree 去重或事后补偿。
3. **锁顺序固定**：table lock → sequence lock，禁止反序；`GRAPH UPDATE NODE` 与 `GRAPH DELETE EDGE` 只用 `RowExclusive`。`AccessExclusive` 已覆盖 Graph 完整性写临界区，不再引入未定义的 graph write gate。
4. **sequence high_water 是 edge ID 唯一权威**：Graph side file 只保存 `edge_sequence_oid`，不得再维护独立 `next_edge_id`；崩溃/回滚允许空洞，禁止重用。
5. **快照与 Guard 不可分割**：Graph 遍历、GC、TOAST detoast 与派生任务全部使用真实 `(Snapshot, SnapshotGuard)`，禁止 `Snapshot::everything()`。
6. **索引清理先于物理失效**：每个 AM 的索引删除必须先 durable，再执行 heap compact、页链 unlink、segment/file 删除；不得先 compact 再提取 key。
7. **收集必须增量有界**：禁止先物化全关系 `dead_tids`；按页/字节预算收集，禁止同关系直接拼接 dead set。
8. **合并 horizon 必须回退后重建**：同关系工作合并使用 `min(old_horizon,new_horizon)` 并重新 collect，禁止采用较新 horizon 直接合并。
9. **B+Tree 父指针只在安全窗口修改**：空 leaf merge 需要父 separator/downlink 更新时，必须进入短的 `AccessExclusive` 窗口；不得伪造全锁-free 合并。
10. **PageFreeV2 必须双代际恢复**：`base_generation` 与 `post_unlink_generation` 不得混用；compact、unlink、free 每个崩溃点都要可重放、可跳过、不可误释放新租户页。
11. **Graph 遍历必须确定性且有预算**：BFS/DFS 的排序、去重、路径和 resume 语义固定；结果数、visited、响应字节超限返回 `Capacity`，不得静默截断。
12. **GC 与 DROP 生命周期不可复活**：DROP 先停止新工作并等待 in-flight traversal/GC，再清理 registry/handle/storage；旧 graph、旧 sequence、旧目录不得复活。
13. **测试先行**：GraphItem、JSONB、SQL AST、GC contract、PageFreeV2、generation 和崩溃矩阵必须先写 golden/负例，再写实现。
14. **不提前实现 Fusion/TimeSeries**：5b-3、Phase 4b、Phase 5a 不在本阶段展开；Time-range routing 只做接口预留，不能伪造 TimeSeries 路径或结果。

---

## Stage 0：格式冻结、crate 骨架、AST 与 CI（1–2 天）

| 任务 | 交付物 |
|---|---|
| crate 注册 | 新建 `crates/pg-am-graph`，加入 workspace members；模块骨架 `error.rs`、`model.rs`、`store.rs`、`traversal.rs`、`lib.rs`。依赖只允许 `pg-storage`、`pg-txn`、`pg-am-heap`、`pg-am-btree`，禁止依赖 `pg-engine` 或 DataFusion |
| 依赖锁定 | 生产依赖 `serde_json = "1"`（当前 lockfile 为 1.0.150），用于 JSONB 写入、解码和参数校验；同时登记于 `pg-am-heap`、`pg-engine`、`pg-wire`、`pg-am-graph` 的 Cargo.toml |
| GraphItem | 冻结 `record_type: Int4`、`id: Int8`、`src: Int8`、`dst: Int8`、`properties: Jsonb`；`node.record_type=1`、`edge.record_type=2`，node 的 `id=src=dst`。**所有读取必须同时带 `record_type` 过滤**：节点查重/存在性用 `record_type=node AND id=node_id`，邻接与级联删除用 `record_type=edge AND (src=node_id OR dst=node_id)`，禁止把节点当成自环边 |
| GraphEntry/目录 | 冻结 `GRAPH_AM_OID=9880` 与 **Graph side file** `graph/<oid>/metadata.bin { format_version,oid,name,directed,first_page,edge_sequence_oid }`，复用 inverted analyzer/manifest 的 version+CRC+atomic write 先例；**不新增 `pg_graphs` 系统表、不改 bootstrap**。Graph OID 与内部 heap relation OID 相同；`LogicalGraph=102` 仅保留给未来元数据，邻接 DML 继续使用 heap WAL |
| GraphKeyCodec | 冻结三个自定义字节 key（当前 B+Tree 只支持单列 key，禁止假设 composite Datum）：`identity = record_type:u32 + id:u64`、`out = record_type:u32 + src:u64 + id:u64`、`in = record_type:u32 + dst:u64 + id:u64`，字段使用既有 sign-flipped big-endian。identity 同时服务节点查重与 edge_id 精确删除；out/in 索引序是 `(src/dst,edge_id)`，遍历时用受预算约束的 BTreeMap 归并成 `(neighbor_id,edge_id)`，不得把 edge_id 误称为 neighbor_id |
| Graph AM 方法契约 | `build` 初始化 GraphStore 与目录；BFS/DFS 由拥有 heap 快照的 pg-engine adapter 执行，metadata-only `GraphStore::search` 保持响亮 `Unsupported`；`insert/delete/scan` 显式返回 `Unsupported`，Graph DML 只走 GraphStore API；`freshness()` 返回 `None`（同步 AM，不走 Tier 2），禁止空 Ok、空 Vec 或伪造 heap tuple |
| JSONB | 新增 `ColumnType::Jsonb`、`Datum::Jsonb(String)`、DDL `JSONB`、文本合法性与 TOAST varlena；PG Wire 使用 OID **114** 文本结果，不实现二进制 JSONB 或 JSONPath。登记兼容边界：`serde_json` 默认递归/数值范围限制会拒绝部分标准合法 JSON；请求 JSONB 二进制结果时整条查询返回 `Unsupported`，不按 PostgreSQL 回退文本；缺 OID 114 的旧目录不能存储 JSONB，本阶段无迁移路径；`jsonb` 与 TEXT/VECTOR 一样保留为类型名关键字，不能作标识符 |
| SQL AST | 冻结 `CreateGraph`、`GraphAddNode`、`GraphAddEdge`、`GraphUpdateNode`、`GraphDeleteNode`、`GraphDeleteEdge`、`GraphBfs`、`GraphDfs`；方向 `OUT/IN/BOTH`、`MAX_DEPTH 0..3`、属性 JSONB literal |
| 遍历 AST/结果 | 内部结果 `GraphHit { source_tid: Tid, node_id: Int8, depth: Int4, path: Jsonb }`，`source_tid` 供未来 Fusion 统一回表；当前 SQL 投影仍为 `(node_id,depth,path)`，不改变 wire schema。冻结 BFS 最短路径与 DFS 前序、邻接 `(neighbor_id,edge_id)` 升序 |
| 遍历预算 | `GraphTraversalOptions { max_results=100_000, max_visited_nodes=1_000_000, max_response_bytes=16MiB }`；`max_response_bytes` 只计算投影字段内容（node_id/depth 文本与 path JSON），不是 Wire 帧或分配器内存上限。Wire 与普通 SQL 从 engine config 读取；typed `exec_with_options` 是测试/高级调用方的显式逐调用覆盖；超限统一 `Capacity` |
| GC contract | 在 `pg-storage/src/gc.rs` 冻结 `GcRelation`、`GcRequest`、`GcPageWork`、`GcWork`、`GcStats`、`GcParticipant::collect/reclaim`；`GcRequest` 含 `base_generation/max_pages/max_estimated_bytes/start_after`，`GcWork` 含 `base_generation` 与 `next_page` 续游标；`GcPageWork` 只含当前页严格升序的 `dead_tids` 与 `estimated_bytes`，validate 必须拒绝乱序和重复。`GcWork.pages` 使用 `BTreeMap<PageId,GcPageWork>`，collect 与 reclaim 共用同一去重页序，禁止重复 compact/unlink/free |
| PageFreeV2 | 冻结 `version=2`、`relation_oid`、`page_id`、`prev_page_id`、`next_page_id`、`base_generation`、`post_unlink_generation`、`operation_id`；`operation_id=(relation_oid,base_generation,page_id)` |
| BTreePageCleanup | 冻结新判别值 **60** 与 `parent_page_id/parent_slot/new_separator_key/new_child_page_id/sibling_page_id/base_generation/post_unlink_generation/operation_id`；只用于 B+Tree 父 separator/downlink 与 sibling next 指针，不与 heap 专用 `HeapCleanup` 混用；新占号须登记原因与 golden bytes |
| Time-range 预留 | 冻结 `created_at >= low AND created_at <= high` 的规范化与精确 SeqScan 回退；只为未来 TimeSeries 注册保留位置，不创建 `AmKind::TimeSeries` 实现。规范化归入 Stage B，必须保持 `extra_filter` 的 AND 与 NULL 语义 |
| CI 注册 | 新 crate 加入 clippy/test/doc matrix、fmt、MSRV workspace check；`pg-am-graph` 无 loom feature，归 all-features 分支。若需要覆盖率，另建 pg-am-graph 专用 job，不能沿用 hnsw 数字 |
| Golden tests | GraphItem codec、JSONB 合法性、Graph AST、遍历结果形状、GC contract、PageFreeV2 bytes、未知 AM、非法深度、非法 JSON、非法版本/长度/CRC |

**验收**：
- `cargo test -p pg-am-graph --lib`
- `cargo test -p pg-engine --lib`
- `cargo +1.86.0 check --workspace --all-features`

本阶段只冻结格式和接口，不提前实现图遍历、GC 回收或 TimeSeries 路径。

---

## Stage A：Graph DDL、GraphItem 与 DML（2–3 天）

| 任务 | 交付物 |
|---|---|
| `CREATE GRAPH` | 在一个 DDL 事务创建内部 heap relation、identity/out/in 三个 GraphKeyCodec 索引、GraphEntry 与 edge sequence；`DIRECTED` 默认，`UNDIRECTED` 可选；锁内发布 registry/handle，失败完整回滚。**graph name 必须唯一**，重名 CREATE 返回 `GraphExists`，DROP 后允许复名 |
| Graph registry | side file 持久化 `format_version/oid/name/directed/first_page/edge_sequence_oid`；内存 `GraphEntry` 从目录重建，禁止从 filename 猜图关系。side file 不存在且无对应 Graph catalog 时按无 Graph/孤儿处理；catalog 存在但 side file 缺失按 `Corrupted` fail-stop。不得从 `pg_class` 猜 Graph 类型 |
| Graph 专用索引维护 | **不得复用假设“一个索引对应一列值”的普通 `collect_index_keys` 路径**。在 GraphStore/engine 适配层从完整 GraphItem 派生 identity/out/in 三组字节键；建索引、DML、失败 loser cleanup 与 GC 共用同一维护入口。回收必须先提取死行三套键并令三个 B+Tree 删除 durable，再执行 heap compact/unlink/free；属性更新若键未变化，HOT 同页更新不重写索引；非 HOT 更新只插入新 TID 项，旧项由 vacuum 回收，删除也保留旧项至 vacuum，避免未提交操作隐藏已提交版本。补 loser 补偿及“索引清理先于堆失效”的 crash 回归 |
| `GRAPH ADD NODE` | `AccessExclusive` 内以 `record_type=node AND id=node_id` 查重并插入 node；重复 node ID 返回 `InvalidArgument`，验证与插入不离开锁，不能把同名 edge 当成节点 |
| `GRAPH ADD EDGE` | `AccessExclusive` 内以 `record_type=node AND id=node_id` 验证两端节点存在并分配 edge ID 插入；任何一端不存在都拒绝；edge ID 只从 sequence 获取 |
| `GRAPH UPDATE NODE` | `RowExclusive` 更新节点属性，保持 node ID、src/dst 不变；属性更新复用 TOAST 和索引维护 |
| `GRAPH DELETE EDGE` | `RowExclusive` 按 `edge_id` 精确删除，禁止按 src/dst 猜测删除多条边 |
| `GRAPH DELETE NODE` | `AccessExclusive` 内以 `record_type=edge AND (src=node_id OR dst=node_id)` 枚举并级联删除关联边，再删除节点；锁内不得补插新边 |
| DML 事务 | auto-commit 与显式事务复用现有提交/回滚/失败语义；`CREATE GRAPH` 的 registry/sequence 回滚镜像 inverted/HNSW 先例，commit failure 后可重试 |
| 属性 | 节点与边属性支持 JSON `null`、空对象 `{}`、嵌套对象和大 JSON/TOAST；非法 JSON 响亮拒绝，不引入隐式 TEXT 转换；SQL `NULL` 不是合法属性输入 |

**验收**：
- 节点/边及 identity/out/in 索引在 reopen 后一致；节点删除无 dangling edge。
- 并发重复节点、ADD EDGE 对不存在节点、DELETE NODE 与并发 ADD EDGE 三组回归全部通过。
- DDL/DML commit failure 后无幽灵 registry、sequence 或索引，且可以重试。

**实现补充**：首版用 `AccessExclusive` 串行化这三类 DML，属于明确接受的写并发降级；不得为了吞吐改回无锁查重。

**Stage A 实现记录**：Graph 内部关系命名为 `__graph_<oid>`，edge sequence 为 `__graph_<oid>_edges`；三个索引登记为 `AmKind::Graph + Bytea`，普通表 INSERT/UPDATE/DELETE、DROP TABLE 和其他索引创建均显式拒绝进入该内部关系。auto-commit 与显式 Graph DML 都在表锁等待结束后重取快照并保留原 curcid 做完整性校验，确保同事务先前写入可见；非 HOT 更新和删除保留旧索引项，由 vacuum 回收，避免未提交操作隐藏已提交版本；普通 SELECT 继续保持显式事务的 SI 快照。恢复覆盖 side-file 孤儿清理、loser 删除补偿和 vacuum 清理窗口；进程崩溃回归通过 `test-harness` feature 隔离，普通测试另覆盖 DDL/DML、TOAST、回滚、无向图、自环、旧快照、并发 CREATE GRAPH、参数化 DML 和 registry 损坏负例。

---

## Stage B：BFS/DFS、属性与 PG Wire（2–3 天）

| 任务 | 交付物 |
|---|---|
| 邻接读取 | `OUT` 使用 out codec 索引，`IN` 使用 in codec 索引，`BOTH` 合并去重；**所有邻接查询必须同时满足 `record_type=edge`**，禁止把 node 记录当成自环边；只读取当前快照可见 GraphItem，禁止每跳全表扫描 |
| BFS | 按 `(depth,node_id)` 输出最短路径，同层节点 ID 升序； visited 去重，自环不重复入队 |
| DFS | 按前序输出，邻接按 `(neighbor_id,edge_id)` 升序；结果与输入顺序无关、字节级可复现 |
| 路径结果 | 生成 `(node_id,depth,path)`；path 包含 start 与当前节点；大属性只在结果需要时 detoast |
| 预算与分页边界 | 实现结果数、visited、投影字段内容字节硬预算；构造 path、队列、响应前检查，超限返回 `Capacity`，不返回伪完整结果。分页 resume token 若实现，必须含 `(direction,last_depth,last_node_id)` |
| PG Wire | Graph 查询、参数化 start ID、RowDescription：node_id INT8、depth INT4、path JSONB 文本；Simple/Extended 空结果与非空结果一致 |
| DataFusion/Arrow | 在 `arrow_column`、`array_to_value`、`df_filter` 白名单注册 JSONB：仅以 **Utf8 作为 JSON 文本传输类型**，输入/输出仍经 JSONB 合法性校验，禁止在 engine SQL 层隐式 TEXT 转换。按 plan schema 字段元数据识别 JSONB，只允许纯投影（含表别名、派生表、CTE）与 `IS [NOT] NULL`；比较、CAST、函数、排序、分组、窗口、JOIN key、DISTINCT/UNION/CASE 等一律返回 `Unsupported`，不得借 Utf8 偷换语义 |
| QueryStats/EXPLAIN | Graph 查询进入 SQL text path 统计并新增 `ExecutionPath::GraphTraversal`；`EXPLAIN GRAPH BFS` 输出有效 direction、requested_direction、max_depth、identity/out/in 索引与估计候选数（当前无图统计，明确为 unknown），禁止漏报或伪装成普通 SeqScan。**engine 的执行与 EXPLAIN 都必须查询 graph registry 并拒绝不存在/非 Graph 名称；wire relation 预检必须覆盖 `GraphBfs/GraphDfs` 及 EXPLAIN 包裹形态，补 `nosuchgraph` 的结构化错误回归** |
| Time-range 规范化 | 在 Stage B 实现 `created_at BETWEEN low AND high` 到 `created_at >= low AND created_at <= high` 的改写；复用现有 extra_filter AND/NULL 语义与精确 SeqScan 回退。当前仅接受单个 BETWEEN，不与额外 AND 谓词组合，两种顺序均响亮拒绝，禁止静默丢弃上界；显式 `>=`/`<=` 支持 B+Tree 与边界重复键 |
| reopen | 节点、边、属性、遍历顺序与结果在 reopen 后保持一致；未知 graph/start/深度响亮报错，空图返回空集 |

**验收**：
- OUT/IN/BOTH、0–3 跳、空图、缺失 start、自环、重复邻接、无向图、非法深度结果全部正确。
- **单节点零边遍历不得出现自环；只有 edge 记录时不得误判 node 存在**，直接证明 `record_type` 过滤没有被遗漏。
- 大 JSON/TOAST 与非法 JSON 路径无 panic、无静默转换；超限预算均返回 `Capacity`，不发生全图无界物化。

**Stage B 实现与审查修复记录**：邻接查询复用 out/in GraphKeyCodec 并保留 `record_type=edge` 过滤；B+Tree 新增可提前停止的 `try_for_each_range`，遍历只读取固定宽度身份字段、不 detoast 未使用属性（以删除 TOAST 块后普通扫描失败而遍历成功为判别性回归），并用受预算约束的 BTreeMap 按 `(neighbor_id,edge_id)` 归并。BFS 输出最短路径且 discovered 入队前去重，DFS 用深度 ≤3 的确定性递归前序；path/队列/响应前检查预算，`max_response_bytes` 明确只计算投影字段内容（node_id/depth 文本与 path JSON），不是 Wire 帧或分配器内存。预算由 `EngineConfig::graph_traversal` 提供，typed `exec_with_options` 仅作显式覆盖，超限统一 `Unsupported` 容量错误并提示减小深度或增大预算。auto-commit 锁后刷新语句快照，显式事务遍历保持原 SI 快照；邻居仅对当前快照不可见时跳过该边，只有物理缺失才报 `Corrupted`，避免 DML 锁后快照与事务原快照并存时误报。无向图所有方向均双向遍历，EXPLAIN 同时输出 requested/effective direction，当前 `est_candidates=unknown` 明确登记为无图统计的降级值；当前快照无可见节点时返回带固定 schema 的空集。Graph registry 同时约束执行与 EXPLAIN/wire 的 graph 存在性，缺失 graph 统一映射为 `GraphNotFound`（SQLSTATE 42P01）。Simple/Extended 非空与空结果均对拍 INT8/INT4/JSONB。`BETWEEN` 归一化为 `GtEq/LtEq` 双边界过滤，保留 extra_filter 的精确 SeqScan 回退并补齐 `Timestamptz` 参数绑定；当前仅接受单个 BETWEEN，不与额外 AND 谓词组合，两种顺序均响亮拒绝，禁止上界静默丢失；显式 `>=`/`<=` 支持 B+Tree，索引 `<=` 用排他上界扫描加等值查询保留边界重复项。

---

## Stage C：multi-AM GC coordinator（3–4 天）

| 任务 | 交付物 |
|---|---|
| `pg-storage::gc` | 实现 `GcParticipant::collect/reclaim` 与错误分类；只暴露 relation/page/horizon/LSN/TID 类型，不引入 AM→storage 反向依赖 |
| Coordinator | 在 `pg-engine` 实现单 worker + Condvar 调度、动态退避、启停 join；`gc_once` 与 worker 互斥且共用同一代码路径 |
| 队列与合并 | `BTreeMap<relation_oid,GcWorkItem>` 去重；同关系取 `min(old_horizon,new_horizon)` 后重新 collect，禁止拼接 dead set |
| 增量收集 | 按页/字节预算生成 `GcPageWork`，批次完成后让出执行权；禁止先构造全关系 dead set |
| Heap 回收 | 复用 dead scan、HOT 分组、compact/unlink/free、TOAST 回收；索引 key 提取和 durable 清理先于 compact |
| B+Tree 回收 | dead key 删除、页内 dead-space compaction；dead-entry 清理不修改父指针 |
| Inverted | segment merge 清除 tombstone、manifest 原子替换与 durable coverage 水位；禁止按 heap posting vacuum 处理 |
| HNSW | 复用 tombstone、redirect、dead-row channel 与 map 水位清理；不新增 HNSW→heap 依赖、不重建图、不改变 recall |
| Graph | 复用 Stage A 的专用派生索引维护入口，从死 GraphItem 提取 identity/out/in 三键并先令三个 B+Tree 删除 durable，再走 heap compact/unlink/free；禁止普通单列 `collect_index_keys` 路径；Graph metadata 与 sequence 同步回收 |
| 故障与背压 | 可重试 I/O/锁等待保留工作项；元数据/链/payload/generation 矛盾返回 `Corrupted`，不得伪装成功 |

**验收**：
- 多 AM 同库时无 TID 泄漏、无 dangling index entry、无重复回收。
- 不同 horizon 工作合并必须重新 collect，不能采用较新 horizon 误删旧快照数据。
- `gc_once` 与后台结果一致，worker 启停无泄漏、无未 join 线程。

**Stage C 实现记录**：`pg-engine::gc` 落地增量 coordinator、`GcParticipant::collect/reclaim` 与单 worker。`start_gc`/`stop_gc`/`gc_once`/`queue_gc`/`gc_is_idle` 共用同一批次路径；队列按 relation 去重，horizon 下降时从该 horizon 重新 collect，手工执行与 worker 互斥。收集按页/字节预算进行，续游标区分“最后已处理页”和“首个未处理页”，修复严格 `start_after` 导致的漏页。Heap 新增页级 dead scan；Graph/HNSW map 的删除项在 heap compact 前完成并对实际改动页做页内压缩（FPI）；普通 B+Tree 项在 DML 时已急切删除，GC 通常只确认 `EntryNotFound`，其既有 dead space 仍依赖后续 split；Graph 走 identity/out/in 三派生键；inverted 在提交后刷新并按 merge 清 tombstone、维护 manifest 水位；HNSW 复用 tombstone 与 redirect。`EngineConfig` 新增 `gc_max_pages_per_batch=64`、`gc_max_estimated_bytes_per_batch=1MiB`，worker 使用 Weak 避免引用环，外部 shutdown/drop join worker；worker 线程内最后 Arc 释放时跳过 self-join 并安全退出。审查修复：split-incomplete 页禁止压缩且先取无 FPI 读 guard，避免预检查后产生 pre-commit FPI；后台只消费显式队列，禁止每轮重复全库排队导致无法空闲；失败重试始终按 100ms 背压等待；stop 同时等待 worker join 与手动 `gc_once` 的执行互斥，避免 storage 提前关闭。回归覆盖多批次、旧 horizon、Graph+TOAST、inverted+HNSW+BTree、后台启停、手动/后台一致性和零预算拒绝。

---

## Stage D：空 leaf merge、generation 与 PageFreeV2（已完成）

| 任务 | 交付物 |
|---|---|
| 安全合并窗口 | 空 leaf 需要修改父 separator/downlink 时进入短 `AccessExclusive`，按单页/单批限制；空 root、目标非空、左 sibling 为空或不是精确左邻、缺失 downlink 或 generation 变化时不合并（返回“不可合并”，不报 `Corrupted`）。硬前置：父页去掉 downlink 后必须仍有 ≥ 1 条，**绝不删空内部页**；不移除 `-infinity` 哨兵槽位；右邻须为无标志的 level-0 页。**左邻只要求存活的干净叶，允许为空**；**删除 slot 0 的 downlink 时分隔键交给顶替项**（否则被合并范围成为路由空隙，重新插入耗尽重启预算）。候选扫描跳过当前不可合并的叶，不发生队头阻塞。按 DOWN/RIGHT 持锁 parent → 左邻 → 目标 → 右邻，同时修正右邻 `prev` |
| relation/page generation | 仅在 DROP、新页入链、unlink、free 时单调递增，普通 DML 不递增；collect、索引清理前、物理回收前各复核一次，变化则丢弃并重新 collect。页复用另用独立 `page_generation` 判定，避免持续写入导致回收活锁。checkpoint 把 `page_generation` 与 heap relation generation 写入 `meta/page-generations.meta`、`meta/heap-generations.meta`（带 checkpoint LSN），重开时与 superblock 匹配才播种；缺失/不匹配只告警。代际推进从 meta 记录读取权威 root/level，新 root 发布走独立入口 |
| 父指针 | 新增 **`BTreePageCleanup=60`** 承载 separator/downlink 更新并 durable，payload 含 `parent_page_id/parent_slot/new_separator_key/new_child_page_id/sibling_page_id/base_generation/post_unlink_generation/operation_id`；不得用 heap 专用 `HeapCleanup` 修改 B+Tree 父页。parent、左 sibling next、右 sibling prev 和 target DELETED 标记均纳入 DPT。`PageFreeV2` 只负责最终释放，不承担父指针修改；60 为新占号，必须登记原因与 golden bytes。**FPI 必须先于 unlink 记录**：加锁复核后先补齐 parent/左邻/右邻的 cycle FPI，再背靠背追加 cleanup 与 free；FPI 晚于 unlink 会让恢复用摘链前的页像盖回父页 |
| PageFreeV2 字段 | 实现 `base_generation`、`post_unlink_generation`、`operation_id`；无 unlink 时 post=base；不得用当前代际精确匹配掩盖本次操作自身推进的代际 |
| 崩溃状态机 | 实现“未 collect / index cleanup done / compact done / unlink done / free done”逐状态恢复；已完成 operation_id 跳过，代际不符则放弃并重新 collect，metadata/CRC/链矛盾才 `Corrupted`。merge 注册 pending pair，Checkpoint begin 后补写，覆盖 cleanup/free × checkpoint 全矩阵。补写在 `page_allocator` 锁内与 freelist 快照一起完成，合并的“归还 + 注销”在同一锁内，二者不交错。redo：`BTreePageCleanup` 在左邻仍指向目标时完成整条 unlink 并归还页面（两记录之间崩溃不留半死页）；`PageFreeV2` 只凭 payload 重接左右 sibling；任何页先判 `pd_lsn`，目标新于记录即跳过；关系已 DROP 的记录直接跳过；redo 缓存 meta page，不逐条全库扫页 |
| heap 与 B+Tree 链语义 | heap prev=前驱、next=后继；B+Tree prev/next 为左右 sibling；父 downlink 在 cleanup 中先更新，free 前必须验证当前链和 generation |
| 左邻查找与陈旧 `prev` | `prev` 只是提示：必须能沿 `next` 走回目标才采信，否则降级为经 downlink 与 `next` 的可信查找，不得报 `Corrupted`。可信查找的锚点要用键范围证明在目标左侧——downlink 槽位按 `(key, child PageId)` 排序，等值分隔键下与链序不同，而被释放的 PageId 会被下一次分裂立刻领走。悲观写下降把不可采信的提示上交、无锁解析后重入，解析结果跨重入累积（一次下降可经过多个陈旧叶）。合并计划的父页查找用 `leaf_downlink`，不再对每个空叶候选全库扫描。 |
| DROP 生命周期 | 停止新工作并等待 in-flight traversal/GC，再清理 GraphEntry、identity/out/in 索引、GraphItem、metadata、sequence 与目录；先移除活入口再做 best-effort 清理，页与 page generation 持久化到 `meta/dropped-pages.bin` 并重试，失败 DROP 恢复 GC。`DROP TABLE` 与 `DROP GRAPH` 都回收 B+Tree 索引页（meta + 树）与 TOAST 链 |

**验收**：
- compact/unlink/free 任意崩溃点只见可重放中间态，无断链、无错误页释放、无重复 free。
- 页复用、父 separator 改变、代际变化、DROP 与回收竞争全部通过。
- 不能形成半合并页，不能因本次操作自身推进 generation 而误拒合法回收。

**实现补充**：`operation_id` 从 `(relation_oid,base_generation,page_id)` 派生，不新增 ID 高水位；已释放页不得再次进入 collect。

**完成状态（2026-12-03）**：上述交付项及审查修复已实现。split-built 与 bulk-built 树形、600+ 空叶、宽键、页复用、代际不匹配、cleanup/free 后崩溃及重复 free 防护均通过；pre-WAL pending pair 与 cleanup/free × checkpoint 五种恢复场景均保持树有效、目标页恰释放一次且 generation=base+2。Graph DROP 覆盖多层派生索引、sequence 名称复用、在途 GC 隔离和失败重试；`meta/dropped-pages.bin` 验证重开重试及新租户保护。B+Tree、heap、storage、pg-engine release 全量回归，其余 crate 回归，B+Tree/HNSW loom，workspace check，10 个 crate 的 Clippy/rustdoc，以及 fmt/git diff 检查全部通过。Stage E/F 不在本次完成范围内。

**对抗审查修复（2026-12-03，v1.39）**：第三轮对抗审查实测复现并修复了 3 个 P0（FPI 晚于 unlink 记录、右邻 `prev` 悬空、内部页被删空）与 4 个 P1（`page_generation`/heap 代际随 checkpoint 丢失、redo 逐条全库扫页且关系已 DROP 时阻塞恢复、`DROP GRAPH` 泄漏 TOAST 链、`DROP TABLE` 泄漏索引页），以及 P2/P3 各一项。修复过程中另发现并解决：合并 WAL 协议的三个崩溃窗口（旧记录重放到已复用页的刷盘镜像会让恢复失败、两记录之间崩溃留下永久半死页、checkpoint 补写与页复用的时序）、hook 自上膛、以及内部页被排空后的路由空隙与队头阻塞（见上表）。新增回归：`btree_functional` 13 个（共 46）、`phase5b1_gc` 4 个（共 23）、`page_generations_meta` 5 个；18 项“把缺陷改回去”的实验全部被对应回归抓住。门禁复跑：fmt、`git diff --check`、CI grep 守卫、workspace Clippy/rustdoc（`-D warnings`）、10 个 crate 的 CI 等价测试矩阵（pg-engine 两种配置）、`btree_loom`、`hnsw_loom`、`m2b_crash_rounds`（150/12）全部通过。本机备注：终端安全软件使 `target/debug` 下新二进制每次启动约 10–22 秒，`crash_recovery`（30 秒）与 `phase4a_sequence`（10 秒）中 spawn 子进程的就绪等待因此超时；用同一二进制的已扫描副本运行分别为 12/12、23/23 通过。MSRV 1.86 的 `cargo +1.86.0 check --workspace --all-features` 通过。

**复核补充（2026-12-04，v1.40，依据 tech-selection v1.41）**：Stage D 复核实测复现并修复了一个 P0：合并只修复紧邻右侧那一页的 `prev`，一个叶被分裂多次再合并后，它的其余孪生页与原右邻仍指向已释放的 PageId；该 PageId 被别的关系复用后，凡需要这个叶的左邻的操作——首键点查、从该叶起算的范围扫描、左边界插入、该叶自身的合并——都以 `Corrupted` 失败，而 `validate` 通过。现在 `prev` 只是提示，走不回目标就降级为经 downlink 与 `next` 的可信查找。修复过程中另发现并解决三项：可信查找的首版把“物理前一个槽位”当锚点，而 downlink 槽位按 `(key, child PageId)` 排序、等值分隔键下与链序不同，健康树上报 `Corrupted`（锚点改为用键范围证明在目标左侧）；悲观写下降一次经过两个以上陈旧叶时解析结果每个 pass 被重置，插入在重启预算耗尽后以 `Unsupported` 失败（解析结果跨重入累积）；合并计划对每个空叶候选调用全库扫描的 `find_parent_page`（改用 `leaf_downlink`，P2 性能）。新增回归 3 个（`btree_functional` 共 49）；7 项“把缺陷改回去”的实验（单槽解析、锚点不校验、读/写路径各自的陈旧提示报错 × 三条回归）全部被对应回归抓住。另核实上轮遗留的 OID 顾虑：分配器单调且不复用，旧关系的 Stage D 记录在 WAL 中总先于新关系，顺序重放不会跨关系误用。

门禁复跑（最终代码）：fmt、`git diff --check`、CI grep 守卫、Clippy/rustdoc（`-D warnings`；btree/graph/engine/wire）、MSRV 1.86 的 `cargo +1.86.0 check --workspace --all-features` 通过；pg-am-btree 136、`btree_loom` 2、pg-am-graph 9、pg-am-hnsw 260、`hnsw_loom` 4、pg-wire 94、pg-engine（`--all-features` 498、默认 475）、`m2b_crash_rounds` 4（150/12）通过。本机备注：`target/debug` 下的测试二进制每次启动约 10–12 秒（同一份字节拷到 `/tmp` 为 0.03 秒），默认特性全量跑时 `phase4a_sequence` 的 10 秒子进程就绪等待因此超时 1 例（`--all-features` 配置下同一用例通过），同一二进制的 `/tmp` 副本复跑 23/23；一次 `hnsw_loom` 在外层脚本被终止后子进程被宿主挂起在创建临时目录上，重新运行 4/4 通过。

**深入审查补充（2026-12-04，v1.41–v1.42，依据 tech-selection v1.42–v1.43）**：v1.40 的可信查找带入一个回归：锚点判据写成了 `<=`，目标为空且其右邻只有一个条目时，右邻恰好等于界而被当成锚点，随后沿 `next` 走到链尾也回不到目标——健康树上的合并计划因此失败。判据更正为严格 `<`（`(key, tid)` 全链唯一，真正的左邻最后一条必小于界），新增回归 1 个（`btree_functional` 共 50）。随后的深入审查（三个只读子代理分面审读，再逐条复现）又确认并修复三个 P1，三处都在我此前几轮修复写的代码里：

- **代际快照被丢弃（P1）**：检查点先写三个快照文件（第 8 步）再写 superblock（第 9 步），重开时代际快照要求与 superblock 精确相等。两步之间掉电、8a 与 8b 之间掉电（此时代际文件与 superblock 本是匹配的，却因播种嵌套在 freelist 分支里被连带跳过）、或代际文件一次写失败（只告警而 superblock 照常推进），都会让上个检查点之前分配的页永久失去来源。实测 21 页的树只剩 5 页有代际，空叶合并返回 `false`，再做检查点也救不回。现在代际快照不旧于 superblock 即可播种、与 freelist 快照各自独立校验、写失败时检查点在推进 superblock 之前失败；代际文件改为先于 freelist 文件写出，失败时磁盘上每个文件仍与旧 superblock 一致，“freelist 已更新、代际未更新”这一掉电形态连同它带来的既有 freelist 泄漏一并消失。新增回归 5 个（`page_generations_meta` 共 10）与 1 个覆盖三种掉电形态的端到端合并回归（`btree_functional` 共 51）。另把 `seed_allocation_generations` 的逐项线性扫描改为一次排序加二分。
- **DROP 清理出错让已提交的 DROP 报错（P1）**：`drop_table_storage` 有三个 `?` 位于注册表移除之前。实测后果：DROP 返回 `Err` 但标记已持久化，表仍注册且可写，其间 `INSERT` 成功的行在重开时随表消失；GC 把这张活表永久隔离（`gc_once` 回收 0 条死元组）；重试 DROP 报 `pg_class has no live row`；页备忘录从未写出，页永不回收。现在顺序固定为“先尽力争集页清单 → 移除全部活入口 → 推进关系代际、释放页”，提交之后不再有可失败步骤。新增回归 1 个。
- **`DROP TABLE` 泄漏 HNSW 索引与 map 的全部页（P1）**：HNSW 分支只把 map 的 meta 页放进释放清单。按页类型实测 3000 行向量表：111 个相关页只回收 34 个，节点 55、目录 4、HNSW meta 1、map 树 17 页全部泄漏，重开后依旧。新增带类型校验的 `pg_am_hnsw::relation_pages`（meta、目录链、目录项命名的节点页），DROP 同时回收 map 树页；修后 111 页全部回收。新增回归 2 个（`pg-am-hnsw` 单测 1、引擎 1）。
- P2/P3：`dropped-pages.bin` 帧上限由 1 MiB 提到 64 MiB（原约 8 万页即写不下），解码失败只告警、不阻塞启动；新增回归 2 个。

11 项“把缺陷改回去”的实验（精确相等、播种嵌套在 freelist 分支、代际文件写失败只告警、freelist 文件先写、提交后有可失败步骤、不收 HNSW 索引页、页枚举不校验类型、1 MiB 帧、备忘录损坏即报错，其中三项各对两条回归）全部被对应回归抓住。未修、登记于 tech-selection §14：DROP 提交到备忘录落盘之间的窗口（页链遍历在落盘之前，长度正比于表的页数）；GC 隔离表的永久条目（直接移除会重新暴露“工作项按 OID 键控、按表名加锁”的在途批次隐患）；heap 出链到释放之间无补写；`base_generation` 未复核；可观测性与分析期 DPT。核实后不成立两条：GC 的 DROP 原因被覆盖使恢复防线失效（覆盖只发生在 DROP 已提交之后，此时不会调用恢复），降级后的根导致合并找错页。

门禁复跑（最终代码，本轮首次改到 pg-storage 与 pg-am-hnsw，Clippy/rustdoc 覆盖六个 crate）：fmt、`git diff --check`、CI grep 守卫、Clippy/rustdoc（`-D warnings`；storage/hnsw/btree/graph/engine/wire）、MSRV 1.86 的 `cargo +1.86.0 check --workspace --all-features` 通过；pg-storage 295、pg-am-btree 138、`btree_loom` 2、pg-am-graph 9、pg-am-hnsw 261、`hnsw_loom` 4、pg-wire 94、pg-engine（`--all-features` 503、默认 479）、`m2b_crash_rounds` 4（150/12）通过。本机备注（与上轮同类）：`target/debug` 下 spawn 子进程的用例因二进制启动慢而超时——`crash_recovery` 的 30 秒“子进程完成工作负载”等待在 12 例中失败 9 例，且两次运行的失败集合不同；`phase4a_sequence` 的 10 秒子进程就绪等待在两种配置下各失败 1 例。同一份二进制（SHA-256 相同）拷到 `/tmp` 运行分别为 12/12、23/23、23/23。

**第三轮审查修复（2026-12-07，v1.43，依据 tech-selection v1.44）**：对上轮登记项逐条分级，修掉两个 P2 与两项顺手修，另按裁决保留两项登记。几处修复都在我前几轮写的代码上：

- **页清单两阶段落盘（P2）**：`dropped-pages.bin` 此前在提交后的清理里才首次落盘，提交到落盘之间掉电，关系已不在、清单又不存在，整表页成孤儿。现在 `DROP TABLE`/`DROP GRAPH` 在提交前持 `AccessExclusive` 收集关系、索引（B+Tree、图索引、HNSW 及其 sidecar map）、heap 链与 TOAST 链的页及 `page_generation`，与目录 marker 同在提交前落盘；清单写不下则 DROP 失败、关系原样保留。提交成功后按清单逐页核对代际释放并从备忘录移除；提交失败丢弃清单；重开时按关系 OID 是否仍在注册表裁决释放还是丢弃（OID 永不复用，不需要额外状态）。新增回归：`drop_cleanup` 模块单测 8 个；引擎侧覆盖“提交前清单已落盘且未释放任何页”“提交后、清理前进程丢失，重开后无孤儿页”（表与图各一）、“提交失败丢弃清单且可重试”。
- **redo 父页守卫前移（P2）**：`apply_btree_page_cleanup` 原先在判断 `pd_lsn` 之前就遍历父页槽位并 decode downlink，PageId 已被新租户复用时会把外来页当旧父页解析。现在父页的查找、编辑、盖戳与“父项是否仍存在”的复核全部在守卫内。新增回归 1 个（父页镜像改成全 `0xFF` 并盖更新的 LSN：redo 必须成功、父页字节不变、目标页只回收一次、左邻 `next` 指向右邻；`btree_functional` 共 52）。
- **DROP 完成后清除 GC 条目**：协调器增加在途批次计数。没有在途批次时，DROP 的物理清理一结束就清除该关系（及 TOAST 关系）的排队、隔离与错误条目；有在途批次则登记“结清后清除”，该关系已无在途批次时才清除，并丢弃批次结果——不重新入队、不重新隔离，迟到的批次错误也不会把关系重新隔离。批次加锁后核对入口 OID 与工作项 OID，不一致按 `TableNotFound` 丢弃（原先会拿着新关系的入口执行旧 OID 的工作项）。新增回归：状态机单测 3 个、引擎侧 2 个（GC 与 DROP 交错、同名新表下的陈旧工作项）；两个断言旧行为“DROP 后永久隔离”的测试改为新语义。
- **统计口径**：`GcStats` 新增 `btree_pages_merged/freed`，heap 口径只记 heap 页。新增回归 1 个（只排空索引叶、堆页无一行丢失：`btree_pages_merged > 0` 且 `heap_pages_merged == 0`）。
- **修复中引入并查清的回归**：接入两阶段时 `drop_graph` 丢了目录 marker 调用。当前进程里 DROP 看似成功（内存注册表已移除），重开后图以“有目录关系、无 side file”复活，`drop_graph_frees_toast_pages` 抓住了它。用 `pg-waldump` 定位（DROP 事务只更新了序列的目录行，没有图表那一行），补回 marker，并把图侧“提交后清理前进程丢失”与“提交失败后重开”补成回归。此前引擎 lib 测试全绿而问题只在集成测试暴露，是因为 lib 侧没有“DROP GRAPH 后重开”的断言。

12 项“把缺陷改回去”的实验全部被对应回归抓住：redo 在守卫外解析父页；不在提交前落盘清单（对 3 条回归）；失败的 DROP 保留清单（表、图各一）；重开不裁决清单（对 2 条）；`DROP GRAPH` 不写目录 marker（对 3 条）；GC 永不清除已 DROP 的关系（对 5 条）；在途批次未结清就清除；批次不核对 OID；索引合并计入 heap（对 2 条）；结清时照常应用批次结果（对 2 条）。其中两项是实验暴露出回归不够强后补的：OID 核对原先只断言“死元组数与无隔离”，去掉核对后陈旧工作项把新表再扫一遍仍然通过，改为同时断言只执行了一个批次；`settle` 相应收紧为该关系已无在途批次才清除。实验脚本有一轮给 btree 套件误加了 `--all-features`，pg-storage 在该配置下用 Loom 包装锁，功能测试在 setup 阶段即 panic，那一轮的“失败”作废，按默认特性重做。

按裁决不改、继续登记于 tech-selection §14：heap 出链到释放之间无补写（接受单页泄漏的保守降级，Stage E 连同崩溃注入一并处理；第四轮已改为修复，见下文）；GC 批次的 `base_generation` 未复核（放开在线合并时再设计“自己推进”与“他人推进”的区分）。

门禁复跑（最终代码）：fmt、`git diff --check`、CI grep 守卫、Clippy/rustdoc（`-D warnings`；storage/hnsw/btree/graph/engine/wire）、MSRV 1.86 的 `cargo +1.86.0 check --workspace --all-features` 通过；pg-storage 295、pg-am-btree 139、`btree_loom` 2、pg-am-graph 9、pg-am-hnsw 261、`hnsw_loom` 4、pg-wire 94、pg-engine（`--all-features` 515 通过、默认 491）、`m2b_crash_rounds` 4（150/12）通过。本机备注（与前两轮同类）：`target/debug` 下 spawn 子进程的用例因二进制启动慢而超时——本轮只有 `engine-all` 的 1 例，`phase4a_sequence` 的 `sigkill_after_committed_serial_insert_does_not_reissue` 报“child never became ready”（该用例只等 10 秒）；门禁实际运行的同一份二进制（SHA-256 相同）拷到 `/tmp` 连跑三次均为 23/23。门禁前单独跑 Clippy 时发现并修掉两处：测试代码的 `type_complexity`，以及把 pg-storage 的分配器锁写死成 `parking_lot::Mutex`（Loom 配置下类型不符，改用 `pg_storage::sync::Mutex`）。

**第四轮（2026-12-09，v1.44，依据 tech-selection v1.45）——heap 出链到释放补做**：上轮按裁决登记的 P3 改为修复。此前空 page 的回收是两步：`HeapCleanup`（页内 compact + 前驱重接）之后才 `free_page`，两步之间出错或掉电，页已不在链上却仍占着分配器的名额，每次命中泄漏一页；`vacuum_crash_windows` 里还有一个测试把这一行为固化成契约（`crash_between_unlink_and_free_leaks_one_page_cleanly`）。现在与 B+Tree 合并用同一套三层保证：

- **登记在先**：`HeapAM::unlink_and_release_page` 在写任何 WAL 之前向 BufferPool 登记 `HeapCleanup`。BufferPool 新增 `pending_heap_unlinks` 与 `HeapUnlinkGuard`，和 B+Tree 的登记共用同一个守卫实现（`PendingReclaimGuard`）；Checkpoint 在 `page_allocator` 锁内把仍登记的出链在 begin 后成对补写（`HeapCleanup` + `PageFree`）。
- **两条记录背靠背**：两条记录都在登记之前构造好，`HeapCleanup` 与 `PageFree` 之间没有可失败步骤，且都先于任何内存生效。`free_page` 原有的检查拆成 `check_can_free`，在登记和写 WAL 之前执行。
- **归还与注销同一锁临界区**：理由同 B+Tree 的“补写与归还互斥”。
- **移交之前没有可失败步骤**：两条记录之后、页交给分配器之前只剩页内编辑；关系代际的发布要写 WAL，放在移交之后，出链与归还各推进一次（与 B+Tree 合并的 cleanup/free 一致）。这是自审时补上的：原实现把第一次代际推进放在内存生效与移交之间，它一旦失败（WAL 写错误、代际溢出），页已不在链上却没进 freelist，登记又随错误返回被注销，要到下次重开才由重放归还。（v1.45 更正：这个顺序把代际推进留在归还之后，恢复可能丢掉它；现在两次推进移到最前面，见下文“第四轮复核修复”。）
- **redo 自己归还**：`HeapCleanup` 的 redo 把它解开的页交还分配器，`PageFree` 的重放保持幂等。实现中确认了两个必须处理的点：其一，补写的副本会遇到被第一份副本压实过的页（`pd_lsn` 低于补写记录），`compact` 会因槽位已是 `Unused` 而报错——改为所列槽位全部 `Unused` 即跳过；其二，一条出链记录若仍留着活槽位，在线路径不可能写出，重放它等于让元组不可达——在重接前驱之前报 `Corrupted`，页像新于记录则视为已属后来租户，不判定也不归还。
- `compact_page` 带前驱参数的调用即出链，走完整协议，不再有“只出链不归还”的入口。

唯一的例外是“已登记、尚未写记录、其后也没有 checkpoint”：WAL 里没有任何痕迹，恢复什么都不做——页仍在链上、仍被占用，不泄漏，由下一趟 GC 回收。

新增回归：`pg-am-heap` 新增 `test-hooks` 特性（自引用 dev-dependency，与 B+Tree 同一做法）和出链的 4 个停点。`vacuum_crash_windows` 由 3 个增至 8 个——窗口 ②（WAL 只剩 `HeapCleanup`，恢复后页归还且恰好一次）、崩溃窗口矩阵（4 个停点 × 有无 checkpoint 共 8 格，每格恢复两次）、复用页不被重放释放、校验先于写日志、并发出链与 checkpoint 的页记账（丢失后从最后一个完成的 checkpoint 恢复，每页恰好在一条链上或在 freelist 上）、代际发布失败不搁浅页面（把关系代际置为最大值使发布必然失败：页仍出链且恰好归还一次，重开后一致；v1.45 按新顺序重写为两条，见下文）；`heap_cleanup_redo` 由 8 个增至 11 个（出链 redo 幂等、补写副本接受已压实的页、留活槽位的出链记录判损坏），原先手工构造“出链但留活槽位”记录的幂等测试按真实形态拆开。引擎侧 `phase5b1_gc` 新增 1 个：`pg-engine` 的 dev-dependency 打开 `pg-am-heap` 的 `test-hooks`，走真实 `Engine::open` 恢复路径，覆盖 GC 出链的 4 个停点 × 有无 checkpoint。

7 项“把缺陷改回去”的实验全部被对应回归抓住（共 16 条检查，每项只改回一处缺陷、其余保持修复后的代码）：redo 不归还它解开的页（窗口②、矩阵、两条 redo 幂等、引擎级）；checkpoint 不补写登记的出链（矩阵与引擎级的“已登记、未写记录，其后有 checkpoint”一格——此时补写的副本是出链的唯一记录）；redo 不识别补写副本遇到的已压实页（redo 单测与矩阵都以 `invalid slot 0` 失败，正是 `compact` 把这份 kill list 当成指向死空间；矩阵里是“页已交给分配器，其后有 checkpoint”一格，checkpoint 把压实后的页刷了盘）；出链记录留着活槽位仍重放；不校验就写日志；登记先于归还被注销（矩阵与引擎级的同一格——归还与注销必须同一锁临界区，靠的就是这一格）；代际先于移交发布（“不在 freelist”）。两条记录背靠背没有单独的判别实验：redo 自己归还之后，旧顺序下的同一个崩溃点同样能恢复，这一条是结构保证，不是可观测行为。

实验脚本本身出过一处错：它只在全部实验结束后还原源码，相邻实验之间不还原，于是“checkpoint 不补写”的改动留在其后每项的二进制里，这几项的矩阵检查都先在“已登记、未写记录，其后有 checkpoint”一格失败，实际没有测到各自的缺陷（上一轮记录的 H3 矩阵结果即属此种，当时的 H6 是单独重跑的所以有效）。已改为每项从未改动的源码出发，七项全部隔离重跑，上表为重跑结果。

门禁复跑（最终代码）：fmt、`git diff --check`、CI grep 守卫、Clippy/rustdoc（`-D warnings`；storage/heap/hnsw/btree/graph/engine/wire）、MSRV 1.86 的 `cargo +1.86.0 check --workspace --all-features` 通过；pg-am-heap 121（默认与 `--all-features` 各一次）、pg-am-btree 139、`btree_loom` 2、pg-am-graph 9、pg-am-inverted 73、pg-am-hnsw 261、`hnsw_loom` 4、pg-txn 99、pg-catalog 32、pg-wire 94、pg-engine（`--all-features` 515 通过、默认 491）、`m2b_crash_rounds` 4（150/12）通过。门禁脚本原先没有 heap 步骤，这次补上 heap 的两个步骤及其 Clippy/rustdoc，并加上 txn/catalog/inverted 三个套件。

本机备注：三个套件共 12 个失败，全部落在两类已知的超时问题上，没有一个是数据或恢复结果不符。其一，`target/debug` 下 spawn 子进程的用例因二进制启动慢而超时——`storage-default` 的 `crash_recovery` 9 例报 “child did not finish workload in time”（等 30 秒），`engine-all` 的 `phase4a_sequence` 1 例报 “child never became ready”（等 10 秒）；门禁实际运行的同一份二进制（SHA-256 相同）拷到 `/tmp` 重跑分别为 12/12（20 秒）与 23/23。其二，`phase5b1_gc` 的 `background_gc_makes_progress_with_back_to_back_writers` 在 `engine-all` 与 `engine-default` 各失败一次，报 “background GC starved behind two writers”。门禁期间本机负载均值在 17–72 之间（另一项目的集成测试在同时运行，`fseventsd` 与 ESET 实时扫描各占一核以上），而该测试要求后台 GC 在两个不停写入的线程之间 10 秒内拿到表锁；同一份最终代码在负载约 5 时整套 25/25（94.6 秒）。门禁后用门禁实际运行的两份二进制（SHA-256 相同）复核：`--all-features` 那份整套并行 25/25 两次；默认特性那份在负载均值 8–14 时整套并行 5 次失败 3 次（每次只挂这一条），`--test-threads=1` 整套 25/25，单独运行 12/12 且每次不到 1 秒——失败只出现在“整套并行 + 机器有背景负载”时。门禁后本机一直没回到负载 5 以下，所以“安静机器上整套并行通过”只有 14:25 那一次同源码的运行为证。该测试只做 INSERT，不走出链路径，未作修改——放宽超时可能掩盖真正的饥饿；已登记于 tech-selection §14，Stage E 一并裁决。

**第四轮复核修复（2026-12-09，v1.45，依据 tech-selection v1.46）——释放欠的代际先于出链记录落盘**：复核指出 v1.44 的顺序是“归还 → 注销登记 → 代际推进两次”，登记在代际持久化之前就被注销，违反 §7.4 对 pending pair 写明的“只有 post-free generation 持久化后才能注销”；当时的回归只查页与 freelist，没有查恢复后的代际。先写回归在原代码上确认：给崩溃窗口矩阵的每一格补上“恢复后关系代际 = base + 2”的断言，原代码在第一个释放页的窗口就失败——checkpoint 的副本把页归还了，恢复后的代际却还是 base（3，应为 5）。窗口比复核指出的更早：`HeapCleanup` 一旦落盘，它的 redo 就会归还这一页，而两次推进一条都还没写。

修复没有照搬复核建议的两点（注销推迟到两次推进成功之后；checkpoint 补写时连带补写 `GcGenerationUpdate(post)`）。这两点只救得了“崩溃前恰好有 checkpoint 抄走登记”的情形；没有 checkpoint 时 WAL 里没有任何代际记录，恢复后仍是 base，复核要求的回归 (a) 照样失败。要让“页已释放 ⇒ 代际 = base + 2”对所有崩溃点成立，代际记录必须排在 `HeapCleanup` 之前：现在两次推进（出链一次、归还一次，与 B+Tree 合并相同）在登记和两条记录之前写 WAL 并发布。恢复因此只会落在两种状态——页仍在链上、仍被占用，代际是停点已推进的次数（0、1 或 2）；或页已归还恰好一次，代际恰为 base + 2。登记不会活过它所欠的代际，checkpoint 的补写不需要变。代际推进落盘而出链没落地只是让关系多前进一次。代价是内存里的代际先于结构变化发布；vacuum 全程持有关系的 `AccessExclusive`，GC 协调器取 `base_generation` 也在表锁之内，现有读者不受影响。

新增停点 `BeforeGeneration`、`BetweenGenerations`，AM 级矩阵由 8 格增至 12 格，每格同时断言页与代际；引擎级测试同样扩到 6 个停点 × 有无 checkpoint，走真实 `Engine::open`，并断言其后每一页的释放恰好推进两次、重开后不变。原先“代际发布失败不搁浅页面”的回归按新顺序重写为两条：代际无法推进时页原样保留（在链上、仍占用，WAL 里没有任何点名这一页的记录，重开后一致）；第一次推进成功、第二次被拒时同样原样保留，且 WAL 恰多一条 `GcGenerationUpdate`。AM 级 fixture 按 `pg-engine` 的方式接上代际快照（checkpoint 写 `heap-generations.meta`，重开先读快照再重放）；不接的话，带 checkpoint 的格子会因 fixture 缺接线而丢代际，与协议无关。

10 项“把缺陷改回去”的实验全部被对应回归抓住（共 20 条检查，每项只改回一处、其余保持修复后的代码）。前六项同上一轮：redo 不归还它解开的页；checkpoint 不补写登记的出链；redo 不识别补写副本遇到的已压实页；出链记录留着活槽位仍重放；不校验就写日志；登记先于归还被注销。新增四项围绕代际：代际记录排回移交之后（即复核发现的顺序——矩阵与引擎级都在“两次推进之间”一格失败，恢复出的代际少一次）；只推进一次、或跳过第一次推进（都在“下一趟回收后每页恰好推进两次”处失败）；第二次推进被拒仍然继续（回归拿到 `Ok`，页被释放）。其中“忽略第一次推进的错误”没有单独的实验：代际溢出时第二次推进必然同样失败，这个改法没有可观测差异。实验脚本第一版给后两项配错了回归（把不可观测的那一个当成缺陷、又让矩阵去查被拒的推进），按上述结果改正后重跑，此为重跑结果。

门禁复跑（最终代码，机器负载正常，负载均值 3–5）：全部步骤零失败——fmt、`git diff --check`、CI grep 守卫、Clippy/rustdoc（`-D warnings`）、MSRV 1.86 通过；pg-storage 295、pg-am-heap 122（默认与 `--all-features` 各一次）、pg-am-btree 139、`btree_loom` 2、pg-am-graph 9、pg-am-inverted 73、pg-am-hnsw 261、`hnsw_loom` 4、pg-txn 99、pg-catalog 32、pg-wire 94、pg-engine（`--all-features` 516、默认 492）、`m2b_crash_rounds` 4（150/12）。上一轮门禁的 12 个超时类失败这一次一个都没有出现，与“本机负载所致”的判断一致。`engine-all` 的 516 是真实数字：上一轮记的 515 里有一行来自超时用例子进程的输出。

---

## Stage E：联合回收、百万边与全 crash matrix（已完成）

| 任务 | 交付物 |
|---|---|
| 联合场景 | heap/B+Tree/HNSW/inverted/Graph 同时存在，覆盖长快照、部分 HOT 链、TOAST 共享 group、空 token upsert、并发 DML 与 GC |
| Graph 数据规模 | 固定 **15,625 nodes × 64 edges = 1,000,000 edges** 的基准数据集，包含自环、重复边和无向图；枢纽节点度数上限 **256**，同时记录平均度数、最大度数与数据/查询 SHA256，避免用无限 hub 改变验收口径 |
| Graph 基准 | release 下分别验收：768 节点有界分量的 OUT/IN/BOTH 3 跳 **<50ms**；带显式环边的真正连通百万边图单轮 3 跳 **<500ms**（复核后正式调整，不能再把有界分量写成无条件连通图指标）。有向与无向都要测量，多轮复测按各轮最大值和全局最大值报告，越线不得省略。记录绝对延迟、engine-cold/warm、并发度、吞吐与预算配置 |
| Stage E 前置性能裁决 | 外部 review 的 128k 边实测外推为 0.4–0.9s（目标的 8–17 倍，非百万边实测），加边约 9ms/条。开工前必须选择并实施邻接读取优化（减少重复 pin 与未输出 `source_tid` 的 identity 点查）及 sequence 批量预登记，或正式调整指标/数据集；不得将外推写成百万边实测 |
| GC 基准 | 使用引擎默认 **64 页批次**，分别覆盖顺序与确定性乱序堆布局；每个索引的死键先按 `(编码键, TID)` 排序。记录每次单页合并、每个完整 coordinator 批次（含末批收尾与提交）、关系级窗口、队列长度、总回收时间与 CPU；**单页合并与完整批次 p99 均 <100ms**，不能退化为整表长暂停。默认 4×50,000 行，每关系每批最多合并 16 个空叶 |
| 全 crash matrix | WAL commit 前后、collect/reclaim 前后、compact/unlink/free 前后、manifest/页链替换前后、pending 溢出、TOAST 缺块、DROP 后重建、重复 open/reopen |
| 并发验收 | reader×GC×DML、reader×merge×DML、长快照×页复用、GC×DROP、worker 启停、预算耗尽与 `Capacity` |
| 资源验收 | visited、队列、批次页数/字节数有界；无后台线程泄漏、无全关系 dead set、无未 join worker |

**历史口径说明（v1.49）**：下列 v1.46–v1.48 记录中的“百万边 <50ms”均指 768 节点有界分量，不代表真正连通图；当时的“完成”结论均已被第三次性能复核重开。最终指标以本 Stage 的验收表和 `docs/phase5b-1-benchmarks.md` 为准。

**实施进展（2026-12-10，v1.46）**：

- **前置裁决**：本阶段不为多会话显式事务的“先遍历、后写入”重写锁协议；该用法明确不支持，保留既有死锁检测与牺牲者重试。普通自动提交读写及并发 DML × GC 必须无挂起。
- **Graph 热路径**：可见性判断、HOT 链解析与定宽 GraphItem 读取合并为一次 heap pin；三节点两链查询由 20 次 pin 降为 15 次，回退旧路径会判别性失败。Graph edge ID 改为每 64 个一批持久化预留，普通 sequence 仍逐值持久化；预留内 ID 连续，重开从未用预留之后继续，禁止复用。
- **联合正确性**：新增 heap/B+Tree/HNSW/inverted/Graph 联合回收，覆盖长快照、部分 HOT 链、TOAST、空 token upsert、并发 DML × GC、崩溃重开和页复用。联合测试发现并修复了倒排刷新把 HOT 根误判为已删除的问题：只有非 HOT 的旧版本才可被判为失效，HOT 链根的原文档继续有效。
- **基准工具**：`examples/phase5b1_stage_e.rs` 提供确定性百万边数据、数据/查询 SHA256、冷/热缓存、BFS/DFS × OUT/IN/BOTH 和 50ms 门禁；`examples/phase5b1_gc_stage_e.rs` 逐次测量单叶合并并记录 GC 周期、CPU、队列与资源。128k 边构建 100.175 秒，18 次 3 跳查询全部低于 50ms；1,000 行 GC smoke 的单叶合并 p99 为 0.084ms。完整数字见 `docs/phase5b-1-benchmarks.md`。
- **时序门禁**：`background_gc_makes_progress_with_back_to_back_writers` 直接检查 FIFO 锁队列顺序（GC 的 `AccessExclusive` 先于第二个写者的 `RowExclusive`），5 秒期限只作挂起保护，不再把完成墙钟或写入批次数当作进度判据。
- **完成状态（2026-12-10）**：有向与无向百万边均已完成，构建分别为 644.073 / 686.206 秒，36 次 3 跳全部低于 50ms，复用数据集的正式门禁也通过。默认 10,000 行 GC 验收的单叶合并 p99 为 0.087ms。联合回归、并发与崩溃矩阵、workspace 全量测试及 doc-tests 全部通过；十个 crate 的 Clippy/rustdoc（`-D warnings`）与 MSRV 1.86 `cargo check --workspace --all-features` 通过，fmt 与 `git diff --check` 通过。

- **复核修复（2026-12-10，v1.47）**：修复 Graph edge sequence 在 `i64::MAX` 附近无法发行最后合法 ID 的边界 bug；manifest 复用现在重新校验真实节点、边、度数与 SHA256，遍历逐行对照独立 BFS/DFS 模型。百万边拓扑采用 768 节点有界分量，兼顾邻接压力与 50ms 指标。GC 合并窗口改由 coordinator 记录，首页包含锁与批次工作、后续页不重复累计，历史最多 1,024 条；默认 10,000 行验收 p99 为 71.687ms。防饿死回归同时检查 GC 错误与隔离状态。最终 v4 有向与无向百万边验收均通过：构建分别为 566.271 / 621.411 秒，36 次 3 跳全部低于 50ms，复用数据的无放宽正式门禁也通过。相关完整回归、Clippy、rustdoc、MSRV、fmt 和 `git diff --check` 全部通过，Stage E 复核修复完成。

- **二次复核修复（2026-12-11，v1.48）**：GC 默认改为 4 个关系、单页批次，采集 60 个真实合并窗口，并新增 `dropped_windows`，避免少量样本和被截断历史冒充完整 p99。Graph 新增可配置并发 reader、reader×DML 以及 heap/index 逐行一致性校验；identity 对未知 record_type 响亮报错。最终 Graph 并发与全量校验均通过：有向/无向百万边单线程 3 跳全部低于 50ms，四线程压力与 reader×DML 无错误；GC 60 个真实样本 p99 为 7.888ms。相关回归、Clippy、rustdoc、MSRV、fmt 和 `git diff --check` 全部通过，二次复核修复完成。

- **三次性能复核修复（2026-12-11，v1.49）**：B+Tree 的 GC 幂等删除 hint 在右跳后记录实际检查叶，不再为每个不存在的键重扫整段空叶；普通 DML 删除恢复写锁优先，避免读锁升级窗口内并发 UPDATE 报 `EntryNotFound`。GC 使用默认 64 页批次，每关系每批最多合并 16 个空叶，并记录全部单叶合并、完整批次、关系窗口和队列深度。Graph 热路径只解定宽身份字段与 varlena 信封，集合成员查找改为哈希且保持确定性输出；连通数据集用显式环边和 manifest 校验保证拓扑。默认 4×50,000 行的 640 个单叶合并样本 p99 为 5.372ms、40 个完整批次 p99 为 19.303ms；4×200,000 行复测分别为 6.245ms 与 17.857ms，历史均无丢弃。768 节点有界分量的有向/无向查询最大值分别为 29.776/38.623ms，通过 50ms 门禁；真正连通图的 BFS 最大值为 389.866ms，**原 50ms 目标未达成**，正式调整后的 500ms 门禁通过。完整口径与数据见 `docs/phase5b-1-benchmarks.md`。

- **完成状态（2026-12-11，v1.50）**：第三次性能复核的回归与性能门禁全部收口。B+Tree functional 53/53、loom 2/2；workspace 默认特性测试在一小时总超时后按目标分段续跑，所有已执行目标通过；Stage E 相关 all-features 的 GC 29/29、Graph 21/21、graph traversal 10/10、sequence 23/23。最终默认 GC release 复测的单叶合并/完整批次 p99 为 6.902/21.090ms。fmt、`git diff --check`、本轮涉及 crate 的 Clippy/rustdoc 和 MSRV 1.86 workspace check 均通过。Stage E 已完成；Stage F 的全 workspace release、两轮终审与归档不在此完成声明内。

- **四次复核修复（2026-12-14，v1.51）**：第三轮收口后重新打开两项代码问题。普通 B+Tree、Graph 派生索引与 HNSW sidecar map 的 GC 清理现在都先按 `(编码键, TID)` 排序，不再把堆页顺序直接交给 `DeleteHint`；新增乱序堆布局回归，撤回普通索引排序后 buffer hits 从顺序布局的 3,540 增至 38,407 并被测试抓住，恢复排序后通过。`delete_with_hint` 的 WAL 记录和物理删除改为共用写锁下重新计算并越界检查的槽位，接口明确要求调用方持有关系级排他锁或提供等价串行化；新增测试钩子在读锁释放后移动目标槽位，旧实现判别性报 `remove slot 1 beyond slot count 1`，修复后两个条目/三个条目两种形态均通过。B+Tree functional 54/54、GC 32/32 通过；Graph 与 HNSW 也各有独立乱序回归，撤掉对应排序后分别由 29,835/69,052 与 24,841/41,457 buffer hits 判别失败，恢复后通过。乱序 200,000 行的单叶合并/完整批次 p99 为 4.874/19.049ms，默认顺序布局复测为 5.894/18.017ms，均通过 100ms 门禁；无测试负载下有向五轮/无向四轮连通图的全局最大值为 353.415/358.328ms，正式不放宽门禁最大值为 339.848/297.408ms；外部复核与本机并发负载下分别出现 519.6/653.776ms，已按多轮最大值和负载敏感性如实登记，不再宣称 500ms 稳定保证。

**验收**：
- 全 crash matrix 无丢行、无重复、无半成品、无悬空索引项。
- 768 节点有界分量 3 跳 <50ms、真正连通百万边图单轮 3 跳 <500ms；有向/无向多轮最大值完整记录。顺序与乱序堆布局在默认 64 页批次下单页合并与完整批次 p99 均 <100ms；GC 无 TID 泄漏与 dangling index entry。原始命令、数据/查询 hash、环境与结果写入 `docs/phase5b-1-benchmarks.md`。
- 资源与暂停窗口数据完整，不能只报通过而不报暂停成本。

---

## Stage F：全量门禁、两轮对抗审查与归档（1–2 天）

| 任务 | 交付物 |
|---|---|
| 全量回归 | workspace 默认 feature debug + release；`pg-am-graph` debug + release；保留 TP/ANN/full-text/Wire/TOAST/DataFusion 全部回归，不发明不受支持的 workspace all-features test 口径 |
| 静态门禁 | `cargo check --workspace --all-features`、MSRV 1.86 实编译、逐 crate Clippy/rustdoc、fmt、`git diff --check` |
| 对抗审查 ×2 | 第一轮实现审查 → 修复 → 第二轮复核；重点为 Graph 完整性、GC 合并、generation、PageFreeV2、旧快照、DROP、预算与 crash |
| 覆盖率 | 若新增覆盖率，必须另注册 `pg-am-graph` 专用 job；不得沿用 pg-am-hnsw 的 90% 结果冒充本 crate 覆盖率 |
| 归档 | `docs/stage_spec.md` 增加 Phase 5b-1 各节（交付内容/关键约束/审查回流/验证数字）+ `docs/phase5b-1-benchmarks.md` + 本计划的最终实现补充 |

**实施进展（2026-12-14，v1.52）**：第一轮实现审查覆盖 Graph 定宽解码、Graph 完整性、GC 排序与 hint、序列预留、DROP 和恢复路径，未发现 P0–P2；补上 `graph_item_ids_from_tuple` 与完整 `decode_tuple` 的 P3 等价回归，覆盖 inline JSONB、TOAST 指针、NodeId 尾随字段和截断输入。第二轮复核 B+Tree Cleanup/PageFreeV2、heap 出链、checkpoint 注册、DROP 备忘录及 GraphKeyCodec/JSONB 契约，未发现新增 P1/P2/P3。Graph debug/release 各 9/9、engine lib 161/161、全 feature 编译、MSRV 1.86、十 crate Clippy/rustdoc、fmt 与 `git diff --check` 已通过。workspace debug 因两小时任务超时改为分段续跑并全部通过，workspace release、DataFusion debug/release 均全量通过。B+Tree loom 2/2、HNSW loom 4/4，Stage F 完成。

**提交前小复核（2026-12-15，v1.53）**：GraphItem 等价回归补充 `id/src/dst` 分别为 5/11/22 的边及 inline、TOAST、NodeId 三种编码形态；临时交换 src/dst 读取偏移后该回归失败，恢复后通过，证明定宽字段错位能被测试捕获。ROADMAP 同步注明 Stage F 尚未提交、CI 尚未运行，并删除 Stage E 行末过期的“Stage F release/full closeout remains separate”。

**验收命令（全阶段收口）**：

```bash
cargo test --workspace
cargo test --workspace --release
cargo test -p pg-am-graph
cargo test -p pg-am-graph --release
cargo test -p pg-engine --features datafusion
cargo test -p pg-engine --features datafusion --release
cargo check --workspace --all-features
for crate in pg-storage pg-txn pg-catalog pg-am-heap pg-am-btree pg-am-hnsw pg-am-inverted pg-am-graph pg-engine pg-wire; do
  cargo clippy -p "$crate" --all-targets --all-features -- -D warnings || exit 1
done
cargo fmt --all -- --check
for crate in pg-storage pg-txn pg-catalog pg-am-heap pg-am-btree pg-am-hnsw pg-am-inverted pg-am-graph pg-engine pg-wire; do
  RUSTDOCFLAGS="-D warnings" cargo doc -p "$crate" --all-features --no-deps || exit 1
done
CARGO_TARGET_DIR=target/msrv-phase5b cargo +1.86.0 check --workspace --all-features
```

---

## CI 注册清单

| # | 内容 | workflow/job | 运行条件 |
|---|------|-------------|---------|
| 1 | crate 骨架、AST、GraphItem/JSONB/PageFreeV2 golden tests（Stage 0） | ci.yml 新增 `pg-am-graph` matrix + pg-engine 既有 matrix | 每 push |
| 2 | Graph DDL/DML、完整性与 sequence（Stage A） | `pg-am-graph` test matrix | 每 push |
| 3 | BFS/DFS、属性与 PG Wire（Stage B） | 同上 + engine/wire 既有 matrix | 每 push |
| 4 | multi-AM GC、增量收集与回收（Stage C） | 单元每 push + crash rounds 手动/nightly | 每 push + 手动 |
| 5 | 空 leaf merge、generation、PageFreeV2（Stage D） | 单元每 push + crash rounds 手动/nightly | 每 push + 手动 |
| 6 | 联合回收、百万边、全 crash matrix（Stage E） | 单元每 push + 手动 release benchmark/nightly | 每 push + 手动 |
| 7 | 全量回归与两轮对抗审查（Stage F） | 全 workspace debug/release + MSRV + 静态门禁 | Stage F 收口时 |
| 8 | 覆盖率 | 独立 `pg-am-graph` coverage job（若注册） | 每 push；不得复用 pg-am-hnsw 结果 |

---

## 风险与开放问题（登记，不阻塞）

- **Graph DML 串行化**：三类完整性 DML 使用 `AccessExclusive`，写吞吐有明确上限；只有证明该协议正确后，才评估是否需要更细粒度的写锁，不在首版引入未定义的 graph write gate。
- **Graph 读写锁与升级死锁（Stage E 前裁决）**：显式事务的遍历持 `AccessShare` 至事务结束，`ADD NODE`、`ADD EDGE`、`DELETE NODE` 的 `AccessExclusive` 会等待；写者排队后，防饿死规则还会阻塞后续遍历、`UPDATE NODE` 和 `DELETE EDGE`。两个会话各自“先遍历再加边”会在锁升级时互等并形成死锁，检测器约 80–100ms 选出牺牲者，被杀方可重试，不是永久挂起。单 Agent 低频写入的主场景影响有限，Stage B 仅登记；若要多会话事务内“先查后写”，Stage E 前必须完成更细粒度锁/短读锁协议与升级回归，否则明确该用法不受支持，仅保留检测器与重试约束。
- **关系级短停写**：空 leaf merge 的父指针更新需要 `AccessExclusive`，这是首版明确接受的正确性降级；必须测量窗口，不能描述成完全 online/no-pause。
- **多关系 GC 头阻塞**：单 worker 简单可靠，但大关系可能拖慢其他关系；后续按公平调度和页预算优化，不提前引入多 worker 锁竞争。
- **GC 末批收尾预算边界**：页/字节预算只约束增量扫描与批内索引键处理，不包含末批 `vacuum_toast` 的主表/TOAST 全量物理扫描、随后的 chunk 物理删除及 WAL/fsync，也不包含 HNSW redirect 的全节点扫描与邻接表物化。这些收尾仍在 `AccessExclusive` 临界区内，停写时间可随表/图大小线性增长，不得宣称整个 GC 周期都是严格有界批次。
- **Graph 遍历资源**：已有结果数、visited 和投影字段内容字节硬预算，超限返回 `Capacity`，不静默截断；流式邻接只限制内存，不限制重复边/已访问边 I/O，枢纽节点场景仍需确定性分页与 Stage E 重复边基准。
- **JSONB 语义**：首版只做合法性校验和文本输出，不保证对象键序、数值精度比较或 JSONPath。
- **R2 行格式升级与多索引 backfill**：交叉引用 `docs/architecture-risks.md` R2。该 RFC 必须单独进行，**不在 5b-1 顺手实施**；当前 HNSW 的“仅空表可建、每表至多一个索引、不 backfill、行内单 NodeId”约束继续有效，GC coordinator 不得借此扩大范围。
- **超大图遍历**：百万边是验收规模，不是无限扩展承诺；分布式遍历、分页和更复杂图算法不在本阶段。
- **老目录兼容**：side file 不存在时按无 Graph 处理；side file 损坏或遇到未知 `GRAPH_AM_OID` 按未知 AM 处理，不能误认 B+Tree。
- **GC 回收失败**：后台错误保留工作项并重试，不能将未完成回收伪装成成功；严格磁盘配额与重试指标后续补齐。
- **覆盖率**：若新增 `pg-am-graph` coverage job，需独立阈值与报告，不能借用其他 crate 的数字。

---

## 修订记录

| 版本 | 日期 | 内容 |
|---|---|---|
| v1.0 | 2026-11-24 | 初稿：按技术选型 v1.1 拆出 Stage 0–F 的交付物、验收、CI、依赖锁定和两轮审查；覆盖 Graph 完整性、增量 GC、空 leaf merge、双代际 PageFreeV2、百万边与 crash 验收。 |
| v1.1 | 2026-11-24 | 审查修复：GraphItem 全部读取增加 `record_type` 过滤，避免节点被当成自环边、同名 edge 被当成节点；Stage 0 明确 Graph AM 的 `build/search/insert/delete/scan/freshness` 契约。`GcWork.pages` 改为 `BTreeMap<PageId,GcPageWork>`，collect/reclaim 共用去重页序，禁止重复回收。内部结果增加 `source_tid` 供未来 Fusion 回表，当前 SQL 投影不变；补单节点零边与仅有 edge 的判别性回归。 |
| v1.2 | 2026-11-24 | 外部审查修复：以 `graph/<oid>/metadata.bin` 替代 `pg_graphs` 系统表，避开 bootstrap/catalog 改动；冻结 identity/out/in 三套 GraphKeyCodec 与 edge_id 精确删除路径。新增 `BTreePageCleanup=60` 隔离 B+Tree 父 separator/downlink 与 heap cleanup。补 JSONB Arrow 映射、Time-range Stage B 归属、Graph name 唯一性、GraphTraversal EXPLAIN、p99<100ms 合并窗口、百万边度数上限与 R2 交叉登记。 |
| v1.3 | 2026-11-24 | 深度审查修复：GC 增加预算、resume cursor 和 collect-time generation；`BTreePageCleanup` 增加 `parent_slot/new_child_page_id` 并区分空 separator 与 downlink 删除。GraphStore 创建/构建幂等化；DataFusion 显式拒绝 JSONB 比较；Graph 关键字改为语句上下文相关，恢复普通 SQL 标识符兼容性。 |
| v1.4 | 2026-11-24 | 裁决 generation 仅在 DROP、新页入链、unlink、free 时递增，普通 DML 不递增，页复用另用 `page_generation`，避免持续写入导致 GC 活锁。`BTreePageCleanup` 增加 `sibling_page_id` 并纳入 DPT。明确方向/MAX_DEPTH 必填及 JSON `null`/`{}` 属性语义；补 Stage 0 实现修订与依赖锁定。 |
| v1.5 | 2026-11-24 | Stage 0 复审修复：DataFusion JSONB 列判定改为按表限定，修复同名 TEXT 列被误拦并补回归；窗口 partition/order、`~`/`~~`、UNION/CASE 的 JSONB→TEXT 静默降级登记为 Stage B 遗留事项。 |
| v1.6 | 2026-11-25 | Stage 0 复审修复：放弃表名匹配与表达式形状黑名单，改为按 plan schema 字段元数据执行“纯投影 + `IS [NOT] NULL`”白名单；覆盖表别名、派生表、CTE 且保持同名 TEXT 列兼容。窗口 partition/order、`~`/`~~`、UNION/CASE 及其他 JSONB 运算统一响亮拒绝，并补端到端回归。 |
| v1.7 | 2026-11-25 | Stage 0 复审修复：inverted 清理识别共享 `.pg_rust_tmp` 与真实 spool 文件名；CreateGraph 纳入 wire DDL 规则；Stage B 明确 graph registry 对执行/EXPLAIN/wire 的存在性校验。登记 JSONB 递归/数值输入、二进制结果、旧目录和类型关键字边界；GcPageWork 要求 dead_tids 严格升序。Stage A 冻结 Graph 整行派生三键的独立索引维护路径及“索引删除 durable 先于堆失效”顺序。 |
| v1.8 | 2026-11-25 | Stage A 实现：Graph DDL、registry、DML、派生索引维护、TOAST 与恢复落地。内部关系和 sequence 命名固定，Graph 索引导用 `AmKind::Graph + Bytea`；auto-commit 锁后重取快照，HOT 与跨页更新分别维护索引。补事务、并发、loser、vacuum crash、无向图、自环和旧快照回归，进程崩溃钩子归 `test-harness`。 |
| v1.9 | 2026-11-25 | Stage A 审查修复：补 registry 损坏负例（缺 side file、first_page 不一致、缺索引、缺 sequence），缺失 side file 的 live catalog 改为 `Corrupted` fail-stop；补并发 CREATE GRAPH 唯一性与参数化 DML/回滚。锁后重取快照保留原 curcid，修复显式事务内后续 DML 不可见先前写入的问题。 |
| v1.10 | 2026-11-25 | Stage A 深度审查修复：邻接扫描遇到非 20 字节 key 改为 `Corrupted`，避免级联删除静默漏边；side file 存在性校验同时从 Graph 索引和内部 Graph catalog relation 推导，覆盖全部索引与 side file 联合损坏。补对应回归。 |
| v1.11 | 2026-11-25 | Stage A 并发修复：非 HOT 更新只插入新 TID 项，删除也保留旧项至 vacuum，未提交操作不再隐藏已提交版本；补跨页更新与未提交删除的并发回归。图重名错误消息明确为 graph，移除恒真的 refresh_after_lock 死参数。 |
| v1.12 | 2026-11-25 | Stage A 审查收尾：新增 `GraphExists` 错误变体并保留 wire SQLSTATE 映射；并发回归改为两个事务删除同一条边，明确未提交删除的可见性语义；文档同步删除旧项保留至 vacuum。 |
| v1.13 | 2026-11-25 | Stage B 实现：BFS/DFS 确定性遍历、OUT/IN/BOTH 邻接去重、遍历预算、Graph registry 与 wire 存在性校验、Simple/Extended JSONB 结果形状、Time-range BETWEEN 归一化与 Timestamptz 参数绑定。 |
| v1.14 | 2026-11-26 | Stage B 审查修复：修复显式事务快照、无向图与空图语义；邻接流式读取、轻量身份投影、BFS 入队前去重、DFS 深度受限递归及精确增量预算落地，预算接入 EngineConfig。校正 GraphStore/search 和 `(neighbor_id,edge_id)` 归并契约，补空/非空 Simple/Extended、重复邻接、TOAST、MAX_DEPTH 0 与预算边界回归。 |
| v1.15 | 2026-11-26 | Stage B 深度审查修复：响应预算统一为投影字段内容口径并补错误提示；EXPLAIN 增加 requested/effective direction，无向图与实际执行一致。补 B+Tree 回调锁契约、跨叶错误传播与 TOAST 不 detoast 判别性测试；登记邻接 I/O 限制及 est_candidates=unknown。 |
| v1.16 | 2026-11-26 | Stage B 外部 review 修复：BETWEEN 与额外 AND 的两种顺序均响亮拒绝，补双向回归；快照不可见邻居跳过而物理缺失仍报 Corrupted。GraphNotFound 统一 engine/wire 消息，解析器注释与 `>=`/`<=` SQL 面同步；登记 Stage E 前置性能裁决（邻接 pin/identity 点查与 sequence 批量优化或调整指标）。 |
| v1.17 | 2026-11-26 | Stage B 二轮深度审查登记：补充 AccessShare 遍历事务阻塞 AccessExclusive 写入、排队写者防饿死及“先遍历再加边”的升级死锁语义；检测器选牺牲者可重试。主场景影响有限，Stage B 不改代码；Stage E 前裁决细粒度锁/短读锁或明确不支持该用法。 |
| v1.18 | 2026-11-26 | Stage C 实现：增量 coordinator、GcParticipant、页/字节预算、horizon 合并重 collect、Weak worker 与 gc_once 同路径执行。Heap 页级 dead scan、Graph 三派生键、B+Tree 页内压缩、inverted 提交后 merge、HNSW tombstone/redirect 接入；续游标区分最后已处理页与首个未处理页，修复漏页。 |
| v1.19 | 2026-11-26 | Stage C 审查修复：split-incomplete 页禁止压缩且预检查不触发 FPI，后台只消费显式队列以允许空闲，失败重试始终等待 100ms 背压，stop 同时等待 worker join 与手动 gc_once 互斥，避免 shutdown 竞态。 |
| v1.20 | 2026-11-26 | Stage C 深度审查修复：start/stop 通过 worker gate 串行化 join 与执行互斥，消除停止过程中重启 worker 的竞态；补 20 次反复启停回归。 |
| v1.21 | 2026-11-26 | Stage C 统计修复：`heap_pages_compacted` 改为按 HOT 分类后的真实 kill 集计数，不再把含 dead candidate 的页误报为已压缩；补部分 HOT 链回归。 |
| v1.22 | 2026-11-27 | Stage C 外部 review 修复：失败关系隔离/退避与错误汇总落地，永久失败项不会被后续全库排队复活；倒排刷新与 heap 批次解耦。干净页计入页/字节预算，收集结果显式携带最后已处理游标；修复统计版回收提前 compact 导致索引键为空及二次回收，补末批干净页的 TOAST/HNSW 收尾。`ManualActiveGuard` 异常时复位，HNSW/倒排只在末批执行。新增最小 OID 坏关系隔离、后台前进、隔离不复活、干净页多批次、真实索引/页统计与反复启停回归。 |
| v1.23 | 2026-11-27 | Stage C 二轮深挖修复：新增批量物理 detoast，普通 B+Tree 外部键每批至多一次 TOAST 扫描，Graph 直接由定宽身份字段派生键；补扫描次数等于批次数的 480 行多批次回归。后台锁等待改为可取消 try_acquire 循环，stop 不被持锁调用方卡死，worker 内最后 Arc drop 跳过 self-join；失败分类改暂时错误白名单，错误按 OID 去重；在途完成保留更新游标，worker unwind 清理 processing 并隔离关系，finished handle 可重启。登记末批全量收尾预算边界，并校正普通 B+Tree 页内压缩的实际覆盖。 |
| v1.24 | 2026-11-30 | Stage C 三轮深挖修复：LOCATE 使用最近非空左邻与右侧链尾缓存，18,000 行、600+ 空叶 lookup/range 均正确且不再误报环。pg-txn 新增 FIFO `acquire_timeout`，两个背靠背写者下后台 GC 仍秒级完成；在途完成时保留新请求 horizon（仅队列语义，回收仍需锁后新水位），HNSW Storage 分类保留类型。detoast 汇编改 valueid→seq 索引且只复制目标 payload，离线路径只在普通 B+Tree 外部键需要时触发。新增暂时错误恢复清理、`gc_failed_errors`、auto_commit panic 的 abort/undo/锁释放回归；末批补充 chunk 删除与 WAL/fsync 成本。 |
| v1.25 | 2026-11-30 | Stage C 四轮复核修复：`auto_commit_with_pre` 在表锁后才注册快照，执行直接使用锁后当前 horizon；worker 每批与 `gc_once` 共用 execute 互斥，避免并发 GC 快照相互钉住水位并越过早期死行。reset 直接采用新 horizon 而非与旧值取 min，普通 B+Tree 外部键完全跳过无效 detoast（回归为零 TOAST 扫描）。补后台运行中删除后一次并发周期全部回收、`acquire_timeout` 超时出队/授予/FIFO 单测。 |
| v1.26 | 2026-11-30 | 历史 B+Tree 边界修复：大键叶删空后的死空间不再导致重插 split 假损坏。pessimistic insert 对少于 2 个活条目的页先在原写 guard 下 `ensure_fpi + BtreePage::compact`，再重试插入；不改变 split WAL 协议。新增 3 行 2500 字节键全删后连续插入 3 行的回归。 |
| v1.27 | 2026-11-30 | P0/P2 复核修复：所有压缩路径改为压缩后立即 `log_page_init` 写后像 FPI，修复同 checkpoint 周期后续写入崩溃时 redo 在旧布局报 page full。SplitCopy 左页同步压缩并记录后像，pending 分割点优先保留右半后续插入空间，消除大键树高线性膨胀。新增内联/显式压缩无 checkpoint 崩溃恢复、200 个纯大键插入及 bulk build 后续 400 行插入回归。 |
| v1.28 | 2026-12-01 | 重复键 P1 修复：`find_parent_with_downlink` 在父层先右后左查找 downlink 并替换写路径父 guard，覆盖 freelist 页 id 逆序；左移仍 drop 后获取以维持 DOWN/RIGHT 锁序。新增 GC 后 3000 行重复键重插回归，验证无 256 次重试耗尽、无索引项缺失。 |
| v1.29 | 2026-12-01 | 重复键复核收尾：写路径新增 `find_child_for_insert`，重复分隔符从最左候选向右定位，普通读路径不变。父页校验失败时以双向 sibling 搜索回退，左移改用 `nearest_nonempty_left_on` 而非原始 prev，避免 split 造成的跳页；锁顺序为先 drop 再获取。补大键重复、混合唯一/重复键及完整 GC/B+Tree 回归。 |
| v1.30 | 2026-12-01 | 第三轮复核纠正：撤销最左候选和位置落边/槽位，恢复原有 `find_child`、父 split 落边及 `internal_lower_bound`。validate 改为真实 key 的非降序比较和真实范围比较，允许重复 key 的 TID/child PageId 逆序，不把页复用误报为范围重叠。新增 `validate_index` 诊断入口，三类场景均通过。 |
| v1.31 | 2026-12-01 | loom 性能收尾：`cfg(loom)` 下跳过页分配器数据文件扩容的真实 fsync，与 WAL 预分配等既有 setup-path 模型规则一致，生产耐久性不变。`LOOM_MAX_PREEMPTIONS=2` 两个模型均通过，测试体耗时从约 949 秒降至约 217 秒，回到 CI 约 5 分钟预算内。 |
| v1.32 | 2026-12-02 | 第四轮复核修复：新增 `nearest_nonempty_left_chain`（含外层 prev 环检测与跳数上限），叶层 LOCATE/POSITION/写下降越过已删空的 prev 提示直至链头，修复普通重复键索引删空尾页后查询返回 0 行的 P0 回归。`validate_page` 页内恢复严格 `(key, trailer)` 全序检查，仅跨页范围检查保留对页复用逆序的放宽。补 5 个 B+Tree 回归与 1 个引擎层 SQL 回归，其中 2 个负例分别证明叶层 TID 与内部层 child PageId 逆序会被 `validate` 拒绝。实测 `btree_loom` 在干净负载下约 116 秒（并行）/169 秒（串行），在 macOS 高频 TempDir 触发 `fseventsd`/实时安全扫描限速时可波动至 10+ 分钟。 |
| v1.33 | 2026-12-02 | 追加并发边界修复：POSITION 重读最近非空左邻时若其已被并发删空，继续从该页向左重查；pessimistic 写下降则放弃本轮并重试，不再对 0 条目页读取末项，避免下溢 panic 或假 Corrupted。`pin_leaf_for_insert` 已有同类重试防护，四处叶层调用现已全部覆盖。 |
| v1.34 | 2026-12-02 | Stage D 首切片设计：先冻结 generation 的持久化来源，再实现空叶合并。B+Tree meta 使用向后兼容的 18 字节 V2 记录 `(root_page_id,tree_level,relation_generation)`，旧 10 字节记录代际为 0；`page_generation` 取 `PageAlloc` 的 LSN，由 allocator 在分配与 WAL replay 时恢复，普通 DML 不改变，复用时必须更新。历史页无分配代际时禁止 merge。后续 split/CLR/merge/free/DROP 必须逐一接入，未接入前不得宣称 Stage D 完成。 |
| v1.35 | 2026-12-02 | Stage D generation 首切片实现：allocator 按 `PageAlloc` LSN 恢复 `page_generation`；新增 `BTreeMetaUpdate=61`，以单条 WAL 原子替换最新 meta，避免每次 split 追加导致 meta PageFull。替换路径在删除旧 LP 后先 `compact` 再插入，否则死字节会让单逻辑记录也 PageFull。split/根发布代际先于结构 Commit，CLR 同步推进；旧 10 字节 meta 兼容读取。600+ 空叶、40k 宽键及分配复用/重放回归通过。 |
| v1.36 | 2026-12-02 | Stage D 协议实现：26 字节 B+Tree meta V2 同时保存 relation OID/generation，heap 使用 `GcGenerationUpdate=62` 持久化；空叶只在精确非空左邻与有效父 downlink 下合并，cleanup 推进一次、free 再推进一次。`BTreePageCleanup=60` 的 `new_child_page_id=INVALID` 表示删除 downlink，parent/sibling/target 全入 DPT；cleanup 缺 free 可由 redo 补齐，页复用后旧 operation 不再 free。Graph DROP 在提交后释放派生索引/GraphItem 页并退役 sequence、side file，GC 永久隔离且丢弃在途 requeue。覆盖 split/bulk 两类树形、代际变化、600+ 空叶、宽键、页复用、cleanup 后崩溃、free 后崩溃及多层 Graph 索引 DROP。 |
| v1.37 | 2026-12-03 | Stage D 审查修复：BufferPool 注册 pending merge，Checkpoint begin 后补写 cleanup/free pair，cleanup/free × checkpoint 四种场景均恢复目标页且 generation=base+2，不再漏页或丢失 post-free 代际。Graph/普通 DROP 先移除活入口再 best-effort 清理，新增 `meta/dropped-pages.bin` 按 `(PageId,page_generation)` 持久化重试并保护新租户；DROP 提交失败恢复 GC，Graph/表均可重试。 |
| v1.38 | 2026-12-03 | Stage D 深度复核修复：`target.DELETED` 不再绕过父项/sibling unlink 修复，redo 按内容与 LSN 幂等恢复并验证上游引用后才 free。连续空叶沿 next 正向越过已 unlink 页直到全部合完；relation generation 在 meta 写锁内读取并替换，4 handle 并发推进 100 次无丢失。DROP 保存并恢复旧 GC 错误快照，已有 Corrupted 隔离不被失败 DROP 清除。 |
| v1.39 | 2026-12-03 | Stage D 对抗审查修复（依据 tech-selection v1.40）：修复三个 P0——FPI 落在 unlink 记录之后导致恢复后活树指向 freelist 页；合并不修右邻 `prev`，页被复用后左走解析外来页报 `Corrupted`；无条件删父 downlink 可把内部页删空，查询返回 `internal page with no entries`。修复 P1——`page_generation` / heap 代际随 checkpoint 丢失（新增 `meta/page-generations.meta`、`meta/heap-generations.meta`）；redo 逐条全库扫页且关系已 DROP 时报硬错误（meta 缓存 + 过期跳过）；`DROP GRAPH` 泄漏 TOAST 链、`DROP TABLE` 泄漏全部索引页。修复 P2/P3——非空目标返回 `Corrupted`；代际推进把 handle 缓存 root 写回 meta。另修复合并 WAL 协议的三个崩溃窗口（旧记录重放到已复用页的刷盘镜像会让恢复失败；两记录之间崩溃留下永久半死页；checkpoint 补写与页复用的时序）与 hook 自上膛。撤销 v1.39 “不更新右 prev”裁决。修复过程中新发现并解决两个由“内部页被排空”引出的 P0：删除 slot 0 的 downlink 后剩余首项键高于被合并范围，形成路由空隙，向该范围重新插入耗尽重启预算后 `Unsupported`（分隔键继承，online 与 redo 同一编辑）；合并要求左邻非空，内部页仅剩的空子叶卡住其右全部合并（左邻允许为存活的空叶）。登记限制：不删除内部页。 |
| v1.40 | 2026-12-04 | Stage D 复核补充（依据 tech-selection v1.41）：修复 P0——陈旧 `prev` 指向已被别的关系复用的 PageId 时，首键点查、从该叶起算的范围扫描、左边界插入与该叶的合并以 `Corrupted` 失败而 `validate` 通过；`prev` 改为“能沿 `next` 走回目标才采信”的提示，否则降级为经 downlink 与 `next` 的可信查找。可信查找的锚点用键范围校验（downlink 槽序在等值分隔键下与链序不同）。悲观写下降把不可采信的提示上交、无锁解析后重入并累积解析结果，避免一次下降经过多个陈旧叶时活锁至 `Unsupported`。合并计划的父页查找由全库扫描改为 `leaf_downlink`。新增回归 3 个，7 项回退实验全部被抓住。核实 OID 分配单调不复用，顺序重放不跨关系误用。 |
| v1.41 | 2026-12-04 | Stage D 深入审查补充（依据 tech-selection v1.42）：更正 v1.40 可信查找的回归——锚点判据由 `<=` 改为严格 `<`。目标为空且右邻只有一个条目时，右邻恰等于界，被 `<=` 当成锚点后走到链尾也回不到目标，健康树上的合并计划失败。新增回归 1 个（`btree_functional` 共 50）。 |
| v1.42 | 2026-12-04 | Stage D 深入审查修复（依据 tech-selection v1.43，三个 P1 均已端到端复现）：代际快照不旧于 superblock 即可播种、与 freelist 快照各自独立校验，代际文件写失败时检查点在推进 superblock 之前失败——此前检查点第 8/9 步之间或 8a/8b 之间掉电、或代际文件一次写失败，上个检查点之前分配的页永久不可合并。`drop_table_storage` 改为先尽力争集页清单、再移除全部活入口、其后只告警——此前提交后清理出错会让 DROP 报错而标记已持久化，表仍可写、其间写入的行重开即丢、重试报 `Corrupted`、页永不回收。`DROP TABLE` 回收 HNSW 索引的全部页（新增带类型校验的 `pg_am_hnsw::relation_pages`）与 map 树页，此前 111 个相关页泄漏 77 个。`dropped-pages.bin` 帧上限 64 MiB，解码失败不阻塞启动。登记未修五项。 |
| v1.43 | 2026-12-07 | Stage D 第三轮审查修复（依据 tech-selection v1.44）：页清单改为提交前持锁落盘、提交后释放、提交失败丢弃、重开按 OID 是否仍在注册表裁决——此前提交到落盘之间掉电整表页成孤儿。`BTreePageCleanup` redo 对父页的解析、编辑与复核全部移入 `pd_lsn` 守卫。DROP 物理清理结束后清除 GC 排队/隔离/错误条目，在途批次结清后执行并丢弃其结果；批次加锁后核对入口 OID。`GcStats` 拆出 `btree_pages_merged/freed`。接入两阶段时引入过一个回归（`DROP GRAPH` 丢目录 marker，重开后图复活）并当场查清修复，补图侧崩溃与重开回归。12 项回退实验全部判别。按裁决不改：heap 出链到释放之间无补写、`base_generation` 未复核。 |
| v1.44 | 2026-12-09 | heap 出链与释放补做（依据 tech-selection v1.45）：空 page 的出链与归还改为一个操作——先登记 `HeapCleanup`，两条记录背靠背且先于内存生效，Checkpoint 对仍登记的出链成对补写，归还与注销同一锁临界区，`HeapCleanup` 的 redo 自己归还页面并对补写副本幂等。自审补上一处：关系代际的发布挪到移交之后，两条记录之后、移交之前不再有可失败步骤。此前“unlink 后未 free”每次命中泄漏一页。新增 AM 级崩溃窗口矩阵（4 停点 × 有无 checkpoint）、复用页、校验先于日志、并发 checkpoint 记账、代际发布失败不搁浅页面，以及引擎级 GC 出链的崩溃注入。仍登记不改：`base_generation` 未复核；时序回归 `background_gc_makes_progress_with_back_to_back_writers` 对负载敏感（tech-selection §14）。 |
| v1.45 | 2026-12-09 | heap 出链的 post-free 代际先于记录落盘（第四轮复核修复，依据 tech-selection v1.46）：v1.44 的顺序是“归还 → 注销登记 → 代际推进两次”，`HeapCleanup` 落盘后其 redo 即归还页面，恢复会落在“页已释放、代际仍是旧值”，没有谁补写推进。现在两次推进在登记与两条记录之前写 WAL 并发布，恢复只会落在“页仍在链上”或“页已归还且代际恰为 base + 2”两种状态；只推迟注销并让 checkpoint 连代际补写救不了没有 checkpoint 的情形。新增两个停点，AM 级矩阵 12 格、引擎级 6 停点均同时断言页与代际。 |
| v1.46 | 2026-12-10 | Stage E 首批实现：Graph 可见性/HOT/定宽读取合并为一次 heap pin，edge sequence 每 64 个 ID 批量预留且重开不复用；新增五 AM 联合回收、并发 DML × GC、崩溃重开与页复用回归，修复倒排刷新误删 HOT 根文档。新增百万边和 GC 基准工具；128k 边构建 100.175 秒、18 次 3 跳均低于 50ms，GC smoke 单叶合并 p99 0.084ms。后台 GC 防饿死回归改为确定性的 FIFO 锁队列顺序检查，消除完成墙钟的负载敏感性。有向与无向百万边共 36 次 3 跳全部低于 50ms，默认 10,000 行 GC 单叶合并 p99 为 0.087ms；workspace 全量回归、十个 crate 的 Clippy/rustdoc 与 MSRV 1.86 均通过，Stage E 完成。 |
| v1.47 | 2026-12-10 | Stage E 复核修复：sequence 预留上界截断到 `i64::MAX`，最后合法 ID 可发行；manifest 复用重新校验真实数据集，遍历逐行对照独立模型；百万边采用 768 节点有界分量。GC 合并窗口由 coordinator 记录且最多保留 1,024 条，防饿死回归同时检查错误与隔离状态。最终 v4 有向与无向百万边验收均通过（36 次 3 跳均低于 50ms），相关回归与静态门禁全部通过，Stage E 复核修复完成。 |
| v1.48 | 2026-12-11 | Stage E 二次复核修复：GC 默认使用 4 个关系和单页批次，采集 60 个真实合并窗口，新增 `dropped_windows`，避免少量样本及截断历史冒充完整 p99。Graph 增加并发 reader、reader×DML、heap/index 逐行一致性校验及未知 record_type 负例。最终 Graph 并发与全量校验均通过：有向/无向百万边单线程 3 跳全部低于 50ms，四线程压力与 reader×DML 无错误；GC 60 个真实样本 p99 为 7.888ms。相关回归与静态门禁全部通过，二次复核修复完成。 |
| v1.49 | 2026-12-11 | Stage E 三次性能复核修复：`DeleteHint` 右跳后改用实际叶号，消除逐死键空叶段重扫及潜在错误 WAL 页号；新增跨空叶与扫描次数回归。GC 正式默认改为 4×50,000 行、64 页批次和每关系每批最多 16 个空叶合并，新增完整批次/关系/队列窗口及删除前后点查对照。Graph 遍历经一次 heap pin 只解定宽字段，跳过 JSONB 解析，集合成员查找改为哈希但保留确定性输出；连通图以显式环边和 manifest 拓扑校验落实，原 50ms 无条件指标正式拆成有界分量 50ms 与连通图 500ms。普通 DML 删除恢复写锁优先，GC 才使用只读 hint，避免升级窗口内并发 UPDATE 失败。 |
| v1.50 | 2026-12-11 | Stage E 第三次性能复核收口：补充历史口径说明，记录默认 64 页批次与连通图最终证据。workspace 默认特性分段续跑、相关 all-features 回归、B+Tree functional/loom、静态门禁和最终 GC release 复测均通过；Stage E 标为已完成，Stage F 的 release、终审与归档仍后续执行。 |
| v1.51 | 2026-12-14 | Stage E 第四次复核：三类索引的 GC 死键统一按 `(编码键, TID)` 排序，乱序堆布局回归以 buffer hits 判别；`delete_with_hint` 在写锁下重新计算并越界检查槽位，WAL 与物理删除共用新槽位，接口明确排他调用契约。补读锁升级窗口回归、普通 B+Tree/Graph/HNSW 乱序 buffer-hits 判别回归、乱序 200,000 行基准、无向连通图多轮证据及空叶段点查残余代价登记。 |
| v1.52 | 2026-12-14 | Stage F 启动与全量回归进展：第一轮补 GraphItem 定宽解码与完整 decode_tuple 的等价回归，未发现 P0–P2；第二轮恢复与合并复核未发现新增问题。Graph debug/release、engine lib、全 feature、MSRV、十 crate Clippy/rustdoc 通过。workspace debug 两小时超时后从 m6_dml_hook 与 pg-wire 分段续跑并全部通过，workspace release 和 DataFusion debug/release 全量通过；loom 的 split 模型通过，另一模型被外部 SIGTERM 终止后单独复跑通过；HNSW loom 4/4，Stage F 完成并归档。 |
| v1.53 | 2026-12-15 | Stage F 提交前小复核：GraphItem 等价回归补不同 id/src/dst 的边及三种编码形态，src/dst 交换变异被测试抓住；ROADMAP 同步 Stage F 未提交、CI 未运行并清理 Stage E 过期句。 |
