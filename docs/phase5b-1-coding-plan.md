# Phase 5b-1 Coding Plan：Graph AM 与 multi-AM GC coordinator

版本：v1.33（2026-12-02）
依据：`docs/phase5b-1-tech-selection.md` v1.34（含 Graph side file、GraphKeyCodec、Graph 完整性、增量 GC 预算、双代际 PageFreeV2）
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

## Stage D：空 leaf merge、generation 与 PageFreeV2（3–4 天）

| 任务 | 交付物 |
|---|---|
| 安全合并窗口 | 空 leaf 需要修改父 separator/downlink 时进入短 `AccessExclusive`，按单页/单批限制；空 root、非空 sibling、缺失 separator 或 generation 变化时不合并 |
| relation/page generation | 仅在 DROP、新页入链、unlink、free 时单调递增，普通 DML 不递增；collect、索引清理前、物理回收前各复核一次，变化则丢弃并重新 collect。页复用另用独立 `page_generation` 判定，避免持续写入导致回收活锁 |
| 父指针 | 新增 **`BTreePageCleanup=60`** 承载 separator/downlink 更新并 durable，payload 含 `parent_page_id/parent_slot/new_separator_key/new_child_page_id/sibling_page_id/base_generation/post_unlink_generation/operation_id`；不得用 heap 专用 `HeapCleanup` 修改 B+Tree 父页。`sibling_page_id` 记录左 sibling next 修改并纳入 DPT。`PageFreeV2` 只负责最终释放，不承担父指针修改；60 为新占号，必须登记原因与 golden bytes |
| PageFreeV2 字段 | 实现 `base_generation`、`post_unlink_generation`、`operation_id`；无 unlink 时 post=base；不得用当前代际精确匹配掩盖本次操作自身推进的代际 |
| 崩溃状态机 | 实现“未 collect / index cleanup done / compact done / unlink done / free done”逐状态恢复；已完成 operation_id 跳过，代际不符则放弃并重新 collect，metadata/CRC/链矛盾才 `Corrupted` |
| heap 与 B+Tree 链语义 | heap prev=前驱、next=后继；B+Tree prev/next 为左右 sibling；父 downlink 在 cleanup 中先更新，free 前必须验证当前链和 generation |
| DROP 生命周期 | 停止新工作并等待 in-flight traversal/GC，再清理 GraphEntry、identity/out/in 索引、GraphItem、metadata、sequence 与目录；清理失败只 warning + 后续重试 |

**验收**：
- compact/unlink/free 任意崩溃点只见可重放中间态，无断链、无错误页释放、无重复 free。
- 页复用、父 separator 改变、代际变化、DROP 与回收竞争全部通过。
- 不能形成半合并页，不能因本次操作自身推进 generation 而误拒合法回收。

**实现补充**：`operation_id` 从 `(relation_oid,base_generation,page_id)` 派生，不新增 ID 高水位；已释放页不得再次进入 collect。

---

## Stage E：联合回收、百万边与全 crash matrix（3–4 天）

| 任务 | 交付物 |
|---|---|
| 联合场景 | heap/B+Tree/HNSW/inverted/Graph 同时存在，覆盖长快照、部分 HOT 链、TOAST 共享 group、空 token upsert、并发 DML 与 GC |
| Graph 数据规模 | 固定 **15,625 nodes × 64 edges = 1,000,000 edges** 的基准数据集，包含自环、重复边和无向图；枢纽节点度数上限 **256**，同时记录平均度数、最大度数与数据/查询 SHA256，避免用无限 hub 改变验收口径 |
| Graph 基准 | release 下 OUT/IN/BOTH 的 3 跳遍历 **<50ms**，记录绝对延迟、warm/cold cache、并发度与预算配置 |
| Stage E 前置性能裁决 | 外部 review 的 128k 边实测外推为 0.4–0.9s（目标的 8–17 倍，非百万边实测），加边约 9ms/条。开工前必须选择并实施邻接读取优化（减少重复 pin 与未输出 `source_tid` 的 identity 点查）及 sequence 批量预登记，或正式调整指标/数据集；不得将外推写成百万边实测 |
| GC 基准 | 记录单页/关系合并窗口、总回收时间、队列长度、GC 延迟与 CPU；**单页合并窗口 p99 < 100ms**，且不能退化为整表长暂停 |
| 全 crash matrix | WAL commit 前后、collect/reclaim 前后、compact/unlink/free 前后、manifest/页链替换前后、pending 溢出、TOAST 缺块、DROP 后重建、重复 open/reopen |
| 并发验收 | reader×GC×DML、reader×merge×DML、长快照×页复用、GC×DROP、worker 启停、预算耗尽与 `Capacity` |
| 资源验收 | visited、队列、批次页数/字节数有界；无后台线程泄漏、无全关系 dead set、无未 join worker |

**验收**：
- 全 crash matrix 无丢行、无重复、无半成品、无悬空索引项。
- 百万边 3 跳 <50ms，GC 无 TID 泄漏与 dangling index entry；原始命令、数据/查询 hash、环境与结果写入 `docs/phase5b-1-benchmarks.md`。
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
