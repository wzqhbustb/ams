# Phase E Coding Plan：EAM enablement — 多页目录、事务性 DDL、库接口、类型与完整性

版本：v1.39（2026-12-30）
依据：`docs/phase-e-tech-selection.md` v1.40（含 §5.1 保留的 bootstrap XID、§5.2.2 的事务级 DDL 覆盖层与同名重建、§5.2.3 的允许泄漏表、§5.2.4 的构建快照、§6.4 的行值比较下推与界的开闭、§6.5 与 §6.6 的两条索引项生命周期、§9.3 沿 HOT 链的唯一性判定）
前置：Phase 1–4a 与 Phase 5b-1（PR #10）已合入。本文只写「按什么顺序做、动哪些代码、每个 Stage 怎么验收」；设计与取舍的理由都在技术选型文档里，本文引用它的节号（下文不带文件名的 § 节号都指它），不复述。开工基线是 `77bf129`，文中的行号都对着它。路径约定与技术选型相同：`engine.rs`、`executor.rs`、`planner.rs`、`sql.rs` 在 `crates/pg-engine/src/` 下，其余写 crate 相对路径。

---

## 怎么读这份计划

- Stage 编号沿用技术选型 §13（0–14，其中 7 分 7a 与 7b）。一个 Stage 对应一个或几个 PR；大的 Stage 内部再分步，每步各自可合入、各自有出口。
- **探针先行。** Stage 0 把技术选型 §2.2 的现状写成断言**目标行为**的 `#[ignore]` 测试，今天全部失败。每个 Stage 的出口之一是把自己名下的探针搬进正式测试文件并去掉 `ignore`。
- **判别性**的含义与技术选型 §12.2 相同：把实现删掉或改回旧做法，这条测试必须失败。每个 Stage 的验收里写明用哪几条判别。
- **每个 Stage 一轮对抗审查。** 出口不止是测试通过：Stage 结束时做一轮对抗审查，修复与裁决登记进本文的修订记录（技术选型 §12.3）。Stage 14 的两轮是在此之上的整体复核。
- 工期是单人估计，含测试与自审，不含对抗审查之后的返工。合计约 75–95 人日；有第二个人时，Stage 11（`ALTER`）与 Stage 9（库接口）可以与主线并行。
- 文中标「待拍板」的事项卡着 Stage 5 与 Stage 7b 的验收口径，见下一节；Stage 3 的 MSRV 已拍板为 1.89。

## 开工前要拍板的事

| # | 事项 | 卡住谁 | 不拍板时的处置 |
|---|---|---|---|
| 1 | MSRV 上调到 1.89（技术选型 §5.3，**已拍板并实施**） | 无；Stage 3 的阻塞已解除 | 采用 std 文件锁，不引入 `libc` |
| 2 | 私有 `coding_agent` 的只读令牌与启用开关（§10.1） | Stage 5 只能停在作业级 skipped，不能冒充通过 | 未启用时作业级 `if` 跳过且不起服务容器；启用后缺令牌明确失败；本地有仓库时手动跑同一条命令 |
| 3 | 初值：召回门槛 0.95 与 ef 上限、清单分块 256 页、点查 p50 与 DDL 事务耗时的 1.2 倍、post-GC 索引项页密度不低于改动前的 0.9 倍（§15 第 3 条） | 不卡开工，卡 Stage 14 的定稿 | 先按初值实现，读数进 `docs/phase-e-benchmarks.md`，收口时定稿 |
| 4 | BM25 的分数不作为契约（§6.6 第 6 条） | Stage 7b 的验收口径 | 按技术选型的裁决实现：命中集合是契约，分数偏差登记读数。若改为按快照计算统计，Stage 7b 的范围要扩大，另补计划 |

---

## 硬约束（贯穿所有 Stage，违反即返工）

1. **对象是否存在，只看目录行的 MVCC 可见性。** 基础注册表只含已提交的对象、只在提交时改；未提交的创建、删除、`ALTER` 只记在事务的 DDL 覆盖层里。覆盖层不落盘，崩溃后也不重建（§5.2.1、§5.2.2）。
2. **打开顺序固定**（§5.1 第 7 条）：superblock 与版本 → 重放 → `TxnManager` → 第一个快照 → 标记 `BOOTSTRAP_XID` 已提交 → 目录读取 → DDL 进行中清单恢复 → 目录校验与自愈 → 注册表 → OID 校正。新增的打开期步骤必须放进这个顺序：不得插在重放之前，任何目录读取都不得早于版本检查。
3. **不承诺旧数据目录。** 目录的形状或编码每变一次就升一次 superblock 的版本号，检查早于任何目录读取；不写迁移代码（§5.1 第 6 条）。
4. **页的释放只有一条协议。** CREATE 侧的回滚与崩溃恢复都用 DROP 已有的收集器与带代际校验的 `PageFreeV2`，不发明第二套；证明不了是孤儿的页不释放；允许的泄漏只有 §5.2.3 那张表里的五个窗口。
5. **`ddl_lock` 只在单条 DDL 语句执行期间持有**，不跨语句、不跨事务；DDL 事务持表锁到事务结束；锁顺序 table lock → sequence lock 不变；序列互斥锁不跨语句（§5.2.4；序列互斥锁这一条是本文 Stage 2 新识别的，技术选型里还没有）。
6. **建索引的构建快照在拿到表锁之后重新取，带本事务的 XID。** B+Tree bulk build、唯一索引的重复判定、HNSW backfill 的行选择共用这一个快照（§5.2.4）。
7. **每个快照都经 `TxnManager` 构造并注册在水位里。** 禁止用 `Snapshot::everything()` 重建注册表，禁止字面量构造。Stage 7a 之后这是正确性前提，不只是纪律（§12.3）。
8. **B+Tree 索引项：写路径不删，GC 是唯一的删除者。** 回滚只撤销本事务自己插入的项；`EntryNotFound` 只在 GC 的物理删除处容忍（§6.5）。
9. **倒排：不新增 WAL 记录类，不新增磁盘状态。** `pg-am-inverted` 继续不做 MVCC、不求值谓词；持久覆盖不得越过最老的未应用删除；新鲜度闸门不放宽（§6.6）。
10. **残余过滤是唯一的正确性保障。** 索引只用来缩小候选集，结果恒等于「全表扫描加完整谓词树求值」；规划器只按顶层 `AND` 拆分，不做 CNF 或 DNF 转换；行值比较按 §6.4 第 2 条下推为索引的界，不按展开后的 `OR` 处理。
11. **精确过滤向量搜索不设候选上限，也不会被自动换成近似。** 近似只在本事务显式打开时使用（§7.1 第 5 条、§7.2 第 4 条）。
12. **唯一性按事务状态分类，不按快照可见性。** 查与插在同一把按索引分片的进程内互斥锁里完成；不等待其他事务，遇到未提交的重复项立即报可重试的 23505；判定沿 HOT 链取链尾，只看链根会放过重复键（§9.3）。
13. **外键：先锁父行，再用新快照查子表。** 这是跨表读不走事务快照的唯一例外，其余跨表读一律走事务快照（§9.5 第 4 条）。
14. **HNSW backfill 不改行格式，不新增 WAL 记录类。** `pg-am-hnsw` 继续不依赖 heap、不做 MVCC、不求值谓词（§5.4）。
15. **零新依赖。** 时间字面量解析自己写；唯一允许的变化是 MSRV 上调本身（已拍板为 1.89）。
16. **依赖方向不变。** `pg-catalog` 不新增依赖（它今天依赖 `pg-storage`、`pg-txn` 与 `pg-am-heap` 的元组编解码）；`pg-storage::gc` 不反向依赖 AM；目录的新列与新表在 `pg-catalog` 定义、在 `pg-engine` 解释；谓词与表达式求值器放在 `pg-engine`。
17. **约束只覆盖普通表。** 检查点固定在 `insert_inner`、`update_inner`、`delete_inner` 里「值到手之后、编码之前」；Graph 的 DML 是独立路径，不接约束（§9.1）。
18. **测试先行、判别性、确定性。** 每个 Stage 先写探针与判别测试再写实现；并发用线程加屏障，不用 `sleep` 碰运气；崩溃停点逐个列出，不靠随机撞；性能数字带复现命令，不达标就写「未达标」（§11、§12）。
19. **不提前实现**：Phase 4b 的多路融合、Phase 6 的 wire 与服务形态、通用表达式引擎、需要重写的 `ALTER`、按快照的 BM25 统计、带属主的 `PageAlloc`、`CREATE GRAPH` 的事务化（§1.2、§14）。
20. **XID 1 保留给 bootstrap。** 新库的事务时钟从 2 起，每次打开都把 `BOOTSTRAP_XID` 在 CLOG 里标成已提交；读取规则不为 bootstrap 行开特例（技术选型 §5.1 第 1 条）。

---

## Stage 0：契约冻结、探针与夹具（2–3 天）

| 任务 | 交付物 |
|---|---|
| 探针 | 新建 `crates/pg-engine/tests/phase_e_probes.rs`（§12.1 的 15 个文件之外加这一个）。技术选型 §2.2 基线表的每一行写成一个断言目标行为的 `#[ignore = "Phase E Stage N"]` 测试：事务内 `CREATE TABLE` 成功且可回滚、整份 DDL 在单库通过、`TIMESTAMPTZ` 可建索引、全文带额外谓词是索引扫描、读事务里的全文是 `InvertedScan`、`count(*)` 与 `LIMIT $n` 可解析、`ON CONFLICT` 与 `RETURNING` 可解析。出口是它们今天全部失败，且失败原因是预期的那一条 |
| 共享测试助手 | `crates/pg-engine/tests/common/mod.rs`（pg-am-hnsw 已有同样的目录惯例）。`open(dir)`；`allocated_pages(&Engine)`，等于 `next_page_id()` 减去空闲表长度——现有两个助手各取一半（`m3_vacuum_e2e.rs:150` 与 `phase5b1_gc.rs:1961`）；`explain(engine, txn, sql)` 返回计划文本；`assert_plan(sql, 必须出现的片段, 禁止出现的片段)`；`crash(engine: Engine)`，Stage 3 之前是 `mem::forget`，Stage 3 起先走「模拟崩溃时内核释放锁」的入口再 `mem::forget`；`arm_ddl_probe(mark, after)` |
| EAM 夹具 | `crates/pg-engine/tests/fixtures/eam/` 下的 `ams_complete.sql`、`ams_current.sql` 与一份 README。从 `coding_agent` 的 `eam/crates/eam-l1/tests/snapshots/` 复制，README 记来源路径、commit（`3a5217a`）与复制日期。一条守卫测试断言语句数（47 与 78）、表数（22）与 `CREATE INDEX` 的条数（25），防止两边悄悄漂移。夹具是只读数据，测试不执行仓库里的任何脚本 |
| 公共接口形状 | 冻结签名，方法体一律返回 `Unsupported("Phase E Stage N")`，逐个 Stage 换成实现。形状对着 EAM 的契约抄（`eam-l1/src/contract.rs:390、621、704-732、797-808、836-869、1016-1020、1107-1111`），让 EAM 的适配器只做值类型的翻译。Stage 0 定稿前对着钉住的 EAM commit 再核对一遍。清单见下表 |
| DDL 崩溃探针 | `DdlProbeMark`，放在 pg-engine 已有的 `test-harness` feature 下，做法同 `crates/pg-am-hnsw/src/index.rs:46` 的 `ProbeMark`：生产构建里是不占地方的空分支。标记的清单在 Stage 2 |
| ROADMAP 覆盖表的映射 | 把 ROADMAP 覆盖表里归本阶段的行逐条指到测试文件与 Stage，见下表。Stage 14 按这张表逐行核对关闭 |
| 开工核对 | 技术选型留给 coding plan 的三处，结论如下，各 Stage 直接采用 |

**公共接口形状（Stage 0 冻结）**

| 类别 | 签名与类型（`txn: &TxnHandle` 省略不写） | 落地于 |
|---|---|---|
| 写入 | `insert_in(table, rows: &[Vec<Value>]) -> Result<Vec<Tid>>`，语义与 SQL `INSERT` 相同 | 9 |
| 写入 | `update_in(table, key: &[Value], updates: &Updates) -> Result<Updated>`，`Updated { affected: u64, tids: Vec<Tid> }` | 9 |
| 写入 | `delete_in(table, target: Target) -> Result<u64>`；`increment_in(table, key: &[Value], column, by: i64) -> Result<u64>` | 9 |
| 写入 | `upsert_in(table, row: &[Value], key_cols: &[&str]) -> Result<Vec<Value>>`，返回 `RETURNING *` 的那一行：插入分支返回新行，更新分支返回更新后的行 | 13 |
| 读取 | `get_in(table, key: &[Value]) -> Result<Option<Vec<Value>>>`；`get_many_in(table, keys: &[Vec<Value>]) -> Result<Vec<Option<Vec<Value>>>>` | 9 |
| 读取 | `range_in(table, query: &RangeQuery) -> Result<Vec<Vec<Value>>>`；`scan_in(table, filter: Option<&Filter>) -> Result<Vec<(Tid, Vec<Value>)>>`；`count_in(table, filter: Option<&Filter>) -> Result<u64>` | 9 |
| 检索 | `fulltext_in(table, column, query, k, filter: Option<&Filter>) -> Result<Vec<Hit>>`；`knn_in(table, column, query: &[f32], k) -> Result<Vec<Hit>>` | 9 |
| 检索 | `knn_filtered_exact(table, column, query: &[f32], k, filter: &Filter) -> Result<Vec<Hit>>`；`knn_filtered_approx`（参数同上，另加 `options: &ApproxOptions`） | 10 |
| DDL | 现有的 `create_table`、`create_index`、`create_hnsw_index_on`、`create_hnsw_index`、`drop_table`、`create_sequence` 首个参数改为 `txn: Option<&TxnHandle>`，`None` 等于一个语句的事务。这是破坏性变更，影响面只在仓库内：EAM 的 AMS 适配器还不存在 | 2 |
| 值类型 | `RangeQuery { column, bounds, filter, cursor, limit, desc }`（表名由 `range_in` 单独传入）；`Bounds::{Unbounded, From, To, Between}`，闭区间；`Cursor { sort_value, key }`；`Filter { predicates: Vec<FilterPredicate> }`，合取；`FilterPredicate { column, cmp }`；`Cmp::{Eq, Lt, Le, Gt, Ge, Between}(Value)`；`Updates { sets: Vec<(column, Value)> }`；`Target::{Key, Keys, Filter}`；`Hit { key: Vec<Value>, score: f64 }`；`ApproxOptions { max_ef: usize }`。值沿用 `Value = Option<Datum>` | 0 |
| schema | `ColumnDef` 增加 `not_null: bool` 与 `default: Option<DefaultValue>`；`DefaultValue::{Const(Datum), NextVal}` | 6、12 |
| 错误 | `EngineError::ConstraintViolation { sqlstate: &'static str, message, constraint, table }`，`sqlstate` 取 23502、23503、23505、23514、42P10、42830、42804。`pg-wire` 的 `sqlstate_of`（`crates/pg-wire/src/error.rs:53`）映射它 | 12 |
| EXPLAIN | `BTreeScan` 带 `index`、`prefix`、`residual`；`InvertedScan` 带 `residual`；新增 `FilteredKnn`，带 `contract`（`exact` 或 `approx`）；`SeqScanReason` 去掉 `ExtraWhere`，`SnapshotFallback` 只留给倒排的新鲜度闸门，新增 `OwnInvertedWrites` | 7a、7b、8、10 |
| 配置 | `EngineConfig` 新增 `ddl_manifest_chunk_pages`（初值 256）与 `filtered_ann_max_ef_base`（初值 1024，实际上限取两者中较大的 `max(base, 64·k)`） | 2、10 |

**ROADMAP 覆盖表里归本阶段的行**

| 行 | Stage | 验收落在 |
|---|---|---|
| 1（全量 schema）、2（DDL 全有或全无） | 1、2 | `phase_e_catalog`、`phase_e_ddl_txn` |
| 3（有数据之后建索引，含 HNSW） | 2、4 | `phase_e_ddl_txn`、`phase_e_hnsw_backfill` |
| 4（SIGKILL 或 SIGTERM 之后无人值守重启） | 3 | `phase_e_dir_lock` |
| 5、6、7（带事务句柄的写入、键分页、类型化全文） | 9 | `phase_e_library_api` |
| 8、9、12、13（`TIMESTAMPTZ`、多列 B+Tree、`BOOLEAN`、`FLOAT4`、`BIGSERIAL`、`DEFAULT`） | 6 | `phase_e_types_indexes` |
| 10（额外谓词、ANN 不补位） | 8、10 | `phase_e_planner`、`phase_e_filtered_knn` |
| 11（SQL 面） | 8 | `phase_e_sql_surface` |
| 14（约束） | 12 | `phase_e_constraints` |
| 15（`ON CONFLICT`、`RETURNING`） | 13 | `phase_e_upsert_returning` |
| 16（schema evolution） | 2、11 | `phase_e_ddl_txn`、`phase_e_alter` |
| 18（单事务多表写入） | 2 | `phase_e_ddl_txn` |
| 23、24（带过滤的向量搜索，精确与近似） | 10 | `phase_e_filtered_knn` |
| 25（全文带过滤与分数排序） | 7b、8 | `phase_e_inverted_lifecycle`、`phase_e_eam_shapes` |
| 31（整理途中崩溃可恢复，由 E2 量） | 2、5 | `phase_e_ddl_txn` 的崩溃矩阵、`eam-contract` 作业 |
| 32（每个 scope 的热层容量） | 8 | `count(*)` 带过滤，`phase_e_sql_surface` |
| 33（按 scope 与时间窗清理） | 8 | `DELETE … WHERE scope = $1 AND at <= $2`，`phase_e_eam_shapes` |
| 36（整表的范围读；导出工具归 Phase 7a） | 9 | `range_in`，`phase_e_library_api` |
| 43（EAM 作为常规验收负载） | 5、13 | `eam-contract` 作业 |

**开工核对的三处结论**

| 事项 | 结论 | 影响 |
|---|---|---|
| GC 会不会碰目录关系（技术选型 §5.1 第 4 条） | 碰不到。GC 只处理注册表里的用户表——`build_registry` 跳过 OID 小于 16384 的行（`engine.rs:1639-1644`）——与显式队列（`queue_gc`，`engine/gc.rs:708`） | Stage 1 只做写路径的同步压实；把目录长期交给 GC 需要一条按 OID 入队的内部入口并禁止系统页出链，登记，不阻塞 |
| 普通表上即时删除 B+Tree 项的调用方（§6.5 第 6 条） | 开工基线上只有两处：`update_inner`（`engine.rs:5967`）与 `delete_inner`（`engine.rs:6080`）。Stage 4 之后多出第三处 `backfill_hnsw_rows`（回填循环对其余 B+Tree 的即时删除）。`apply_index_undo` 里撤销自己插入的那一处（`engine.rs:1102`）要保留；HNSW 的节点与 sidecar map（`1091`、`1198`、`1244`、`4193`）与 GC（`engine/gc.rs:1092、1139、1183`）不在其列 | Stage 7a 开工时重跑这条审计 |
| 目录列能不能用 `BYTEA`（§6.2 的默认值布局） | `BYTEA_OID` 已定义（`crates/pg-catalog/src/builtin_types.rs:22`），但目录列今天没有用到它，`system_tables.rs:473` 有一条断言钉着这件事 | Stage 6 引入 `BYTEA` 目录列时一并改那条断言，并确认目录行的编解码路径支持它 |

**验收**

```bash
cargo test -p pg-engine --test phase_e_probes -- --ignored   # 全部失败，失败原因逐条核对
cargo test -p pg-engine --lib
cargo check --workspace --all-features
```

本阶段只冻结形状、夹具与探针，不实现任何行为。

---

## Stage 1：多页系统目录（4–5 天）

改动面：`crates/pg-catalog/src/catalog.rs`、`crates/pg-storage/src/superblock.rs`、`engine.rs` 的打开序列与目录写入。

| 任务 | 交付物 |
|---|---|
| 打开顺序的前半段 | `TxnManager` 提到 `Catalog::open` 之前创建（今天在后，`engine.rs:1347-1367`），随后取打开后的第一个快照。`Catalog::open`（`catalog.rs:147`）拆成「读取」与「校验加自愈」两步，中间的位置留给 Stage 2 的清单恢复。技术选型 §13 把打开顺序整体记在 Stage 2，但本阶段的闸门已经要按可见性判断，所以前半段提前到这里 |
| 读路径沿链 | `read_tuples`（`catalog.rs:426-441`）与 `user_ddl_present`（`catalog.rs:481-519`）沿 `SlottedPage::next_page` 走完整条页链，用已访问页集合检测环，成环报 `Corrupted`。每个元组先解码（不可解码显式报错），再按打开后的快照判断可见性。可见性判定复用已有的函数，`pg-catalog` 不新增依赖。bootstrap 行不需要特例，前提是下一行保留的 XID 1：今天的 MVCC 判定看不到它们（`is_visible` 只查 CLOG，`crates/pg-txn/src/visibility.rs:160-205`；`relation_name_exists` 为此绕开，`engine.rs:3821-3824`），原因不是缺一条特判，而是 XID 1 在 CLOG 里不是已提交 |
| 保留 `BOOTSTRAP_XID` | 新库 superblock 的 `next_txn_id` 种子从 `TxnId::FIRST`（1）改为 2（`crates/pg-storage/src/superblock.rs:101`、`types.rs:123`），`BOOTSTRAP_XID`（`crates/pg-catalog/src/bootstrap.rs:63`）从此只属于 bootstrap；保留值定义在 pg-storage，pg-catalog 的常量引用它，加一条断言。每次打开把 XID 1 标成已提交：放在 `Catalog::open` 的开头、`bootstrap_if_needed` 之前（`catalog.rs:148`），句柄用 `StorageEngine::clog()`（`crates/pg-storage/src/engine.rs:792`）；在 `Engine::open` 的顺序里，重放与旧快照迁移都在它前面，第一次按可见性读目录在它后面（第一个快照在它前面取，取快照不查 CLOG）。只在 bootstrap 时写一次也落得了盘（重写路径结尾有一次检查点，`crates/pg-catalog/src/bootstrap.rs:129`），选每次打开是因为它一行幂等、不依赖这一位何时落盘。不用改的：重放后的时钟重播种读 superblock 里的 `next_txn_id`（`crates/pg-storage/src/engine.rs:536-545`），没有以 `TxnId::FIRST` 为起点的判断。顺手改注释：`crates/pg-storage/src/txn_id.rs:20-32` 里「新库以 `TxnId::FIRST` 起种」的说法。依据见技术选型 §5.1 第 1 条：只信任提示位不够，死元组扫描只查 CLOG（`engine.rs:6487-6513`），第一个真实事务中止后，目录压实会把 bootstrap 行当成死元组 |
| 闸门 | `user_ddl_present` 改名 `committed_user_ddl_present`：存在已提交且属主 OID 不小于 16384 的行才返回真。它沿整条链看 |
| 写路径沿链追加 | 删除 `ensure_catalog_room`（`engine.rs:8162-8174`）、`ensure_index_catalog_room`（`engine.rs:4702`）与 Graph 的同类预检（`crates/pg-engine/src/engine/graph.rs:1019-1045`）。`insert_catalog_row`（`engine.rs:8137`）在链尾页插入，页满由 heap AM 追加新页。模块注释里「目录行绝不溢出到第二页」那一段（`engine.rs:73-81`）改写 |
| 目录死元组 | 写路径在链头页满且链头页内有死元组时先做页内压实再写，把 `pg_rust_sequences` 的做法（`engine.rs:2451-2494`）推广到全部目录表，推广后的函数可单独调用，验收里的压实测试不等页满。依据是 Stage 0 的核对：GC 今天碰不到目录关系。推广时有两处不同：水位取 `oldest_snapshot_xmin`，不能用序列那张表的 `TxnId(u64::MAX)`（`engine.rs:2462-2467`；序列高位是非事务性元数据，别的目录行不是）；系统页是链头，压实与回收不得释放链头 |
| 版本号 | `SUPERBLOCK_VERSION` 从 2 升到 3（`crates/pg-storage/src/superblock.rs:61-64`）。打开时版本不等于引擎支持的版本就拒绝，错误文本给出「请用旧版本导出、再用新版本导入重建」。检查放在读完 superblock 之后立刻做，早于 `Catalog::open`。v1 到 v2 的就地迁移（`superblock.rs:294-295`）随「不承诺旧数据目录」一并移除 |
| OID 启动校正 | 保持不计可见性（`catalog.rs:187-239`）：被烧掉的 OID 永不重用 |

**验收**

```bash
cargo test -p pg-catalog
cargo test -p pg-engine --test phase_e_catalog
cargo test -p pg-engine --test m2a_integration --test m2b_integration
cargo test -p pg-storage --test superblock_v2_migration   # 按新语义改写：旧版本被拒绝
```

- 用户行只存在于第二页及之后时，`committed_user_ddl_present` 返回真。
- 首页有一行已中止的 DDL、没有任何已提交的用户行时，它返回假，允许重写。
- `ams_current.sql` 在单库里 78 条全部通过。
- 按快照读取之后，打开时内建类型与系统关系齐全。现有的 `Catalog::open` 校验就是这条测试，它必须照样通过。
- XID 1 保留给 bootstrap（硬约束 20）。事务内 DDL 到 Stage 2a 才放开，这一阶段只用自动提交与库接口，三例都在新库上跑，被测的是初始化之后的首个用户事务，不假定它一定拿到 XID 2（打开时会先执行内部 DDL）。提交的一例：新库上第一条语句 `CREATE TABLE`（自动提交），重开后表在。
- 中止的一例：初始化之后的首个用户事务在 `begin_txn()` 之后立即中止（`begin_txn` 一进门就分配 XID，`crates/pg-txn/src/manager.rs:386-388`），不重开，直接调用压实函数对系统关系的首页压实，bootstrap 行一行不少。这是普通回归，不承担 XID 1 的判别；真正的判别测试是 `phase4a_sequence.rs` 的 `internal_catalog_write_failure_retries_on_next_open`：打开时的内部 DDL 若拿到 XID 1，部分写入的序列目录不得在重开时复活。把种子改回 1 只会在打开时因快照上界失败，不能作为这条测试的判别方式。
- 判别性：去掉每次打开的标记，「按快照读取之后，打开时内建类型与系统关系齐全」必须失败，XID 1 从未被标成已提交。
- 目录行全部落盘之后中止的 `CREATE TABLE`，重开后不出现；此后再建一张表，OID 不等于被中止的那一个。在新库上把它作为初始化之后的首个用户 DDL 再跑一遍。XID 1 的判别同样由上述内部目录失败钩子承担，不声称把种子改回 1 会使命中这个用例。
- 读数（`--ignored`）：1 万张表、10 万列之后的重开耗时与 `Catalog` 的内存。
- 判别性：把读取改回只看首页，上面第二条与「78 条通过」必须失败。

---

## Stage 2：事务性 DDL（8–10 天）

分三步提交。改动面：`engine.rs` 的 DDL 入口、打开序列与注册表查找，新模块 `engine/ddl_manifest.rs`，`engine/drop_cleanup.rs`，`sql.rs` 的 DDL 解析，`pg-wire` 的 `session.rs` 与 `error.rs`。

### 2a 事务承载 DDL（约 3 天）

| 任务 | 交付物 |
|---|---|
| 钩子搬进事务对象 | 今天 DDL 的提交后动作与出错补偿写死在 `auto_commit_with_hooks` 的闭包里（`engine.rs:8023-8131`）。改为 `TxnHandle` 持有 `on_commit` 与 `on_abort` 两张动作表；`auto_commit_with_hooks` 变成「内部开一个句柄、登记动作、立即提交」的薄封装。DDL 函数一律接受 `Option<&TxnHandle>`：`Some` 就在调用方的事务里登记动作，`None` 走薄封装。提交与中止的调用点（`begin_txn`、`exec`、句柄 `Drop` 时的尽力中止，`engine.rs:853-1002`）负责执行两张表 |
| 放开拒绝 | 收窄 `exec_txn` 里的拒绝（`engine.rs:7486-7494`）。它今天一并拒绝 `CREATE TABLE`、`CREATE INDEX`、`CREATE SEQUENCE`、`CREATE GRAPH`：前三种放开；`CREATE GRAPH` 继续拒绝（技术选型 §1.2 的非目标），错误文本改为只说它。既有测试里断言前三种被拒的，改为断言成功；断言 `CREATE GRAPH` 被拒的保留 |
| 覆盖层 | `TxnHandle` 增加 `ddl: DdlTxnState`：`created`（按 OID 与按名字各一份索引）、`dropped`（OID 与名字）、`schema`、DDL 分配清单、暂存的 DROP 清单。解析规则只写一处：`resolve_for(txn, name)` 与 `resolve_index_for(txn, oid)`。`table_entry`（`engine.rs:8242`）、`lock_table_entry`（`engine.rs:8286-8304`）、`indexes_of`（`engine.rs:6351`）、规划器的索引查找、`hnsw_handles` 的查找全部改走它。基础注册表（`engine.rs:736、742`）只在 `on_commit` 的动作里改 |
| `create_index` 的发布时机 | 事务内推入注册表、出错时移除（`engine.rs:3472-3496`）改为未提交条目，提交时发布。HNSW 与倒排的 handle 同理 |
| 名字 | 共享的未提交名字表挂在 `Engine` 上，记名字与属主 XID，条目在属主事务结束时移除。`create_table` 的查重（`engine.rs:2756`）按技术选型 §5.2.2 的两条；`relation_name_exists` 的快照改用调用方的 XID（`engine.rs:3834`） |
| 回滚释放 | 每次创建时用 `stage_relation_pages` 的收集器（`engine.rs:3128-3190`）填好 DDL 分配清单；`on_abort` 用 `drop_cleanup.release` 释放，带代际校验。索引项走 `IndexUndo`，HNSW 节点走 `HnswInserted` 的墓碑，行的新版本因不可见自然失效 |
| 锁 | 表锁本来就随 XID 持到事务结束，只需确认事务内的 DDL 不提前释放；`ddl_lock` 保持语句级（`engine.rs:1454`）。通用目录压实另需核对：调用方必须持关系 `AccessExclusive` 或等价的写入串行化（当前是打开时单线程、`ddl_lock` 或序列状态互斥量）；`scan_dead_tuples` 只是提示清单，heap AM 不会复查扫描后的新写入，任何放宽 `ddl_lock` 或新增目录写入者都必须先证明这条前提。**序列互斥锁不跨语句**：`drop_table` 今天把序列状态的锁从语句一直持到提交后的内存清理（`engine.rs:2949-3020`），事务化后改为「语句里只读，提交动作里删状态」。否则一个未提交的 `DROP TABLE` 会挡住所有会话的 `SERIAL` 插入 |
| 打开顺序收尾 | `build_index_registry` 的 `Snapshot::everything()`（`engine.rs:1759`）换成打开后的快照；「半建成的索引」跳过规则（`engine.rs:1780-1786`）保留为第二道 |

### 2b 崩溃：DDL 进行中清单（约 3 天）

| 任务 | 交付物 |
|---|---|
| 文件格式 | 新模块 `crates/pg-engine/src/engine/ddl_manifest.rs`，做法同 `drop_cleanup.rs`：`MetadataFrame` 定长帧加校验、`write_atomic` 原子替换。每个 DDL 事务一个主文件 `meta/ddl-in-progress/<xid>` 保存对象（OID、类别、根页、`dropped` 标记）与格式版本；页块（索引 OID 加一串页号）写入独立的 `<xid>.chunk.<seq>` 文件，追加时不重写主文件 |
| 登记点 | 建表：`create_table_inner`（`engine.rs:2866` 起）在堆根页与 TOAST 根页都分配之后、第一条目录行之前，一次落盘。HNSW：目录页、元数据页、sidecar map 的元数据页建成之后（`engine.rs:3760-3777`）。B+Tree bulk build：元数据页分配之后登记一次（`crates/pg-am-btree/src/bulkload.rs:98-100`），之后每 `ddl_manifest_chunk_pages` 页追加一块。倒排不占页，序列是目录行，都不登记 |
| 清除 | 提交记录落盘之后、回滚释放页之后删除。顺序不得反：先删清单后提交，中间崩溃就没有线索 |
| 恢复 | 枚举 `meta/ddl-in-progress/`，在打开顺序里位于目录读取之后、自愈之前。每个对象按不计可见性的目录行取属主 XID 并查提交状态：属主已提交且条目不带 `dropped` 则不动，否则释放。有根页的用 `collect_relation_pages` 的收集器沿链收集，收集器增加「以清单里的根页为首页的临时条目」入口；页块直接释放。都带代际校验 |
| 兜底普查 | 清单读不出来才运行，两道互相独立的检查都通过才释放（技术选型 §5.2.3）。普查要认得惰性创建的内部关系与分配器的元数据页 |
| 崩溃探针 | `DdlProbeMark` 的标记：`HeapRootAllocated`、`ToastRootAllocated`、`ManifestFlushed`、`CatalogRow(name)`、`HnswDirAllocated`、`HnswMetaAllocated`、`HnswMapAllocated`、`BtreeMetaAllocated`、`BtreeChunkFlushed`、`BtreeRootPublished`、`BeforeCommit`、`AfterCommit`、`AfterRollbackRelease`、`AfterDropStaged`、`SerialSequenceDropped`、`SerialSequenceClassDropped`。`crash(engine)` 在探针触发后 `mem::forget`，测试随即重开。探针是单槽：一次只 arm 一个停点，重新 arm 会替换前一个，复合故障必须分开实验 |

### 2c DROP 与同名重建（约 2 天）

| 任务 | 交付物 |
|---|---|
| `DROP TABLE` 进事务 | `drop_table`（`engine.rs:2949`）接受句柄。页照旧两阶段暂存，提交动作里释放；`dropped` 记进覆盖层；目录行的标记（`drop_table_marker`，`engine.rs:3088-3118`）不变 |
| `DROP INDEX` | 新增库接口与 SQL。在本事务里标掉它的 `pg_class` 与 `pg_index` 行；页按索引 OID 暂存进同一张两阶段清单。今天的收集器按表整份收集（`engine.rs:3151-3190`），新增只收集单个索引的入口。清单重开时的存活判据 `drop_cleanup.resolve` 今天只查表注册表（`engine.rs:1472-1476`），索引的 OID 一律被判成不活，要改成同时查索引注册表。不改的话，未提交的 `DROP INDEX` 崩溃之后重开，活着的索引会被当成已删除，它的页被释放 |
| 同名重建 | 按技术选型 §5.2.2：旧条目留在基础注册表，`dropped` 记它的 OID 与名字；新对象进 `created`；建了又删的标 `dropped` 并写进清单条目。提交、回滚、崩溃的结果对照 §5.2.2 的表 |
| SQL | `DROP TABLE [IF EXISTS]`、`DROP INDEX [IF EXISTS]`、`CREATE INDEX IF NOT EXISTS`（解析在 `sql.rs:646-731` 的 DDL 段）。`pg-wire` 的关系预检（`crates/pg-wire/src/session.rs:504-506`）与 `sqlstate_of` 认识新语句。`IF EXISTS` 遇到属主自己未提交的 DROP 按不存在处理；别的事务未提交的 DROP 不算，本事务会照常去等表锁；等到锁之后复查发现对象已被别的事务提交的 DROP 删掉，带 `IF EXISTS` 同样按无操作处理 |
| 构建快照 | 三条建索引路径已有的锁后重取（`engine.rs:3414-3430`、`3750-3753`、`3551-3552`）在事务化之后保留，并补判别测试 |
| 拒绝的 DROP | 约束隐含的索引、仍被外键引用的表，`DROP` 被拒绝。判据在 Stage 12 接入约束后生效，这里先留好调用点 |

**验收**

```bash
cargo test -p pg-engine --test phase_e_ddl_txn
cargo test -p pg-engine --test phase4a_sequence
cargo test -p pg-engine            # 全量：既有的崩溃测试不受影响
cargo test -p pg-wire
```

- `BEGIN; CREATE TABLE t; INSERT INTO t …; ROLLBACK;` 之后 `t` 不存在，`allocated_pages` 回到事务开始前。
- 初始化之后首个用户显式事务（技术选型 §12.2）：新库上 `BEGIN; CREATE TABLE t; COMMIT;`，重开后 `t` 在；换成 `ROLLBACK`，重开后 `t` 不存在，`allocated_pages` 回到开始前。这里不假定该事务一定拿到 XID 2，因为打开时会先执行内部 DDL。Stage 1 里事务内 DDL 仍被拒绝，这一例到这里才跑得起来。
- 同一事务里 `CREATE TABLE` 之后紧跟 `CREATE INDEX` 与 `INSERT`，本事务可见，另一个并发事务在提交前看不到。
- `ams_current.sql` 的 78 条在一个事务里全部通过；中途让第 40 条失败并回滚，库里不留任何一张表，`allocated_pages` 回到开始前。
- 崩溃矩阵的停点按技术选型 §12.2 逐个列出，每个停点各杀一次。重开后核对三件事：已提交的都在，未提交的都不在，多出来的已分配页不超过所在窗口的上限（建表 2 页、HNSW 建索引 4 页、HNSW 回填 1 页、B+Tree 的元数据页 1 页、B+Tree 的最后一块 256 页）。
- 同名重建：`DROP INDEX idx; CREATE INDEX idx …; ROLLBACK` 之后旧索引完整恢复，新对象的页全部回收。换成 `COMMIT` 则新索引可用、旧索引的页全部释放。提交之后、删清单之前杀进程，重开结果相同。表的同名重建与「建了又删再建同名」各一例。
- `DROP INDEX` 未提交时杀进程：重开后索引可用，它的页一个不少。
- 构建快照：线程 T `begin_txn()` 并保持；线程 W 插入一行并提交；T 再 `CREATE INDEX` 并提交，新快照经索引能查到 W 的那一行。B+Tree、唯一索引、HNSW backfill 各一例。T 在建索引之前自己写入的行也在索引里。
- 锁：未提交的 `DROP TABLE s`（`s` 带 `SERIAL`）不阻塞另一会话对别的带 `SERIAL` 的表做 `INSERT`。
- 读数：78 条在一个事务里的总耗时，对比逐条 auto-commit，不慢于 1.2 倍（初值）。47 条的 `ams_complete.sql` 留到 Stage 13。
- 判别性清单，改回去必须失败：清单改回只记 OID（「TOAST 根页已分配、清单尚未落盘」处的页收不回来）；去掉分块（B+Tree 构建途中杀进程，整棵树泄漏）；去掉 `dropped` 标记（建了又删的对象在提交后崩溃时泄漏）；注册表改回按名字覆盖的单条目（同名重建后回滚，旧索引找不回来）；`relation_name_exists` 改回 `TxnId::INVALID` 的快照（同名重建报重名）；清单的存活判据改回只查表注册表（`DROP INDEX` 未提交时崩溃，页被释放）；构建快照改回事务开始时的快照（W 的那一行经索引查不到）；去掉每次打开把 XID 1 标为已提交的处理（内建类型与系统关系读取失败），以及内部目录失败钩子 `internal_catalog_write_failure_retries_on_next_open`（打开期内部 DDL 若拿到 XID 1，部分写入的序列目录会在重开时复活）；把 `next_txn_id` 的种子改回 1 只会在打开时因快照上界失败，不能作为目标回归的证明。另需覆盖本轮回归：`unmark_ddl_dropped_oids` 改成空迭代时，事务内 B+Tree 与已提交 HNSW 两条 DROP 失败再提交用例必须丢页并报错；SERIAL 部分恢复用例去掉进度递增后必须在重开再插入时失败；通用 DDL 错误路径恢复推进命令计数时，嵌套 SERIAL WAL 失败必须复现 panic；HNSW map 改回经基础注册表查找时，400 向量后删表必须泄漏两页；OID 持久化不得再触发全量 checkpoint。v1.16 再补四条：去掉 `persist_next_oid` 调用，或把它挪到目录死行回收之后，`ddl_abort_persists_oid_once_without_full_checkpoint` 钩子里的「OID 已落盘」断言必须失败（另有不检查点直接崩溃重开的用例）；纯 DML 回滚也执行压实时，`plain_dml_abort_does_not_compact_or_checkpoint_catalogs` 的压实计数必须失败；显式事务里失败的 CREATE TABLE、CREATE INDEX、多行 INSERT 之后 `commit` 必须被拒绝，回滚后重开不得留下对象，而补偿成功的失败 DROP 仍可提交。

---

## Stage 3：数据目录锁（3–4 天，MSRV 1.89 已拍板）

改动面：`crates/pg-storage/src/data_dir_lock.rs`、`crates/pg-storage/src/engine.rs:140-143`、根 `Cargo.toml`、`.github/workflows/ci.yml`、既有崩溃测试。

| 任务 | 交付物 |
|---|---|
| 平台探针 | 第一件事：在 CI 的两个操作系统（Ubuntu 与 macOS）上各跑一个探针，确认同进程第二次 `try_lock` 失败（Linux 与 macOS 上 std 用 `flock`，锁属于打开文件描述）。某个平台不满足时，那个平台补一张进程内的已打开目录注册表，只作守卫，不影响残留锁的恢复 |
| 锁原语 | `DataDirLock::acquire` 改用 `std::fs::File::try_lock()`（`data_dir_lock.rs:53-89`）。进程死亡时内核自动释放，不存在残留锁 |
| `lock` 文件 | 保留，内容仍是 `pid=<n>`，只作诊断；永不删除，不再承担互斥。`Drop` 里的尽力删除（`data_dir_lock.rs:99-105`）去掉。错误文本分两种：内容里的 pid 等于本进程时报「该数据目录已在本进程打开」；否则报「被另一进程占用」，并注明文件内容可能过期、以锁为准 |
| 取消同 pid 接管 | `data_dir_lock.rs:24-32` 的接管分支删除。崩溃测试改用显式的「模拟崩溃时内核释放锁」入口：只释放内核文件锁、保留锁文件句柄，不做任何其他清理。测试与 `test-harness` 构建实际解锁，其他构建为空实现且 API 隐藏；不提供生产路径上的放行开关 |
| 既有测试的迁移 | 「忘了引擎再在同进程重开」的模式不只在 pg-engine。各 crate 测试里的 `mem::forget`：pg-engine 53 处（20 个文件）、pg-am-btree 54 处（4 个）、pg-am-heap 21 处（4 个）、pg-am-hnsw 10 处（3 个）、pg-storage 14 处（4 个）、pg-txn 3 处（2 个），多数是这种模式；后面五个 crate 的测试直接打开 `StorageEngine`，同样经过目录锁（`crates/pg-storage/src/engine.rs:143`）。所以「模拟崩溃时内核释放锁」的入口放在 `pg-storage`：给它加一个仅供测试的 feature（先例是 `pg-am-heap` 的 `test-hooks`），在 `StorageEngine` 上暴露只释放内核文件锁的方法。各 crate 的测试统一改成先调它、再 `mem::forget`；pg-engine 侧收口在 `common::crash` 里 |
| MSRV | 根 `Cargo.toml` 的 `rust-version` 与 CI 的 `msrv` 作业已改钉 1.89.0（`ci.yml:39-45`）。回退方案（保持 1.86、引入 `libc` 做存活检查）违反零新依赖规则，不采用 |

**验收**

```bash
cargo test -p pg-storage --test data_dir_lock
cargo test -p pg-engine --test phase_e_dir_lock
cargo test --workspace             # 约 150 处迁移之后的全量
cargo check --workspace --all-features   # 用 1.89.0 的工具链
```

- 子进程被 SIGKILL 之后，父进程直接打开成功。
- 同一进程对活着的引擎第二次打开被拒绝，错误指明是本进程。
- 「模拟崩溃时内核释放锁」的入口只释放内核文件锁并保留句柄：调用之后未清理的缓冲、未注销的注册表项都原样保留。
- `lock` 文件永不删除：引擎正常 `Drop` 之后文件仍在，再次打开成功。把 `Drop` 改回「删除文件」，这条必须失败。
- 读数（`--ignored`）：SIGTERM 与 SIGKILL 各 4 个场景之后重开，全部不需要手工清理。

---

## Stage 4：HNSW backfill（5–6 天）

依赖 Stage 2。原计划还要等 Stage 7a 提供「回填之前的快照不用新索引」的门槛（技术选型 §6.5 第 7 条）；实际交付时 Stage 4 先于 7a 完成，自带只作用于 HNSW 的创建 XID 门槛（`IndexEntry.created_xid` / `created_cid`），不再依赖 7a。7a 做 B+Tree 的延迟删除时把这条门槛推广到 B+Tree，并把回填循环里的即时删除一并处理。改动面：`engine.rs` 的 `create_hnsw_index_on_named`、`HeapAM::scan_tids` 与一条新的行重写路径。这一项对应架构风险登记 R2 要求的单独立项（技术选型 §2.4），独占一个 Stage。

| 任务 | 交付物 |
|---|---|
| 放开限制 | `create_hnsw_index_on_named` 的空表检查（`engine.rs:3756-3759`）去掉；锁从 `Exclusive` 升到 `AccessExclusive`，因为回填要重写行，读写都得挡住 |
| 回填主循环 | 在建索引的 DDL 事务里，按表的扫描顺序，对每个「构建快照可见且向量非空」的行做四步：`insert_unflushed` 得到 NodeId（`crates/pg-am-hnsw/src/index.rs:441-448`）；以该 NodeId 重写这一行；写 sidecar map（`hnsw_map_put_txn`，`engine.rs:4199-4222`）；为该表其余 B+Tree 索引即时删除旧版本的项（键取自旧值，TID 取 HOT 链根）并插入新版本的项。倒排索引跳过，与 `update_inner` 相同 |
| 行重写 | 新的内部路径，不调用 `update_inner`：`update_inner` 只在向量列改变时才分配节点（`engine.rs:5885-5911`），没有「向量不变、补上 NodeId」的入口。新路径复用它的编码（`encode_tuple_with_node_id`）与 `IndexUndo` 登记；不走 HOT；新版本统一从全新链尾页追加（尾页在遇到第一行向量时才开），使旧页在 GC 时可整体释放。旧版本的 B+Tree 项即时删除，不是留给 GC：7a 之前写路径一律即时删除，旧快照靠 `snapshot_allows_btree` 退回顺序扫描。待回填的行只物化 TID（`HeapAM::scan_tids`，可见性与 HOT 链逻辑同 `scan`），每行在循环里按 TID 重读，内存不随整表的列值增长 |
| NodeId 的顺序 | 等于扫描顺序，`hwm` 逐个递增，随机流的契约自动满足（`crates/pg-am-hnsw/src/index.rs:484-489`） |
| WAL 与恢复 | 不新增 WAL 记录类。崩溃即整个事务未提交：节点、行版本、sidecar map 的撤销全部复用 Stage 2 的机制。回填途中的单页窗口在技术选型 §5.2.3 的表里 |
| 回填之前的快照 | 不使用新索引（`created_xid` 门槛，Stage 4 自带，只作用于 HNSW；B+Tree 的通用门槛归 Stage 7a）：它们的旧版本里没有 NodeId，SQL 与直接 `hnsw_search_visible` 都走精确的全表扫描才对。创建索引的那个事务自己的快照另按命令 ID 判断（`created_cid`）：`CREATE INDEX` 语句之后、下一条语句之前拷贝的快照同样只看得到旧版本，也走精确扫描 |
| 读数 | 10 万行，其中 1 万行带 256 维向量：构建时长、构建后的表体积、GC 之后的体积、回填期间的 WAL 量（前后 Lsn 之差）。写进 `docs/phase-e-benchmarks.md`。夹具里 NULL 行全部排在向量行前面；两种行混排时旧页上仍留着活的 NULL 行，GC 后释放不了，体积门槛不适用于这种布局（混排读数一并登记在那里） |

**门槛**（技术选型 §11 把 backfill 的时长与体积门槛留给本计划定，以下是初值）：回填时长不超过「先建索引后插入同样的行」的 2 倍，两者的节点插入次数相同，回填多出一次行重写与其余索引的维护；GC 之后的表体积不超过回填前的 1.1 倍（按 NULL 行不与向量行混排的夹具计）；构建后的体积只登记。

**验收**

```bash
cargo test -p pg-engine --test phase_e_hnsw_backfill
cargo test -p pg-engine --test phase_e_hnsw_backfill --release -- --ignored   # 10 万行的读数
cargo test -p pg-am-hnsw
```

- 表上此后没有增删改：同一份数据、同一组查询，「回填」与「先建索引后插入」的召回逐查询相等。
- 回填之后持续增删改：recall@10 不低于 Phase 2 的门槛，且与「先建索引后插入、再经历同样增删改」的对照相比不掉。
- 回填途中崩溃（节点页已分配、映射尚未发布处），重开后图里的节点数等于回填之前，表仍可读写。
- 没有向量的行不被重写（比较回填前后的 TID）。
- 回填之前的快照不用新索引：线程 A 开读事务并保持，回填并提交，A 的近邻查询 EXPLAIN 不是 `HnswScan`，结果与精确扫描一致。
- 创建索引的同一个事务里，用 `TxnHandle::snapshot()` 的拷贝调 `hnsw_search_visible`：`CREATE INDEX` 之前与之后立刻拷贝的快照返回全部向量行（走精确扫描）；再执行一条语句之后拷贝的快照走索引，答案相同。
- 回填之后与其后的每次 GC 之后，其余 B+Tree 索引都查得到被重写的行（断言查询结果，不只是计划）。
- 被外置存放的向量（512 维以上）：回填之后与 GC 之后读回不变，重写复用旧的外部指针，GC 不回收这些块。
- 回填选取的行集合与全表扫描一致（活行、HOT 链尾，不含已删除与已中止的行）。
- 换嵌入模型的三步「`DROP INDEX`、`UPDATE` 向量列、`CREATE INDEX`」在一个事务里完成，各一步。
- 判别性：把空表检查加回去，第一条必须失败；回填不再维护其余 B+Tree，`backfill_maintains_other_btree_indexes_before_and_after_gc` 必须失败；去掉创建事务的命令 ID 判断，`snapshot_copied_inside_the_creating_transaction_takes_the_exact_scan` 必须失败。

---

## Stage 5：E2 跨仓库作业（1–2 天）

依赖 Stage 2。骨架可以先建，钉住的 EAM commit 有没有 `ams_*` 集成测试 target 决定它真跑还是跳过。当前 `.github/eam-ref` 钉住 `c3d9d09964854a128136e127e7a9125f9586e3c0`，在内核锁与 HNSW backfill 兼容修复之上增加了 backfill 判别测试。该提交目前只在本地，尚未推送；GitHub 检出与真实验收前必须推送并可达于某个远端 ref。

| 任务 | 交付物 |
|---|---|
| 钉住 EAM | 仓库根新增 `.github/eam-ref`，内容是 `coding_agent` 的一个 commit。只由独立的 PR 推进，不夹带在别的 PR 里；推进前确认该 commit 可达于某个远端 branch/tag，而不只是曾经推送过。CI 用 `git for-each-ref --contains` 校验可达性后再 checkout |
| 作业 | `ci.yml` 新增 `eam-contract`：Ubuntu，release 构建，120 分钟超时，`permissions: contents: read`。两个仓库 checkout 到工作区根下的 `pg_rust/` 与 `coding_agent/`。从工作区根执行 `pg_rust/scripts/eam_contract.sh coding_agent/eam`；列举与正式执行都使用 release、`--locked` 和显式 `--test` target，正式执行另加 `--no-fail-fast` |
| 选面与零测试 | 先跑 `cargo metadata --locked --no-deps --format-version 1`，只选 `ams_*`、`equivalence`、`scale`、`ddl_snapshots`。没有 `ams_*` target 时打印 `::notice::` 后跳过；target 存在但测试数为零同样注解。17 个 `pg_*` target、`facade_interface`、lib 单测和 doc-tests 不进入 AMS PR 的合并门，PG-only 属性测试与抖动由 EAM 自己的 CI 负责 |
| 门控 | 作业级 `if: ${{ vars.EAM_CONTRACT_ENABLED == 'true' }}` 控制：未启用时整个作业为 skipped，不显示绿色通过，也不启动 pgvector 服务。启用后缺 `CODING_AGENT_READ_TOKEN` 用 `::error::` 明确失败 |
| CI 加固 | pgvector 镜像按 digest 钉住并配置 `pg_isready` 健康检查，DSN 与 EAM 对齐为 `postgres://postgres:postgres@localhost:5432/postgres`。处理私有令牌的三类 action 按 commit SHA 而非可移动标签钉住，并在 workflow 注释说明原因；rust-cache 指向 `coding_agent/eam -> target` |
| pin 与本地运行 | 默认比对 EAM HEAD 与 `.github/eam-ref`，并要求 EAM 工作区洁净。`EAM_CONTRACT_ALLOW_DRIFT=1` 只供开发态放行且打印警告，不能作为「钉住提交已验收」的证据。PG-only target 已排除，`EAM_TEST_SKIP_PG` 退役，`EAM_PROPCASES` 不再影响本作业 |
| 访问 | `coding_agent` 当前为私有仓库，只读令牌只出现在凭据检查步骤和 checkout 步骤的 env/输入中，不放在作业级 env，测试进程读不到；checkout 不持久化凭据 |
| lock 耦合 | `--locked` 也覆盖 AMS 的路径依赖。AMS 新增或调整依赖时，必须先重生成 EAM 的 `Cargo.lock` 并推进 `.github/eam-ref`，否则作业按设计失败，不能去掉 `--locked` 掩盖漂移 |
| 基线 | `main` 的 CI 转绿仍是启用前提，但当前不能写成已满足：最近一次记录是 2026-12-15 的 47 项中 5 项失败；本分支还必须通过 CI stable 的完整门禁 |
| 分层 | 作业在这里建好。第 1 层的负载是 `ams_complete.sql` 在一个事务里整体执行，加 20 条冒烟语句（点查、键分页、全文、近邻），它要等 Stage 12 之后才可能在钉住的 EAM commit 上出现；第 2、3 层在 Stage 13 接入 |

**验收**

- 在洁净且 HEAD 等于 pin 的 EAM checkout 上直接运行 `scripts/eam_contract.sh`，不设任何 PG 跳过开关；CI 形态另设 `EAM_TEST_REQUIRE_PG=1` 与外部 DSN，不能用跳过 PG 半边或旧的全包读数冒充。使用 `git archive` 的洁净源码验收时，才用 `EAM_CONTRACT_ALLOW_DRIFT=1` 放行缺失的 `.git`，并另行记录归档来源 commit。mock 另覆盖零 `ams_*` target、零 `ams_*` 测试、target 选面及脏工作树拒绝。
- 作业在一个 AMS PR 上出真实的绿或红。**尚未完成**：新 EAM 提交 `c3d9d09` 需要推送并可达于远端 ref，GitHub 还需配置只读令牌、以独立 PR 设置 `EAM_CONTRACT_ENABLED=true`，并满足 `main` 绿色基线前提。
- 故障注入改为对 AMS 的 `backfill_hnsw_rows` 把 `for tid in rows` 临时改成 `for tid in rows.into_iter().take(0)`。EAM 的两条 backfill 用例不仅断言近邻命中，还断言没有退回精确扫描；本地已验证变异后 0 过 2 失败、恢复后 2 过 0 失败。旧的「事务内第二条 DDL 失败」示例删除，因为 EAM 适配器不在事务里发 DDL，变异不会被抓到。

---

## Stage 6：类型与多列 B+Tree（6–8 天）

依赖 Stage 2（bulk build 的分块登记与构建快照）。改动面：`crates/pg-am-heap/src/tuple.rs`、`crates/pg-am-btree/src/{key.rs,bulkload.rs}`、`crates/pg-catalog/src/{system_tables.rs,builtin_types.rs}`、`crates/pg-wire/src/types.rs`、`sql.rs`、`sequence.rs`、`engine.rs`。

| 任务 | 交付物 |
|---|---|
| `TIMESTAMPTZ` | 字面量解析器放在新模块 `crates/pg-engine/src/time_literal.rs`，自己写，不引入 `chrono`。接受 ISO 8601：日期加可选的时间、微秒小数、时区偏移；不带时区的输入按 UTC；解析失败报错，不回退。B+Tree 键按 `Int8` 编码，键类型表（`crates/pg-am-btree/src/key.rs:3、31-36`）加一项。参数绑定不变（`engine.rs:9084`） |
| `BOOLEAN`、`FLOAT4` | `ColumnType::Bool`、`ColumnType::Float4` 与 `Datum::Bool`、`Datum::Float4`（`crates/pg-am-heap/src/tuple.rs:225-249、287`）；类型 OID 16 与 700（`crates/pg-catalog/src/builtin_types.rs`）；字面量 `TRUE`、`FALSE`；wire 的文本形式（`crates/pg-wire/src/types.rs`）。二进制形式留到 Phase 6 |
| 浮点键 | IEEE 754 的可排序编码：符号位翻转，负数逐位取反。同一个编码器覆盖 `FLOAT4` 与 `FLOAT8`，所以 `FLOAT8` 一并可索引。负零归一化为正零；`NaN` 排在 `+∞` 之后；正负无穷落在两端 |
| 整数字面量与浮点列 | `WHERE x < 1` 在浮点列上按数值比较（今天报错，`engine.rs:8754-8766`）。参数绑定仍要求类型精确一致，不引入隐式转换 |
| `BIGSERIAL` | 解析：`sql.rs:690-697` 的类型关键字表里今天没有它。`BIGINT` 列加序列默认值，复用 `SERIAL` 的全部机制；列值不再截到 i32（`engine.rs:8695-8699`）。`SERIAL` 保持 32 位 |
| 列 `DEFAULT` | 目录布局换成四列 `(rel_oid, attnum, default_kind, payload)`（`crates/pg-engine/src/sequence.rs:78-82`）；`pg_attribute` 新增 `attmissingval`，类型 `BYTEA`。解析器放开列级 `DEFAULT`（`sql.rs:1074-1078`）；`build_insert_values`（`engine.rs:8619-8703`）物化；常量按列类型解释，不匹配在建表时报错。`BYTEA` 作为目录列类型是第一次：按 Stage 0 的核对改 `system_tables.rs:473` 的断言，并确认目录行的编解码路径支持它 |
| 多列命名 B+Tree | 语法 `CREATE [UNIQUE] INDEX [name] ON t (col [, …])`（单列命名索引已在 Stage 2 打通，本步扩展为多列与 `UNIQUE`）。首版不支持 `DESC` 键与部分索引 |
| 多列键编码 | 每列一段，段依次拼接，末尾仍是 10 字节的 TID 尾段（`crates/pg-am-btree/src/page.rs:28-36`）。定宽列用符号位翻转的大端，与单列键相同；`Text`、`Bytea` 把数据里的每个 `0x00` 转义为 `0x00 0xFF`，段尾追加 `0x00 0x00`；`NULL` 的段首字节是 `0x01`，非空是 `0x00`，`NULL` 排在所有值之后。上限 `MAX_INDEX_KEY_BYTES`（`key.rs:28`）按编码后的整键计算，超限在建索引时报错 |
| 含 `NULL` 键 | 多列索引索引含 `NULL` 键的行，否则「首列等值、次列为 `NULL`」的行无法被只约束首列的查询找到。单列索引的行为不改 |
| 目录与注册表 | `pg_index` 增加键的列号序列（`crates/pg-catalog/src/system_tables.rs:245-281`；`indnatts`、`indisunique`、`indisprimary` 三列已有）。`pg_class.relname` 存用户给的名字，未命名沿用 `{表}_{列}_idx`。`IndexEntry`（`engine.rs:497-519`）增加 `name`、`columns`、`key_types`、`unique`。倒排索引「按用户名查重、落盘派生名」的不一致（`engine.rs:3539-3543` 对 `engine.rs:4655-4662`）改为落盘用户名 |
| bulk build | `crates/pg-am-btree/src/bulkload.rs` 的输入从单列键扩到多列键。键在 `encode_key` 之下仍是不透明字节：latch 协议、分裂协议、loom 模型都不变 |
| 版本号 | 3 → 4 |

**验收**

```bash
cargo test -p pg-engine --test phase_e_types_indexes
cargo test -p pg-engine --all-features --test phase_e_types_indexes
cargo test -p pg-am-btree
cargo test -p pg-am-btree --features loom --test btree_loom
cargo test -p pg-catalog
cargo test -p pg-wire
```

- 多列键的顺序与「逐列按单列键编码后比较」一致：对随机生成的键对拍，含空值、含 `0x00` 字节、前缀相同的文本。
- 含 `NULL` 次列的行能经多列索引被「首列等值」的查询找到。
- `TIMESTAMPTZ` 的字符串字面量：带时区、不带时区、微秒小数、非法输入各一例。
- 浮点键的对拍含 `NaN`、`-0.0`、`+0.0`、正负无穷：`-0.0` 与 `0.0` 落到同一个键，等值查找两者都找得到；`NaN` 排在 `+∞` 之后。
- `DEFAULT '{}'` 写在 JSONB 列上：省略该列的 `INSERT` 读回 JSONB 值；INT 列上写 `'x'` 在建表时报错。
- EAM 的 5 个多列索引（2 到 3 列，文本与时间或整数混合）建成，并可经它们查询。
- 判别性：键编码改成长度前缀，多列键顺序的对拍必须失败；浮点键不做负零归一化，等值查找必须失败。

---

## Stage 7a：B+Tree 索引项的延迟删除（4–5 天）

不依赖任何其他 Stage，建议紧接 Stage 2 做。改动面：`engine.rs` 的写路径、GC 的索引清理与打开序列，`executor.rs`，`planner.rs`。

| 任务 | 交付物 |
|---|---|
| 调用方审计 | 重跑 Stage 0 的那条审计（开工基线上普通表即时删除的只有 `engine.rs:5967` 与 `6080`；Stage 4 之后 `backfill_hnsw_rows` 的回填循环是第三处）。之后的提交不得新增 DML 路径上的 B+Tree 删除调用；在 Stage 14 的审查清单里列为固定项 |
| 写路径 | 去掉上面三处删除。`IndexUndoOp::Deleted` 与回滚时的重插（`engine.rs:1067-1109`）整个删掉——注释把那一步描述为可能永久丢掉活行的索引项，这是顺带消掉的一个风险 |
| GC 接手 | `collect_index_keys` 取到的键现在对应仍在树里的项，索引清理从几乎总是空转变成真正的工作。`Datum::External` 不再跳过，改用物理 detoast（`detoast_values_physical`，`engine.rs:6428-6438`）。删除的时机是元组在 `oldest_snapshot_xmin`（`engine.rs:6174`）之下已死。树的页合并本来就只在 GC coordinator 里，不变 |
| 读路径 | 删除 `snapshot_allows_btree`（`executor.rs:639-646、87-90`；`planner.rs:211`）。`SeqScanReason::SnapshotFallback` 不再出现在 B+Tree 路径上 |
| 恢复期 | 删除 `compensate_loser_index_entries`（`engine.rs:6594`）与它在打开序列里的调用（`engine.rs:1494-1510`）：失败事务不再删任何项，它插入的项指向不可见的元组，由可见性过滤挡住，再由 GC 回收 |
| 创建 XID 门槛 | Stage 4 已为 HNSW 实现（`IndexEntry.created_xid` / `created_cid` 与 `index_creation_visible`），本项把它推广到 B+Tree：规划器只在创建 XID 对读快照已提交可见时才考虑这个索引。门槛只在读路径的选索引上生效，写路径的索引维护不看它 |
| 监控与既有测试 | `index_entries_already_gone` 趋近 0，`index_entries_removed` 上升，相关断言随之改。既有测试里断言「删除后索引里立刻没有这一项」的，改为断言「GC 之后没有」；`m2b_index_txn`、`m3_*`、`phase5b1_gc` 里相关条目逐个过 |

**验收**

```bash
cargo test -p pg-engine --test phase_e_index_lifecycle
cargo test -p pg-engine
cargo test -p pg-am-btree --features loom --test btree_loom
cargo bench -p pg-am-btree --bench create_index --bench btree_split
cargo bench -p pg-engine --bench m2c_btree_tps
```

- 线程 A 开读事务并保持；线程 B 提交一次 `DELETE` 与一次改索引键的非 HOT `UPDATE`。A 用索引键查询，结果里仍有被删行的旧版本与更新行的旧键，与强制全表扫描逐行相同。
- A 的快照一直开着时运行 GC，A 仍然读得到；A 结束、再运行 GC，对应的索引项从树里消失。
- 外部 TOAST 的键：文本键的长度落在 TOAST 阈值与 `MAX_INDEX_KEY_BYTES` 之间，删除并提交，GC 之后项消失。
- 建索引之前的快照不用新索引；建索引之后取的快照走新索引；门槛不挡写路径（建索引之前开始的事务在此之后插入的行，新快照经新索引能查到）。
- 回滚一个 `DELETE` 之后崩溃再重开：行还在，它的索引项只有一份。
- 延迟删除的读数（`--ignored`，10 万行与 100 万行两档）：删除占多数的混合负载跑 10 分钟后的 B+Tree 页数与扫描长度，点查与范围扫描的 p50、p99 与**改动前提交 `d205fc0` 的同一负载 after-GC 读数**对比。**p50 不劣于改动前的 1.2 倍（主门槛）；p99 只作参考，不作门槛**，因为实测运行间噪声已超过 20% 的预算，单独用 p99 会把回归或正常波动混为一谈。不能用同构建的负载前读数代替。GC 之后页数回到与活元组相称的水平：除了页数不增长，还要求 `after_gc.entries / after_gc.pages` 不低于改动前密度的 0.9 倍，且 post-GC 测量必须使用带页合并的 `gc_once()`，不能用 legacy `vacuum()` 代替。跨版本读数统一由 `scripts/phase_e_7a_benchmark.sh` 生成，默认三次独立运行取中位数，避免单次运行方差决定验收结果。
- 判别性：写路径改回即时删除，第一条必须失败；把 `snapshot_allows_btree` 加回去，「读事务在并发写入下仍走索引」的 EXPLAIN 断言必须失败。

---

## Stage 7b：倒排索引的延迟删除（4–5 天）

不依赖任何其他 Stage，建议紧接 Stage 7a 做。改动面：`engine.rs` 的 `refresh_inverted`、WAL 消费器与检查点里的覆盖推进，`inverted_snapshot_allows`，`executor.rs`，`planner.rs`。

| 任务 | 交付物 |
|---|---|
| 延迟删除清单 | 每个倒排索引一份内存清单，项是（删除者 XID、tid、所在 LSN）。消费器读到提交记录时，`Delete { tid }` 与 `Upsert` 里删旧文档的那一半不再立刻应用（`engine.rs:5308-5320`），记进清单 |
| 应用点 | `refresh_inverted`（规划前，`engine.rs:5076`）与 GC 的每一轮。项在两种时候应用：删除者的 XID 小于 `oldest_snapshot_xmin()`；或同一个 tid 上出现了新文档，这时先删旧再插新 |
| 持久覆盖的停止条件 | 延迟删除清单非空时，封段、合并、检查点与回收 WAL 之前的覆盖推进（`engine.rs:1883-1900`）全部停止，`durable_applied_lsn` 保持不动；清单清空后才恢复。实现不做部分推进或钳制。今天未提交的动作已经是硬下限，延迟删除加入同一个下限 |
| 读路径 | `inverted_snapshot_allows`（`engine.rs:4987-4998`，接在 `executor.rs:100-103`）去掉「快照不是最新」与「有其他在途事务」两条。保留「本事务在这张表上有过任何会产生倒排 WAL 动作的写入」，原因码改为 `OwnInvertedWrites`。条件不得收窄成「改过被索引的文本列」 |
| 新鲜度闸门 | 不变（`planner.rs:352-360`） |
| 分数 | 命中集合是契约，分数不是（技术选型 §6.6 第 6 条，待拍板）。测试分两层：索引内容等于快照语料时逐位相同；此外登记 top-k 的偏差率 |
| 容量上限与恢复 | 每个索引的未封段文档变更与延迟删除共享 1024 项总预算，应用删除只在 tombstone 与清单之间移动。新项入场前检查总和；清单为空时在重放中直接封段并继续，不向查询暴露瞬态写压，清单非空而无法封段时才返回 `Unsupported`，不得提前应用删除。refresh 先应用过水位删除，阻塞解除后的重试必须能推进 |

**验收**

```bash
cargo test -p pg-engine --test phase_e_inverted_lifecycle
cargo test -p pg-am-inverted
cargo test -p pg-engine --release --test phase3_tier2 -- --ignored
```

- 线程 A 开读事务并保持；线程 B 提交一次 `DELETE` 与一次改文本的非 HOT `UPDATE`。A 的全文查询 EXPLAIN 是 `InvertedScan`，命中集合与强制全表扫描逐行相同，仍含被删的文档与更新前的旧文档。
- A 的快照一直开着时运行 GC 与 `refresh_inverted`，延迟删除不应用；A 结束、再运行，清单清空，对应的 posting 消失。
- 槽位复用：被删文档的元组在 GC 之后槽位被新行复用，新行的 posting 正确，旧文档的 posting 不残留。
- 持久覆盖的停止条件：延迟删除未过水位时触发封段与检查点，`durable_applied_lsn` 保持不动；读事务结束、删除应用之后再封段与检查点，覆盖恢复推进，杀进程重开后该文档检索不到。
- 写事务在这张表上只做一次改非文本列的非 HOT `UPDATE`，再做全文查询：EXPLAIN 是 `SeqScan (reason=OwnInvertedWrites)`，这一行仍在结果里。
- 容量：写视图已有 25 项时，延迟删除只能再接纳 999 项，下一次入场响亮报错；快照结束后 refresh 先封段/应用再重放并能完成。纯新文档写视图达到 1024 项时在重放中直接封段并继续，同一次 refresh 完成后 1025 篇文档全部可检索，不向查询报错。
- 空文档、重复文档与并列分数：索引路径与无索引精确扫描逐行比较 ID、BM25 数值和 top-k 次序，空文档不得误命中。
- 延迟读数（`--ignored`，10 万行与 100 万行两档）：读事务在另一会话提交之后的全文查询延迟；延迟删除清单的长度随时间的曲线。技术选型 §11「倒排的延迟删除」一行由本 Stage 产出。
- 判别性：消费器改回「提交即删」，第一条必须失败；回退条件收窄成「改过文本列」，上一条里这一行丢失，必须失败。

---

## Stage 8：SQL 面与规划器（10–12 天）

依赖 Stage 6 与 Stage 7a、7b。这是对 `sql.rs` 的结构性改动，波及 Graph 遍历与 DataFusion 适配层的调用点，回归面最大，独占一个 Stage，不与其他 Stage 混做。分三步提交。

### 8a 谓词树与求值器（约 4 天）

| 任务 | 交付物 |
|---|---|
| 谓词树 | `Select` 的 `filter` 加 `extra_filter`（`sql.rs:94-96`）替换为一棵表达式树；`CmpOp`（`sql.rs:271-279`）增加 `Ne`。语法按技术选型 §6.3 的谓词语言：`OR`、`IN`、`IS [NOT] NULL`、`<>`、`BETWEEN`、`NOT`、括号、行值比较、`COLLATE`（只接受 `"C"` 与 `"POSIX"`）。今天在解析处被拒的位置：`sql.rs:1324、1499-1503、797-816` |
| 表达式 | 只用于 SELECT 列表、`ORDER BY`、`UPDATE … SET`、`CHECK`：操作数、括号、四则运算、三个距离算子、`bm25_score`。不做通用表达式引擎 |
| 求值器 | 新模块 `crates/pg-engine/src/eval.rs`：行到值的求值，三值逻辑（`NULL` 参与比较是未知，`WHERE` 只留为真，`NOT` 保持未知）。`IN` 展开为一组 `OR`；行值比较按 §6.3 第 2 条逐列展开；大值先 detoast。类型比较矩阵与 B+Tree 的键编码共用同一张「类型到排序」的对照，用对拍测试钉住 |
| `UPDATE` 与 `DELETE` | 用同一棵树。右值支持表达式（`UPDATE t SET n = n + $1`，今天只能是字面量，`sql.rs:1297-1299`）；`UPDATE` 与 `DELETE` 接受完整谓词与 `BETWEEN`（`sql.rs:1596-1618`） |
| 调用点 | Graph 遍历的 `extra_filter`、DataFusion 适配层（`datafusion_provider.rs`）、`pg-wire` 的预检改走新树。既有的 `Predicate` 枚举保留给库接口的旧方法 |

### 8b 规划器与执行器（约 4 天）

| 任务 | 交付物 |
|---|---|
| 拆分 | 只按顶层的 `AND` 拆成合取项，否则整个谓词算一项。不做 CNF 或 DNF 转换 |
| 选路 | 每个合取项选一条索引路径：多列 B+Tree 取最左前缀上的等值原子加下一列上的一个范围原子；单列 B+Tree 取一个等值或范围原子；倒排取一个全文原子；HNSW 取 `ORDER BY col <=> $v LIMIT k`。除行值比较之外，合取项里任何位置含 `OR`，它就没有索引路径，只作为残余过滤。没有任何合取项有索引路径时走全表扫描 |
| 行值比较下推 | `(a, b) op (x, y)`（`op` 是 `<`、`<=`、`>`、`>=`）的列序列与索引键去掉等值前缀之后的那一段逐列对齐时，取对得上的最长前缀编码成一个界：前缀短于行值比较的列数时，`<` 放宽为 `<=`、`>` 放宽为 `>=`；界值含 `NULL` 时不产生界；同一个方向上有几个界时按编码后的字节序取更紧的。这是键分页的前提，不是优化：EAM 的游标就是行值比较（`eam-l1/src/adapters/pg/query.rs:144、350`），只作残余的话每翻一页都从区间下界扫起（技术选型 §6.4 第 2 条） |
| 界的开闭 | `range_scan` 的下界是闭的、上界是开的（`crates/pg-am-btree/src/index.rs:940-948`），两种边界都在引擎侧补齐，`pg-am-btree` 不改。排他下界：从闭下界起扫，等界的项由行上的谓词求值滤掉，今天的单列路径就是这样（`executor.rs:790-795`）。闭上界：排他扫描到界为止，再从界起继续枚举键以界为前缀的项，前缀一旦不等就停，用流式接口。不用 `lookup_all`：它是整键相等，只在界覆盖整个索引键时才对，今天的单列 `<=` 正是这种情况（`executor.rs:803-809`）；多列索引上界只覆盖键的前缀时，它会漏掉恰等于上界的行。EAM 的核心查询带 `at <= $3`，这一条是必需的（技术选型 §6.4 第 2 条） |
| 残余过滤 | 各合取项的候选 TID 并集去重，回表、可见性检查，再在行上求值完整的谓词树。今天只复查同一个谓词（`executor.rs:819-829、184-191`），额外谓词只出现在全表扫描的路径上（`executor.rs:658-680`）。规划器按 Inverted、BTree、Hnsw 的顺序取第一个匹配（`planner.rs:254-290`），三个 AM 遇到第二个谓词都退回 `SeqScan (reason=ExtraWhere)`（`planner.rs:322-324、398-400、452-454`），这些一并去掉 |
| 门槛 | 选索引之前先过创建 XID 的可见性门槛（Stage 7a）；倒排的新鲜度闸门保留 |
| 全文带残余过滤 | 不用 WAND 的 top-k：改用 `search_text(text, None)` 枚举候选（`crates/pg-am-inverted/src/index.rs:61-78`），残余过滤之后再按分数取前 k |
| 排序 | 选中的索引键序能覆盖 `ORDER BY` 的最长前缀时沿索引序产出，前缀键相等的分组内对其余键做增量排序，`LIMIT` 提前终止；支持反向扫描。否则对候选集排序。今天一律物化后内存排序再截断（`engine.rs:7735-7784`） |
| EXPLAIN | 按 Stage 0 冻结的形状：`BTreeScan` 带 `index`、`prefix`、`residual`；`InvertedScan` 带 `residual`；`SeqScanReason` 去掉 `ExtraWhere`。`est_rows` 仍靠真实扫描得到（`executor.rs:747-748`） |
| 并发复查 | 扫描期间出现并发写者时的复查（`executor.rs:835-858`）保留，精确过滤向量搜索也复用它 |

### 8c 其余 SQL 面（约 3 天）

| 任务 | 交付物 |
|---|---|
| `count(*)` | 唯一的聚合，带或不带 `WHERE`。不带 `WHERE` 时逐页读元组头、只做可见性判断并计数，不解码列 |
| `ORDER BY` | 多键，每键可指定 `ASC` 或 `DESC`；键可以是列、SELECT 里的别名或表达式（今天只有一键，`sql.rs:1509-1564`）。空值次序沿用现有默认（`engine.rs:7746-7752`）；`NULLS FIRST`、`NULLS LAST` 不支持 |
| `LIMIT`、`OFFSET` | 接受字面量或 `$n`（`sql.rs:1566-1577`） |
| `INSERT … SELECT` | 单表 `SELECT`，不含聚合；同一事务、同一快照下先读后写（`sql.rs:1245-1249`） |
| 注释 | `--` 到行尾与 `/* … */`（`sql.rs:512-515、588-617`） |
| 其他 | `SELECT '字面量'`（A10）；省略的列取默认值（Stage 6），显式写 `NULL` 就是 `NULL` |

**PostgreSQL 对拍的做法**：技术选型 §12.2 里有三处要求与 PostgreSQL 对拍（行值比较的展开、三值逻辑、含 `OR` 的谓词）。AMS 的测试今天没有连 PostgreSQL 的先例，也不为此新增依赖。做法是：对拍测试在本地跑，用 `std::process::Command` 调 `psql`，连接串取环境变量 `AMS_TEST_PG_URL`，缺省 `#[ignore]`；跑出来的结果以 golden 文件提交进 `crates/pg-engine/tests/fixtures/phase_e_pg/`，CI 只做 golden 回放，不依赖 PostgreSQL。

**验收**

```bash
cargo test -p pg-engine --test phase_e_sql_surface --test phase_e_planner --test phase_e_eam_shapes
cargo test -p pg-engine                      # 全量：Graph、DataFusion、wire 的调用点都过
cargo test -p pg-engine --features datafusion
cargo test -p pg-wire
cargo test -p pg-engine --test phase_e_sql_surface --release -- --ignored   # 对拍，需本机 PostgreSQL
```

- `COLLATE "C"` 出现在 `WHERE` 的操作数、行值比较两侧、`ORDER BY` 的键、DDL 的列类型之后，各一例都能解析，结果与不带的语句相同。此项由 Stage 8 验收，不属于 Stage 6。
- 技术选型 §6.4 的形状清单逐条断言 EXPLAIN，共 9 条，其中 7 条必须是 `BTreeScan`、`InvertedScan` 或 `HnswScan`。
- 对拍：形状清单里的每条语句，在索引路径与强制全表扫描下的结果集逐行相同；数据包含空值与重复键。
- 行值比较的展开、三值逻辑、含 `OR` 的谓词：与 PostgreSQL 的 golden 逐行相同。
- EAM 的读事务在并发写入下仍走索引：线程 A `begin_txn()` 后保持，线程 B 开始并提交任意一个事务；A 的键分页查询 EXPLAIN 是 `BTreeScan`，不是 `SnapshotFallback`。
- 降序键分页是 `BTreeScan` 的反向扫描，与全表扫描对拍。键分页每页 100 行时第 1、100、1000 页的延迟不随页深增长。
- `count(*)` 的读数（两档规模，带过滤与不带过滤）：不带 `WHERE` 时不劣于逐行解码计数的 5 倍提升；带 `WHERE` 时不劣于全表扫描加求值的 1.1 倍。技术选型 §11 把这条门槛留给本计划定，以上是初值。
- 游标下推：`… WHERE scope = $1 AND at >= $2 AND at <= $3 AND (at, pk) > ($4, $5) ORDER BY at, pk LIMIT $6` 的 EXPLAIN 里，`BTreeScan` 的界包含由行值比较下推出来的下界，`residual` 为空。
- 闭上界：`at <= $3` 与 `(name, x) <= ($1, $2)` 各一例，数据里放上界之前、恰等于上界、超过上界的键各一行；正向与反向扫描都含恰等于上界的行、不含超过的。多列索引上界只覆盖键的前缀的那一例必须有。判别性：把闭上界改回只用排他扫描，恰等于上界的行丢失；把前缀枚举改成 `lookup_all`，多列的那一例丢失。
- EAM 核心扫描的读数（`--ignored`）：形状清单在 10 万行与 100 万行两档规模上都是索引扫描，与 PostgreSQL 17 上同一条语句的延迟差距小于 3 倍（技术选型 §11）。对拍用同一套 `psql` 入口。技术选型 §11「EAM 核心扫描」一行由本 Stage 产出。
- 判别性三条，改回去必须失败：残余过滤去掉，只在索引上复查被枚举的那个原子，「多列键分页加残余原子」那条的结果必须出错；把拆分改成 CNF，对 `a = 1 AND (b = 2 OR c = 3)` 断言 EXPLAIN 的 `residual` 是整个 `OR` 表达式、候选只来自 `a = 1`，改成 CNF 之后 `residual` 被拆成两个原子；把行值比较改回只展开成 `OR`、只作残余，深分页的延迟随页深线性增长。

---

## Stage 9：库接口（4–5 天）

依赖 Stage 6 与 Stage 8。改动面：`engine.rs` 的公共方法。按 Stage 0 冻结的形状实现，EAM 契约 14 个操作的落地路径如下。

| EAM 操作 | 实现 |
|---|---|
| `insert` | `insert_in(&txn, table, rows)`，批量。语义与 SQL `INSERT` 相同：默认值、省略的列、约束检查（约束在 Stage 12 接入同一个检查点） |
| `update` | `update_in(&txn, table, key, &Updates)`：按主键、部分列；返回影响行数与新 TID |
| `delete` | `delete_in(&txn, table, Target)`，`Target` 是单键、键列表或过滤；返回影响行数 |
| `increment` | `increment_in(&txn, table, key, column, by)`，等价于 `UPDATE t SET c = c + $1 WHERE pk = $2` |
| `get`、`get_many` | `get_in`、`get_many_in`：用句柄的快照。键上有以它为最左前缀的索引时走 B+Tree 点查，没有时退化为扫描加求值，正确但慢。EAM 的主键索引随 Stage 12 建成，在那之前对 EAM 的表是扫描 |
| `range`、`range_lenient` | `range_in(&txn, table, &RangeQuery)`：按「排序列加主键」键分页，闭区间界，方向，AND 过滤。排序列上有可用索引时走多列 B+Tree 的范围扫描，没有时退化为扫描加求值。排序列为空的行不参与，由调用方用 `IS NOT NULL` 表达 |
| `count` | `count_in(&txn, table, filter)` |
| `knn`（不带过滤） | `knn_in(&txn, …)`，内部沿用 `hnsw_search_visible`（`engine.rs:4489`） |
| `knn`（带过滤） | `knn_filtered_exact`（Stage 10） |
| `fulltext` | `fulltext_in(&txn, table, column, query, k, filter)`，返回主键与 BM25 分数；打分入口今天是 `pub(crate)`（`executor.rs:241`） |
| `apply_ddl`、`create_indexes`、`transaction` | 已由 Stage 2 与 Stage 4 提供 |
| `upsert` | `upsert_in`（Stage 13） |

| 任务 | 交付物 |
|---|---|
| 读方法 | 一律使用句柄的快照，读得到本事务的写入。取新快照的旧方法 `scan`（`engine.rs:5801`）、`index_lookup`（`engine.rs:4793`）保留，文档警告保留 |
| `scan_in` | 谓词下推不另做机制：`scan_in` 是 `range_in` 的无序版本，用同一个求值器 |
| 构件 | B+Tree 的 `lookup`、`lookup_all`、`range_scan`（`crates/pg-am-btree/src/index.rs:851、893、945`）今天已具备，库接口直接复用 |
| 文档 | 每个公共方法带一个文档测试或集成测试，签名与 Stage 0 冻结的一致；改签名要回写 Stage 0 的表 |

**验收**

```bash
cargo test -p pg-engine --test phase_e_library_api
cargo test -p pg-engine --doc
```

- EAM 契约 14 个操作各一条走原生路径的测试；带索引与不带索引两种数据准备各跑一遍，结果相同。
- 读得到本事务的写入：`insert_in` 之后同一句柄的 `get_in` 读得到，另一个句柄读不到。
- `get_in` 与 `WHERE pk = $1` 的点查 p50、p99 不劣于今天的 B+Tree 点查（技术选型 §11）。
- 判别性：把 `get_in` 改成每次取新快照，「读得到本事务的写入」必须失败。

---

## Stage 10：过滤向量搜索的双契约（5–6 天）

依赖 Stage 8 与 Stage 9。改动面：`engine.rs` 的近邻搜索路径，`executor.rs`，`planner.rs`，`crates/pg-am-hnsw/src/index.rs`。

| 任务 | 交付物 |
|---|---|
| 精确契约 | 候选来源：结构化原子可由 B+Tree 枚举时用 `range_scan`；含全文原子时用 `search_text(text, None)`；都不可枚举时全表扫描。每个候选 TID 依次过四步，任何一步不过就丢弃：可见性检查（HOT 感知）→ 读行内 NodeId（`engine.rs:6443-6469`），没有就是没有向量 → 复核 TID 上的版本没有变（沿用 `executor.rs:835-858`）→ 由 NodeId 算距离。排序用容量为 k 的有界堆，结果按（距离，主键）排。不设候选上限 |
| 距离 | `pg-am-hnsw` 新增 `distance(node_id, query)`：只读节点页，不回堆取向量。堆里的向量列可能在外部 TOAST 里，回堆取比读节点贵 |
| 近似契约 | 沿用 `hnsw_search_visible_with_policy` 的循环，在可见性检查与行内 NodeId 复核（`engine.rs:4459-4467`）之后增加谓词求值。谓词在引擎侧求值，`pg-am-hnsw` 不求值。ef 从 `max(ef_search_default, k)` 起倍增，直到通过过滤的可见候选不少于 k，或达到 `max(filtered_ann_max_ef_base, 64·k)`，或 ef 已不小于图中的节点数 |
| 选路 | SQL 默认走精确契约；近似只在本事务显式打开时使用（库接口的 `knn_filtered_approx`；SQL 侧的事务级开关等 Phase 6 的 wire 层）。过滤原子不可枚举时默认是精确的全表扫描，不是近似。EXPLAIN 新增 `FilteredKnn`，写明用的是哪个契约 |
| 不补位 | SQL 的 ANN 不再用没有向量的行补足 k 个结果（A14）。精确路径的补位在 `sort_by_distance`（`executor.rs:511-540`）：距离为空的行被排在最后。HNSW 路径的候选只来自图，是否另有补位的一步，开工时按 A14 的探针用例定位。两处都去掉之后，有向量的行少于 k 时结果就少于 k，登记为对 PostgreSQL 的偏离 |
| 召回门禁的构件 | 选择性 1、1/10、1/100、1/1000 四档的数据生成；每个（k，选择性）组合 200 个查询；recall@k 相对精确契约 |

**验收**

```bash
cargo test -p pg-engine --test phase_e_filtered_knn
cargo test -p pg-engine --test phase_e_filtered_knn --release -- --ignored   # 10 万行的读数
cargo test -p pg-am-hnsw
```

- 构造数据让目标 scope 的匹配项全部排在全局前 k 之外：精确契约返回正确的 k 个。
- 候选数是 10 万再加一，匹配项在全局 top-k 之外：SQL 路径没有显式打开近似开关时，结果仍与精确扫描逐行相同，EXPLAIN 不出现近似契约。
- 近似契约要么召回达标（recall@k 不低于 0.95，初值），要么被选路规则改走精确契约，EXPLAIN 可见。
- 精确契约的读数：选择性 1/1000 时耗时不高于全表精确扫描的 1/10，即加速比不少于 10 倍（初值）；代价随通过过滤的行数线性增长。
- 近似契约的延迟读数（技术选型 §11）：同一选择性分布下 k 取 10 与 100，登记。技术选型 §11「近似契约」一行由本 Stage 产出。
- SQL 的 ANN 不再用空向量的行补位。
- 判别性：把候选上限加回去并在超限时转近似，「10 万再加一」那条必须失败。

---

## Stage 11：`ALTER`（4–5 天）

依赖 Stage 2 与 Stage 6（`attmissingval`）。有第二个人时，从 Stage 6 之后可以与 Stage 8–10 并行。改动面：`crates/pg-am-heap/src/tuple.rs`、`heap_am.rs`、`crates/pg-catalog/src/system_tables.rs`、`sql.rs`、`engine.rs`。

| 任务 | 交付物 |
|---|---|
| SQL | `ALTER TABLE t ADD COLUMN c type [DEFAULT const] [NOT NULL]`、`DROP COLUMN`、`RENAME COLUMN`（今天没有 `ALTER`，`sql.rs:646-731`）。`pg-wire` 的关系预检与 `sqlstate_of` 认识它 |
| 目录 | `pg_attribute` 新增 `attisdropped`（`attmissingval` 已在 Stage 6 加）。加列是新增一行，列号取最大列号加一；重命名是一次 MVCC 的行更新；删列置 `attisdropped`，列号不复用 |
| 未提交的 `ALTER` | 写进覆盖层的 `schema`（Stage 2 已有这张表），只对属主事务生效；提交时替换基础注册表里的 schema。目标表持 `AccessExclusive` 到事务结束，别的事务读不到一半新一半旧的 schema |
| 解码 | `decode_tuple`（`crates/pg-am-heap/src/tuple.rs:591-602`）在元组的 `natts` 小于 schema 列数时，缺失的尾部列读成该列的缺省值。空值位图的长度改按元组自己的 `natts` 计算，再与 `t_hoff` 校验（`tuple.rs:622-632`）；`natts` 大于 schema 列数仍然是 `Corrupted`。`encode_tuple`（`tuple.rs:421-427`）不变，新元组带全部列，默认值在 `INSERT` 时物化 |
| NodeId 与 TOAST | NodeId 段永远是元组的最后 4 字节，定位不依赖列数（`tuple.rs:745-754`、`engine.rs:6443-6469`），不需要改；外部向量与 TOAST 的指针列不变。「加列后读取旧元组的 NodeId」的回归照补 |
| 逻辑删列 | 解码时跳过该列；新元组在该位置写 `NULL` 占位，保持列号稳定；该列上的索引随同删除；仍有约束引用该列时拒绝 |
| 不支持 | `ADD COLUMN … NOT NULL` 要求带默认值，或表为空。改类型、加带非空约束且无默认值的列、`CLUSTER` 不做，走导出重建 |
| 回滚留下的死元组 | 事务里加列之后写过的行，回滚后成为比 schema 多一列的死元组，崩溃恢复后同理。GC 给死元组取索引键（`crates/pg-am-heap/src/heap_am.rs:1134`）改为按元组自己的 `natts` 解码，只解到 schema 的列数为止。取键必须先于页压实（`access_method.rs:213-241`），取键一失败，回收就不执行，之后每一轮 GC 都失败 |
| 版本号 | 4 → 5 |

**验收**

```bash
cargo test -p pg-engine --test phase_e_alter
cargo test -p pg-am-heap
cargo test -p pg-engine --test phase_e_alter --release -- --ignored   # 10 万行的加列耗时
```

- 加列之前写入的元组读出缺省值；带 NodeId 的旧元组加列之后近邻仍然正确。
- 列数跨过 8 的倍数的加列（从 64 列加到 65 列）之后，旧元组仍然可解码。
- 加列之后的新快照读新元组，旧快照读旧元组。
- 10 万行的表加列的耗时与 100 行的表同阶。
- `BEGIN; ALTER TABLE t ADD COLUMN c INT; INSERT …; ROLLBACK;` 之后运行 GC，不报错，死元组被回收，它们的索引项被清除。崩溃变体：在 `INSERT` 之后、提交之前杀进程，重开后同样。
- 未提交的加列：属主能按新列写入和读取；提交之前另一事务读到旧 schema；提交之后另一事务读新元组得到默认值。
- 判别性：把死元组取键改回按 schema 解码，GC 报 `Corrupted`，必须失败；把空值位图改回按 schema 的列数计算，「64 列加到 65 列」必须失败。

---

## Stage 12：约束（8–10 天）

依赖 Stage 6 与 Stage 8。分四步提交。改动面：`engine.rs` 的三个写路径入口，`crates/pg-catalog/src/system_tables.rs`，`crates/pg-am-heap/src/heap_am.rs` 的行锁调用，`sql.rs`，`error.rs`。

### 12a 非空与默认值（约 1 天）

| 任务 | 交付物 |
|---|---|
| 检查点 | 约束检查放在 `insert_inner`、`update_inner`、`delete_inner`（`engine.rs:5695、5845、6029` 起）里，值到手之后、编码之前。SQL 与类型化接口都走这三处。Graph 的 DML 是独立路径（`engine/graph.rs:422、538`），对 graph 关系上普通 DML 的拒绝（`engine.rs:5698-5702`）保留；`CREATE GRAPH` 不接受约束子句。目录写入不经约束检查 |
| 非空 | `INSERT` 省略的列：有默认值取默认值，没有默认值是 `NULL`；列非空而结果是 `NULL` 报 23502。显式写 `NULL` 就是 `NULL`，列非空报 23502，与 PostgreSQL 一致。`UPDATE` 把非空列设成 `NULL` 报 23502。`attnotnull` 在目录里早就有（`catalog.rs:58-59`），今天没有任何地方执行它 |
| 默认值 | 在 `build_insert_values`（`engine.rs:8619-8703`）里物化；`DEFAULT` 关键字只允许出现在 `INSERT` 的 `VALUES` 里（沿用 `engine.rs:8796-8800`） |
| schema | `ColumnDef.not_null` 与 `CREATE TABLE` 的列级 `NOT NULL` |

### 12b 主键与唯一（约 3 天）

| 任务 | 交付物 |
|---|---|
| 语法 | `PRIMARY KEY (cols)`、`UNIQUE (cols)` 及列级简写。主键隐含非空；一张表至多一个主键 |
| 唯一索引 | 每个唯一约束是一个唯一的多列 B+Tree：`indisunique` 置 1（今天写死为 0，`engine.rs:4677-4681`），主键再置 `indisprimary`。含 `NULL` 键的行照常入索引，只是不参与唯一性检查 |
| 检查 | 语句时完成，对每个唯一索引：键含 `NULL` 不检查；`lookup_all`（`crates/pg-am-btree/src/index.rs:893-945`）取全部命中的 TID，槽位已空或键不等的跳过。命中的 TID 可能是一条 HOT 链的链根，链根的 `xmax` 是 HOT 更新者而不是删除者，只看它会放过重复键：沿 `t_ctid` 把整条链走一遍（走法同 `follow_hot_chain`，`crates/pg-am-heap/src/heap_am.rs:1976`，不看快照），取最新的一个插入者未中止的版本，对它按事务状态分类，五种情形照技术选型 §9.3 第 3 条；链上全部版本的插入者都已中止时整条不算冲突。不能只看链尾，也不能遇到中止版本就跳过整条链。构件复用 `read_row_by_tid_physical` 与 `tuple_dead_at_horizon`（`engine.rs:6428-6438、6487-6513`），后者只能用在那一个版本上 |
| 查与插不可分割 | 每个唯一索引一把进程内、按索引分片的互斥锁，检查加插入在里面完成。锁只覆盖这两步，不持到事务结束，所以不产生新的等待面，死锁检测现有的两个等待面（行锁、表锁）不变 |
| 不等待 | 遇到另一个活动事务插入的同键项，立即报 23505，错误文本注明可重试 |
| HOT | HOT 更新不改动索引列，唯一键不变，不触发检查（沿用 `hot_eligible` 的判定，`engine.rs:5925-5928`） |
| 已有数据上加约束 | 就是建唯一索引。bulk build 时发现重复报 23505，DDL 失败；重复只在构建快照可见的版本之间判定 |
| 树不改 | 唯一性由引擎层的查与插完成，乐观写路径与 latch 协议不动 |

### 12c `CHECK`（约 1 天）

| 任务 | 交付物 |
|---|---|
| 语法与求值 | `CHECK (predicate)`，谓词是 Stage 8 的谓词语言，两侧都可以是列。在 `INSERT` 与 `UPDATE` 的新行上求值：为假报 23514，为未知通过 |
| 存储 | 新增系统表 `pg_constraint`（`conrelid`、`conname`、`contype`、`conkey`、`confrelid`、`confkey`、`confdeltype`、`confupdtype`、`consrc`），惰性创建，先例是 `pg_rust_attrdefaults`（`sequence.rs:53-56`、`engine.rs:1954-1976`）。`consrc` 保存谓词树的 JSON 文本，由 `pg-engine` 编解码，`pg-catalog` 不解释。Stage 2 的兜底普查要认得这张惰性创建的表。版本号 5 → 6 在这一步升：`pg_constraint` 是目录形状的变化，每一步合入都自带它的版本号（硬约束 3） |
| EAM 的形状 | 15 个 `CHECK` 里 13 个是 `col IN (字面量列表)`，2 个是用 `AND`、`OR`、`IS [NOT] NULL`、`=`、`<>`、`>` 组合的复合条件，都在谓词语言的范围内 |

### 12d 外键（约 3 天）

| 任务 | 交付物 |
|---|---|
| 语法与 DDL 检查 | `FOREIGN KEY (cols) REFERENCES parent (pcols) [ON DELETE action] [ON UPDATE action]`，动作取 `NO ACTION`、`RESTRICT`、`CASCADE`、`SET NULL`，默认 `NO ACTION`。被引用列上必须有唯一约束，否则 42830。类型必须可比较（同为整数、同为文本、同为时间），否则 42804。`NO ACTION` 与 `RESTRICT` 首版等价。引用列上的索引不强制、不自动建 |
| 子表一侧 | 子表 `INSERT`，或 `UPDATE` 改动了外键列：把引用列的值转换成被引用列的类型，在父表的唯一索引上按 `pcols` 点查。`BIGINT` 转 `INT` 时超出 32 位范围的值直接判为找不到。本事务的快照下找不到报 23503。父行由别的事务在本事务快照之后提交时同样报 23503：这与 PostgreSQL 的 READ COMMITTED 不同，是登记的偏差（技术选型 §9.5 第 3 条、§15）。找到则对父行可见的那个版本加 S 行锁，即 `heap_tuple_visible` 解析出来的 TID，父行被 HOT 更新过时它是链上可见的那个版本，通常是链尾而不是链根，做法与 `SELECT FOR UPDATE` 相同（`engine.rs:7784-7792`）；`lock_tuple_shared`（`crates/pg-am-heap/src/heap_am.rs:1820`），共享模式标记 `XMAX_IS_SHARE`（`tuple.rs:42-73`），持到事务结束 |
| 父表一侧 | 父表 `DELETE`，或 `UPDATE` 改动了被引用列。顺序固定为先锁、后查：先对父行加 X 行锁，等所有 S 锁持有者结束；再用新快照扫子表；找到引用行时 `NO ACTION` 与 `RESTRICT` 报 23503，`CASCADE` 在同一事务里经 `delete_inner` 删除引用行并递归，索引维护与倒排的 WAL 动作都走它，`SET NULL` 把引用行的外键列置 `NULL`。`SET NULL` 的外键列不可空时 DDL 报错 |
| 并发窗口 | `lock_tuple_shared` 与 `lock_tuple` 用同一套五步协议（`heap_am.rs:1768-1842`），行版本「已被一个此后提交的事务删除或更新」时返回 `TupleConcurrentlyUpdated`。把它映射成 23503，并用测试钉住这个窗口里报的确实是 23503 |
| `DROP` 的判据 | 「仍被外键引用的表」「约束隐含的索引」在这里接入 Stage 2 留下的调用点 |
| 错误 | `EngineError::ConstraintViolation` 与 `pg-wire` 的 `sqlstate_of` 映射落地 |

**验收**

```bash
cargo test -p pg-engine --test phase_e_constraints
cargo test -p pg-engine --test phase_e_ddl_txn    # ams_complete.sql 从这里起可以在一个事务里跑
cargo test -p pg-catalog
cargo test -p pg-wire
```

- 非空、默认值、`CHECK` 的正反例各覆盖 SQL 与类型化两条路径。显式写 `NULL`：非空且有默认值的列上报 23502，省略该列则取默认值。
- 唯一：两个线程并发插入同键，恰好一个成功（用屏障让两边同时进入查与插）；同一事务先删后插同键成功；同一事务插入两个相同的键，第二个报 23505；另一个事务未提交的同键写入，立即报 23505，错误可判定为可重试；延迟删除留下的旧项不误报；含 `NULL` 键的行不受约束；HOT 更新不触发检查。
- 外键：父行被并发删除并提交时，子表的插入失败且报 23503；`CASCADE` 的两级；`SET NULL`；没有外键索引时删除父行走扫子表且结果正确；自引用外键上的 `CASCADE` 递归到不再出现新的引用行为止。
- HOT 链上的唯一性：对一行做 HOT 更新（不改索引列）并提交，再插入一个同键的行，报 23505。
- HOT 链上已中止的尾版本：提交一次 HOT 更新，再做一次 HOT 更新并中止，然后插入同键的行，报 23505。测试先断言前提：链上那个已中止的版本还在页上，没被页压实或 GC 回收；被回收了它就退化成上一条，不再有判别力。
- 父表删除遇到已提交的 S 锁持有者：线程 A 插入子行并持 S 行锁；线程 B 删除父行，被挡住；A 提交；B 的引用检查看到刚提交的子行，报 23503。
- 父行在快照之后提交：线程 T `begin_txn()` 并保持；线程 U 插入父行并提交；T 插入引用它的子行，报 23503。这是登记的偏差，测试把它钉住，免得以后被当成 bug 改掉。
- 跨类型外键：`BIGINT` 子列引用 `INT` 父列，值在父列范围内时检查通过，超出 32 位范围时报 23503；文本引用整数时 DDL 报 42804。
- `ams_complete.sql` 的 33 个唯一约束、6 个外键、15 个 `CHECK`、125 个非空、6 个默认值全部建成，在一个事务里。
- 判别性六条，改回去必须失败：唯一性改按快照可见性分类（两个并发事务各插同键都成功）；唯一性判定改回只看链根的 `xmax`（HOT 更新之后插入同键被放过）；唯一性判定改回「对链尾分类，链上有中止版本则整条不算冲突」（上一条里同键被放过）；去掉分片互斥锁（屏障测试里出现双成功）；引用检查改回用事务开始时的快照（上一条里 B 没有报 23503）；`TupleConcurrentlyUpdated` 不映射成 23503。

---

## Stage 13：`ON CONFLICT`、`RETURNING` 与 E2 的全量（4–5 天）

依赖 Stage 12 与 Stage 5。改动面：`sql.rs`、`engine.rs` 的 `insert_inner` 与结果构造，`pg-wire/src/session.rs`。

| 任务 | 交付物 |
|---|---|
| `ON CONFLICT` | `INSERT … ON CONFLICT (cols) DO UPDATE SET …` 或 `DO NOTHING`，要求 `(cols)` 上有唯一约束，否则 42P10。先按普通插入走唯一性检查。发现冲突行时（按 Stage 12b 的走法取到：链上最新的一个插入者未中止的版本，不是链根，也不一定是链尾）：`DO NOTHING` 影响 0 行；`DO UPDATE` 对冲突行执行一次 `UPDATE`，新版本、索引维护、约束与外键检查照常。两种情形不进入这两个分支，按普通插入的冲突处理：冲突项属于另一个未提交的事务，立即报可重试的 23505；冲突行已提交但不在本事务的快照里，报 23505 |
| `EXCLUDED` | `SET` 的右值支持 `EXCLUDED.col`，即本次试图插入的值。EAM 的 upsert 把每个非键列都设成它 |
| `RETURNING` | `RETURNING cols` 或 `RETURNING *`：`INSERT`、`UPDATE` 返回受影响的新行，`DELETE` 返回删除前的行；结果形状是 `Rows`；表达式与 `SELECT` 列表同一套。wire 侧的命令标签与结果形状留到 Phase 6 核对 |
| `upsert_in` | 等价于 `INSERT … ON CONFLICT … RETURNING *`，返回受影响的那一行 |
| E2 的第 2、3 层 | 第 2 层：EAM 契约套件全量，14 个操作乘以 `ams_complete` 的能力位，含 DDL 快照测试。第 3 层：带过滤的近邻等价，目标 scope 的匹配项全部排在全局前 k 之外时仍返回正确的 k 个。两层都经 Stage 5 的作业运行 |
| EAM 侧的配合 | `ams_complete` 的能力位逐位核对。`IdentityNarrowed` 的销账需要 EAM 新增能力位并把完工方言的自增列改成 `BIGSERIAL`（技术选型 §10.4）。EAM 不改时，64 位身份仍是登记在案的降级，写进 Stage 14 的收口结论 |

**验收**

```bash
cargo test -p pg-engine --test phase_e_upsert_returning
cargo test -p pg-engine --test phase_e_eam_shapes
cargo test -p pg-wire
```

- `ams_complete.sql` 不经改写，在一个事务里整体执行成功（47 条）；中途让任一条失败，不留部分 schema。
- `ON CONFLICT DO UPDATE` 的 `EXCLUDED.col` 取的是本次试图插入的值；冲突项属于另一个未提交的事务时报可重试的 23505。
- 被 HOT 更新过的行上 `ON CONFLICT DO UPDATE` 更新的是最新的未中止版本，链根不动；链尾是一次已中止的 HOT 更新时，更新的是它前面那个已提交的版本。
- `upsert_in` 的两个分支都带回返回行：插入分支是新行，更新分支是更新后的行，与 SQL 的 `RETURNING *` 逐列相同。ROADMAP 的 E6 行要求 upsert 经 `RETURNING` 交回生成的身份值。
- `RETURNING` 返回的行与随后 `SELECT` 到的一致；`DELETE … RETURNING` 返回删除前的行。
- EAM 的 14 个操作各有一条原生路径的测试，EAM 设计里列出的降级实现（复合键只留首列、遍历计数、先查后写的 upsert、读改写的 increment、应用层算距离的带过滤近邻）在 AMS 上都不再需要。
- 判别性：把「冲突项属于另一个未提交的事务」改成进入 `DO UPDATE`，那条必须失败。

---

## Stage 14：收口（3–4 天）

| 任务 | 交付物 |
|---|---|
| 全量回归 | workspace 默认 feature 的 debug 与 release；`pg-engine` 带 `datafusion`；TP、ANN、全文、wire、TOAST、Graph 的回归全部保留 |
| 规模化读数 | 单独的 job 跑 `--ignored`：10 万行与 100 万行两档，逐项填技术选型 §11 的表 |
| 静态门禁 | `cargo check --workspace --all-features`、MSRV 实编译、逐 crate 的 clippy 与 rustdoc、fmt、`git diff --check`、loom |
| 对抗审查两轮 | 在各 Stage 已经各做过一轮的基础上，做整体的第一轮实现审查，修复，第二轮复核。重点：覆盖层与同名重建、清单与崩溃停点、两条索引项生命周期的不变量、构建快照、唯一性与外键的并发、backfill 的行重写 |
| 审查清单的固定项 | DML 路径上没有 B+Tree 的删除调用；行值比较的下推与沿 HOT 链的唯一性判定还在；没有字面量构造的快照；注册表重建不用 `Snapshot::everything()`；目录读取都带可见性判断；打开顺序没有被打乱；`SQLSTATE` 与错误类型的映射完整 |
| 初值定稿 | 待拍板的第 3 项：召回门槛、ef 上限、清单分块大小、点查 p50 与 DDL 事务耗时的容忍、`count(*)` 与 backfill 的门槛，按读数定稿，回写技术选型 §11 与 §15。p99 仅作参考，不再作为独立门槛 |
| 完成判据 | 技术选型 §2.3 的五条逐条核对；ROADMAP 覆盖表按 Stage 0 的映射逐行关闭 |
| 归档 | `docs/stage_spec.md` 增加 Phase E 各节（交付内容、关键约束、审查回流、验证数字）；`docs/phase-e-benchmarks.md`；本计划各 Stage 的实现记录；ROADMAP 的进度与覆盖表 |

**验收**

见文末「验收命令（全阶段收口）」。每个 Stage 结束时在本计划该 Stage 下补一段「Stage N 实现记录」，做法沿用 Phase 5b-1。

---

## 执行顺序与依赖

```text
主线   0 → 1 → 2 → 7a → 7b → 6 → 8 → 9 → 10 → 12 → 13 → 14
Stage 4   已完成（原计划排在 7a 之后；实际只依赖 2，自带 HNSW 专用的创建 XID 门槛）
Stage 7a  已完成（B+Tree 延迟删除、创建 XID 门槛与 GC 回收）
Stage 11  6 之后，可与 8–10 并行
Stage 3   已完成；MSRV 1.89 已拍板，不阻塞任何后续 Stage
Stage 5   2 之后建骨架；第 1 层要等 12 才可能真跑，第 2、3 层在 13
```

- Stage 2 依赖 1；7a 与 7b 不依赖任何其他 Stage，是两条正确性修复，也是 Stage 9 与 Stage 10 的前提，所以紧接 Stage 2。
- Stage 6 依赖 2：bulk build 的分块登记与构建快照来自 Stage 2。
- Stage 8 依赖 6 与 7a、7b：规划器要用多列索引、创建 XID 的门槛与 `OwnInvertedWrites`。
- Stage 9 依赖 6 与 8；Stage 10 依赖 8 与 9；Stage 12 依赖 6 与 8；Stage 13 依赖 12；Stage 11 依赖 2 与 6。
- Stage 1 把打开顺序的前半段提前实现了，理由见 Stage 1 的第一行。

---

## CI 注册清单

| # | 内容 | workflow 与 job | 运行条件 |
|---|---|---|---|
| 1 | 探针 `phase_e_probes` | 不注册：它应当失败 | 手动，Stage 0 与各 Stage 出口时 |
| 2 | `phase_e_catalog`、`phase_e_ddl_txn`、`phase_e_types_indexes`、`phase_e_index_lifecycle`、`phase_e_inverted_lifecycle`、`phase_e_sql_surface`、`phase_e_planner`、`phase_e_library_api`、`phase_e_filtered_knn`、`phase_e_hnsw_backfill`、`phase_e_alter`、`phase_e_constraints`、`phase_e_upsert_returning`、`phase_e_eam_shapes` | `pg-engine` 的既有 test matrix（默认 feature） | 每 push |
| 3 | `phase_e_dir_lock` 与改写后的 `data_dir_lock` 测试 | `pg-storage` 与 `pg-engine` 的 matrix | 每 push |
| 4 | 规模化读数：10 万与 100 万行、精确契约、backfill、两条延迟删除的混合负载 | 新 job `phase-e-scale`：release，`-- --ignored`，做法同 siftsmall 的召回门禁 | nightly 与手工触发，不占每次 push 的时间。数据生成器放在 `crates/pg-engine/tests/common`，固定随机种子，10 万与 100 万行两档 |
| 5 | `eam-contract` 作业 | 新 job | Stage 5 起，条件见 Stage 5 |
| 6 | MSRV | 既有 `msrv` 作业改钉 1.89.0 | 已拍板 |
| 7 | loom | 不变，不新增模型 | 每 push |
| 8 | PostgreSQL 对拍 | 不注册：本地 `--ignored`，结果以 golden 进仓 | 手动 |

CI 的两条守卫对新代码同样生效（`.github/workflows/ci.yml:114-123、124-150`）：`pg-storage` 里的锁一律经 `crate::sync` 别名；`Snapshot` 只经 `TxnManager` 构造。

---

## 验收命令（全阶段收口）

```bash
cargo test --workspace
cargo test --workspace --release
cargo test -p pg-engine --features datafusion
cargo test -p pg-engine --features datafusion --release
cargo test -p pg-am-btree --features loom --test btree_loom
cargo test -p pg-am-hnsw --features loom --release --test hnsw_loom
cargo test -p pg-engine --release --test phase_e_hnsw_backfill -- --ignored
cargo test -p pg-engine --release --test phase_e_index_lifecycle -- --ignored
cargo test -p pg-engine --release --test phase_e_filtered_knn -- --ignored
cargo test -p pg-engine --release --test phase_e_sql_surface -- --ignored   # 需 AMS_TEST_PG_URL
cargo check --workspace --all-features
for crate in pg-storage pg-txn pg-catalog pg-am-heap pg-am-btree pg-am-hnsw pg-am-inverted pg-am-graph pg-engine pg-wire; do
  cargo clippy -p "$crate" --all-targets --all-features -- -D warnings || exit 1
done
cargo fmt --all -- --check
for crate in pg-storage pg-txn pg-catalog pg-am-heap pg-am-btree pg-am-hnsw pg-am-inverted pg-am-graph pg-engine pg-wire; do
  RUSTDOCFLAGS="-D warnings" cargo doc -p "$crate" --all-features --no-deps || exit 1
done
git diff --check
CARGO_TARGET_DIR=target/msrv-phase-e cargo +1.89.0 check --workspace --all-features   # MSRV 未上调时改回 1.86.0
```

---

## 风险与开放问题（登记，不阻塞）

- **序列互斥锁与事务性 DDL**（Stage 2 新识别）：`drop_table` 把序列状态的锁从语句一直持到提交后的清理，事务化之后会挡住所有会话的 `SERIAL` 插入。裁决是语句里只读、提交动作里删状态；如果后面发现别的 DDL 也有类似的跨语句持锁，按同一条处理。
- **谓词树的回归面**（Stage 8）：`sql.rs` 从两个谓词字段换成表达式树，波及 Graph 遍历、DataFusion 适配层与 wire 的调用点。分三步提交，每一步全量回归。
- **PostgreSQL 对拍依赖本机环境**：CI 没有 PostgreSQL，也不为此新增依赖。对拍只在本地跑，结果以 golden 进仓；没有 PostgreSQL 的机器上这些测试保持 `#[ignore]`。
- **测试与 CI 的时长**：规模化读数单独一个 job；崩溃矩阵的停点逐个杀进程，耗时按停点数线性增长，必要时把 DDL 的崩溃矩阵挪到 `phase-e-scale`。
- **公共 API 的破坏性变更**：DDL 方法的首个参数改为 `Option<&TxnHandle>`。影响面只在仓库内，EAM 的 AMS 适配器还不存在；Stage 0 冻结形状之后再改签名要回写 Stage 0 的表。
- **EAM 侧的配合**（技术选型 §10.4）：A15 的验收改写、全文 OR 的写法、事务开始的写法、MSRV、64 位身份、三处对 PostgreSQL 的新偏离。其中 64 位身份要 EAM 新增能力位并把完工方言的自增列改成 `BIGSERIAL`，否则 Phase E 做完 `IdentityNarrowed` 仍在。
- **崩溃留下的页不回收**：允许的五个窗口里的页之后没有任何机制回收，泄漏随崩溃次数累加，最大的一次是 B+Tree 的最后一块（技术选型 §15 第 24 条）。
- **自愈闸门是灾难性的单点**：`committed_user_ddl_present` 的任何误判都会孤儿化全部用户表（技术选型 §15 第 4 条）。Stage 1 的两条判别测试必须先于实现存在。
- **目录的死元组只靠写路径的同步压实**：GC 今天碰不到目录关系（Stage 0 的核对）。`pg_rust_relpages` 的行在 DROP 后永不删除，多页化之后不再致命，但长期增长没有回收者；归 Phase 7a 的目录修复。
- **唯一性冲突不等待**：独立服务形态下，两个事务恰好同时写同一个键时后到的立即失败，调用方要重试（技术选型 §9.3 第 5 条）。
- **外键的子表检查用事务快照**：父行由别的事务在本事务快照之后提交时，子表的插入报 23503，与 PostgreSQL 的 READ COMMITTED 不同（技术选型 §9.5 第 3 条、§15 第 25 条）。多会话形态下父行与子行要在同一个事务里写。
- **延迟删除的负载代价**：删除密集的负载下，B+Tree 在两轮 GC 之间保留死项，页数与扫描长度上升；p50 的初值是改动前的 1.2 倍，p99 仅作参考，读数不可接受时调 GC 的批量，不退回即时删除。
- **倒排写视图的容量背压**：未封段变更与延迟删除共享 1024 项预算；无延迟删除时重放中直接封段，不向查询暴露瞬态写压。长快照叠加高 churn 会让 refresh 返回 `Unsupported`，调用方必须结束旧快照并重试；这是防止无界内存增长的显式降级，不是磁盘溢出方案。后台消费、按字节限流与磁盘溢出留作后续设计。
- **待拍板的三件事**：`coding_agent` 的访问、初值、BM25 的分数口径。各自的处置见「开工前要拍板的事」；MSRV 已拍板为 1.89。
- **分块登记的 `fsync`**：B+Tree 每 256 页一次，EAM 的表都是空表，总量与今天逐条 auto-commit 的提交刷盘同阶；大表上建索引时多出的刷盘次数在读数里登记。

---

## 修订记录

| 版本 | 日期 | 内容 |
|---|---|---|
| v1.0 | 2026-12-16 | 初稿：按技术选型 v1.4 拆出 Stage 0–14（7 分 7a 与 7b），每个 Stage 带改动面、任务、验收命令与判别测试。硬约束 19 条。Stage 0 冻结公共接口的形状（对着 EAM 的 `contract.rs` 抄）、ROADMAP 覆盖表的映射、EAM 夹具与探针，并把技术选型留给计划的三处核对做完：GC 碰不到目录关系；普通表上即时删除 B+Tree 项的只有两处；`BYTEA` 可以作目录列类型但要改一条既有断言。与技术选型 §13 的两处不同：打开顺序的前半段提前到 Stage 1；Stage 2、8、12 各自再分步提交。新识别的设计点一处：序列互斥锁不得跨语句。技术选型留给计划定的三条门槛在这里给了初值：backfill 的时长与体积、`count(*)`。PostgreSQL 对拍的做法定为本地 `psql` 加 golden 回放，不新增依赖。 |
| v1.1 | 2026-12-16 | 对 v1.0 的一轮审查的修复（3 个 P1、6 个 P2、7 个 P3），七处根子在技术选型，随技术选型 v1.6 一并修正。**P1**：(1) 行值比较增加下推规则与排他下界的处理，此前键分页的游标只能作残余，与「延迟不随页深增长」的验收冲突（Stage 8b）。(2) 唯一性检查沿 HOT 链取链尾再分类，只看链根会放过 HOT 更新之后的重复键；`ON CONFLICT` 的冲突行与外键的 S 行锁都落在链尾的可见版本上（Stage 12b、12d、13）。(3) 两阶段页清单的存活判据只查表注册表，`DROP INDEX` 未提交时崩溃会释放活索引的页（Stage 2c）。**P2**：`exec_txn` 的拒绝收窄为只拒绝 `CREATE GRAPH`；目录按快照读取时 bootstrap 行恒可见（Stage 1）；Stage 3 的迁移范围补上另外五个 crate 的约 100 处，释放锁的入口放在 `pg-storage`，工期改为 3–4 天；外键子表一侧在父行晚于快照提交时报 23503，登记为偏差并加测试钉住；每个 Stage 一轮对抗审查写进出口；技术选型 §11 的三行读数指派到 Stage 7b、8、10。**P3**：`BIGSERIAL` 的措辞；硬约束 5 的出处；Stage 8 的判别测试写成具体语句；`eam-contract` 的启用方式改为仓库变量；目录压实的水位与链头；规模化读数改为 nightly 加手工触发；构建快照的测试写进 Stage 2 的验收。 |
| v1.2 | 2026-12-16 | 对 v1.1 的一轮审查的修复（5 个 P1 加一组测试矩阵），五条都成立，根子都在技术选型，随技术选型 v1.7 一并修正。**P1**：(1) `BOOTSTRAP_XID` 与第一个真实事务的 XID 相同，v1.1 的「`t_xmin` 等于它就当作已提交」会把中止的 DDL 判成已提交；只信任提示位不够，死元组扫描只查 CLOG。改为保留 XID 1（新库从 2 起，每次打开把 XID 1 标成已提交），读取规则不再特判，新增硬约束 20 与 Stage 1 的一行。(2) 唯一性判定改为取链上最新的一个插入者未中止的版本，v1.1 的「对链尾分类，链上有中止版本则整条不算冲突」会放过重复键（Stage 12b、13）。(3) 范围扫描补齐闭上界，`lookup_all` 是整键相等，多列键上界只覆盖前缀时会丢行（Stage 8b）。(4) `upsert_in` 返回 `RETURNING` 的那一行（Stage 0、13）。(5) 目录版本 5 → 6 移到引入 `pg_constraint` 的 12c。**测试矩阵**：第一个真实事务的提交与回滚、HOT 链上已中止的尾版本、上界之前、恰等于与超过上界的键。 |
| v1.3 | 2026-12-16 | Stage 0 复核修订：DDL 的六个入口（新增 `create_sequence`）在 `Some(&txn)` 时显式返回 `Unsupported("Phase E Stage 2")`；`not_null` 归 12a、常量 `DEFAULT` 归 6；`Predicate` 改名 `FilterPredicate` 并移除 `RangeQuery.table`；全量 schema 的成功路径先 shutdown/drop 再重开；夹具按分号统计语句数并校验 SHA-256；补齐 A1/A7/类型/SQL/时间/全文探针与非忽略守卫。 |
| v1.4 | 2026-12-17 | Stage 1 实现与自审：目录沿页链按真实快照读取，写路径同步压实并由 heap AM 追加页；保留 bootstrap XID 1，新库事务从 2 起，superblock 升到 v3。`ams_current.sql` 的 78 条自动提交验收迁入 `phase_e_catalog`，原探针移除。回归修复两项：多页化删除容量预检时保留 HNSW 目录行的分配前大小校验；OID 启动校正改为读取物理行，避免中止 DDL 的 OID 在重开后复用。补齐首个真实事务中止后压实、首个中止建表不可见且 OID 不复用的判别测试。1 万表、10 万列的 release 手工读数：建表 308.113s、重开 1.554s、目录 live-row 内存估算 6.669 MiB（不含 BTreeMap 与分配器开销）；全量 `pg-engine --all-features` 回归 56 组通过，Clippy、rustdoc、fmt 与 Rust 1.86 MSRV 通过。 |
| v1.5 | 2026-12-17 | Stage 1 对抗审查返工：自愈闸门在页链损坏时保留可读前缀中的用户 DDL 证据，非 pristine 数据库拒绝重写，避免序列被静默删除；目录回收前用 checkpoint 持久化 `next_oid`，关闭压实后崩溃复用 OID 的窗口。`Catalog::open` 拆成 `read_rows` 与 `validate_rows`，`pg_rust_relpages` 改用同一打开快照；首页无死行时不再对每次插入扫描整条目录链。修正 superblock v3 单元测试并补有效 CRC 的 v1/v2 拒绝用例；新增序列页链成环、压实后崩溃 OID、以及 78 条 schema 无 checkpoint 崩溃回归。规模复测：1 万表、10 万列建表 153.958s（前次 308.113s，机器负载不同，只作同机对照）、重开 1.827s、目录 live-row 内存估算 6.669 MiB（口径不变）。CLOG checkpoint 测试同步首真实事务 XID 2 与对应字节偏移；workspace 各 crate 及 `pg-engine --all-features` 回归均通过。 |
| v1.6 | 2026-12-17 | Stage 1 第二轮对抗审查返工：目录行不可解码不再被静默跳过，而是显式失败并进入自愈闸门；`build_registry` 在分配前校验 `relnatts` 非负且与实际属性行数一致，关闭用户表被静默截断与 `capacity overflow` 两条路径。新增三个回归：第二个用户属性损坏必须拒绝打开、负数 `relnatts` 返回受控 `Corrupted`、属性数不匹配返回受控 `Corrupted`。 |
| v1.7 | 2026-12-17 | Stage 1 第三轮复核补充：明确通用目录压实必须由关系 `AccessExclusive` 或等价机制串行化，`scan_dead_tuples` 只是提示清单，放宽 `ddl_lock` 前必须重新证明（Stage 2a 锁核对项）。统一 `BOOTSTRAP_TXN_ID` 与 `FIRST_NON_BOOTSTRAP_TXN_ID` 并加常量断言；`CatalogFull` 错误文本改为目录行过大；更新 `relation_name_exists` 的 bootstrap 可见性注释。测试改用“首用户事务”表述，既有内部目录失败钩子标注为 XID 1 判别测试，手工 committed 行显式写 CLOG；计划同步为先解码再判可见、死元组检查限定链头页。 |
| v1.8 | 2026-12-18 | 修正 XID 1 验收表述：被测事务统一称为初始化之后的首个用户事务，不再假定它一定是 XID 2；普通压实回归不再声称具有 XID 1 判别力。明确真正的判别测试是 `phase4a_sequence.rs` 的 `internal_catalog_write_failure_retries_on_next_open`，种子改回 1 只会在打开时因快照上界失败，不能替代该判别测试（Stage 1 验收、Stage 2a 首事务验收）。 |

| v1.9 | 2026-12-18 | Stage 2 实现与自审：事务级 DDL 覆盖层按 OID 保存同名多代对象，支持 CREATE/DROP TABLE、CREATE/DROP INDEX、CREATE SEQUENCE、HNSW 与倒排索引；命令计数器在 SQL 与库入口统一推进，锁后构建快照包含后来提交及本事务写入。新增按 XID 的 DDL manifest、B+Tree 分块登记、提交/回滚/崩溃恢复与损坏清单的两道兜底普查；DROP 页清单按 OID 合并，避免根页子集覆盖完整清单。SQL 补齐 DROP [IF EXISTS] 与 CREATE INDEX IF NOT EXISTS。`ams_current.sql` 的 78 条单事务提交、失败整体回滚及页数恢复通过；最终复测 auto-commit 3.648s、单事务 2.567s（0.70×，满足 1.2× 初值）。Stage 2 定向回归及最终 workspace 全量回归通过，Clippy、rustdoc、fmt 与 Rust 1.86 MSRV 通过。 |

| v1.10 | 2026-12-18 | Stage 2 对抗审查返工：倒排索引查重统一走 `index_exists_for`，修复已提交索引在同事务 DROP 后无法重建及不同名重复索引被接受的问题。DDL manifest 恢复遇到非 XID 文件名（包括原子写留下的 `.pg_rust_tmp`）时强制运行兜底普查，关闭崩溃在 rename 前的页泄漏窗口。新增倒排索引同名重建、同列重复索引拒绝与原子临时清单回收三条回归；最终复测通过。 |

| v1.11 | 2026-12-18 | Stage 2 第二轮对抗审查返工：非 XID 的 DDL 临时清单在兜底普查成功后删除，避免每次重开都重复全库扫描；连续重开回归确认页数恢复且临时文件不残留。 |

| v1.12 | 2026-12-20 | Stage 2 深入对抗审查返工：回滚目录压实只在有 DDL 写入时执行并移到表锁释放之后，关闭回滚死锁且避免纯 DML 每次中止都全链压实。`generation_matches` 只接受当前代际，禁止按空闲链表放行旧链，新增活页复用回归。B+Tree 改为逐页上报分配，补齐 14 个真实停点的崩溃矩阵。自动建索引的注册表与 HNSW handle 改为提交成功后发布。manifest 改为主文件加独立分块文件，避免平方级重写并绕开 64 MiB 上限。补充 HNSW 实际 4 页窗口、phase4a_sequence 验收命令与 XID 1 判别措辞。 |

| v1.13 | 2026-12-21 | Stage 2 补丁复核返工：DROP 在目录标记写完后失败时，以新的命令计数恢复表、索引及 SERIAL 元数据，并撤销 manifest 的 `dropped` 标记，事务随后提交也不能释放活页；SERIAL 恢复保留已预留高位。`DROP TABLE` 同事务创建的索引随表回收。命名单列 B+Tree 在 auto-commit、显式事务与重开后统一可用。HNSW 目录页与元数据页探针移到真实分配点，逐停点断言 1/2/4 页泄漏上限及执行确实中断。回滚压实合并为一次 checkpoint，新增锁释放先于压实、并发 DROP 不死锁及 checkpoint 次数回归。`phase_e_ddl_txn` 增至 46 条。 |

| v1.14 | 2026-12-21 | Stage 2 补偿复核返工：通用 DDL 失败路径不再推进命令计数，消除嵌套 SERIAL 写入时的 `RefCell` panic；仅 DROP 补偿在自己的入口推进。序列高水位读取前进一个命令，支持补偿后同事务多行 SERIAL 插入。auto-commit 依赖中止恢复可见性，不再执行无效补偿；显式 DROP 按实际标记与 SERIAL 进度恢复，部分处理也可恢复，补偿失败强制事务中止。未提交 HNSW 的 sidecar map 直接按元页打开并暂存增长后的页，400 向量后删表不再泄漏两页。补 TOAST、倒排、动态页号及异常路径回归，`phase_e_ddl_txn` 增至 53 条。 |

| v1.15 | 2026-12-22 | Stage 2 变异测试返工：新增事务内 B+Tree 与已提交 HNSW 的 manifest 撤销判别，覆盖 600 键、页复用与重开；SERIAL 部分恢复增加重开再插入，确保进度计数可判别。正文补齐 DROP 失败补偿、序列超前读、HNSW map 直开与 PostgreSQL 事务语义偏离；探针清单补两个 SERIAL 停点并注明单槽限制。目录回收改用 `persist_next_oid` 只写 superblock 双副本，避免全量 checkpoint 刷脏页。`phase_e_ddl_txn` 增至 55 条。 |
| v1.16 | 2026-12-22 | Stage 2 复核返工：库接口下写语句失败后拒绝提交——DROP 以外的 DDL 在语句级入口 `run_ddl_statement` 标记，DML 在 `exec_parsed` 标记，DROP 走补偿路径不标记；写入之前失败的语句不影响事务。测试钩子改名 `set_after_abort_oid_persist_hook_for_test` 并移到 OID 落盘之后，新增压实计数 `catalog_compaction_count_for_test`；superblock 的 `write_metadata` 先写非活动副本并补单测。新增 6 条用例，`phase_e_ddl_txn` 增至 61 条。 |
| v1.17 | 2026-12-22 | Stage 3 实现与自审：数据目录锁改为 Rust 1.89 的 `File::try_lock()`，锁文件永不删除且 pid 仅作诊断；同进程重复打开活着的引擎返回明确错误。`pg-storage` 在 test/test-harness 下提供只释放锁的崩溃模拟入口，`StorageEngine` 与 `Engine` 转发，六个 crate 的 `mem::forget` 崩溃测试全部迁移。新增 `phase_e_dir_lock` 的同进程、正常关闭与 SIGTERM/SIGKILL 矩阵；既有锁测试改为验证真实互斥。根 MSRV、CI 与 README 升至 1.89；定向崩溃回归、fmt、Clippy、rustdoc 和 MSRV check 通过。正常 shutdown 后重开的用例显式 drop 旧引擎，不放宽锁语义；`mem::forget` 的别名写法也全部覆盖。最终 pg-engine `--all-features` 与 workspace 全量回归通过。 |
| v1.18 | 2026-12-22 | Stage 3 对抗审查返工：新增非忽略的 SIGTERM/SIGKILL 真实子进程冒烟，父进程不删除任何文件直接重开，CI 不再只覆盖手工矩阵。既有崩溃测试中的手工删锁与旧语义注释全部移除。测试入口明确为“释放内核锁但保留句柄”，非测试构建为空实现并在 rustdoc 隐藏；`StorageEngine::open` 的 `create_new` 旧文档同步更正。 |
| v1.19 | 2026-12-23 | Stage 3 P3 复核返工：`Engine::open` 与 `StorageEngine::open` 明确同进程和跨进程重复打开都被拒绝、shutdown 不等于释放锁；锁模块补齐平台语义、NFS 不支持与 pid 可能过期。崩溃冒烟在 kill 前先断言第二进程打不开，场景 2 的事务句柄保持到信号送达。清理残余旧注释，并将技术选型 §5.3 的旧实现改为明确过去时。 |
| v1.20 | 2026-12-23 | Stage 4 实现与自审：非空表 HNSW backfill 在 `AccessExclusive` 下按构建快照扫描，逐行插入节点、从全新链尾页重写、写 sidecar map 并维护其他索引；NULL 行不重写。`IndexEntry.created_xid` 直接取自目录行，SQL 与直接 ANN API 在创建前快照下均走精确扫描。新增 `update_nonlocal` 与 fresh-tail 准备，保证旧页可回收。规模实测：37.552s（0.899× create-first）、WAL 83,942,400 B、GC 前后堆页 2320→2321、旧向量页释放 1428/1429，全部满足门槛。 |
| v1.21 | 2026-12-23 | Stage 4 对抗审查返工：失败 backfill 增加空尾页清理，连续三次失败后页数不再增长且 vacuum 后精确复原。直接 ANN API 在打开索引前判断创建 XID，旧快照只用只读参数查询就走精确扫描。规模验收改为完整 `Engine::vacuum`，补 50 次更新、50 次删除、100 次插入后的 8 组 recall@10（全部 >=0.95 且与 create-first 相同）。最新实测：39.359s（0.861×）、WAL 83,942,400 B、完整 vacuum 回收 10,100 个死元组、堆页 2320→2329。 |
| v1.22 | 2026-12-23 | Stage 4 对抗审查返工：创建索引的事务自己的快照拷贝原先被 `created_xid == current_xid` 直接放进新索引，而 `CREATE INDEX` 之后、下一条语句之前拷贝的快照只看得到旧版本，`hnsw_search_visible` 返回空。`IndexEntry` 新增内存字段 `created_cid`，同事务快照只在命令计数超过它时用索引，否则走精确扫描；SQL 路径不受影响。回填改为只物化 TID（新增 `HeapAM::scan_tids`，可见性与 HOT 链的走法同 `scan`），全新尾页推迟到第一行向量再开，内存不再随整表的列值增长。`backfill_maintains_other_btree_indexes_before_and_after_gc` 与 `snapshot_before_backfill_cannot_use_the_new_index` 补结果断言——此前「回填不维护其余 B+Tree」的变异能让全部测试通过；新增同事务快照、外置向量（1024 维）、行选取与全表扫描一致三条测试，回填测试文件共 12 条，15 个变异全部被抓住。文档同步：Stage 4 不再写依赖 7a；旧版本的索引项如实写成即时删除，回填循环是第三处调用点，归 7a 处理；体积门槛注明只适用于 NULL 行不与向量行混排的布局，混排读数（堆页 ×1.572）登记进 benchmarks。 |
| v1.23 | 2026-12-24 | Stage 5 实现与自审：新增 `.github/eam-ref`（钉住 `aa1b2ae`）与 `scripts/eam_contract.sh`，`eam-contract` 作业使用并排 checkout、私有仓库只读令牌和 pgvector 服务；未配置 `EAM_CONTRACT_ENABLED=true` 或 `CODING_AGENT_READ_TOKEN` 时明确跳过。`EAM_TEST_SKIP_PG=1` 可在无 PostgreSQL 环境运行，CI 则用 pgvector 服务跑全量。EAM 侧同步内核锁与 backfill 语义：错误映射覆盖同进程拒开，测试改为真实持锁子进程和崩溃后直接重开，非空表建索引与全量 schema backfill 均通过。 |
| v1.24 | 2026-12-24 | Stage 5 对抗审查返工：`.github/eam-ref` 推进到 `f1d1041`，EAM 的两个提交只改 `error.rs`、`write.rs`、`ams_open.rs`、`ams_contract.rs` 四个文件，包含内核锁、backfill 兼容及锁测试就绪竞态修复。运行器的列举与正式执行均改为 release；`EAM_TEST_SKIP_PG=1` 只按完整名称过滤四个 PG 生命周期用例和一个长属性测试，不再使用宽泛子串。CI gate 通过输出与后续六个步骤的条件，确保未启用或缺令牌时真正跳过 checkout 与测试。对 `f1d1041` 的干净 `git archive` 运行 release 契约：29 个 suite，609 过、0 失败、5 个按名过滤、6 个既有 ignored，含构建耗时 29 分 48 秒。GitHub 实际验收当时未完成：EAM 提交随后已推送；只读令牌与 `EAM_CONTRACT_ENABLED=true` 尚需配置并由独立 PR 启用。 |
| v1.25 | 2026-12-24 | Stage 5 对抗审查返工：门控改为作业级 `if`，未启用显示 skipped 且不起服务容器；启用后缺令牌明确失败，零测试打印 `::notice::`。令牌移出作业级 env，私有 checkout 关闭凭据持久化；补 `--locked`、`--no-fail-fast`、镜像 digest、健康检查、120 分钟超时、只读权限与 action SHA。空数组展开兼容 bash 3.2，零测试注解和两种模式的 mock 运行通过。EAM 两条 backfill 用例新增近邻命中及「不得退回精确扫描」断言，并作为 `c3d9d09` 提交且按选择不推送；`rows.into_iter().take(0)` 故障注入实测 0 过 2 失败，恢复后 2 过。CI stable 1.100.1 的 `chunks_exact_to_as_chunks` 共修 8 处（初审列 5 处，全矩阵又发现 3 处），10 个 crate 的 Clippy 全过，MSRV 1.89 check 通过；pg-am-heap 127、pg-am-hnsw 261、pg-wire 95 与 CLOG 迁移 2 条回归通过。对 `c3d9d09` 的干净 `git archive` 运行 release 契约：29 个 suite，609 过、0 失败、5 个按名过滤、6 个既有 ignored，含构建耗时 13 分 40 秒。更正 checkout 路径、Stage 标题与 `main` 尚未转绿的事实；GitHub 真实验收仍待凭据、独立启用 PR 与绿色基线。 |
| v1.26 | 2026-12-25 | Stage 5 对抗审查返工：零测试与选面改用 `cargo metadata`，只执行 6 个 `ams_*` target 加 `equivalence`、`scale`、`ddl_snapshots`，PG-only target 不再进入 AMS 合并门；`ams_*` 实际测试数单独计数，防止其它 target 掩盖空契约。脚本默认校验 EAM HEAD/pin 与洁净度，`EAM_CONTRACT_ALLOW_DRIFT=1` 仅限开发态；CI 增加远端 ref 可达检查。`EAM_TEST_SKIP_PG` 退役，PG 属性测试与本作业无关。补 DSN 对齐、SHA 钉扎理由和 `--locked` 的依赖耦合说明。mock 覆盖 target 选面、零 target、零 `ams_*` 测试与脏工作树拒绝。对 `c3d9d09` 的干净归档，在不设跳过开关、`EAM_TEST_REQUIRE_PG=1` 和外部 PostgreSQL 17 DSN 下验收：9 个 suite，发现 130 条，127 过、0 失败、3 个既有 ignored、0 过滤，含构建耗时 7 分 52 秒。 |
| v1.27 | 2026-12-25 | Stage 7a 实现与自审：普通 UPDATE、DELETE 及 HNSW 回填不再即时删除 B+Tree 旧项；`IndexUndoOp::Deleted`、回滚重插和恢复期 loser-index 补偿全部移除。GC 在快照水位后物理删除，批量 `detoast_many_physical` 覆盖外部 TOAST。读路径去掉 `snapshot_allows_btree` 与扫描后回退，B+Tree 与 HNSW 共用创建 XID/CID 门槛，写维护不受门槛影响。新增 `phase_e_index_lifecycle` 5 条回归，即时删除变异被抓住。默认 pg-engine 615、all-features 637、B+Tree 默认 141、loom 2 全过；Clippy、fmt、workspace check、rustdoc、MSRV 1.89 与既有 Criterion 通过。100k/1M 删除密集 10 分钟读数：p99 分别为基线 1.083×、0.545×，GC 后页数均不增长；首次 100k 小样本 p99 超标的方法学问题也如实归档。 |
| v1.28 | 2026-12-25 | Stage 7a 对抗审查返工：p99 改为对 `d205fc0` 的同一负载 after-GC 读数，不再拿同构建负载前基线冒充改动前。post-GC 测量改用带页合并的 `gc_once()`，增加 entries/pages 密度不低于基线 0.9 的断言，不再只检查页数不增长。跨版本结果：100k 为 0.400×、1M 为 0.816×，页密度均约 1.000，全部满足门槛。无 HNSW 表的 DELETE 不再做无用的页读取与 HOT 链走查。ROADMAP 的版本指针同步到 coding plan v1.28、技术选型 v1.30；最终 all-features 637、fmt、Clippy、workspace check、rustdoc、MSRV 均通过。 |
| v1.29 | 2026-12-28 | Stage 7a 复核返工：跨版本测量改为可复现的 `scripts/phase_e_7a_benchmark.sh`，自动归档 d205fc0、复制测试文件、解析 after-GC p99 与密度并运行当前树；支持中断续跑。p99 和密度分别由 `PHASE_E7A_BASELINE_P99_MS`、`PHASE_E7A_BASELINE_DENSITY` 注入，测量模式必须显式声明，默认不再静默放行。三次独立运行取中位数，100k 为 1.114×、1M 为 0.489×，密度均约 1.000，均满足 1.2× 与 0.9 门槛。0.9 密度初值已登记到开工前拍板清单；运行间方差与「0.400× 不是快 2.5 倍证据」的说明已写入 benchmarks。最终生命周期回归、all-features 637、fmt、Clippy、workspace check、rustdoc、MSRV 均通过。 |
| v1.30 | 2026-12-29 | Stage 7a 复核返工：p99 仅作参考，主门槛改为更稳定的 p50，并新增 `PHASE_E7A_BASELINE_P50_MS`；p99 噪声预算不再被误当作真实回归判据。100k/1M 的 p50 分别为 0.863×、0.821×，均通过 1.2× 主门槛；p99 参考分别为 0.881×、1.000×，密度均约 1.000。密度失败消息改打印真正的 baseline_density，告警数字改为当前表。脚本固定基线工作区、复用 release 构建并正确读取历史日志，干净 clone 也可运行。最终生命周期回归、all-features 637、fmt、Clippy、workspace check、rustdoc、MSRV 均通过。 |
| v1.31 | 2026-12-29 | Stage 7a 复核返工：统一剩余 p99 表述为 p50 主门槛：待拍板初值、Stage 14 定稿清单、风险登记、benchmarks 命令与门槛定义句全部对齐；p99 明确只作诊断参考。告警数字更新为当前表的 106,600/580 与 0.881×/1.000×。同时清理修订记录中误重复的 v1.27/v1.29 行，恢复版本顺序。最终生命周期回归、all-features 637、fmt、Clippy、workspace check、rustdoc、MSRV 均通过。 |
| v1.32 | 2026-12-29 | Stage 7a 复核返工：技术选型 §11 读数表与 §15 第 3 条也改为 p50 主门槛，消除设计文档与 coding plan 的权威口径冲突；ROADMAP 的 Initial acceptance thresholds 同步改为 p50，p99 仅作参考。最终生命周期回归、all-features 637、fmt、Clippy、workspace check、rustdoc、MSRV 均通过。 |
| v1.33 | 2026-12-29 | Stage 6 实现与自审：新增 `time_literal.rs`，支持带/不带时区、微秒小数与非法输入拒绝；`BOOLEAN`、`FLOAT4`、`BIGSERIAL`、浮点整数比较和 wire/DataFusion 类型映射全部接通。默认值目录改为 `(rel_oid, attnum, default_kind, payload)`，常量按列类型编码并在重开后物化，`pg_attribute` 增加 `attmissingval`，superblock 升到 4。多列命名 B+Tree 支持 `CREATE [UNIQUE] INDEX`、`pg_index.indkey`、完整注册表恢复、统一 DML/GC 键重建及首列前缀扫描；单列 NULL 规则不变，多列保留 NULL 段。新增 `phase_e_types_indexes` 10 条（all-features 11 条）与 `multi_key` 随机对拍，EAM 的 5 个多列索引均建成并查询；唯一性检查仍由 Stage 12a 实现。默认/all-features 全量 627/650 通过，B+Tree 全量 147、loom 两个模型按 `LOOM_MAX_PREEMPTIONS=3` 通过，fmt、Clippy、workspace check、rustdoc 与 MSRV 1.89 通过。 |
| v1.34 | 2026-12-29 | Stage 6 对抗审查返工：未命名多列索引用完整键列序列生成名称，修复同首列组合的 `IndexExists`；FLOAT4 字面量统一做上溢/下溢检查并覆盖 INSERT、WHERE、DEFAULT。TIMESTAMPTZ 严格要求两位时、分、秒及时区字段，堆 BOOLEAN 只接受 0/1。`DEFAULT nextval(...)` 明确不在本阶段范围，序列默认值仅指 SERIAL/BIGSERIAL。新增同前缀索引、FLOAT4 范围、时间宽度与 BOOLEAN 非法字节回归，phase_e_types_indexes 默认/all-features 12/13 通过。最终默认/all-features 全量 629/652 通过，B+Tree 147、loom 2、fmt、Clippy、workspace check、rustdoc 与 MSRV 1.89 均通过。 |
| v1.35 | 2026-12-29 | Stage 6 复核返工：`COLLATE` 验收移回 Stage 8，验收命令补 `cargo test -p pg-engine --all-features --test phase_e_types_indexes`。UNIQUE 在 12b 之前落盘 `indisunique=0`，目录不再声称未执行的唯一性；`IndexEntry.unique` 同步为 false，恢复路径仍保留未来读回能力。四条探针以原名恢复为正式非 ignore 测试，专项默认/all-features 16/17。倒排未命名索引的 OID 派生名登记为既有约定，不在 Stage 6 改动。最终默认/all-features 全量 633/656 通过，fmt、Clippy、workspace check、rustdoc 与 MSRV 1.89 均通过。 |
| v1.36 | 2026-12-29 | Stage 7b 实现与自审：倒排删除以 XID/LSN 清单延迟到快照水位后应用，refresh 重放前后各应用一次并避免锁重入。封段、合并与覆盖推进在清单非空时停止；重放恢复旧版本使用物理 detoast，缺失 TOAST 块不阻塞后续记录。`inverted_snapshot_allows` 去掉旧快照/其他在途事务限制，仅保留本事务写入的 `OwnInvertedWrites`，执行器不再因 XID 变化二次回退。新增 `phase_e_inverted_lifecycle` 7 条及两条原名探针迁移，倒排 73 条与邻近回归通过。最终 release 默认/all-features 全量 640/663 通过，B+Tree 147、loom 2、fmt、Clippy、workspace check、rustdoc 与 MSRV 1.89 均通过；10 万/100 万行延迟读数已归档到 `docs/phase-e-benchmarks.md`。 |
| v1.37 | 2026-12-30 | Stage 7b 对抗审查返工：物理 detoast 只把明确的“无可见 TOAST 块”视为已回收，其他错误继续上抛，新增损坏指针判别用例。top-k 测试改为索引路径与无索引精确扫描逐行比较 ID 和 BM25 数值，补上分数断言缺口。重复 refresh 的槽位复用回归确认新租户不会被旧删除清理。最终默认/all-features 全量 641/664 通过，fmt、Clippy、workspace check、rustdoc 与 MSRV 1.89 均通过。 |
| v1.38 | 2026-12-30 | Stage 7b 深度审查返工：未封段文档变更与延迟删除改为共享 1024 项总预算，应用删除只在 tombstone 与清单间移动，避免分别限额仍无界增长。超限返回 `Unsupported`；refresh 先应用过水位删除，写视图达到上限且清单为空时先封段再重放，恢复路径有用例钉住。新增共享预算、纯写视图恢复及空文档/重复文档/并列 BM25 三项回归，并登记长快照高 churn 的背压风险。生命周期 10 条、倒排 73 条、默认/all-features 全量 644/667 通过，fmt、Clippy、workspace check、rustdoc 与 MSRV 1.89 均通过。 |
| v1.39 | 2026-12-30 | Stage 7b 复核返工：第三条验收命令改为 `cargo test -p pg-engine --release --test phase3_tier2 -- --ignored`，不再以两条 ignore 冒充验收；旧快照测试新增 `gc_once` 前后清单数量不变，持久覆盖任务行与验收统一为“清单非空时完全停止”。release 实测发现纯写视图容量错误会使正常查询失败，改为无延迟删除时在重放中直接封段并继续；拆出不重取清单锁的封段 helper，避免重入死锁。两条 Tier 2 负载均通过，p95 为 686.562/436.688ms。最终默认/all-features 644/667 项均通过；sequence 子进程就绪超时一例单独复跑 23/23，未改超时。fmt、Clippy、workspace check、rustdoc 与 MSRV 1.89 均通过。 |
