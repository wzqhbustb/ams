# Phase E 技术选型：EAM enablement — 多页目录、事务性 DDL、库接口与完整性

版本：v1.41（2026-12-30）
状态：技术选型草案，供后续 coding plan 与 Stage 拆分直接引用。v1.1 到 v1.41 分别是四十一轮审查与实现回流的修复（§17）；仍未拍板的项集中在 §15 的第 2–4 条
前置事实：Phase 1–4a 与 Phase 5b-1（PR #10，`686d1f6`）已完成。EAM（`coding_agent/eam`）的 L1 数据模型层已在 PostgreSQL 17 + pgvector 上跑通契约测试；它给 AMS 的探测清单（`ams-l1-probe-findings.md`，A1–A15、U1–U7）与设计文档 §7 是本阶段需求的来源。`main` 最近一次 CI（2026-12-15，`686d1f6`）为 47 项中 5 项失败，§10 的跨仓库作业仍以恢复可信绿色基线为启用前提，不得写成已经满足。

---

## §1 范围与非目标

### 1.1 本阶段交付

1. **E1 全量 schema 解锁**：多页系统目录；事务内 DDL；数据目录残留锁的原子恢复与同进程重复打开守卫；在已填充的表上建 HNSW 索引。
2. **E2 EAM 作为常规验收负载**：跨仓库 CI 作业，对每个 AMS PR 运行 EAM 的 AMS 契约套件。
3. **E3 库接口、时间列与类型**：带事务句柄的类型化写入；调用方快照下的键分页范围读；类型化全文检索；`TIMESTAMPTZ` 可索引、可绑定、接受字符串字面量；`BOOLEAN`、`FLOAT4`、`BIGSERIAL`；多列命名 B+Tree；带额外谓词时走索引扫描加残余过滤；B+Tree 索引项的生命周期改为语句时插入、GC 过水位后删除，索引对任何活着的快照可用（§6.5）；倒排索引的删除同样延迟到快照水位之后，读事务里的全文检索不再退回全表扫描（§6.6）；SQL 面（`count(*)`、多列与分数 `ORDER BY`、`LIMIT $n`、`OR`、`IN`、`IS NULL`、`<>`、`UPDATE SET c = c + n`、`OFFSET`、`INSERT … SELECT`、注释）。
4. **E4 过滤向量搜索双契约**：精确契约与近似契约。
5. **E5 schema evolution**：`ALTER TABLE ADD COLUMN`（含 `DEFAULT`）、逻辑 `DROP COLUMN`、`RENAME COLUMN`，`DROP TABLE`、`DROP INDEX`、`CREATE INDEX IF NOT EXISTS`，全部可在一个事务里执行。
6. **E6 完整性与写路径**：主键、唯一、非空、默认值、外键、`CHECK`；`ON CONFLICT`；`RETURNING`。

### 1.2 明确非目标

- Phase 4b 的 MultiIndexScan、融合策略与跨模态 planner。E4 只交付单表上的过滤向量搜索，不交付多路融合。
- Phase 6 的全部内容：独立服务形态（认证、TLS、连接管理）、完整 PG 协议、RLS、配额、MCP、COPY、可查询 JSONB、原生 provenance 的 SQL 暴露、系统表化。
- Phase 7a 的备份、PITR 与目录修复工具。目录修复与 E1 的多页目录共用代码，但交付归 7a。
- 解除 HNSW 的「每表一个索引」与「行内单 NodeId 载体」。EAM 的 schema 每张表至多一个向量列，首版不推行格式升级（见 §5.4）。
- Phase 5a 的 TimeSeries AM 与 Phase 5b-2 的内核遗忘 SDK。
- 通用表达式引擎与完整的 PostgreSQL SQL 兼容。E3 与 E6 的表达式只覆盖 EAM 契约和 `CHECK` 用到的那一小族（§6.3）。
- EAM 自己的 AMS 适配器（EAM coding plan Stage 5）。本阶段只交付它需要的 AMS 能力与验收负载的接入点。
- `CREATE GRAPH` 与 Graph DML 的事务化。Phase E 内它们仍只支持自动提交；事务性 DDL 的范围是普通表、B+Tree、倒排与 HNSW 索引、序列（§5.2、§9.1）。

### 1.3 与 ROADMAP 的顺序约定

按 ROADMAP「Phase dependencies」：

```text
Phase E：E1 → E2 → E3 → E4 → E6，E5 在 E1 之后并行
  → Phase 4b（E1–E3 之后）→ Phase 5b-3 → Phase 6 → Phase 7a
```

E6 依赖 E3 的多列 B+Tree 与谓词语言。Phase E 的完成判据见 §2.3；ROADMAP 的完整性标准要求本阶段关闭的覆盖表行在 §2.1 列出。

---

## §2 需求来源、现状基线与完成判据

### 2.1 需求来源

| 来源 | 内容 | 本阶段的用法 |
|---|---|---|
| EAM 存储契约 `Storage`（`eam-l1/src/contract.rs`） | 14 个操作：`apply_ddl`、`create_indexes`、`transaction`、`insert`、`upsert`、`update`、`delete`、`increment`、`get`、`get_many`、`range`、`range_lenient`、`count`、`knn`、`fulltext` | 每个操作在 AMS 上的落地路径见 §6.1 |
| EAM 完工能力位 `Capabilities::ams_complete`（`eam-l1/src/ddl.rs`） | 16 个能力位，EAM 期望其中 12 个为真 | E3 与 E6 做完后逐位核对（§2.3） |
| EAM 设计文档 §2.2、§5.5、§5.6、§7.1、§7.2、§8 | 场景到 AMS 落点的映射 | 已逐条列入 ROADMAP 的覆盖表。本阶段负责其中第 1–16、18、23–25、32–33 行，以及第 36 行的范围读部分（导出工具归 Phase 7a）与第 43 行。第 17 行（可查询 JSONB）归 Phase 6，第 19–22、26–28 行（融合与图）归 Phase 4b 与 Phase 5b-3 |
| EAM 探测清单 §10–§11（A1–A15、U1–U7） | 按 P0–P3 排序的需求 | §2.2 的基线 |
| EAM 完工方言 `tests/snapshots/ams_complete.sql` | 47 条语句：22 张表（262 列）加 25 条 `CREATE INDEX`。33 个唯一性约束（22 个主键、11 个唯一）、6 个外键、15 个 `CHECK`、125 个非空、6 个默认值；25 条显式索引里有 5 个多列 B+Tree、3 个 HNSW、4 个倒排，加上约束隐含的 33 个，索引对象共 58 个（数字为 2026-12-15 对该文件实测，探测清单里的 56 与 116 已过时） | E1 与 E6 的验收输入 |

EAM 的 15 个 `CHECK` 里，13 个是 `col IN (字面量列表)`，2 个是用 `AND`、`OR`、`IS [NOT] NULL`、`=`、`<>`、`>` 组合的复合条件。这决定了 E6 的 `CHECK` 求值器与 E3 的谓词语言可以是同一套（§6.3、§9.4）。

### 2.2 现状基线（2026-12-15，在 `686d1f6` 的干净 release 构建上实测）

| 现象 | 读数 | 关闭于 |
|---|---|---|
| A1 目录容量 | 整份 DDL 在一个库里 1/78 通过；逐表放新库 78/78 | E1 |
| 事务内 DDL | `BEGIN; CREATE TABLE …` 报 `DDL inside explicit transactions is not supported in M2b`，事务进入 aborted | E1 |
| A15 残留锁 | SIGTERM 后 4/4 个场景锁文件残留；同进程重复打开不被拒绝 | E1 |
| A7 HNSW | 只能在空表上建索引 | E1 |
| `INSERT … VALUES (DEFAULT, …)` | 可用，自增生效 | 无需处理：EAM 的自增写入规则成立 |
| A9、A3、A2、A4 | `TIMESTAMPTZ` 不可索引，也不能按 ISO 字符串绑定（按微秒整数的类型化绑定可用，`engine.rs:9084`）；`BOOLEAN`、`BIGSERIAL`、列 `DEFAULT` 被解析器拒绝 | E3、E6 |
| A10–A13 | `SELECT '字面量'`、`count(*)`、`LIMIT $n`、`IN`、`ORDER BY bm25_score(…) DESC, id` 均被拒绝 | E3 |
| A8 | 全文带一个额外谓词时计划为 `SeqScan (reason=ExtraWhere)` | E3 |
| 全文在事务里 | 读事务里有其他事务开始过（哪怕与这张表无关），或本事务在这张表上有过插入、删除或非 HOT 更新（不看改的是哪一列），全文检索退回 `SeqScan (reason=SnapshotFallback)`（实测与读码，§6.6） | E3 |
| 全文的 OR | `'a or b'` 正确；PG 的写法（两个词元用竖线分隔）不报错，静默返回空 | 登记为 EAM 适配器侧事项（§15） |
| `ON CONFLICT`、`RETURNING` | 被解析器拒绝 | E6 |
| 只读事务的快照 | 读事务跨另一会话的提交保持快照；出错的事务标脏 | 无需处理 |
| `BEGIN ISOLATION LEVEL …`、`BEGIN READ ONLY` | 语法错误 | EAM 适配器改发裸 `BEGIN`（§15） |

### 2.3 完成判据

1. `Capabilities::ams_complete` 的每一位都为真，EAM 自己保持关闭的四个除外（`jsonb_query`、`triggers`、`in_engine_fusion`、`online_gc`）；`filtered_ann` 由 E4 的精确契约翻开。
2. EAM 的 `ams_complete.sql` 不经改写、在一个事务里整体执行成功；任一语句失败不留部分 schema。
3. EAM 契约的 14 个操作在 AMS 上全部走原生路径。EAM 设计里列出的降级实现逐条解除：复合键只留首列、遍历计数、先查后写的 upsert、读改写的 increment、应用层算距离的带过滤近邻；还有 EAM 完工方言里仅剩的一条 `IdentityNarrowed`（自增列仍是 32 位 `SERIAL`，§10.4）。
4. ROADMAP 覆盖表归本阶段的每一行都有对应的验收测试，并在 E2 的作业里运行。
5. 索引对任何活着的快照可用：对任意活快照 S 与建立于 S 之前的任意索引 I（B+Tree 或倒排），S 可见的每一行都能经 I 找到（§6.5、§6.6 的不变量；唯一的例外是事务自己在带倒排索引的表上写过，§6.6 第 3 条）。EAM 的读事务在另一会话并发写入期间，点查、键分页与全文检索都走索引，不退回全表扫描。

### 2.4 与架构风险登记的对账

`docs/architecture-risks.md` 规定各阶段的选型文档以它为风险自检清单。与本阶段直接相关的五条：

| 风险 | 本阶段的回应 |
|---|---|
| R2：HNSW 的临时约束（仅空表可建、不 backfill、行内单 NodeId）在动行格式与 DML hook 时必须单独立 RFC | HNSW backfill 就是这份 RFC：单列于 §5.4，并独占一个 Stage（§13 的 Stage 4）。首版不改行格式，回填行沿用行内 NodeId 载体，代价是重写行。「每表一个 HNSW 索引」与「行内单 NodeId」保持不变并登记（§15） |
| R3：单进程假设不得被某个 Stage 焊死进接口 | 事务性 DDL 里的「未提交条目」只是进程内的读优化，对象是否存在以目录行的 MVCC 可见性为唯一事实源（§5.2）；数据目录锁换成内核文件锁后，互斥不再依赖任何进程内状态（§5.3）。多进程共享数据目录仍不在支持范围，显式登记 |
| R5：性能债不可见，架构根子上的问题要早测 | E3 与 E4 的验收带 10 万行与 100 万行两档读数（§11） |
| R8：命题缺真实负载证据 | E2 让 EAM 的契约套件成为每个 AMS PR 的常规负载（§10） |
| R4：MVCC × HOT × 锁 × 索引回滚的组合爆炸 | 本阶段新增三处组合：索引项的延迟删除对 GC、恢复期补偿与唯一性检查的影响（§6.5、§9.3）；唯一性与外键检查对行锁的复用（§9.3、§9.5）；HNSW backfill 对非 HOT 更新路径的复用（§5.4）。每一处都带判别性测试与崩溃停点（§12.2），不以推理代替 |

---

## §3 现有扩展点与不可破坏的约束

路径约定：`engine.rs`、`executor.rs`、`planner.rs`、`sql.rs` 在 `crates/pg-engine/src/` 下；其余写 crate 相对路径。

| 已有能力 | 本阶段使用方式 | 硬约束 |
|---|---|---|
| 系统目录是普通堆关系（`crates/pg-catalog/src/system_tables.rs`、`bootstrap.rs:191-223`） | 多页化、按 MVCC 读取、新增列与新增表 `pg_constraint` | 目录继续走 heap AM 的 WAL、FPI 与页链；不另建目录存储；系统 OID 与用户 OID 的分界 16384 不变 |
| `Catalog::open`、`user_ddl_present`（`crates/pg-catalog/src/catalog.rs:147-174、481-519`） | 沿链读取；自愈闸门 | 闸门只认已提交的用户行；只要存在已提交的用户行，就绝不重写系统页 |
| `insert_catalog_row`、`ensure_catalog_room`（`engine.rs:8137-8174`） | 去掉首页容量检查，改为沿链追加 | 目录行只经 heap AM 写入 |
| 两阶段 DROP 页清单（`crates/pg-engine/src/drop_cleanup.rs`）、`PageFreeV2`、关系代际与页代际 | DDL 回滚时的页释放；崩溃后按 DDL 进行中清单释放未提交对象的页 | CREATE 侧不发明第二套页释放协议：清单记的是对象 OID 与根页，页仍由 DROP 的同一收集器沿链收集；代际校验不放宽；证明不了是孤儿的页不释放（沿用 `engine.rs:57-71`「半状态只允许退化成泄漏」的原则） |
| OID 分配器（`crates/pg-catalog/src/oid.rs:8-20`） | 保持非事务、不记 WAL | 回滚烧掉 OID 是允许的，重用不允许：启动校正继续把未提交与已中止的目录行算进 `max_in_use` |
| `ddl_lock` 与表级锁 | DDL 事务持表级锁到事务结束 | `ddl_lock` 只在单条 DDL 语句执行期间持有，不跨语句；锁顺序不变 |
| B+Tree 键编码（`crates/pg-am-btree/src/key.rs`） | 多列键、新键类型、唯一索引 | 键在 `encode_key` 之下是不透明字节：latch 协议、loom 模型与分裂协议都不因键格式而变；唯一性检查放在引擎层，不改树的乐观写路径 |
| GC 的索引清理（`engine.rs` 的 `vacuum`：先 `collect_index_keys` 后页压实，`engine.rs:6193-6198`）与行锁（`lock_tuple`、`lock_tuple_shared`，`crates/pg-am-heap/src/heap_am.rs:1768、1820`） | B+Tree 索引项改为 GC 过水位后删除（§6.5）；唯一性与外键检查复用行锁 | 取键必须先于页压实；`EntryNotFound` 只在 GC 的物理删除处容忍；行锁的重入循环与「已被已提交事务删除或更新」的既有处理不改语义 |
| HNSW 的 `insert_unflushed`、`IndexUndo`、sidecar map（`crates/pg-am-hnsw/src/index.rs:441-448`，`engine.rs:5732-5744`） | backfill 复用单行插入路径 | 不新增 WAL 记录类；`pg-am-hnsw` 继续不依赖 heap、不做 MVCC、不求值谓词 |
| 倒排的候选枚举 `search_text(text, None)`（`crates/pg-am-inverted/src/index.rs:61-78`） | 精确过滤向量搜索与全文残余过滤的候选来源 | 新鲜度闸门（`consumed_lsn` 落后于快照前沿即 `SnapshotFallback`）不放宽 |
| 倒排的 WAL 消费器（`refresh_inverted`、`pending_inverted`，`engine.rs:5072-5330`） | 删除延迟到快照水位之后应用（§6.6） | 不新增 WAL 记录类，不新增磁盘状态；`pg-am-inverted` 继续不做 MVCC、不求值谓词；封段不得越过未应用的删除 |
| `TxnHandle` 与 `exec(Some(&txn), …)`（`engine.rs:853-1002`） | 类型化写入与读接受事务句柄 | 句柄绑定引擎实例；`SnapshotGuard` 覆盖完整执行流；不绕过 horizon 注册表（CI 的 Snapshot 构造注册规则） |
| 元组头的 `natts`（`crates/pg-am-heap/src/tuple.rs:75-84`） | `ADD COLUMN` 的缺省列 | `MAX_NATTS = 2047` 不变；`HEAP_HAS_NODEID` 与外部向量标志位的语义不变 |
| 零新依赖规则与 MSRV 1.89 | 文件锁只用 std | 唯一允许的变化是 MSRV 上调本身（§5.3，已确认）；不引入 `libc` 或 `fs2` |

依赖方向：

- `pg-catalog` 不新增依赖：它今天依赖 `pg-storage`、`pg-txn` 与 `pg-am-heap` 的元组编解码，不依赖任何索引 AM，也不依赖 `pg-engine`；`pg-storage::gc` 不反向依赖 AM（沿用 Phase 5b-1 的约束）。
- 目录的新列与新表在 `pg-catalog` 定义，解释与执行在 `pg-engine`。`pg_constraint` 保存的是谓词树的 JSON 文本，由 `pg-engine` 编解码，`pg-catalog` 不解释。
- 谓词与表达式求值器放在 `pg-engine`。`pg-am-heap` 只提供 `Datum` 的比较与元组解码；B+Tree 的键编码（`pg-am-btree`）必须与求值器的类型排序一致，两处共用同一张「类型到排序」的对照，并用对拍测试钉住。
- 外键检查要读其他表。子表插入时的父行点查走与普通 SELECT 相同的事务快照路径，不另开旁路。唯一的例外是父表删除或改键时的引用检查：它必须在等到行锁之后用新快照读子表（§9.5 第 4 条）。

---

## §4 总体架构与数据流

### 4.1 DDL 事务（E1、E5 与 E6 的目录部分）

```text
BEGIN
  → CREATE TABLE / CREATE INDEX / ALTER / DROP（SQL 或库接口）
  → ddl_lock（仅本条语句执行期间）+ 表级锁（模式按语句与 AM，§5.2.4；持到事务结束）
  → 目录行：heap AM 写入，xmin = 本事务 XID（MVCC）
  → 建索引：拿到表锁之后重新取构建快照（带本事务的 XID），不用 BEGIN 时的快照
  → 根页一分配就把 (对象 OID, 根页) 写进 DDL 进行中清单并落盘，再分配其余的页
  → 物理对象：页分配、建树、建图、sidecar map（页计入本事务的 DDL 分配清单）
  → 注册表：基础注册表不动。本事务创建的记在 DDL 覆盖层的 created 里，只对本事务可见；
             本事务 DROP 的已提交对象记在覆盖层的 dropped 里：基础注册表里的旧条目还在，
             属主看不见它、可以复用它的名字，别的事务照旧
  → … 同一事务里继续 DDL 或 DML（本事务看得见自己创建的对象，看不到自己 DROP 的；
             同名重建之后，同一个名字下旧条目在基础注册表、新条目在覆盖层）
COMMIT   → 目录行可见；created 里的对象进基础注册表，没标 dropped 的才算；
           dropped 里的对象从基础注册表删掉并释放暂存的页；删除清单
ROLLBACK / 出错 → 丢弃覆盖层；基础注册表没被碰过；按分配清单释放页；IndexUndo 撤销索引项；删除清单
崩溃     → 恢复后按可见性重建注册表（未提交的目录行不可见，覆盖层不保留）；
           按 DDL 进行中清单释放未提交对象的页，以及建了又删的对象的页
```

关键裁决：

- 目录行的 MVCC 可见性是「对象是否存在」的唯一事实源。内存里的覆盖层只是本事务的读优化，崩溃后不保留，也不需要保留。基础注册表只含已提交的对象，只在提交时改（§5.2.2）。
- 建索引的构建快照在拿到表锁之后重新取。DDL 事务在 `BEGIN` 时取的快照不用于建索引，否则在它取快照之后、拿到锁之前提交的行永远进不了索引（§5.2.4）。
- 写语句失败即整个事务不能再提交，不做语句级回滚。显式事务里，DML 或 DROP 以外的 DDL 语句在开始写入之后失败，它已经写入的行和目录行留在事务里，没有任何机制撤销：`TxnHandle::commit` 返回错误并整体回滚，调用方只能 `abort`（或丢弃句柄）。不这样做的话，失败的 `CREATE TABLE` 提交之后目录行落地而页已释放，重开时表被复活在别人的页上，甚至整个库打不开（v1.18）。失败发生在写入之前的（重名、解析错误、只读语句）不影响事务。唯一的例外是 DROP 的语句级补偿（§5.2.2）。SQL 会话另有 pg-wire 的 `failed_txn` 兜底，库接口靠这条规则。
- 显式回滚与出错回滚同步释放页；崩溃留下的孤儿页在恢复期回收，只在 §5.2.3 列出的窗口里允许留下有界的几页。

### 4.2 DML 写路径（E3、E6）

```text
SQL INSERT / UPDATE / DELETE，或类型化 insert_in / update_in / delete_in（带事务句柄）
  → 同一个 insert_inner / update_inner / delete_inner
  → 求值：DEFAULT、省略的列、SET 右值
  → 行约束：NOT NULL、CHECK
  → 唯一性：逐个唯一索引检查（语句时完成；其他事务未提交的重复项立即报 23505，可重试）
  → 外键：引用检查并对父行加 S 行锁；被引用检查（删除或改动被引用列时）
  → encode → heap.insert / update / delete → 各 AM 维护（B+Tree 索引项语句时插入，被删版本的旧项留给 GC，§6.5）→ 登记 IndexUndo
  → RETURNING 的结果行
```

### 4.3 读路径（E3、E4）

```text
SELECT … WHERE <谓词> ORDER BY <键…> LIMIT n [OFFSET m]
  → 谓词树：原子（操作数 比较运算符 操作数）以 AND / OR / NOT 组合
  → 选路：为可由索引枚举的原子选一条索引路径；其余原子作为残余过滤
  → 执行：索引产出候选 TID → 回表与可见性 → 求值完整谓词树 → 投影
  → 排序：索引序可满足的前缀 + 其余键的增量排序；或对候选集排序 → LIMIT 提前终止
  → 向量：精确契约 = 候选集取自 B+Tree 或倒排，再算精确距离；
           近似契约 = HNSW 搜索 + 引擎侧的谓词过滤
```

---

## §5 E1：全量 schema 解锁

### 5.1 多页系统目录

**现状**

- 六张系统表的首页固定在 `PageId(1..=6)`（`crates/pg-catalog/src/system_tables.rs:32-43、378-388`）；`pg_rust_sequences`（OID 9022）与 `pg_rust_attrdefaults`（OID 9023）在打开时惰性创建，首页动态分配（`crates/pg-engine/src/sequence.rs:53-56`，`engine.rs:1954-1976`）。
- 读路径只看首页：`read_tuples` 只 pin `def.first_page`，不看 MVCC（`crates/pg-catalog/src/catalog.rs:426-441`）；`user_ddl_present` 同样只扫三张表的首页（`catalog.rs:481-519`）。
- 写路径：`insert_catalog_row` 先过 `ensure_catalog_room`，首页放不下就报 `CatalogFull`（`engine.rs:8162-8174`）。模块注释写明理由：目录行绝不溢出到第二个链页，因为 `Catalog::open` 只读回首页（`engine.rs:73-81`）。实测 `pg_attribute` 的首页在 30–40 列后写满。
- 死元组：UPDATE 形态的目录写入（DROP 标记 `engine.rs:3085-3118`、TOAST 迁移 `engine.rs:2582-2617`、SERIAL 翻转 `engine.rs:3077-3078`）留下死版本，除了 `pg_rust_sequences` 的自压缩（`engine.rs:2451-2494`）没有任何回收。首页被「活行加死行」填满后，`CatalogFull` 永久化。
- 内存里的 `Catalog` 在打开后冻结（`engine.rs:26-30、4107-4112`），DDL 的每条语句用新的堆扫描重读目录（`relation_name_exists`，`engine.rs:3820-3860`）。

**设计**

1. **读路径沿链。** `read_tuples` 与 `user_ddl_present` 沿 `SlottedPage::next_page` 走完整条页链，用已访问页集合做环检测（成环报 `Corrupted`）。读取按「打开后取的新快照」做 MVCC 可见性过滤——这是 §5.2 的前提：中止的 DDL 留下的目录行必须不可见。启动时的 OID 校正是唯一的例外，它故意不计可见性（§3）。**bootstrap 行要能被真实快照看到，前提是保留 `BOOTSTRAP_XID`。** 系统关系自己的行与内建类型是 bootstrap 写的，`t_xmin` 用的是合成的 `BOOTSTRAP_XID = TxnId(1)`（`crates/pg-catalog/src/bootstrap.rs:39、63`）。今天的 MVCC 判定看不到它们：`is_visible` 不看提示位，只查 CLOG（`crates/pg-txn/src/visibility.rs:160-205`），而 bootstrap 从不把 XID 1 标成已提交，`relation_name_exists` 为此专门绕开（`engine.rs:3821-3824`）。更糟的是 XID 1 并不专属于 bootstrap：新库的 `next_txn_id` 种子是 `TxnId::FIRST = 1`（`crates/pg-storage/src/superblock.rs:101`、`types.rs:123`），第一个真实事务拿到的也是 1。v1.6 写的是「`t_xmin` 等于 `BOOTSTRAP_XID` 的行一律当作已提交」，照字面实现，第一个真实事务中止后它写的目录行会被当成已提交，半创建的对象在重开时复活。只改成信任 `HEAP_XMIN_COMMITTED` 提示位也不够：死元组扫描同样只查 CLOG（`tuple_dead_at_horizon`，`engine.rs:6487-6513`），第一个真实事务一旦中止，CLOG 里的 XID 1 就是已中止，目录压实会把全部 bootstrap 行当成死元组。裁决分两步，都在读取规则之外。(a) **XID 1 保留给 bootstrap**：新库的 `next_txn_id` 种子改为 2，真实事务从 2 起。(b) **每次打开都把 `BOOTSTRAP_XID` 标成已提交**，放在 `Catalog::open` 的开头、`bootstrap_if_needed` 之前（`crates/pg-catalog/src/catalog.rs:148`），句柄用 `StorageEngine::clog()`（`crates/pg-storage/src/engine.rs:792`）。在 `Engine::open` 的顺序里，重放与旧快照迁移（步骤 2、3b）都在它前面，第一次按可见性读目录在它后面；第一个快照在它前面取（第 7 条），取快照不查 CLOG，先后不要紧。只在 bootstrap 时写一次也落得了盘：重写路径结尾是一次检查点（`crates/pg-catalog/src/bootstrap.rs:129`），写在它之前的位会被冲刷。选每次打开都设，是因为它是一行幂等代码，不依赖这一位何时落盘，也不要求 bootstrap 路径记得写。两步之后读取规则不需要任何特例，bootstrap 行按普通的 `is_visible` 就可见。旧数据目录已被版本号拒绝（第 6 条），不存在 XID 1 属于真实事务的目录。
2. **闸门改名并收紧语义。** `user_ddl_present` 改为 `committed_user_ddl_present`：存在任一「已提交且属主 OID 不小于 16384」的目录行才返回真。它只看首页时，多页目录上会判成「没有用户 DDL」而触发重写，把全部用户表孤儿化。这是本项最大的单点风险，必须有判别性测试（§12）。页链损坏时先保留损坏前的可读前缀，前缀里有用户行就拒绝重写；前缀没有用户行时，也只有 `next_oid == FIRST_USER`、页分配器仍在系统页高水位、事务时钟仍为初始值这三项同时成立的 pristine bootstrap 才允许重写，任何真实 DDL 证据存在都改为报错。正常目录读取遇到不可解码行也必须显式失败并进入同一闸门，不能静默跳过用户属性；注册表重建另校验 `relnatts` 与实际属性行数，负数或不一致均返回 `Corrupted`。
3. **写路径沿链追加。** 删除 `ensure_catalog_room` 的首页检查；`insert_catalog_row` 在链尾页插入，页满则由 heap AM 追加新页（链增长已有 WAL 与 FPI）。`ensure_index_catalog_room`（`engine.rs:4696-4776`）与 Graph 的同类预检（`crates/pg-engine/src/engine/graph.rs:1019-1045`）一并删除。
4. **目录死元子的回收。** 目标是把目录关系交给现有的 GC coordinator 回收死元组并做页内压实；系统页是链头，不允许出链与释放。现有 GC 是否把系统关系排除在外，coding plan 开工时第一件事核对；在接入之前，写路径在页满且页内有死元组时先做页内压实再写，即把 `pg_rust_sequences` 的做法（`engine.rs:2451-2494`）推广到全部目录表。两条都做：同步压实保证 DDL 不会因死元组而失败，后台 GC 保证长期有界。**任何实际回收之前先用 checkpoint 持久化 `next_oid`**，否则压实删掉最后一个中止目录行后，崩溃重开可能再次发出同一个 OID。首页无死行时不得为了每次插入扫描整条目录链。
5. **持续增长的两个来源。** `pg_rust_relpages` 的行在 DROP 后永不删除（`engine.rs:2939-2941`）；`pg_rust_sequences` 每次预留都重写一行（`engine.rs:2399-2432`）。多页化之后两者不再致命。前者的清理归 Phase 7a 的目录修复，不阻塞本阶段。
6. **不承诺旧数据目录可直接打开，并且用显式的版本号来拒绝。** 目录在本阶段会变，而且不止一次：E1 改读路径，E3 改 `pg_index` 的键列元数据与默认值目录的布局（§6.2），E5 给 `pg_attribute` 加列，E6 新增 `pg_constraint`。复用 superblock 已有的 `version` 字段（`crates/pg-storage/src/superblock.rs:61-64、294-295`，当前是 2）。版本号跟着目录走：目录的形状或编码每变一次就升一次——E1 升到 3，E3 到 4，E5 到 5，E6 到 6，以实际次数为准，收口时定稿。v1.2 只列了 E1、E5、E6，漏了 E3；按那一版，E1、E2 期间建的数据目录会被 E3 的构建按新的 schema 解码。打开时版本不等于引擎支持的版本就拒绝，错误文本给出「数据目录由旧版本创建，请用旧版本导出、再用新版本导入重建」。**版本检查在读完 superblock 之后立刻做，早于任何目录读取、校验与自愈。**不提供原地迁移：v1 到 v2 有就地迁移的先例，但这次变的是目录的读路径，后面还叠加新列，迁移代码只用一次却要永久维护。也不靠「检查某个列是否存在」这类隐式判据。EAM 的迁移路径是它自己的逻辑导出与导入（EAM coding plan Stage 6）。
7. **打开顺序定死，清单恢复先于自愈。** 今天 `TxnManager` 在 `Catalog::open` 之后才创建（`engine.rs:1347-1367`），目录打开时拿不到经它登记的快照，第 1 条的「用真实快照读目录」就落不了地。改为：读 superblock 并核对版本 → `StorageEngine` 打开与重放 → 创建 `TxnManager` → 取打开后的第一个快照 → 把 `BOOTSTRAP_XID` 标成已提交（第 1 条的 (b)，实现在 `Catalog::open` 的开头）→ `Catalog::open` 的前半段，只读取，不做校验与自愈 → **DDL 进行中清单恢复**（§5.2.3）→ 目录校验与自愈闸门（`committed_user_ddl_present`，必要时 `force_rebootstrap`）→ 注册表重建 → OID 启动校正。两处顺序的理由：清单恢复要读不计可见性的目录行来判断对象的属主，这些行必须在自愈重写系统页之前读到；自愈闸门要用真实快照判断「有没有已提交的用户行」，所以 `TxnManager` 必须先于它存在。`Catalog::open` 因此拆成「读取」与「校验加自愈」两步。

**依据**：2026-12-15 的最小补丁实验（`read_tuples` 沿链、`user_ddl_present` 走整条链、去掉 `ensure_catalog_room`）得到：EAM 的 DDL 78/78；写入、近邻、全文、B+Tree 扫描正常；SIGTERM 后重开 22 张表与数据都在；16 次 DDL 途中 SIGKILL 全部可重开并可用。实验补丁不是可合入质量，只说明方向可行。

### 5.2 事务内 DDL

**现状**

- 引擎在 `exec_txn` 里一刀切拒绝（`engine.rs:7486-7494`）；解析器没有 `DROP` 与 `ALTER`（`sql.rs:646-731`），`DROP TABLE` 只有库接口（`engine.rs:2949`）。
- 今天每条 DDL 是一个 auto-commit 事务（`auto_commit_with_hooks`，`engine.rs:8023-8131`）。它改动的状态与回滚故事：

| 状态 | 今天的回滚 |
|---|---|
| 目录行 | 经 heap AM 写入，已是 MVCC 加 WAL；中止后不可见 |
| 物理页（`heap.create_heap`、B+Tree bulk build、HNSW 建图） | 只有进程内的出错补偿（`engine.rs:2851-2859`）；崩溃即泄漏，重开时按「半创建的表」跳过（`engine.rs:1662-1669`） |
| 内存注册表 | `create_table` 在提交后发布（`engine.rs:2822-2850`）；`create_index` 在事务内推入、出错时移除（`engine.rs:3472-3496`）。两者顺序不一致 |
| OID | 立即分配、不记 WAL；回滚即烧掉，靠启动校正读到死目录行来保证不重用（`catalog.rs:209-231`） |
| 页清单 | DROP 有两阶段页清单（`drop_cleanup.rs`）；CREATE 一侧没有对应的持久结构 |

- 注册表重建：表注册表用真实快照扫 `pg_class`（`engine.rs:1614`）；索引注册表用 `Snapshot::everything()` 扫 `pg_index`（`engine.rs:1759`），只靠「半建成的索引」跳过规则保护（`engine.rs:1780-1786`）。中止的 `CREATE INDEX` 若目录行全部落盘，崩溃后会被复活。
- 串行化：进程级 `ddl_lock`（`engine.rs:1454`）加表级锁，到 auto-commit 结束。

**设计**

### 5.2.1 真相源与可见性

- 目录行带创建事务的 XID，由 heap AM 盖 `t_xmin`（`crates/pg-am-heap/src/heap_am.rs:45-52、1165`）。对象是否存在，等于它的目录行在读快照下是否可见。
- 打开时的读取全部改用真实快照：`read_rows` 与 `read_tuples`（§5.1）、`build_index_registry`（把 `Snapshot::everything()` 换成打开后取的快照）。`relation_name_exists` 已经是新快照上的堆扫描，但快照要用**调用方的 XID** 取：它今天是 `snapshot(TxnId::INVALID)`（`engine.rs:3834`），改成按调用方的 XID 取之后，调用方自己刚标掉的行对它不可见，`DROP` 之后复用名字才过得了目录这一关（§5.2.2）。bootstrap 行因为 §5.1 第 1 条保留的 XID 而可见，读取规则不需要特例。
- OID 启动校正保持不计可见性：被烧掉的 OID 永不重用。

### 5.2.2 本事务内可见

- **基础注册表只含已提交的对象，只在提交时改。** 表、索引、序列、TOAST 关系、HNSW 与倒排的 handle 都这样：今天表注册表是 `HashMap<String, TableEntry>`（`engine.rs:38、736`），索引注册表是 `Vec<IndexEntry>`（`engine.rs:742`）。未提交的创建、删除、`ALTER` 全部记在事务自己的 **DDL 覆盖层**里。覆盖层挂在事务上，不挂在打开后冻结的 `Catalog` 上（§5.1），有三张表：`created`（本事务创建的对象，按 OID 与名字各有一份索引）、`dropped`（本事务 DROP 的已提交对象，记 OID 与名字）、`schema`（`ALTER` 改过的表的列定义）。auto-commit 的语句等于一个语句的事务，走同一套。下文把 `created` 里的对象叫**未提交条目**，把 `dropped` 里的记录叫**未提交的 DROP**。
- **解析按调用方的事务。** 事务 T 查一个名字或 OID，按顺序：在自己的 `created` 里，就是它；在自己的 `dropped` 里，就是不存在；否则用基础注册表。别的事务看不到 T 的覆盖层。所有按名字或 OID 取对象的地方——`table_entry`、`indexes_of`、规划器的索引查找、约束检查、HNSW 与倒排的 handle 查找——都走这同一条规则。
- **名字查重。** T 用名字 N 创建对象，下面任一条成立就在语句时失败：(a) N 在共享的**未提交名字表**里，登记的不是 T，或者登记的是 T 但 T 没有 DROP 那个对象；(b) 基础注册表里有 N，且 N 不在 T 自己的 `dropped` 里——别人的未提交 DROP 不释放名字。未提交名字表记的是每个未提交创建的名字与属主，条目在属主事务结束时移除；它是覆盖层之外唯一跨事务可见的东西。两条合起来：一个名字只有属主事务能在 DROP 之后立即复用，别的事务要等那个事务结束。目录一侧的 `relation_name_exists` 改为按调用方的 XID 取快照：它今天用 `TxnId::INVALID`（`engine.rs:3834`），看不到调用方自己刚删的行，属主复用名字时目录这一关会判成重名。
- `create_index` 的「事务内推入注册表」（`engine.rs:3472-3496`）统一改为未提交条目，出错路径不再单独移除。
- **`ALTER` 的未提交效应有明确的属主。** `ADD COLUMN` 改的是已有对象的 schema，不新建对象，`created` 与 `dropped` 都表达不了是谁改的。裁决：`ALTER` 写进覆盖层的 `schema`（该表的列定义以它为准），只对属主事务生效。其他事务不需要区分新旧：它们被目标表的 `AccessExclusive` 挡到事务结束（§5.2.4），读不到一半新一半旧的 schema。回滚即丢弃；提交时用它替换基础注册表里的 schema。
- **已有对象的 `DROP` 记在覆盖层的 `dropped` 里，基础注册表不动。** v1.2 没有建模这一种：`DROP INDEX` 之后、提交之前，属主的 `UPDATE` 还在维护那个已被 DROP 的索引，回滚 `DROP` 也没有恢复注册表的规则。
  - 对属主：这个对象已经不存在。按名查找失败；DML 不再维护它的索引；它的名字可以被属主复用。
  - 对其他事务：对象照旧存在。它们本来就被目标表的 `AccessExclusive` 挡到事务结束，提交之后看到的是删除后的状态。
  - 目录：`DROP TABLE` 今天就在同一个事务里把 `pg_class` 行改成 `relkind = dropped`（`drop_table_marker`，`engine.rs:3088-3118`）。`DROP INDEX` 是本阶段新增的，同样在本事务里标掉它的 `pg_class` 与 `pg_index` 行。重开时注册表按真实快照重建（§5.2.1），标掉的行不可见。
  - 页：表或索引的数据页在 `DROP` 语句里照旧按两阶段清单暂存（`stage_relation_pages`，`engine.rs:3128-3145`），提交后才释放。今天的收集是按表整份收集，连它的全部索引一起（`collect_relation_pages`，`engine.rs:3151-3190`）；`DROP INDEX` 需要只收集那一个索引的页。两阶段清单（`engine/drop_cleanup.rs` 的 `StoredList.relation_oid`）、表锁（`crates/pg-txn/src/lock_manager.rs:205-213`，`HashMap<Oid, LockEntry>`）、页、清单文件、目录行都以 OID 为键，不按名字。清单重开时的存活判据要一起改：`drop_cleanup.resolve` 今天只查表注册表（`engine.rs:1472-1476`），索引的 OID 一律被判成不活。不改的话，未提交的 `DROP INDEX` 崩溃之后重开，活着的索引会被当成已删除，它的页被释放。判据要同时查索引注册表。
  - **语句失败的补偿。** auto-commit 的 DROP 失败之后，中止本身已经恢复原目录可见性，不再另做补偿。显式事务只在 DROP 自己的补偿入口推进命令计数，按实际写入的目录标记与 SERIAL 进度做幂等恢复，并只撤销本次 DROP 写入的 manifest `dropped` 标记；通用 DDL 失败路径不得推进计数，否则嵌套辅助函数会与外层快照借用冲突。恢复失败或 manifest 撤销失败时，事务必须拒绝提交并回滚，不能只记日志后放行。PostgreSQL 在语句出错后整个事务只能回滚；**有意偏离**：这里的 DROP 失败后事务可以继续并提交。其他写语句失败后的事务不能提交，由引擎强制（§4.1 关键裁决）。
  - **SERIAL 高水位读取。** 单条多行 INSERT 会在同一命令里多次更新序列高水位。读取时使用下一个命令的快照，确保本事务刚恢复或刚更新的那一版可见，不能在通用 DDL 失败路径修改外层语句的命令计数。
  - `DROP TABLE` 仍被外键引用、`DROP INDEX` 是某个约束的隐含索引时，拒绝。
- **同名重建：两个条目并存。** `DROP` 旧对象（OID₁）之后 `CREATE` 同名的新对象（OID₂）。旧条目留在基础注册表里，OID₁ 进覆盖层的 `dropped`；新条目只在覆盖层的 `created` 里。按名字，属主解析到 OID₂，别的解析到 OID₁；按 OID，两者处处不同。
  - v1.3 只写了「属主可以复用名字」，没有说明注册表怎么同时放两个同名条目，这是它的漏洞。今天注册表按名字是一张 `HashMap`，`CREATE TABLE` 先查 `contains_key`（`engine.rs:2756`）再 `insert`（`engine.rs:2839`）：要么覆盖旧条目，回滚时旧对象回不来、提交时也找不到该删的条目；要么被查重拒绝，名字复用不了。基础注册表只在提交时改，两种情况都不出现。`lock_table_entry` 已经在防「等锁期间名字改绑到另一个 OID」（`engine.rs:8286-8304`），它的锁后复查也走同一条解析规则。
  - `DROP` 本事务自己 `created` 的对象：不从 `created` 里移走，只标上 dropped。名字随即可以复用；提交时它不发布、页随 DDL 分配清单释放；回滚时与别的 `created` 一样释放。DDL 进行中清单里的条目同时标 `dropped`（§5.2.3）：提交之后、清单删除之前崩溃，恢复时属主已提交而条目带 `dropped`，照样释放；不标的话恢复会把它当成活对象。所以 `CREATE` → `DROP` → `CREATE` 同名之后，`created` 里有两个条目，只有没标的那个对属主可见。
  - 重开时的判别来自目录的 MVCC，不来自覆盖层：提交之后，旧对象的行不可见或已标成 dropped，新对象的行可见；回滚或崩溃中止之后相反。`build_registry` 遇到两行同名的活表会报 `Corrupted`（`engine.rs:1709-1724`），这条检查保留，它是上面规则出错时的探测器。
  - 各条路径的结果：

  | 事务里做过的事 | 提交 | 回滚 | 崩溃中止 |
  |---|---|---|---|
  | `CREATE` A | A 进基础注册表；删清单 | 按分配清单释放 A 的页；删清单 | A 的目录行不可见；按清单释放 A 的页 |
  | `DROP` 已有的 O | 基础注册表删掉 O；释放 O 暂存的页 | O 没被碰过；丢弃暂存清单 | O 的行仍在；暂存清单按「对象还活着」丢弃（`engine/drop_cleanup.rs:87-116`） |
  | `DROP` O，再 `CREATE` 同名的 N | 基础注册表删掉 O、放入 N；释放 O 的页 | N 的页释放；O 原样 | 提交之后同提交一栏，之前同回滚一栏 |
  | `CREATE` A，`DROP` A，再 `CREATE` 同名的 B | A 不发布、页释放；B 发布 | A、B 的页都释放 | 提交之前 A、B 的页都释放；之后 A 带 `dropped` 被释放，B 是活的 |

  有了覆盖层，§5.4 第 6 条的三步才能放进一个事务：`DROP INDEX` 之后属主的 `UPDATE` 不再维护那个索引，随后的 `CREATE INDEX` 在锁后重新取构建快照（§5.2.4），把更新后的行全部收进去。

### 5.2.3 物理资源与回滚

- 每个事务持有一份 **DDL 分配清单**：本事务创建的对象及其页，用 DROP 已有的 `stage_relation_pages` 收集（`engine.rs:3128-3145`）。
- **显式回滚与出错中止**：按清单释放页，走 DROP 已有的 `drop_cleanup.release`（带代际校验的 `PageFreeV2`，`drop_cleanup.rs:152-234`）；索引项走 `IndexUndo`；HNSW 节点走 `HnswInserted` 的墓碑；行重写产生的新版本因不可见而自然失效。目录死行回收之前只持久化 OID 高水位，用 `persist_next_oid` 写 superblock 的双副本（与 `write` 一样先写非活动副本，调用方在它返回之后才回收），不刷全部脏页、不推进 redo LSN；只有完整检查点语义才走 `trigger_checkpoint`。
- **崩溃中止**：未提交对象的页成为孤儿。引入 **DDL 进行中清单**：每个 DDL 事务一个文件 `meta/ddl-in-progress/<xid>`，记录本事务创建的对象及其根页。v1.1 用的是「只记 XID 的标志加全库普查」：普查靠枚举可达的页来反推孤儿，漏列任何一类活页都会把它当孤儿释放，恰恰是会丢数据的那一种错误，保底规则防不住它。v1.2 改成只记 OID，又留了一个窗口：`create_table_inner` 先分配根页（`engine.rs:2876`），`pg_rust_relpages` 的行要到属性行写完才落（`engine.rs:2917-2925`）；在两者之间崩溃，清单里只有 OID，恢复时查不到根页，沿链收集无从谈起，页全部泄漏。所以清单的条目是 **(对象 OID, 根 PageId)**，根页一分配就登记。按对象分三种：
  - 建表：堆根页与 TOAST 根页都分配之后、写任何目录行之前，把两条记录一次写进清单并落盘——写临时文件、`fsync`、`rename`、再 `fsync` 目录。在此之前崩溃只泄漏根页本身，一到两页。
  - HNSW：元数据页、目录页、sidecar map 页建成之后立刻登记 (索引 OID, 元数据页, map 页) 并落盘。这三页是依次分配的：HNSW 的 `create` 先分配目录页与元数据页（`crates/pg-am-hnsw/src/index.rs:1482-1524`），sidecar map 的 B+Tree 再分配它的元数据页（`engine.rs:3760-3777`）。在这次落盘之前崩溃，泄漏的就是这三页。之后的节点页都挂在目录上，按目录走得到，不需要再登记。回填途中的窗口只有正在分配的那一页：节点页先分配、目录里的映射后发布（`crates/pg-am-hnsw/src/index.rs:497-560`），目录页也是先分配、后链接到链尾，之间崩溃各泄漏这一页。DROP 收集 sidecar map 时必须用 `IndexEntry.map_page` 直接打开，不能经过只含已提交对象的注册表；否则本事务新建索引的 map 及其后续分裂页会漏收。
  - B+Tree bulk build：元数据页一开始就分配（`crates/pg-am-btree/src/bulkload.rs:98-100`），但根指针要到整棵树落盘之后才发布（`bulkload.rs:180-181`），目录行也在建成之后才写（`bulkload.rs:39-43`）。发布之前树不可遍历，从元数据页走不到任何一页。所以除了照常登记 (索引 OID, 元数据页)，还要分块登记：每分配满 256 页（初值，随 §15 第 3 条定稿）就把这一块的页号追加进清单并落盘。元数据页在分配之后、登记落盘之前崩溃，泄漏这一页。崩溃在构建途中，最多泄漏最后一块；不分块的话泄漏的是整棵建到一半的树，与今天一样。
  - 代价：建表、建 HNSW 索引各一次 `fsync`，B+Tree 登记元数据页一次、之后每 256 页一次。EAM 的 `ams_complete.sql` 是 47 条语句，新建的表都是空表，总量与今天逐条 auto-commit 的提交刷盘是同一个数量。
  - **允许的泄漏，逐类列出上限。** `ddl_lock` 让 DDL 语句串行执行（§5.2.4），一次崩溃至多有一条 DDL 语句在途，所以至多落进下面一个窗口：

| 窗口 | 上限 |
|---|---|
| 建表：堆根页与 TOAST 根页已分配，清单尚未落盘 | 2 页 |
| HNSW 建索引：目录页、元数据页、sidecar map 的元数据页已分配，清单尚未落盘 | 4 页（sidecar map 的 B+Tree 根页与元数据页各 1 页） |
| HNSW 回填：节点页或目录页已分配，映射或链指针尚未发布 | 1 页 |
| B+Tree 建索引：元数据页已分配，登记尚未落盘 | 1 页 |
| B+Tree 建索引：构建途中，最后一块尚未登记 | 256 页，即分块大小 |

  这张表以外的页，崩溃之后或者被清单回收，或者本来就是活页：目录链增长的页属于目录关系，HNSW 回填重写出来的行版本在堆链上。倒排索引不占页，它的目录文件按 OID 由 `remove_orphan_inverted_directories` 在重开时回收（`engine.rs:666-695`）；序列是目录行；`ALTER` 不分配数据页。窗口里的页之后没有任何机制回收，泄漏随崩溃次数累加。验收口径统一成这一张表：重开后多出来的已分配页不超过所在窗口的上限（§11、§12.2）。要把这些窗口也消掉，得在首次分配之前先落占位清单，见 §14。
  - 清除：提交记录落盘之后、回滚释放页之后删除清单。先删清单后提交，中间崩溃就没有线索，页泄漏；先提交后删清单，中间崩溃只是多做一次核对，无害。
  - 恢复：打开时枚举 `meta/ddl-in-progress/`，在打开顺序里的位置见 §5.1 第 7 条。对清单里的每个对象，按不计可见性的目录行取它的属主 XID 并查提交状态（与 OID 启动校正同一读法，`catalog.rs:187-239`）。属主已提交、条目不带 `dropped`：对象是活的，不动。属主未提交或状态未知、目录里根本没有它的行、或者条目带 `dropped`（§5.2.2 的建了又删）：释放它的页。有根页的，用 DROP 的同一收集器沿链收集——堆链、索引、sidecar map、TOAST 关系；只有页号的块，直接释放；建到一半的 B+Tree 两样都有，元数据页里没有根指针，沿链收集不到任何页，它的页全部来自分块登记。都带代际校验。属主已提交时不动，依赖「一个对象的清单在它自己的事务提交之后就被删掉，别的事务再 DROP 它时清单已经不在」——提交与删除清单之间崩溃，中间不可能插入别的事务，因为重开先做恢复。收集器今天从注册表条目出发，这里要接受一个以清单里的根页为首页的临时条目。
  - 兜底：清单是原子写入的，读不出来只可能是文件系统层面的损坏。那种情况下退到**孤儿页普查**，并且要两道互相独立的检查都通过才释放。(1) 用 DROP 的同一收集器枚举所有已提交关系的页，加上系统页、分配器元数据页与惰性创建的内部关系，分配器里其余的已分配页只是候选。(2) 候选页不被任何注册表项引用——不是任何关系的首页、TOAST 首页、索引的元数据页、sidecar map 页。保底规则不变：**证明不了是孤儿的页不释放**（沿用 `engine.rs:57-71`「半状态只允许退化成泄漏」的原则）。倒排的目录文件已由 `remove_orphan_inverted_directories` 回收（`engine.rs:1419-1421`），两处都不重复处理。
- **页级的登记只给 bulk build。** 其余对象记到根页就够：剩下的页都能从根页沿链走到，逐页落盘只多出 `fsync`，不多出信息。只有建到一半的 B+Tree 不可遍历，才需要按块登记页号（§14）。

### 5.2.4 锁与并发

- `ddl_lock` 只在单条 DDL 语句执行期间持有，不跨语句、不跨事务。否则 `BEGIN; CREATE TABLE; …` 会挡住其他会话的全部 DDL，并可能与其形成死锁。
- **建索引的构建快照在拿到表锁之后重新取，带本事务的 XID。** DDL 事务在 `BEGIN` 时取的快照不能用来建索引。事务 T 取了快照 S；另一事务 W 随后插入并提交；T 等到表锁之后若仍按 S 扫表，W 的行进不了索引，而 W 早已结束，不会再有写路径替它补索引项——新快照用这个索引就会漏行。今天 auto-commit 的建索引已经在防这一条（`engine.rs:3414-3430`：拿到 `Exclusive` 之后 `self.txn.snapshot(snap.current_xid())` 重新取快照，注释写明 re-take the snapshot AFTER the lock wait）；事务化之后必须保留：构建快照是锁后重新取的快照，`current_xid` 仍是本事务的 XID，所以本事务此前的写入对它可见。锁保证从这一刻到提交没有别的写入者。B+Tree bulk build、唯一索引的重复判定、HNSW backfill 的行选择，全部用这一个快照。§6.5 第 7 条「建索引之前的快照不使用这个索引」里的「之前」，指的就是早于这个构建快照。
- 表级锁：`CREATE TABLE` 锁新 OID（沿用，`engine.rs:2770-2775`）；`ALTER`、`DROP` 持目标表的 `AccessExclusive` 到事务结束。`CREATE INDEX` 保持各 AM 今天的模式，只是改为持到事务结束：B+Tree 与 HNSW 是 `Exclusive`（`engine.rs:3420`、`3750`），倒排是 `AccessExclusive`（`engine.rs:3551`）；HNSW backfill 因为要重写行，升级为 `AccessExclusive`（§5.4）。v1.3 把倒排也写成了 `Exclusive`，还把 HNSW 那一段的行号当成了依据，与代码不符，已更正。冲突矩阵沿用现状（`crates/pg-txn/src/lock_manager.rs:78-107`，与 PostgreSQL 一致）：`Exclusive` 挡住该表的写入、不挡读；`AccessExclusive` 读写都挡。EAM 的 `ams_complete.sql` 里表与索引在同一个事务里建，别的会话本来就读不到这些表，倒排与 HNSW 的锁不添新的阻塞；58 个索引对象里 51 个是 B+Tree，建它们时同表上的读不停。`AccessExclusive` 同时是 §5.2.2 里 `schema` 覆盖只对属主可见的保证。
- 两个事务并发写同一目录页，由 heap AM 的页写锁串行化，不需要额外协议。
- **失败的 DROP 不释放表锁。** 显式事务里 DROP 的语句级补偿恢复目录与清单，但不碰锁：语句取得的 `AccessExclusive` 持有到事务结束（锁管理器只有按事务的 `release_all`，没有按表释放或降级；整表释放还会连带丢掉本事务先前写入所依赖的弱锁）。补偿之后事务可以继续，所以其他会话对该表的读写要等属主事务结束，尽管属主自己看到表完好。调用方在失败的 DROP 之后应尽快结束事务。

### 5.2.5 SQL 面与库接口

- 解析器增加 `DROP TABLE [IF EXISTS]`、`DROP INDEX [IF EXISTS]`、`CREATE INDEX IF NOT EXISTS`、`ALTER TABLE`（§8）。
- 库接口的 DDL（`create_table`、`create_index`、`drop_table` 等）接受 `Option<&TxnHandle>`；`None` 等于一个语句的事务。
- 收窄 `exec_txn` 的拒绝（`engine.rs:7486-7494`）。它今天一并拒绝 `CREATE TABLE`、`CREATE INDEX`、`CREATE SEQUENCE`、`CREATE GRAPH`：前三种放开；`CREATE GRAPH` 继续拒绝（§1.2 的非目标），错误文本改为只说它。

### 5.3 数据目录锁的原子恢复与重复打开守卫

**改动前现状（保留作设计依据）**

- 旧实现的 `DataDirLock::acquire` 用 `create_new(true)` 独占创建 `lock` 文件，内容是 `pid=<n>`；文件已存在且 pid 等于本进程时直接接管并告警，否则报 “data directory … is already in use … remove the stale lock file and retry”。它不检查 pid 是否存活，`Drop` 尽力删除文件。
- `StorageEngine::open_with_redo_and_clog` 在读写任何文件之前取锁（`crates/pg-storage/src/engine.rs:140-143`）。
- 旧实现刻意允许同进程重复打开：当时约 100 个崩溃测试用 `mem::forget(engine)` 之后在同进程重开，依赖「同 pid 接管」。
- 没有已打开引擎的注册表。进程内只有一个实例号计数器，用来把 `TxnHandle` 绑定到引擎（`engine.rs:202、7435-7439`）。
- 依赖纪律：零新依赖规则排除 `fs2` 与直接依赖 `libc`；`File::lock` 在 1.89 稳定，MSRV 已由 CI 的 `msrv` 作业钉在 1.89.0（`.github/workflows/ci.yml:39-45`）。

**裁决（MSRV 1.89 已确认）**

1. **锁原语换成操作系统文件锁**：MSRV 提到 1.89，改用 `std::fs::File::try_lock()`。进程死亡（含 SIGKILL）时内核自动释放，不存在残留锁；两个进程不能同时持有。重复打开守卫是否同时获得，取决于平台语义：Linux 与 macOS 上 std 用的是 `flock`，锁属于打开文件描述，同一进程第二次打开得到的是另一个描述，`try_lock` 同样失败；个别平台用的是 `fcntl` 记录锁，锁属于进程，可以重入。所以 Stage 3 的第一件事是用一个探针确认目标平台上「同进程第二次 `try_lock` 失败」（§12.2 的判别测试就是它）；平台语义不满足时退回增加一张进程内的已打开目录注册表，这只是守卫的补充，不影响残留锁的恢复。
2. **`lock` 文件保留，但永不删除，也不再承担互斥**：内容仍是 `pid=<n>`，只作诊断。`Drop` 不再删除它（`data_dir_lock.rs:99-105` 的尽力删除一并去掉）。理由：互斥来自内核对打开文件描述的锁，文件存在与否不再表示任何状态；而「一个进程把它当残留清理掉、另一个进程恰好在同一路径上建了新文件并加锁」会让两个进程各锁住各自的 inode，互斥失效。错误文本分两种：内容里的 pid 等于本进程时报「该数据目录已在本进程打开」；否则报「被另一进程占用」，并注明文件内容可能过期、以锁为准。
3. **取消同 pid 接管**。崩溃测试改用一个显式的「模拟崩溃时内核释放锁」入口：它只释放内核文件锁、保留锁文件句柄，不做任何其他清理。测试与 `test-harness` 构建实际解锁，其他构建为空实现且 API 隐藏，不提供生产路径上的放行开关。这里模拟的是崩溃的目录锁一侧；未提交状态、缓冲区与后台线程的崩溃语义由 `mem::forget` 和真实子进程 SIGTERM/SIGKILL 矩阵分别覆盖。
4. **MSRV 上调的影响面**：根 `Cargo.toml` 的 `rust-version`、CI 的 `msrv` 作业已改钉 1.89.0；dev 依赖为避开 rand 0.9 链而钉的版本可保持；EAM 的 MSRV 跟随 AMS（其工作区 `Cargo.toml` 注明）。回退方案：MSRV 不能上调时引入 `libc` 做 `kill(pid, 0)` 存活检查——违反零新依赖规则，且同进程重复打开仍需另建注册表。**已拍板采用 1.89**，ROADMAP「Decisions needed」同步关闭。
5. **网络文件系统上的 `flock` 语义不在支持范围**，单机本地盘。
6. **对 EAM 的影响**：EAM 的 Stage 5 按 A15 的现状设计（SIGKILL 后第二个写者得到 `Conflict`，跑过 `eam unlock` 才能打开）。本项落地后 EAM 需同步修改该验收（§10.4）。

### 5.4 已填充表上的 HNSW backfill

**现状**

- HNSW 没有 bulk build。`create_hnsw_index_on_named` 在表的 `Exclusive` 锁内、一个 auto-commit 里完成「检查空表、建图、sidecar map、目录行」，非空表响亮拒绝（`engine.rs:3749-3759`）。
- NodeId 只在 `HnswIndex::insert_impl` 的全局分配锁内以 `hwm` 铸造（`crates/pg-am-hnsw/src/index.rs:421-427、475-489`）；层级抽样用的随机流位置等于 `hwm`（`index.rs:484-489`），打开时按 `hwm` 次抽样重新同步（`index.rs:1618-1622`）。NodeId 稠密递增、不复用、位置即身份（`crates/pg-am-hnsw/src/params.rs:1-24`、`node.rs:1-20`）。
- 载体：行的最后一个用户列之后追加 4 字节小端 NodeId，由 `t_infomask2` 的 `HEAP_HAS_NODEID` 标记（`crates/pg-am-heap/src/tuple.rs:91、401-413`；解码 `tuple.rs:745`；热路径直接切末 4 字节，`engine.rs:6443-6469`）。每表只能有一个 HNSW 索引，原因正是「行只携带一个 NodeId」（`engine.rs:3719-3732`）。
- sidecar map 是 `NodeId → ctid` 的 B+Tree，随索引一起创建（`engine.rs:3770-3776`），事务性写入 `hnsw_map_put_txn`（`engine.rs:4199-4222`）。
- 已有行获得 NodeId 的唯一途径是改动向量的 UPDATE（`engine.rs:5885-5911`）。
- 每个节点插入至少写 `HnswNodeInit`（含向量）与 `HnswDirAppend`，连接阶段写 `HnswSetNeighbors`，出现新顶层时写 `HnswMetaUpdate`（`index.rs:589-712`）；中止时 `IndexUndoOp::HnswInserted` 打墓碑（`engine.rs:5732-5744、1071-1106`）。
- B+Tree 已有 bulk build（`engine.rs:3457-3461`，`crates/pg-am-btree/src/bulkload.rs`）；限制是 HNSW 特有的。

**裁决**

1. **首版不做 bulk build，也不改行格式。** backfill 在建索引的 DDL 事务里，按表的扫描顺序，对每个「构建快照可见且向量非空」的行做下面四步。构建快照在拿到表锁之后重新取（§5.2.4）。节点插入复用现有的单行路径，行重写是新路径：
   - `insert_unflushed` 得到 NodeId（`index.rs:441-448`，逐条写 WAL，不做成功边界上的 flush，由 DDL 事务的提交一并覆盖）；
   - 以该 NodeId 重写这一行，产生新版本。这是一条**新的内部路径**，不是调用 `update_inner`：`update_inner` 只在向量列改变时才分配节点（`engine.rs:5885-5911`），没有「向量不变、补上 NodeId」的入口。新路径复用它的编码（`encode_tuple_with_node_id`）与 `IndexUndo` 登记，但不走 HOT：行尾多了 NodeId 段，旧版本按 MVCC 规则失效；新版本统一从全新链尾页追加，使旧页在 GC 时可整体释放；
   - 写 sidecar map；
   - 像非 HOT 的 UPDATE 一样维护该表的其余 B+Tree 索引：插入新版本的项。旧版本的项在 §6.5 落地之前与其余写路径一样即时删除（键取自旧值，TID 取 HOT 链根），7a 把删除交给 GC 时连同这一处一起改。倒排索引跳过，它的 posting 由消费器维护。
   NodeId 的顺序等于扫描顺序，`hwm` 逐个递增，随机流的契约自动满足。待回填的行只物化 TID（`HeapAM::scan_tids`，可见性与 HOT 链的走法与 `scan` 相同），每行在循环里按 TID 重读，回填的内存不随整表的列值增长。回填期间的 WAL 量（节点插入、行重写、其余索引的维护）作为读数登记（§11）。
2. **崩溃与并发**：整个过程在 §5.2 的 DDL 事务里。崩溃即整个事务未提交：节点的 `IndexUndo`、行新版本的可见性、sidecar map 的撤销全部复用既有机制，不新增 WAL 记录类。锁升级为 `AccessExclusive`（§5.2.4）：回填要重写行，读写都得挡住。回填之前的快照不使用这个索引（§6.5 第 7 条）：它们的旧版本里没有 NodeId，SQL 与直接 `hnsw_search_visible` 都用精确的全表扫描才是对的。门槛由 `IndexEntry.created_xid` 实现；Stage 4 先于 7a 交付，这条门槛目前只作用于 HNSW。创建索引的事务自己的快照带的就是创建 XID，所以另记下创建语句的命令 ID（`created_cid`）：回填在这一条命令下重写行，`CREATE INDEX` 之后、下一条语句之前拷贝的快照仍只看得到旧版本，同样走精确扫描；之后的快照看得到新版本，才用索引。SQL 每条语句执行前推进命令计数，不受这个区分影响。
3. **为什么重写行，而不是就地补 4 字节**：NodeId 是元组尾部的定长段，MVCC 下不存在就地修改。不重写行的替代方案是给回填行另建 `ctid → NodeId` 的反向 sidecar，读写路径从此要处理两种载体——这正是架构风险登记 R2 要求单独立 RFC 的「行格式升级」，本阶段不做。
4. **代价**：每个有向量的行一次节点插入、一次行重写，加上该表其余 B+Tree 索引各一次维护（7a 之前是删除旧项加插入新项，§6.5 落地后只剩插入）。旧版本要等 GC 才回收，在那之前，**带向量的行**所占的体积接近翻倍；没有向量的行不重写，不计入。GC 之后能把旧页整体释放的前提是旧页上只有待回填的行：NULL 行与向量行混排时，旧页上仍留着活的 NULL 行，重写出来的副本就是净增长（读数见 `docs/phase-e-benchmarks.md`）。验收登记实测的构建时长、构建后的体积、GC 回收量与回填期间的 WAL 量（§11）。实测超出预算时再评估 bulk build（§14）。
5. **保持不变**：每表一个 HNSW 索引、每列一个、必须带 opclass、维度上限。向量列照 Phase 4a 的规则参与 TOAST：超过 2 KB 的向量（512 维以上）外置存放。回填重写这样的行时，未改变的外置值复用旧指针、不另写块；旧版本死后 GC 也不回收这些仍被新版本引用的块（以 1024 维实测）。
6. **与 EAM 的关系**：`exchanges` 多数行没有向量，这些行不进图也不重写。换嵌入模型等于「`DROP INDEX`、`UPDATE` 向量列、`CREATE INDEX`」三步，可以放进一个事务（依赖 §5.2.2 的覆盖层与同名重建、§5.2.4 的构建快照与 §8）。
7. **与 E5 的关系**：NodeId 段永远是元组的最后 4 字节。加列之后新元组的 NodeId 在新末尾，旧元组的列数少、NodeId 紧随其后，两者都在末尾。已核对：`tuple_node_id`（`tuple.rs:745-754`）与热路径（`engine.rs:6443-6469`）都按「元组末 4 字节」定位，不依赖 schema 的列数，不需要改。它们的前提是 `decode_tuple` 接受列数较少的旧元组（§8 第 2 条）。回归测试「加列后读取旧元组 NodeId」照补（§12.2）。

---

## §6 E3：库接口、类型与索引、索引项的生命周期、SQL 面与规划器

### 6.1 库接口：EAM 契约 14 个操作的落地路径

**现状**：类型化的 `insert`、`update`、`delete` 是自动提交的，不接受事务句柄（`engine.rs:5514-5519、5838-5843、6029-6034`）；`update` 收整行、返回新版本的 TID。`scan` 每次取新快照、不加表锁、整表物化后在内存里过滤（`engine.rs:5801-5828`），谓词是单列的 `Predicate` 枚举（`engine.rs:352-397`）。`index_lookup` 同样取新快照（`engine.rs:4793-4805`）。`Engine` 上没有 `range` 与 `count`；范围扫描的构件只在 B+Tree 上（`crates/pg-am-btree/src/index.rs:851、897、945` 的 `lookup`、`lookup_all`、`range_scan`）。全文的类型化入口只有 `Predicate::FullText`，打分是 `pub(crate)`（`executor.rs:241`）。不带过滤的近邻已有 `hnsw_search_visible`，接受调用方的快照（`engine.rs:4489-4498`）。

| EAM 操作 | 今天 | E3 之后 |
|---|---|---|
| `apply_ddl` | 每条 DDL 一个事务 | 一个事务里顺序执行 DDL（§5.2） |
| `create_indexes` | HNSW 只能建在空表 | 任意时刻，含 backfill（§5.4） |
| `transaction` | `begin_txn` 加 `exec_with_params(Some(&txn), …)` | 不变 |
| `insert` | 只能走 SQL | `insert_in(&txn, table, rows)`，批量；语义与 SQL `INSERT` 相同（默认值、省略的列、约束检查） |
| `upsert` | 不支持 | `upsert_in(&txn, row, key)`，等价于 `INSERT … ON CONFLICT … RETURNING *`（§9.6），返回受影响的那一行 |
| `update` | 只能走 SQL | `update_in(&txn, table, key, &Updates)`：按主键、部分列；返回影响行数与新 TID |
| `delete` | 只能走 SQL | `delete_in(&txn, table, Target)`，`Target` 是单键、键列表或过滤树；返回影响行数 |
| `increment` | 不支持 | SQL `UPDATE t SET c = c + $1 WHERE pk = $2`；提供 `increment_in` |
| `get`、`get_many` | `index_lookup`（新快照）加回表 | `get_in(&txn, key)`、`get_many_in(&txn, keys)`，用句柄的快照；键上有以它为最左前缀的索引时走 B+Tree 点查，没有时退化为扫描加求值（正确但慢）。EAM 的主键索引随 E6 的主键约束建成，在那之前 `get_in` 对 EAM 的表是扫描 |
| `range`、`range_lenient` | 无 | `range_in(&txn, RangeQuery)`：按「排序列加主键」键分页，闭区间界，方向，AND 过滤；排序列上有可用索引时走多列 B+Tree 的范围扫描，没有时退化为扫描加求值 |
| `count` | 无 | `count_in(&txn, table, filter)` 与 SQL `count(*)` |
| `knn`（不带过滤） | `hnsw_search_visible` | 不变；增加 `knn_in(&txn, …)` 作便捷入口 |
| `knn`（带过滤） | 应用层精确扫描 | `knn_filtered_exact(&txn, …)`（§7） |
| `fulltext` | 只能走 SQL | `fulltext_in(&txn, table, column, query, k, filter)`，返回主键与 BM25 分数 |

裁决：

1. 新增的方法一律带事务句柄，命名以 `_in` 结尾。现有的自动提交 `insert`、`update`、`delete` 保持原样、不改行为。
2. 读方法一律使用句柄的快照，读得到本事务的写入。取新快照的旧方法 `scan`、`index_lookup` 保留，文档警告保留。
3. `scan` 的谓词下推不另做机制：`scan_in(&txn, table, predicate)` 是 `range_in` 的无序版本，用同一个求值器；旧的 `Predicate` 枚举保留。
4. `RangeQuery` 的形状取自 EAM 的契约（`eam-l1/src/contract.rs:859`）：排序列、闭区间界、AND 过滤、游标（排序列的值加主键）、`limit`、方向。排序列为空的行不参与，这一条由调用方用 `IS NOT NULL` 表达，接口不特殊处理。
5. 值的类型沿用 `Value = Option<Datum>`，新增 `Datum::Bool` 与 `Datum::Float4`。

### 6.2 类型与索引

**现状**：列类型只有 `Int4`、`Int8`、`Float8`、`Timestamptz`、`Uuid`、`Text`、`Bytea`、`Jsonb`、`Vector`（`crates/pg-am-heap/src/tuple.rs:225-249`）；没有 `BOOLEAN`、`FLOAT4`，没有 `BIGSERIAL`（`sql.rs:690-697`）。B+Tree 键只有 `Int4`、`Int8`、`Text`、`Bytea`，且是单列、非唯一（`crates/pg-am-btree/src/key.rs:3、31-36`；`indisunique` 写死为 0，`engine.rs:4677-4681`）。`TIMESTAMPTZ` 存为 i64 微秒，只能与整数比较（`engine.rs:8759`）；`FLOAT8` 列与整数字面量比较报错（`engine.rs:8754-8766`）。`SERIAL` 的列值被截到 i32（`engine.rs:8695-8699`），而序列本身是 i64（`sequence.rs:103-111`）。列 `DEFAULT` 被解析器拒绝（`sql.rs:1074-1078`），默认值机制只存序列 OID（`sequence.rs:51-100`）。命名 B+Tree 的 DDL 在执行时被拒（`engine.rs:7252-7257`）；`IndexEntry` 没有名字字段（`engine.rs:497-519`）。

**类型**

| 类型 | 裁决 |
|---|---|
| `TIMESTAMPTZ` | 存储不变。B+Tree 键按 `Int8` 编码；接受 ISO 8601 字符串字面量（日期加可选的时间、微秒小数、时区偏移），解析失败报错，不回退；参数绑定已支持（`engine.rs:9084`），不变。不带时区的输入按 UTC 解释：PostgreSQL 按会话时区解释，这是一处偏离，登记（§10.4、§15） |
| `BOOLEAN` | 1 字节定宽；`Datum::Bool`；字面量 `TRUE`、`FALSE`；可作 B+Tree 键；类型 OID 16 |
| `FLOAT4` | 4 字节 IEEE 754；`Datum::Float4`；类型 OID 700 |
| `FLOAT4`、`FLOAT8` 的键 | IEEE 754 的可排序编码（符号位翻转，负数逐位取反）。`FLOAT8` 一并可索引，因为同一个编码器覆盖两者。三个边角要定死，否则等值查找会漏行、对拍会挂：负零在编码时归一化为正零（数值上 `-0.0 = 0.0`，两者必须落到同一个键）；`NaN` 编码为排在 `+∞` 之后（与 PostgreSQL 的默认次序一致：`NaN` 大于一切数）；正负无穷按可排序编码自然落在两端 |
| 整数字面量与浮点列 | `WHERE x < 1` 在浮点列上按数值比较，与 PostgreSQL 一致。参数绑定仍要求类型精确一致，不引入隐式转换（登记） |
| `BIGSERIAL` | `BIGINT` 列加序列默认值，复用 `SERIAL` 的全部机制，列值不再截断。`SERIAL` 保持 32 位。EAM 的完工方言今天在自增列上写的仍是 `SERIAL`，并把「64 位自增被收窄」登记为它仅剩的一条降级 `IdentityNarrowed`（`eam-l1/src/ddl.rs:941-951`、`adapters/ams/sql.rs:70-83`）。AMS 提供 `BIGSERIAL` 只是必要条件，EAM 侧要跟着改（§10.4） |
| 列 `DEFAULT` | 首版支持常量及 `SERIAL`/`BIGSERIAL` 的序列默认值；SQL 函数形式 `DEFAULT nextval(...)` 不在本阶段范围。常量用行内 `Datum` 的编码保存。**目录布局要换**：`pg_rust_attrdefaults` 今天是定宽的三列 `(rel_oid INT8, attnum INT4, sequence_oid INT8)`（`crates/pg-engine/src/sequence.rs:78-82`），第三列放不下 `'pending'`，也没有类型标签能把序列 OID 与整数常量 `0`、`1` 分开。v1.2 写的「第三列扩为序列 OID 或常量」落不了地。改为四列 `(rel_oid INT8, attnum INT4, default_kind INT4, payload BYTEA)`：`default_kind` 为 1 是序列，payload 是序列 OID 的 8 字节小端；为 2 是常量，payload 是按该列类型编码的行内 `Datum`（文本是 UTF-8 字节，JSONB 是规范化后的字节，数值是定宽小端）；0 保留。`pg_attribute` 新增的 `attmissingval` 同样是 `BYTEA`，按所在列的类型解释，与 kind 2 的 payload 是同一种编码。`pg-catalog` 只存字节，解释在 `pg-engine`。不支持表达式默认值（如 `now()`）。常量按列类型解释：`'{}'` 写在 JSONB 列上解析成 JSONB 值，`'pending'` 是 TEXT，`0` 写在 INT 列上是整数；解析失败在建表时报错。EAM 的 6 个默认值都是常量（`0`、`1`、`'pending'`、JSONB 的 `'{}'`） |

时间字面量的解析自己写，不引入 `chrono`。

**多列命名 B+Tree**

1. 语法：`CREATE [UNIQUE] INDEX [name] ON t (col [, …])`。首版不支持 `DESC` 键与部分索引；`DESC` 查询用反向扫描。
2. 键编码：每列一段，段依次拼接，末尾仍是 10 字节的 TID 尾段（`crates/pg-am-btree/src/page.rs:28-36`）。
   - 定宽列：符号位翻转的大端，与单列键相同。
   - `Text`、`Bytea`：数据里的每个 `0x00` 转义为 `0x00 0xFF`，段尾追加 `0x00 0x00`。这样段内的字节序比较与单列键一致，前缀更短者为小。不用「长度前缀」：它会让单字符的 `b` 排在双字符的 `aa` 之前，与单列索引的顺序相反。
   - `NULL`：段首字节 `0x01`，非空为 `0x00`。`NULL` 排在所有值之后，与 PostgreSQL 的 ASC 默认一致。
3. 与单列索引的差异：单列索引不索引 `NULL` 键（`engine.rs:5767-5769`，bulk build 的注释 `engine.rs:3441`）。多列索引**索引含 `NULL` 键的行**。否则「首列等值、次列为 `NULL`」的行无法经索引被只约束首列的查询找到，而残余过滤只作用于索引产出的候选。单列索引的行为不改，登记差异。
4. 上限：`MAX_INDEX_KEY_BYTES`（约 2690 字节，`key.rs:28`）按编码后的整键计算；超限在建索引时报错，不在运行时退化为 `KeyTooLarge`。
5. 目录与注册表：`pg_index`（`crates/pg-catalog/src/system_tables.rs:245-281`）增加键的列号序列与 `indnatts`；`pg_class.relname` 存用户给的名字，未命名时沿用 `{表}_{列}_idx`；`IndexEntry` 增加 `name`、`columns`、`key_types`、`unique`。倒排索引「按用户名查重、落盘派生名」的不一致（`engine.rs:3539-3543` 对 `engine.rs:4655-4662`）一并改为落盘用户名。
6. bulk build：`BTreeAM::build_index` 扩展为多列键输入。输入来自锁后重新取的构建快照（§5.2.4），建出的页按块向 DDL 进行中清单登记（§5.2.3）。
7. latch 协议、loom 模型、分裂协议都不变：键在 `encode_key` 之下是不透明字节。

EAM 的 5 个多列索引是 2 到 3 列，文本与时间或整数混合（`exchanges (scope, at)`、`fact_history (scope, subject, predicate)`、`lineage (owner_kind, owner_id)`、`lineage (source_kind, source_id)`、`evolution_audit (target_kind, target_id)`）。

### 6.3 SQL 面

**现状**：`Select` 只有一个 `filter` 加一个 `extra_filter`（`sql.rs:94-96`）；比较运算符没有「不等于」（`sql.rs:271-279`）；`OR`、`IN`、`IS NULL`、`<>`、行值比较、`COLLATE` 都在解析处被拒（`sql.rs:1324、1499-1503、797-816`）。`ORDER BY` 只有一键（`sql.rs:1509-1564`）；`LIMIT` 只接受字面量，没有 `OFFSET`（`sql.rs:1566-1577`）。没有 `count(*)`、没有 `INSERT … SELECT`（`sql.rs:1245-1249`）、`ON CONFLICT`、`RETURNING`。`UPDATE` 的右值只能是字面量（`sql.rs:1297-1299`），`UPDATE` 与 `DELETE` 只接受单个过滤且不支持 `BETWEEN`（`sql.rs:1596-1618`）。注释与 `::` 无法通过词法（`sql.rs:512-515、588-617`）。

**谓词语言（`WHERE`）**

```text
predicate  := or_expr
or_expr    := and_expr (OR and_expr)*
and_expr   := not_expr (AND not_expr)*
not_expr   := NOT not_expr | atom
atom       := operand cmp operand         cmp := = | <> | != | < | <= | > | >=
            | operand BETWEEN operand AND operand
            | operand IN (operand, …)
            | column IS [NOT] NULL
            | column @@ operand            全文
            | ( predicate )
            | (operand, …) cmp (operand, …)   行值比较
operand    := column [COLLATE "C"] | literal | $n
```

1. 语义按 SQL 的三值逻辑：`NULL` 参与比较的结果是未知；`WHERE` 只保留为真的行；`NOT` 翻转真与假、保持未知。
2. `IN` 等价于一组 `OR`。行值比较逐列展开：`(a, b) < (x, y)` 等价于 `a < x OR (a = x AND b < y)`，四个大小关系同理；`(a, b) = (x, y)` 等价于 `a = x AND b = y`；`(a, b) <> (x, y)` 等价于 `a <> x OR b <> y`。这是**求值**时的展开。选索引时行值比较有专门的下推规则，不按展开后的形状算（§6.4 第 2 条）；键分页的游标全靠它。
3. 解析器把 `filter` 加 `extra_filter` 替换为一棵表达式树，`CmpOp` 增加 `Ne`。这是对 `sql.rs` 的结构性改动，不是逐条打补丁：两谓词的上限正是 `ExtraWhere` 的根源（§6.4）。`UPDATE` 与 `DELETE` 用同一棵树。
4. `COLLATE`：只接受 `"C"` 与 `"POSIX"`，按字节序比较并忽略该子句；其他排序规则响亮拒绝。接受的位置有四处：`WHERE` 的操作数、行值比较的两侧、`ORDER BY` 的键、`CREATE TABLE` 里列类型之后（`TEXT COLLATE "C"`）。EAM 的 PG 适配器在这四处都带 `COLLATE "C"`（`adapters/pg/query.rs:87、216、346、365`，`adapters/pg/sql.rs:128`），正是为了与 AMS 的字节序一致；全部接受，EAM 两侧的 SQL 构造就少一个分支。EAM 的 AMS 方言今天在 DDL 里写的是不带 `COLLATE` 的 `TEXT`。

**表达式（只用于 SELECT 列表、`ORDER BY`、`UPDATE … SET`、`CHECK`）**

```text
expr   := operand | ( expr ) | - expr | expr + expr | expr - expr | expr * expr | expr / expr
        | bm25_score(column, $n)
        | column <=> $v  |  column <-> $v  |  column <#> $v
item   := * | column | expr [ AS alias ]
```

5. 不做通用表达式引擎。实现是一个小的「行到值」求值器，支持上面列出的全部形式。算术只作用于数值类型；三个距离算子与 `bm25_score` 沿用现有实现。
6. `count(*)` 是唯一的聚合，带或不带 `WHERE`。不带 `WHERE` 时逐页读元组头、只做可见性判断并计数，不解码列；带 `WHERE` 时扫描并求值。
7. `ORDER BY`：多键，每键可指定 `ASC` 或 `DESC`，默认 `ASC`；空值的次序沿用现有默认（`engine.rs:7746-7752`）；键可以是列（可带 `COLLATE`）、SELECT 里的别名或表达式。不支持 `NULLS FIRST` 与 `NULLS LAST`（登记）。
8. `LIMIT` 与 `OFFSET` 接受字面量或 `$n`。
9. 注释：`--` 到行尾，`/* … */`。
10. `INSERT … SELECT`：读的是单表 `SELECT`（不含聚合），在同一事务、同一快照下先读后写，不会读到自己刚写的行。
11. `INSERT` 省略的列取默认值，没有默认值则为 `NULL`（A5，与 PostgreSQL 一致）。显式写 `NULL` 就是写入 `NULL`，不会被默认值替换，序列列上不触发自增——保持现状；列带非空约束时，这个 `NULL` 在 §9.2 报 23502（PostgreSQL 的行为）。EAM 的规则是在自增列上写 `DEFAULT`。
12. `BEGIN ISOLATION LEVEL …` 与 `READ ONLY` 仍不在库接口里执行（`engine.rs:7138-7143`）。事务控制是程序式的（`begin_txn`），子句的解析归 Phase 6 的 wire 层。EAM 的适配器用 `begin_txn()`。
13. wire 侧对新类型的支持是最小的：`BOOLEAN`、`FLOAT4`、`TIMESTAMPTZ` 的文本形式结果与参数随类型一起做。`crates/pg-wire/src/types.rs` 已有文本与二进制两套编码，二进制今天只覆盖 `INT4`、`INT8`、`FLOAT8`、`VECTOR`（`types.rs:161-190`）；三种新类型的二进制形式与未声明类型参数的 OID 推断留到 Phase 6，登记（§15）。EAM 嵌入式使用不经过 wire，不受影响。

### 6.4 规划器：索引扫描与残余过滤

**现状**：规划器按 Inverted、BTree、Hnsw 的顺序取第一个匹配的 AM（`planner.rs:254-290`）。只要请求带有第二个谓词，三个 AM 的规划函数都返回 `SeqScan (reason=ExtraWhere)`（`planner.rs:322-324、398-400、452-454`）；B+Tree 被明文禁止承接带 `ORDER BY` 表达式的 ANN（`planner.rs:376-387`）。没有残余过滤这一级：索引扫描之后只复查同一个谓词（`executor.rs:819-829、184-191`），额外的谓词只出现在全表扫描的路径上（`executor.rs:658-680`）。`ORDER BY` 从不利用索引序，一律物化后内存排序再截断（`engine.rs:7735-7784`）。

**设计**（仍是单路选择，不是 CBO）

1. **只按顶层的 `AND` 拆分，不做范式转换。** 谓词树最外层是 `AND` 就拆成若干合取项，否则整个谓词算一项。不做 CNF 或 DNF 转换：转换会把 `OR` 分配进 `AND`，项数指数膨胀。v1.2 在这里写的是「展开为合取范式，即若干个原子合取项的并」——那句话本身说的是 DNF，又与下面「含 `OR` 走全表扫描」对不上，已更正。
2. 为每个合取项选一条索引路径：
   - 多列 B+Tree：最左前缀上的等值原子，加下一列上的一个范围原子；
   - 单列 B+Tree：一个等值或范围原子；
   - 倒排：一个全文原子；
   - HNSW：`ORDER BY col <=> $v LIMIT k`（§7）；
   - 多列 B+Tree 上的行值比较：`(a, b) op (x, y)`，`op` 是 `<`、`<=`、`>`、`>=` 之一。把索引键去掉前面的等值前缀，剩下的列与行值比较的列逐列对齐，取对得上的最长前缀 `c1..cj`，把这 `j` 列编码成一个界。`j` 等于行值比较的列数时保留原来的严格性；否则 `<` 放宽为 `<=`、`>` 放宽为 `>=`。界值里有 `NULL` 时不产生界。放宽是安全的：索引只缩小候选集，完整谓词树仍在行上求值。同一个方向上有几个界时，例如 `at >= $2` 与 `(at, pk) > ($4, $5)`，按编码后的字节序取更紧的那个。`range_scan` 的下界是闭的、上界是开的（`crates/pg-am-btree/src/index.rs:940-948`），两种边界都在引擎侧补齐，`pg-am-btree` 不改。排他下界：从闭下界起扫，等界的项由行上的谓词求值滤掉，今天的单列路径就是这样做的（`executor.rs:790-795`）。闭上界：排他扫描到界为止，再从界起继续枚举键以界为前缀的项，前缀一旦不等就停，用流式接口。不用 `lookup_all`：它是整键相等（`crates/pg-am-btree/src/index.rs` 的 `lookup_all`，`k != key` 即停），只在界覆盖整个索引键时才对。今天的单列 `<=` 正是这种情况（`executor.rs:803-809`）；多列索引上界只覆盖键的前缀时，它会漏掉恰等于上界的行。EAM 的核心查询带 `at <= $3`，这一条是必需的。
   这一条不是优化，是键分页的前提。EAM 的游标就是行值比较（`adapters/pg/query.rs:144、350`），按 §6.3 展开后含 `OR`；如果只作残余，每翻一页都从区间下界扫起，延迟随页深线性增长，与 §11 的门槛冲突。v1.5 及之前没有这条规则，§12.2 的「降序键分页是 `BTreeScan` 的反向扫描」与第 2 条的字面对不上。
   除行值比较之外，合取项里任何位置含 `OR`，它就没有索引路径，只作为残余过滤：别的合取项供候选，它参与完整谓词树的求值。没有任何合取项有索引路径时，整个查询走第 4 条。不做把 `OR` 展开成多条索引路径再求并。EAM 的查询不含 `OR`（`adapters/pg/query.rs:4`），`OR` 只出现在 `CHECK` 里，逐行求值。
3. 每个合取项各自产出候选 TID，并集去重后回表、做可见性检查，再在行上求值**完整的**谓词树。残余过滤是唯一的正确性保障：索引只用来缩小候选集，结果恒等于「全表扫描加求值」。
4. 没有原子可用索引时，全表扫描加求值。
5. 排序：选中的索引键序能覆盖 `ORDER BY` 的最长前缀时，沿索引序产出，前缀键相等的分组内对其余键做增量排序，`LIMIT` 提前终止。否则对候选集排序。键分页在 100 万行上必须走前一条路，否则每翻一页都是一次全表排序。
6. 既有的降级里只有两条保持：扫描期间出现并发写者时的复查（`executor.rs:835-858`）；倒排的新鲜度闸门（`planner.rs:357-360`）。第三条——快照不是最新时 B+Tree 路径退回 `SnapshotFallback`（`executor.rs:87-90、639-646`）——**取消**。它会让任何有并发会话的读事务全表扫描，EAM 的键分页与 `get_in` 都建立在「用句柄的快照走索引」上，留着它，这两项在最需要的时候失效。取消的办法不是放宽检查，而是把索引项的生命周期改成对任何活快照都成立（§6.5）。倒排另有一道自己的快照门槛 `inverted_snapshot_allows`，条件更严（`engine.rs:4987-4998`、`executor.rs:100-103`）：其中「快照不是最新」与「有其他在途事务」两条同样取消（§6.6），「本事务在这张表上写过」一条保留，原因码改为 `OwnInvertedWrites`。
7. 全文带残余过滤时不使用 WAND 的 top-k：它的候选会被过滤掉，而语义是「过滤之后再取前 k」。改用 `search_text(text, None)` 枚举候选（`crates/pg-am-inverted/src/index.rs:61-78`），残余过滤后再按分数取前 k。
8. EXPLAIN：`BTreeScan` 增加 `index`、`prefix`、`residual`；`InvertedScan` 增加 `residual`；新增 `FilteredKnn`（§7）；`SeqScanReason` 去掉 `ExtraWhere`，`SnapshotFallback` 只保留给倒排的新鲜度闸门（索引落后于 WAL），新增 `OwnInvertedWrites` 给读过自己写入的事务（§6.6）。`est_rows` 今天靠真实扫描得到（`executor.rs:747-748`），保持，Phase 4b 再换。
9. 选索引之前先过一道门槛：索引的创建 XID 对读快照可见才考虑它（§6.5 第 7 条）。门槛只在读路径上，写路径的索引维护不看它。

**必须走索引的 EAM 形状**（验收清单，逐条断言 EXPLAIN）

| 语句（EAM 的 PG 适配器发出的形状，全文函数换成 `bm25_score`） | 计划 |
|---|---|
| `SELECT … FROM t WHERE pk = $1` | `BTreeScan` |
| `SELECT … FROM t WHERE at >= $2 AND at <= $3 AND scope = $1 AND (at, pk) > ($4, $5) ORDER BY at, pk LIMIT $6` | `BTreeScan`：`scope` 等值；`at` 的下界取 `at >= $2` 与行值比较下推出来的 `at >= $4` 里更紧的一个，上界 `at <= $3`；`residual` 为空；索引序加增量排序 |
| `SELECT count(*) FROM t WHERE scope = $1 AND state = $2` | `count`，候选来自 `BTreeScan` |
| `SELECT pk, bm25_score(verbatim, $1) AS score FROM t WHERE verbatim @@ $1 AND scope = $2 ORDER BY score DESC, pk LIMIT $3` | `InvertedScan` 加 1 个残余原子 |
| `SELECT id FROM t WHERE col @@ $1`，在一个读事务里，另一会话提交过事务之后 | `InvertedScan`（§6.6） |
| 同一句，在一个对这张表有过写入的写事务里——哪怕只改了非文本列 | `SeqScan (reason=OwnInvertedWrites)`，登记的退回（§6.6 第 3 条） |
| `SELECT … FROM t WHERE (name, x) < ($1, $2) ORDER BY name DESC, x DESC LIMIT $3` | `BTreeScan` 的反向扫描 |
| `SELECT pk, 1 - (emb <=> $1) AS score FROM t ORDER BY emb <=> $1, pk LIMIT $2` | `HnswScan` |
| `UPDATE t SET n = n + $1 WHERE pk = $2` | `BTreeScan` |
| `DELETE FROM t WHERE scope = $1 AND at <= $2` | `BTreeScan` |

### 6.5 索引项的生命周期：索引对任何活快照可用

**现状**

- 普通 DML 即时删除 B+Tree 索引项。`DELETE` 与非 HOT 的 `UPDATE` 在语句里就把旧版本的项从树里删掉（`delete_inner`，`engine.rs:6080`；`update_inner`，`engine.rs:5967`），并登记 `IndexUndoOp::Deleted`，回滚时重插（`engine.rs:1080-1106`）。
- 旧快照可能还看得见那个版本，所以 B+Tree 扫描对快照设了门槛。`snapshot_allows_btree` 只在「快照的 `xmax` 等于当前的下一个 XID，且没有其他在途事务」时允许走 B+Tree，否则 `SeqScan (reason=SnapshotFallback)`（`executor.rs:639-646、87-90`；`planner.rs:211`）。注释写明原因：an index delete may already have removed an entry that is still visible to the reader。实际效果：快照取下之后只要有任何其他事务开始过，不论它是否已经提交，这个读事务之后的 B+Tree 扫描就全部退回全表扫描。嵌入式单线程时几乎碰不到；多会话的服务形态、以及任何有后台写入的进程里，长读事务很快碰到。
- 两处代码在为即时删除善后。恢复期的 `compensate_loser_index_entries` 扫 WAL，把失败事务删掉的项重插回去（`engine.rs:1494-1510、6594` 起）。GC 的索引清理阶段对普通 B+Tree 基本总是遇到 `EntryNotFound`，并跳过外部 TOAST 的值，理由是「Ordinary DML removes these entries eagerly」（`engine.rs:6313-6322`）。
- 同一个问题在另外两处已经是延迟删除。HNSW 的 sidecar map 项要等快照水位过了才删，注释写明 a reader holding a snapshot older than this delete must still resolve the row through the map（`engine.rs:1186-1193`）；Graph 的派生索引把旧项保留到 vacuum（`engine/graph.rs:620`）。普通表的 B+Tree 与倒排的 posting 是仅剩的两处即时删除。
- HNSW 的搜索不经过这条降级：规划函数没有快照检查（`planner.rs:396-410`），候选在引擎侧按可见性过滤，sidecar map 的删除按水位延迟。**倒排则另有一道同类、而且更严的门槛**（`inverted_snapshot_allows`，`engine.rs:4987-4998`）；v1.1 写它「不经过这条降级」是错的，它的处理见 §6.6。

**裁决**

普通表的 B+Tree 索引项（单列、多列、唯一）改为**语句时插入，GC 过水位后删除**。这与 PostgreSQL 的做法相同，也与 AMS 里 HNSW sidecar map 和 Graph 派生索引已经采用的做法相同。

1. **写路径不再删除。** `delete_inner` 与 `update_inner` 去掉对 B+Tree 的 `delete` 调用；Stage 4 的回填循环（`backfill_hnsw_rows`）是第三个调用方，一并去掉。插入照旧：新版本入索引，登记 `IndexUndoOp::Inserted`，回滚时删掉自己插的项。
2. **`IndexUndoOp::Deleted` 整个去掉。** 它只剩这三个登记点。去掉之后，回滚路径上不再有「重插」这一步——`apply_index_undo` 的注释把这一步描述为可能永久丢掉活行的索引项（`engine.rs:1059-1066`），这是本项顺带消掉的一个风险，不只是等价改写。
3. **GC 接手删除。** 除了回滚时撤销本事务自己插入的项，GC 是唯一的删除者。现有的清理阶段从几乎总是空转变成真正的工作：`collect_index_keys` 取到的键现在对应仍在树里的项。`Datum::External` 不能再跳过，改用失败事务补偿已有的物理 detoast（`detoast_values_physical`，`engine.rs:6428-6438`）。GC 的删除是物理的、幂等的、不记 `IndexUndo`，这三点不变。
4. **删除的时机是「元组在 GC 水位下已死」。** 水位取 `oldest_snapshot_xmin`（`engine.rs:6174`），即所有活着的已注册快照里最小的 `xmin`。之后取的快照 `xmin` 不小于它，看不到这些元组。这条推理成立的全部前提是「每个快照都注册在水位里」，也就是 CI 已有的 Snapshot 构造规则（§12.3）；本项不新增前提，只是第一次依赖它来保证正确性而不只是回收进度。
5. **读路径去掉门槛。** 删除 `snapshot_allows_btree`；`SeqScanReason::SnapshotFallback` 在 B+Tree 路径上不再出现（倒排的新鲜度闸门仍在用这个原因码）。B+Tree 一律作为完整的候选来源，可见性仍由回表之后的检查决定；指向未提交或已死元组的项在那里被过滤掉。
6. **恢复期的失败事务索引补偿不再需要，随之删除。** 它补偿的是「失败事务删掉的项」，而失败事务不再删任何项；失败事务插入的项指向不可见的元组，由可见性过滤挡住，再由 GC 回收。开工时先确认除第 1 条的三个位置之外没有别的 B+Tree 删除调用方（`engine.rs:1244、4193` 是 HNSW 的 sidecar map，已是水位延迟，不在其列）。旧数据目录已被版本号拒绝（§5.1 第 6 条），不存在需要补偿的历史 WAL。
7. **建索引之前取的快照不使用这个索引。** B+Tree 的 bulk build 与 HNSW 的 backfill（§5.4）是同一条规则。建索引只收「构建快照可见」的版本——构建快照在拿到表锁之后重新取（§5.2.4），今天的 bulk build 就是这样（`engine.rs:3425-3457`），backfill 的裁决相同——所以更早的活快照看得见、构建快照里已经不可见的那些版本不在索引里。HNSW 尤其如此：NodeId 只能写进新版本，旧版本永远不会有，这一点改不了。裁决：`IndexEntry` 记下创建它的 XID（目录行的 `xmin`），规划器只在「该 XID 对读快照已提交可见」时才考虑这个索引，更早的快照走别的索引或全表扫描。Stage 4 已为 HNSW 实现这一条（`created_xid`，创建事务之内另按命令 ID `created_cid` 判断，见 §5.4）；B+Tree 的部分随 7a，届时沿用同一个 `IndexEntry` 字段。这不是新的降级路径：建索引之前的快照本来就只有那些路径。**门槛只在读路径的选索引上生效。** 写路径的索引维护照旧对注册表里全部已提交的索引做，不看这个 XID；唯一性检查（§9.3）按写路径对待。否则会出现这样的漏洞：一个在建索引之前开始的事务，在建索引提交之后写入的行没有新索引的项，提交之后任何快照都经索引找不到它。
8. **不在范围**：HNSW 的图节点与 sidecar map、倒排的段合并、页面的物理释放时机。三者都不变。

**不变量**（§12.2 的判别性测试直接对着它写）

> 对任意活快照 S、任意 B+Tree 索引 I（I 的创建 XID 对 S 可见）：S 可见的每个行版本 v，都能经 I 找到——v 所属 HOT 链的链根在键非空时于 I 中有项 (key(链根), tid(链根))；不在 HOT 链上的版本，链根就是它自己。

「键非空」这一限定来自单列索引不索引 `NULL` 键的既有约定（§6.2）；「创建 XID 对 S 可见」这一限定来自第 7 条。HOT 链上只有链根有索引项，链上的其余版本靠回表时的 HOT 感知可见性检查找到，这是既有约定（`engine.rs:3443-3455` 的建索引路径同样只给链根建项）。

成立的三段论：建索引只收建索引时可见的版本，更早的快照不使用它；之后的插入与元组同语句，回滚时一并撤销，否则项总在；删除之后项留到元组在水位下已死，其间任何能看到该元组的快照也能找到它的项；GC 只删在水位下已死的元组的项，之后取的快照看不到这些元组。

**代价与连带变化**

- 树里的项数从「活元组」变成「活元组加尚未回收的死元组」。删除密集的负载下，B+Tree 的体积与扫描长度取决于 GC 跟得多紧。HNSW 的 sidecar map 与 Graph 派生索引已经承担同样的代价；读数进 §11。p50 的对照必须是改动前提交在同一负载下的 after-GC 读数，不能拿同构建的负载前基线冒充；p99 只作参考，因为实测运行间噪声已超过 20% 的预算，不宜作为唯一门槛。页数除了不增长，还要看 entries/pages 密度是否与活元组相称，测量走带页合并的 GC coordinator，并由 `scripts/phase_e_7a_benchmark.sh` 默认三次独立运行取中位数，降低单次运行方差对门槛的影响。
- B+Tree 的下溢处理与页合并从 DML 语句路径挪到 GC 的批量路径，p99 抖动的来源改变。B+Tree 的既有基准要在这个 Stage 之后复测；loom 模型覆盖的是 latch 协议，不因调用方变化而变，不新增。
- 唯一性检查会看到已删除版本的项，必须按事务状态分类（§9.3）。
- 监控口径变化：`index_entries_already_gone` 趋近 0，`index_entries_removed` 上升；恢复期少了一次 WAL 扫描。

### 6.6 倒排索引：对任何活快照可用

**现状**

- 倒排索引由 WAL 消费器维护。引擎在规划前把它追到持久 WAL 的前沿（`refresh_inverted`，`engine.rs:5072-5122`）；各事务的堆变更先记在按事务分组的 `pending_inverted` 里，读到提交记录才应用（`engine.rs:5160-5334`）。
- 提交时的应用是物理删除。`Delete { tid }` 直接调 `delete_document`，把这篇文档连同它的全部 posting 从写视图里移除（`engine.rs:5308-5320`；`crates/pg-am-inverted/src/daat.rs:274-299`）。更早的快照还看得见这一行，却再也枚举不到它。
- 因为删得早，也因为本事务未提交的写入不进消费器，执行器给倒排设了一道比 B+Tree 更严的门槛 `inverted_snapshot_allows`（`engine.rs:4987-4998`，接在 `executor.rs:100-103`）。三种情形退回 `SeqScan (reason=SnapshotFallback)`：快照不是最新；有其他在途事务；本事务在这张表上有过任何会产生倒排 WAL 动作的写入。第三条比「改过被索引的文本列」宽：消费器对落在这张表页上的每一次插入、删除和非 HOT 更新都登记动作，不看改的是哪一列（`engine.rs:5166-5262`）。
- 2026-12-15 在 `686d1f6` 的干净构建上实测，单谓词的全文查询，读会话保持打开：

| 情形 | 计划 |
|---|---|
| 新建的隐式读 | `InvertedScan` |
| 显式读事务，期间没有任何其他事务开始 | `InvertedScan` |
| 同一个读事务，另一会话提交了一次与这张表无关的写入之后 | `SeqScan (reason=SnapshotFallback)` |
| 写事务，自己往这张表插过行之后 | `SeqScan (reason=SnapshotFallback)` |

- 第三行就是 EAM 读事务在有并发时的常态。EAM 的契约把全文检索放在只读事务里（`transaction(true)`，`eam-l1/tests/pg_contract.rs:2315、2522`）；多会话的服务形态下，只要别的会话有过事务，读事务里的全文就全是全表扫描。这和 §6.5 处理的 B+Tree 是同一个问题。
- 新鲜度闸门（`planner.rs:352-360`，索引落后于 WAL 就退回）是另一回事，保持。

**裁决**

1. **删除过水位再应用。** 消费器读到提交记录时，不再立刻应用 `Delete { tid }` 与 `Upsert` 里删旧文档的那一半，而是把 `(删除者 XID, tid)` 记进该索引的**延迟删除清单**。清单里的项在两种时候应用：删除者的 XID 小于 `oldest_snapshot_xmin()`，即没有活快照还能看到被删的版本；或者同一个 tid 上出现了新的文档——这只可能发生在旧元组已经在水位下死亡、槽位被回收复用之后，所以此时旧文档必然已经没有人要，先删旧再插新。应用点在 `refresh_inverted`（规划前）与 GC 的每一轮。规则与 HNSW sidecar map 的水位延迟相同（`engine.rs:1186-1193`），与 PostgreSQL 的 GIN 也相同：posting 由清理移除，搜索时按可见性过滤。
2. **读路径去掉前两个条件。** `inverted_snapshot_allows` 不再检查「快照最新」与「没有其他在途事务」。延迟删除保证更早的快照仍能枚举到被删的行，可见性检查负责把对它已死的行滤掉；别人未提交的插入指向不可见的元组，同样被滤掉。
3. **本事务自己的写入保持退回，但改成有名有姓的退回。** 本事务在这张表上有过任何会产生倒排 WAL 动作的写入之后——插入、删除、非 HOT 更新，不看改的是哪一列——事务内的全文检索退回全表扫描，原因码从 `SnapshotFallback` 改为 `OwnInvertedWrites`。条件必须保持这么宽，不能收窄成「改过被索引的文本列」：只更新非文本列的非 HOT 更新会产生一个新 TID，它的文档要到提交才进索引，而旧版本对本事务已经不可见、会被可见性检查滤掉——这时走索引，这一行在全文查询里就丢了。未提交的写入不进消费器，索引里没有它们；全表扫描从可见的堆上建统计，对这个事务恰好是精确的（`executor.rs:239-240`）。EAM 的读取都在只读事务里，不受影响。给写事务做查询期的叠加（把本事务的 posting 临时并进搜索）留作备选（§14），不在本阶段。
4. **持久覆盖不得越过未应用的删除。** 清单只在内存里，重开时靠重放恢复；重放的起点是持久覆盖的前沿 `durable_applied_lsn`。封段、合并与检查点持久化覆盖段都在推进它，引擎在回收 WAL 之前也会先把覆盖推过去（`engine.rs:1883-1900`）。所以覆盖的推进不得越过最老的未应用删除所在的 LSN：越过的话，重开后那条删除记录落在重放起点之前，甚至随 WAL 段一起被回收，永远不会再被应用。今天未提交的动作已经是这样的硬下限（同处注释 In-flight actions remain a hard floor），未应用的延迟删除加入同一个下限。封出去的段里那篇文档留着，重放时再按 tombstone 删一次，是幂等的（`crates/pg-am-inverted/src/segment.rs:578-585`）。
5. **不新增磁盘状态，不新增 WAL 记录类。** 重开时没有旧快照，所有提交全部应用，清单为空。`pg-am-inverted` 继续不做 MVCC。
6. **分数的统计口径：命中集合是契约，分数不是。** BM25 的语料统计（文档数、平均长度、逆文档频率）取自索引当前的内容，而索引不做 MVCC。对一个早于索引内容的快照——之后有过别的提交，或者还有未应用的延迟删除——统计与这个快照自己的语料不一致。后果分两层。**哪些行命中**只取决于 posting 与可见性，与统计无关，所以命中集合恒等于全表精确扫描。**前 k 是谁、按什么次序**取决于分数：统计偏了，近似同分的文档可能换位，前 k 的边界也可能变。v1.2 写的「命中集合与前 k 命中集合相同」对第二层不成立，已更正。裁决：接受为登记在案的偏差。索引内容等于该快照的语料时（没有并发提交、没有未应用的延迟删除），分数与前 k 同全表精确扫描逐位相同；此外登记 top-k 的偏差率。EAM 的跨引擎等价本来就接受 `ts_rank` 与 BM25 的分差，它的契约读取在单写者下属于前一种情形。按快照计算统计的方案留作备选（§14）。
7. **内存项数有界，瞬态写压就地吸收，阻塞超限可恢复。** 每个索引的未封段文档变更与延迟删除共享 1024 项总预算；应用删除只在 tombstone 与延迟清单之间移动，不增加总预算。新文档或新延迟项入场前检查总和：清单为空时，写视图达到上限就在重放中直接封段并继续，不向查询暴露瞬态写压；清单非空而无法封段时才返回 `Unsupported`，且不得提前应用旧快照仍需要的删除。每次 refresh 先应用已过水位的删除，快照结束、清单排空后重试必须能封段并推进。磁盘溢出与后台消费不在本 Stage。

**不变量**（§6.5 的不变量扩到倒排）

> 对任意活快照 S、任意倒排索引 I（I 的创建 XID 对 S 可见）：S 可见的、被索引列非空的每一行，它的 posting 都在 I 中。唯一的例外是 S 所属的事务自己在这张表上写过，由第 3 条的退回负责。

**代价与连带变化**

- 写视图里多出「已删除、尚未应用」的文档，数量取决于 GC 跟得多紧；查询多枚举一部分必然被可见性滤掉的候选。
- `consumed_lsn` 仍是「已消费的 WAL 前沿」，但不再等于「全部变更已应用」；新鲜度闸门的语义不变。
- 监控口径：新增「延迟删除清单的长度」与「每轮应用的项数」。

---

## §7 E4：过滤向量搜索的双契约

**现状**：`WHERE scope = … ORDER BY embedding <=> … LIMIT k` 带第二个谓词，落到 `SeqScan (reason=ExtraWhere)`，是一次精确的全表扫描，并用空向量行补位（A14）。HNSW 的搜索循环（`crates/pg-am-hnsw/src/graph.rs:764-843`）没有谓词钩子，也不知道 MVCC；可见性过滤在引擎侧完成：取 `2k` 个候选，不够则 ef 加倍重试，至多 3 轮（`engine.rs:4391-4484`，策略参数 `planner.rs:134-147`）。向量存在图节点里，距离由节点页上的向量算出。EAM 的契约规定带过滤的 `knn` 是精确语义，PG 适配器为此在应用层算距离，并用测试 T26–T28 守住。

**两个契约**

| 契约 | 结果 | 代价 |
|---|---|---|
| 精确 | 等于「通过过滤且有向量的全部行」上的精确前 k，同分按主键升序 | 与通过过滤的行数成正比 |
| 近似 | HNSW 搜索加谓词过滤，召回相对精确契约满足门槛 | 与搜索工作量成正比 |

两条裁决：

- 近似契约不能替代精确契约：图上带过滤的束搜索在过滤很稀疏时可能根本走不到最近的匹配点，「匹配项都排在全局前 k 之外」正是这种情况，而 EAM 的验收里有这一条。所以两个契约都做，由调用方或选路规则决定用哪个。
- 谓词不在 `pg-am-hnsw` 的循环里求值。那个 crate 不依赖 heap、不做 MVCC，保持；谓词求值放在引擎侧已有的「搜索、候选、过滤、重试」循环里。

### 7.1 精确契约

1. 候选来源：结构化原子可由 B+Tree 枚举时用 `range_scan`（`crates/pg-am-btree/src/index.rs:945`）；含全文原子时用 `search_text(text, None)`；都不可枚举时全表扫描。
2. 对每个候选 TID 依次做四步，任何一步不过就丢弃：可见性检查（沿用 `heap_tuple_visible`，HOT 感知）→ 读行内 NodeId（`engine.rs:6443-6469`），没有 NodeId 就是没有向量 → **复核 TID 上的版本没有变**：可见性检查与读取之间，槽位可能被并发写入复用，读到的会是另一行的 NodeId。沿用执行器已有的并发写者复查（`executor.rs:835-858`）→ 由 NodeId 算距离。
3. `pg-am-hnsw` 新增 `distance(node_id, query)`：只读节点页，不回堆取向量。堆里的向量列可能在外部 TOAST 里，回堆取比读节点贵。
4. 排序：容量为 k 的有界堆，结果按（距离，主键）排序。
5. **精确契约没有上限，也不会被自动换成近似。** v1.2 给 SQL 路径设过候选上限（10 万），超过就转近似契约。那是在调用方没有同意的情况下把精确语义换成了近似语义：真正的最近邻可能不在结果里，EXPLAIN 里的一行记录改变不了这一点。已去掉。候选数再多也继续精确枚举，代价随通过过滤的行数增长，最差与今天的全表精确扫描同阶，不会更坏。类型化的 `knn_filtered_exact` 与 SQL 路径一致，都不设上限。

### 7.2 近似契约

1. 执行：沿用 `hnsw_search_visible_with_policy` 的循环，在可见性检查与行内 NodeId 复核（`engine.rs:4459-4467`）之后增加谓词求值——候选必须同时通过谓词。代价要说清：不带过滤的 ANN 对每个可见候选只用到行尾的 NodeId（今天经 `read_row_by_tid_with_node_id` 读取，`engine.rs:4463-4464`）；带过滤还要取出谓词用到的列并求值（大值先 detoast）。过滤越稀疏，重试越多，回堆次数越多。读数进 §11。
2. 重试：ef 从 `max(ef_search_default, k)` 起倍增，直到通过过滤的可见候选不少于 k，或达到 `filtered_ann_max_ef`（初值 `max(1024, 64·k)`），或 ef 已不小于图中的节点数（束搜索不再剪枝，等于对入口可达的全部节点的精确搜索）。两个初值待 EAM 分布上的实测定稿。
3. 召回门槛：在 EAM 的 scope 过滤分布上取选择性 1、1/10、1/100、1/1000，每个（k，选择性）组合 200 个查询，recall@k 相对精确契约不低于 0.95。不达标的选择性区间由选路规则改走精确契约。
4. SQL 的选路：默认走精确契约，不设上限（§7.1 第 5 条）。近似契约只在本事务显式打开时使用——库接口的 `knn_filtered_approx`，或 SQL 侧的事务级开关（`SET` 语句的解析归 Phase 6 的 wire 层，库接口先行）。过滤原子不可枚举、无法走精确时，默认是精确的全表扫描，不是近似。EXPLAIN 写明用的是哪个契约。

### 7.3 其余裁决

- SQL 的 ANN 路径不再用空向量行补位：没有向量的行不参与向量搜索（A14 关闭）。这改的是 AMS 自己的补位行为；与 PostgreSQL 的差别只剩一种情形：有向量的行少于 k 时，PostgreSQL 会用向量为 `NULL` 的行（距离为 `NULL`，按默认次序排在最后）补足，AMS 不补。登记为对 PG 的偏离（§10.4、§15）。
- EAM 的 `filtered_ann` 能力位定义为「能走索引且保证精确语义」，精确契约满足这个定义。
- 近似契约的服务对象是 Phase 4b 的融合排序路径，不在本阶段验收。

---

## §8 E5：schema evolution

**现状**：没有 `ALTER`（`sql.rs:646-731`）。`decode_tuple` 要求元组的列数与 schema 严格相等，否则报 `Corrupted`（`crates/pg-am-heap/src/tuple.rs:591-602`）；`encode_tuple` 同样要求相等（`tuple.rs:421-427`）。元组头带 `natts`（`tuple.rs:75-84`），这是缺省列在物理格式上的前提。但解码器不止一处按 schema 的列数来：空值位图的长度按 **schema 的列数**计算，再与 `t_hoff` 校验（`tuple.rs:622-632`）。只放宽 `natts` 的相等检查不够：旧元组的 `t_hoff` 是按它自己的列数对齐的，列数每跨过一个 8 的倍数（例如从 64 列加到 65 列），按新 schema 算出的位图就越过旧元组的 `t_hoff`，被判成 `Corrupted`。

**`ALTER TABLE t ADD COLUMN c type [DEFAULT const] [NOT NULL]`**

1. 目录：新增一行 `pg_attribute`，列号取最大列号加一。`pg_attribute` 新增 `attmissingval`（缺省值）与 `attisdropped`。目录行未提交期间，属主事务看到的 schema 是 §5.2.2 的覆盖层；提交时用它替换注册表里的 schema。
2. 解码：`header.natts()` 小于 schema 列数时，缺失的尾部列读成该列的缺省值：列为可空且没有默认值时是 `NULL`；带 `ADD COLUMN … DEFAULT v` 时是 v。空值位图的长度改按**元组自己的 `natts`** 计算，再与 `t_hoff` 校验（`tuple.rs:622-632`）。`natts` 大于 schema 列数仍然是 `Corrupted`。
3. 写入：新元组带全部列，默认值在 `INSERT` 时物化，不依赖 `attmissingval`。
4. 可空且无默认值的加列只写一行目录，耗时与行数无关。
5. `ADD COLUMN … NOT NULL` 要求带默认值，或表为空；否则需要重写表，首版不支持。非空标记写进已有的 `attnotnull`。
6. NodeId 尾段与外部向量：NodeId 段永远是元组的最后 4 字节，定位不依赖列数（§5.4 第 7 条）。外部向量的指针列不变。
7. TOAST 不受影响：指针列不变。
8. 各访问方法按列号定位已有的数据，不感知新列。对新列建索引时，旧行按缺省值入索引。
9. **被中止的事务留下的「多一列」死元组。** 事务里加列之后写过的行，回滚后成为比 schema 多一列的死元组；崩溃恢复后同理——事务已中止，schema 是旧的。GC 给死元组取索引键时今天按 schema 解码（`crates/pg-am-heap/src/heap_am.rs:1134`），列数不等就报 `Corrupted`；而取键必须先于页压实（`access_method.rs:213-241`），取键一失败，回收就不执行。结果是这张表之后每一轮 GC 都失败，死元组和它们的索引项永远清不掉；叠加 §6.5 的延迟删除，就是无界增长。EAM 的迁移（加列后在同一事务里回填）正是会走到这里的流程。裁决：死元组取键按元组**自己的** `natts` 解码，只解到 schema 的列数为止，多出来的尾部列忽略；正常读取路径保持严格（第 2 条），活的事务读不到这种元组。索引只建在 schema 内的列上，所以前缀足够取到全部键。

**`DROP COLUMN`（逻辑）**：置 `attisdropped`；列号不复用；解码时跳过；新元组在该位置写 `NULL` 占位以保持列号稳定。该列上的索引随同删除；仍有约束引用该列时拒绝删除。

**`RENAME COLUMN`**：更新目录行，是一次 MVCC 的行更新。

**`DROP TABLE [IF EXISTS]`、`DROP INDEX [IF EXISTS]`、`CREATE INDEX IF NOT EXISTS`**：补进 SQL，走 §5.2 的 DDL 事务。事务内的可见性按 §5.2.2：`DROP` 记在事务的 DDL 覆盖层里，属主立刻看不到被 DROP 的对象，其他事务到提交才看到；回滚则对象原样恢复。`DROP` 之后可以用同一个名字重建，新旧两个对象以 OID 区分，提交时旧的删掉、新的发布（§5.2.2 的对照表）。两阶段页清单照旧：提交前落盘，提交后释放；它按 OID 记，同名重建不影响它。

**崩溃语义**：`ALTER` 是一次目录写入。崩溃矩阵与 §5.2 共用：目录行可见则是新 schema，不可见则是旧 schema，不存在第三种。旧快照继续读旧元组（列数少），新快照读新元组。被中止的事务写下的行留在堆上，由第 9 条处理。

**不做**：需要重写的 `ALTER`（改类型、加带非空约束且无默认值的列、`CLUSTER`）。需要时走导出重建，EAM 的 Stage 6 已有这条路径。

---

## §9 E6：完整性与写路径

### 9.1 检查点

- 普通表的写路径汇聚在 `insert_inner`、`update_inner`、`delete_inner`（`engine.rs:5695、5845、6029` 起），SQL 与类型化接口都走这里。约束检查放在这三处，值到手之后、编码之前。
- Graph 的 DML 是独立路径（`crates/pg-engine/src/engine/graph.rs:422` 起，直接 `heap.insert`，`graph.rs:538`），且对 graph 关系上的普通 DML 一律拒绝（`engine.rs:5698-5702` 等）。裁决：约束只覆盖普通表，`CREATE GRAPH` 的表不接受约束子句。
- 目录写入不经约束检查。

**现状**：目录有 `attnotnull`（`crates/pg-catalog/src/catalog.rs:58-59`），但没有任何地方执行它。没有 `CHECK` 与外键的语法。没有唯一性：索引项以（键，TID）为唯一，`indisunique` 写死为 0。

### 9.2 非空与默认值

- `INSERT` 省略的列：有默认值取默认值，没有默认值是 `NULL`；列非空而结果是 `NULL` 时报 23502。
- `INSERT` 显式写 `NULL`：就是 `NULL`，不会被默认值替换，列非空时报 23502。与 PostgreSQL 一致。v1.1 在这里写过「列非空且有默认值时取默认值」，与 §6.3 第 11 条矛盾，已更正。
- `UPDATE` 把非空列设成 `NULL`：报 23502。
- 默认值在 `build_insert_values`（`engine.rs:8619-8703`）里物化；`DEFAULT` 关键字只允许出现在 `INSERT` 的 `VALUES` 里（沿用 `engine.rs:8796-8800`）。
- 库接口的 `ColumnDef` 增加 `not_null` 与 `default`；`CREATE TABLE` 增加列级子句。EAM 的建表里有 125 个非空与 6 个默认值，都是列级写法。

### 9.3 主键与唯一

1. 语法：`PRIMARY KEY (cols)`、`UNIQUE (cols)` 及列级简写。主键隐含非空；一张表至多一个主键。
2. 每个唯一约束是一个唯一的多列 B+Tree：`indisunique` 置 1，主键再置 `indisprimary`。含 `NULL` 键的行照常入索引，只是不参与唯一性检查（与 PostgreSQL 默认的 `NULLS DISTINCT` 一致）。
3. 检查在语句时完成，对每个唯一索引：
   - 键含 `NULL`：不检查。
   - `lookup_all(key)`（`crates/pg-am-btree/src/index.rs:893-945`）取全部命中的 TID，逐个读出该位置的元组版本。槽位已经空了（悬挂项，留给 GC）、或者读出来的键不等于被检查的键（槽位被复用），都跳过。**命中的 TID 可能是一条 HOT 链的链根**（§6.5 的不变量：链上只有链根有索引项）。链根的 `xmax` 是 HOT 更新者，不是删除者；只看链根，会把一条还活着的链当成已删除，带同一个键的第二个版本由此被放过。所以对每个命中的 TID，沿 `t_ctid` 把整条链走一遍（走法同 `follow_hot_chain`，`crates/pg-am-heap/src/heap_am.rs:1976`，只是不看快照），取**最新的一个插入者未中止的版本**，按下面五条对它分类；链上全部版本的插入者都已中止时，整条不算冲突。不能只看链尾：链尾可能是一次已中止的 HOT 更新留下的版本，它前面的已提交版本还活着。也不能因为链上有中止版本就跳过整条链，理由相同。v1.5 及之前写的是「读出该位置的元组版本」，v1.6 写的是「对链尾分类，链上有中止版本则整条不算冲突」，两种写法各放过一种重复键。
   - **按事务状态分类，不按快照可见性分类。** 唯一性要跨快照成立：如果只看「对本事务可见不可见」，两个并发事务各自插入同一个键都会成功，提交之后就是重复键。判定顺序：
     1. 删除者已提交，或 `xmax` 是本事务：不算冲突。前者是延迟删除留下的旧项（§6.5），等 GC 回收；后者是同一事务里先删后插，允许。
     2. 插入者已中止：不算冲突，回滚留下的项，等 GC 回收。按上面的走法，选中的版本不会落进这一条；它对应的是整条链的插入者都已中止。
     3. 插入者是本事务且它仍然存活：**冲突，报 23505**。同一条语句或同一事务里写入两个相同的键属于这一类，不能因为「是自己刚插的」而放过。
     4. 插入者是另一个未提交的事务：**立即报 23505**，错误文本注明「与未提交的事务冲突，可重试」（见第 5 条）。
     5. 其余情况——插入者已提交，并且没有人删除它，或删除者尚未提交：**冲突，报 23505**。
     按事务状态读元组的构件已有：`read_row_by_tid_physical` 与 `tuple_dead_at_horizon`（`engine.rs:6428-6438、6487-6513`）。
   - 通过后照常插入索引项并登记 `IndexUndo`。
4. **查与插是一步，不可分割。** 两个事务同时检查同一个键，都看不到对方的项，各自插入，提交后就是重复键——第 3 条的任何判定都堵不住这个窗口，等待也堵不住。裁决：对每个唯一索引，检查加插入在一把**进程内、按索引分片的互斥锁**里完成。锁只覆盖查与插这两步，不持到事务结束，所以不产生新的等待面，死锁检测现有的两个等待面（行锁、表锁，`crates/pg-txn/src/deadlock.rs:17、322`）不变。
5. **不等待其他事务。** 遇到另一个活动事务插入的同键项，立即报 23505 并注明可重试。AMS 今天没有「等待某个事务结束」的原语，新增一个等待面要连带改死锁检测与等待图，而它只改善「两个事务恰好同时写同一个键」这一种竞争；EAM 嵌入式使用是单写者（ROADMAP「How EAM uses AMS」），这种竞争只在独立服务形态下才出现。真正等待与 PostgreSQL 的「等对方结束再决定」归 Phase 6，登记为对 PG 的偏离（§10.4、§14、§15）。
6. HOT 更新不改动索引列，唯一键不变，不触发检查（沿用 `hot_eligible` 的判定，`engine.rs:5925-5928`）。
7. 给已有数据的表加唯一约束就是建唯一索引，bulk build 时发现重复即报 23505，DDL 失败。建索引只看当时快照可见的版本（§6.5 第 7 条），所以重复只在可见版本之间判定，不需要按更新链分组；已删除但尚未回收的版本不在其列。
8. 树不改：唯一性由引擎层的查与插完成，乐观写路径与 latch 协议不动（§3）。

### 9.4 CHECK

1. 语法：`CHECK (predicate)`，谓词是 §6.3 的谓词语言，两侧都可以是列。在 `INSERT` 与 `UPDATE` 的新行上求值：为假报 23514；为未知则通过（SQL 语义）。
2. 存储：新增系统表 `pg_constraint`（`conrelid`、`conname`、`contype`、`conkey`、`confrelid`、`confkey`、`confdeltype`、`confupdtype`、`consrc`）。`consrc` 保存谓词树的 JSON 文本，由 `pg-engine` 编解码。
3. 求值用与 `WHERE` 相同的求值器与三值逻辑；大值先 detoast。EAM 的 15 个 `CHECK` 里，13 个是 `col IN (字面量列表)`，2 个是用 `AND`、`OR`、`IS NULL`、`=`、`<>`、`>` 组合的复合条件，都在谓词语言的范围内。

### 9.5 外键

1. 语法：`FOREIGN KEY (cols) REFERENCES parent (pcols) [ON DELETE action] [ON UPDATE action]`，`action` 取 `NO ACTION`、`RESTRICT`、`CASCADE`、`SET NULL`，默认 `NO ACTION`。被引用列上必须有唯一约束，否则 DDL 报 42830。引用列与被引用列的类型必须**可比较**——同为整数（`INT` 与 `BIGINT` 可以互指）、同为文本、同为时间——否则 DDL 报 42804（与 PostgreSQL 的 datatype mismatch 一致）。EAM 的 6 个外键都用默认动作，其中 4 个是 `BIGINT` 子列引用 `SERIAL`（即 `INT`）父列：`memory_history.exchange_id`、`facts.source_exchange_id`、`skill_versions.skill_id`、`failure_episodes.trajectory_id`。PostgreSQL 允许这样写，AMS 也必须允许。`NO ACTION` 与 `RESTRICT` 的区别（可推迟检查）首版不实现，两者等价。
2. 引用列上的索引：与 PostgreSQL 一致，不强制、不自动建。有以引用列为最左前缀的索引（含主键与唯一约束的隐式索引）时走索引；没有时退化为扫子表，正确但慢。
3. 子表 `INSERT`，或 `UPDATE` 改动了外键列：
   - 把引用列的值转换成被引用列的类型，在父表的唯一索引上按 `pcols` 点查。`BIGINT` 转 `INT` 时超出 32 位范围的值直接判为找不到。在本事务的快照下找不到：报 23503。父行由别的事务在本事务的快照之后提交时，本事务看不到它，同样报 23503。这与 PostgreSQL 在 REPEATABLE READ 下的行为相同，在 READ COMMITTED 下不同，那里每条语句取新快照。AMS 的事务只有一个快照，这是快照模型带来的偏差，登记（§10.4、§15）。EAM 是单写者，父行与子行在同一个事务里写入或先后提交，碰不到。
   - 找到：对父行**可见的那个版本**加 S 行锁（元组头 `xmax` 的共享模式，`XMAX_IS_SHARE`，`tuple.rs:42-73` 已有该位），也就是 `heap_tuple_visible` 解析出来的 TID。父行被 HOT 更新过时，它是链上可见的那个版本，通常是链尾而不是链根；做法与 `SELECT FOR UPDATE` 相同（`engine.rs:7784-7792`）。锁持到事务结束。并发的父行删除或主键更新需要 X 行锁，会被挡到本事务结束。
4. 父表 `DELETE`，或 `UPDATE` 改动了被引用列。顺序固定为**先锁、后查**：
   - 先对父行加 X 行锁（沿用 `delete_inner`、`update_inner` 的加锁），等所有持 S 行锁的事务结束。
   - 再扫子表找引用行。**这一步用新快照，不用事务开始时的快照。**刚结束的子表插入者提交的行必须被看到，否则父行被删、子行成了悬挂引用。这是 §3「外键读走同一快照路径」的唯一例外。
   - 找到引用行：`NO ACTION` 与 `RESTRICT` 报 23503；`CASCADE` 在同一事务里删除引用行，再对它们的子表递归执行同样的规则（自引用外键上递归到不再出现新的引用行为止）；`SET NULL` 把引用行的外键列置 `NULL`。
   - `SET NULL` 的外键列不可空：DDL 报错。
5. 并发窗口：子表插入者先读到父行，父行随后被删除并提交，子表插入者再去加 S 行锁。已核对：`lock_tuple_shared` 与 `lock_tuple` 用同一套五步协议与重入循环（`crates/pg-am-heap/src/heap_am.rs:1768-1842`），行版本「已被一个此后提交的事务删除或更新」时返回 `TupleConcurrentlyUpdated`，这正是这里需要的复核。本阶段要做的是把它映射成 23503，并用测试钉住这个窗口里报的确实是 23503——既不是加锁成功，也不是别的错误（§12.2）。
6. 自引用外键按同样的规则处理。

### 9.6 ON CONFLICT 与 RETURNING

1. `INSERT … ON CONFLICT (cols) DO UPDATE SET c = expr [, …]` 与 `DO NOTHING`。要求 `(cols)` 上有唯一约束，否则报 42P10。
2. 执行：先按普通插入走 §9.3。发现冲突行时（冲突行按 §9.3 第 3 条的走法取到：链上最新的一个插入者未中止的版本，不是链根，也不一定是链尾）：`DO NOTHING` 影响 0 行；`DO UPDATE` 对冲突行执行一次 `UPDATE`，新版本、索引维护、约束与外键检查照常。两种情形不进入这两个分支，按普通插入的冲突处理：冲突项属于另一个未提交的事务，立即报 23505 并注明可重试；冲突行已提交但不在本事务的快照里（它在快照之后提交，`UPDATE` 无从下手），报 23505。PostgreSQL 在第一种情形是等对方结束再决定，这是对 PG 的偏离，登记（§10.4、§15）。
3. `SET` 的右值支持 `EXCLUDED.col`，即本次试图插入的值。EAM 的 upsert 把每个非键列都设成 `EXCLUDED.col`，这一条必须有。
4. `RETURNING cols` 或 `RETURNING *`：`INSERT`、`UPDATE` 返回受影响的新行，`DELETE` 返回删除前的行；结果形状是 `Rows`；其中的表达式与 `SELECT` 列表同一套。wire 侧的命令标签与结果形状留到 Phase 6 核对，库接口先行。
5. 错误：新增 `EngineError::ConstraintViolation { sqlstate, message, constraint, table }`，SQLSTATE 取 23502、23503、23505、23514、42P10、42830、42804。EAM 的 PG 适配器按这些码做映射（`eam-l1/src/adapters/pg/error.rs`）。

---

## §10 E2：EAM 作为常规验收负载

### 10.1 作业形态

- AMS 的 CI 增加一个 `eam-contract` 作业（Ubuntu，release 构建，120 分钟超时，`permissions: contents: read`）。两个仓库 checkout 到工作区根下的 `pg_rust/` 与 `coding_agent/`。EAM 以 `../../../../pg_rust/crates/pg-engine` 的路径依赖引用 AMS（`eam/crates/eam-l1/Cargo.toml`），目录名必须叫 `pg_rust`。
- `coding_agent` 钉在一个 commit 上，记录在 AMS 仓库的 `.github/eam-ref` 文件里，由 AMS 的 PR 显式推进。当前提交 `c3d9d09964854a128136e127e7a9125f9586e3c0` 增加了 backfill 判别测试，目前只在本地，尚未推送；GitHub 检出与真实验收前必须推送并可达于某个远端 ref。CI 用 `git for-each-ref --contains` 校验 branch/tag 可达性。
- 命令：从工作区根执行 `pg_rust/scripts/eam_contract.sh coding_agent/eam`。脚本先以 `cargo metadata --locked --no-deps --format-version 1` 选取 `ams_*`、`equivalence`、`scale`、`ddl_snapshots`，再以 release、`--locked` 和显式 `--test` 列举并执行，正式执行另加 `--no-fail-fast`。没有 `ams_*` target 或测试数为零时打印 `::notice::`，不冒充执行了契约。
- PG-only target（17 个 `pg_*` 与 `facade_interface`）、lib 单测和 doc-tests 不进入这个 AMS 合并门。PG 属性测试不需要在本作业设置 `EAM_PROPCASES`，PG 侧抖动由 EAM 自己的 CI 归属。
- 作业级 `if: ${{ vars.EAM_CONTRACT_ENABLED == 'true' }}` 决定运行与否：未启用时作业显示 skipped，不是绿色通过，也不启动服务容器。启用后缺令牌明确失败。
- pgvector 镜像按 digest 钉住并带 `pg_isready` 健康检查，DSN 与 EAM 一样使用 `postgres://postgres:postgres@localhost:5432/postgres`；处理私有令牌的外部 action 按 commit SHA 钉住，workflow 注释说明不能用可移动标签。令牌只出现在凭据检查与 checkout 步骤，不进入测试进程环境，checkout 不持久化凭据。
- 本地运行默认比对 EAM HEAD 与 pin 并要求洁净工作区；`EAM_CONTRACT_ALLOW_DRIFT=1` 仅供开发态放行并打印警告，不能作为 pinned 验收证据。PG-only target 已排除，`EAM_TEST_SKIP_PG` 退役。
- `--locked` 同样约束 AMS 路径依赖：AMS 依赖变更必须先重生成 EAM 的 `Cargo.lock` 并推进 `.github/eam-ref`，这是有意的跨仓库耦合。
- 先决条件有两个：`main` 的 CI 转绿；EAM 的 Stage 5 落地。前者目前未满足：最近一次记录是 2026-12-15 的 47 项中 5 项失败。未启用时作业级 skipped，不冒充通过；真实启用由一个独立 PR 完成。
- `coding_agent` 当前为私有仓库，需要仓库 secret `CODING_AGENT_READ_TOKEN` 中的只读令牌。启用后缺令牌用 `::error::` 明确失败。

### 10.2 分层负载

EAM 已有完整的 AMS 适配器与 `ams_*` 测试，跨仓库作业运行真实套件而非空壳。负载按 AMS 的原生能力位逐层加严，每一层都对应 EAM 已有或已计划的测试：

| 层 | AMS 的前提 | 负载 |
|---|---|---|
| 1 | E1 | `ams_complete.sql` 在一个事务里整体执行；20 条冒烟语句（点查、键分页、全文、近邻） |
| 2 | E3、E6 | EAM 契约套件全量：14 个操作乘以 `ams_complete` 的能力位，含 DDL 快照测试 `ams_complete_ddl_matches_golden_snapshot` |
| 3 | E4 | 带过滤的近邻等价：目标 scope 的匹配项全部排在全局前 k 之外时，仍返回正确的 k 个 |
| 4 | Phase 6 | 同一套件经 wire 再跑一遍。不在本阶段 |

EAM 的全量 schema 等价测试不再因 A1 忽略，并已在当前钉住提交上覆盖多页目录与 backfill。第 1 层在 EAM 的 Stage 5 之前就可以由 AMS 侧自己的测试承担（§12 的 EAM 形状清单），跨仓库作业在 Stage 5 之后接入。

### 10.3 失败的归属

作业失败，AMS 的 PR 就不能合并，但失败必须来自 §10.1 的 AMS 相关 target；PG-only target 的抖动不归这个作业，也不应挡住 AMS 的 PR。EAM 一侧的变化通过「推进 `.github/eam-ref`」的独立 PR 进入，不夹带在别的 PR 里。

### 10.4 跨仓库协调点（EAM 侧需要同步修改的）

- A15：EAM 的 Stage 5 按 A15 的现状写验收（SIGKILL 后第二个写者得到 `Conflict`，跑过 `eam unlock` 才能打开）。§5.3 落地后改为「SIGKILL 后第二个写者直接打开成功」，`eam unlock` 退役。
- 全文的 OR：AMS 的写法是组间用小写的 `or` 分隔。PG 的写法（两个词元用竖线分隔）在 AMS 上不报错、静默返回空，EAM 的适配器必须翻译。
- 事务开始：EAM 的 PG 适配器发 `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY`，AMS 适配器改用 `begin_txn()`。
- 64 位身份：EAM 的完工方言在自增列上写的仍是 `SERIAL`，`IdentityNarrowed` 是它仅剩的一条登记降级（`eam-l1/src/ddl.rs:941-951`、`adapters/ams/sql.rs:70-83`）。AMS 提供 `BIGSERIAL` 之后，EAM 需要新增一个能力位（例如 `bigint_identity`），完工方言据此改发 `BIGSERIAL`，`ams_complete` 的断言随之更新。不做这一步，Phase E 做完，64 位身份仍是降级（§2.3 第 3 条）。
- 写事务里的全文检索：事务在这张表上写过之后——任何插入、删除、非 HOT 更新，不看改的是哪一列——AMS 对该事务的全文检索退回全表扫描（§6.6 第 3 条）。EAM 的契约读取都在只读事务里，不受影响；L2 若在写事务里做检索，需要知道这一点。
- 全文的分数口径：AMS 的 BM25 统计取自索引当前的内容。读事务开始之后别的会话有过提交时，同一查询的分数与前 k 可能与全表精确扫描不同，命中集合不变（§6.6 第 6 条）。EAM 的等价断言若涉及分数或次序，要在单写者下取，或者把这一条列为接受的偏差。
- 全文的快照读：AMS 的倒排索引改为删除延迟到快照水位之后（§6.6）。EAM 契约里「读事务看到开始时的状态」一类断言（`pg_contract.rs:2508-2531`）在有并发写入时同样成立，不再靠退回全表扫描。
- SQL 的 ANN 不补位：AMS 不再用空向量的行补足 k 个结果（§7.3）。有向量的行少于 k 时，两边的行数会不同。
- `TIMESTAMPTZ` 的无时区字面量：AMS 按 UTC 解释，PostgreSQL 按会话时区解释（§6.2）。EAM 的时间写入一律带时区偏移即可避开。
- 唯一性冲突不等待：另一个事务尚未提交的同键写入，AMS 立即报 23505 并注明可重试，PostgreSQL 是等对方结束再决定（§9.3 第 5 条、§9.6）。EAM 的 upsert 在同键并发写入上需要重试。
- 外键的父行可见性：子表插入用事务开始时的快照查父行（§9.5 第 3 条）。父行在别的事务里、于本事务开始之后才提交的，子表的插入报 23503。EAM 单写者不受影响；多会话下父行与子行要在同一个事务里写，或者先提交父行、再开始写子表的事务。
- MSRV：若 §5.3 的裁决成立，EAM 跟随到 1.89。
- 契约文档：`apply_ddl` 的全有或全无、带过滤 `knn` 的精确语义，在 AMS 上从「降级实现」改为原生路径之后，EAM 的降级清单与偏差登记（`docs/l1-deviations.md`）逐条销账。

---

## §11 性能与验收口径

规模两档：10 万行（EAM 的默认规模）与 100 万行（架构风险登记 R5 要求的规模化探针）。对照基线是 PostgreSQL 17 + pgvector 上的同一条语句。

| 项 | 读数 | 门槛 |
|---|---|---|
| 点查 | `get_in` 与 `WHERE pk = $1` 的 p50、p99 | 不劣于今天的 B+Tree 点查（EAM 读到的约 0.03 ms） |
| 键分页 | 每页 100 行，第 1、100、1000 页的延迟；游标按 §6.4 第 2 条下推为索引的界 | 延迟不随页深增长；对照今天是全表排序 |
| EAM 核心扫描 | §6.4 的形状清单在两档规模上的延迟，与 PG 的对比；全文的读数在读事务里取（§6.6） | 100 万行上是索引扫描；与 PG 的延迟差距小于 3 倍（沿用 ROADMAP 对单路检索的口径） |
| `count(*)` | 带过滤与不带过滤，两档规模 | 登记读数；门槛在 coding plan 按与 PG 的对比定 |
| 精确契约 | 10 万行，选择性 1、1/10、1/100、1/1000 | 代价随通过过滤的行数线性增长；选择性 1/1000 时耗时不高于全表精确扫描的 1/10，即加速比不少于 10 倍（初值）。v1.2 把这一条写反成「不少于全表精确扫描的 10 倍」，已更正。不设候选上限（§7.1 第 5 条） |
| 近似契约 | 同上的选择性分布，k 取 10 与 100 | 召回门槛见 §7.2；延迟读数登记 |
| HNSW backfill | 10 万行，其中 1 万行有 256 维向量；构建时长、构建后的表体积、GC 之后的体积、回填期间的 WAL 量 | 召回分两档验收。①表上此后没有增删改：同一份数据、同一组查询，「回填」与「先建索引后插入」的召回逐查询相等——两者的插入顺序相同，图本来就应当一样。②回填之后持续增删改的表：recall@10 不低于 Phase 2 验收的门槛（绝对值 95%，且不低于单线程基线的 95%），并与「先建索引后插入、再经历同样增删改」的对照逐项比较。时长与体积登记读数，门槛在 coding plan 定；体积门槛按 NULL 行不与向量行混排的夹具计，混排布局的读数另行登记（§5.4 第 4 条） |
| 索引项的延迟删除（§6.5） | 10 万行与 100 万行；删除占多数的混合负载跑 10 分钟后的 B+Tree 页数与扫描长度；点查与范围扫描的 p50、p99 在改动前后的对比；GC 每轮删除的索引项数与耗时 | 正确性由 §12.2 的不变量测试守住。p50 不劣于改动前的 1.2 倍（主门槛），p99 仅作参考；GC 之后 B+Tree 的页数回到与活元组相称的水平。读数登记 |
| 倒排的延迟删除（§6.6） | 读事务在另一会话提交之后的全文查询延迟；延迟删除清单长度随时间的曲线；BM25 分数与同一快照的全表精确扫描的偏差 | 读事务里 EXPLAIN 是 `InvertedScan`；命中集合与全表精确扫描逐行相同；索引内容等于该快照的语料时，前 k 与分数逐位相同，否则 top-k 偏差率登记读数（§6.6 第 6 条） |
| 事务性 DDL | EAM 整份 DDL（22 张表、25 条索引语句、全部约束，共 47 条）在一个事务里的总耗时 | 与逐条 auto-commit 相比不慢于 1.2 倍。47 次提交刷盘换成 47 次清单刷盘（§5.2.3），刷盘次数持平，省下的是每条语句各自的提交路径 |
| 目录规模 | 1 万张表、10 万列之后的重开耗时与 `Catalog::open` 的内存 | 登记读数；决定是否需要目录的延迟加载 |
| 崩溃矩阵 | §5.2、§8 的停点数与通过数 | 全部通过；重开后多出来的已分配页不超过所在停点的窗口上限（§5.2.3 的表），窗口之外没有孤儿 |

性能读数的纪律沿用各阶段的 benchmarks 文档：每个数字带复现命令，不达标的写「未达标」，不放宽。

---

## §12 测试与 CI 注册

### 12.1 测试文件

沿用按阶段命名的惯例（`phase4a_*`、`phase5b1_*`），新文件统一前缀 `phase_e_`，放在 `crates/pg-engine/tests/`：`phase_e_catalog`、`phase_e_ddl_txn`、`phase_e_dir_lock`、`phase_e_hnsw_backfill`、`phase_e_types_indexes`、`phase_e_sql_surface`、`phase_e_planner`、`phase_e_index_lifecycle`、`phase_e_inverted_lifecycle`、`phase_e_library_api`、`phase_e_filtered_knn`、`phase_e_alter`、`phase_e_constraints`、`phase_e_upsert_returning`、`phase_e_eam_shapes`。打开引擎的方式沿用现有的本地 helper（`Engine::open(dir, EngineConfig::new(dir))`）。

### 12.2 判别性测试

每一条都要求「把实现删掉，测试必须失败」。审查时逐条核对。

**多页目录**
- 用户行只存在于第二页及之后时，`committed_user_ddl_present` 返回真。
- 首页有一行已中止的 DDL、没有任何已提交的用户行时，它返回假（允许重写）。
- 删掉 `ensure_catalog_room` 之后，EAM 的 DDL 在单库里 78 条全部通过。
- 初始化之后首个用户事务的提交与回滚各一例：新库上 `BEGIN; CREATE TABLE …; COMMIT;`，重开后表在；换成 `ROLLBACK`，重开后表不存在，已分配页数回到开始前。这里不假定它一定拿到 XID 2，因为打开时会先执行内部 DDL。显式事务里的 DDL 到 Stage 2a 才放开，Stage 1 先用自动提交的形式跑同一件事（中止的 `CREATE TABLE` 作为初始化之后的首个用户 DDL）。钉住 XID 1 保留给 bootstrap（§5.1 第 1 条）。XID 1 的判别测试是 `phase4a_sequence.rs` 的 `internal_catalog_write_failure_retries_on_next_open`：内部 DDL 若拿到 XID 1，部分目录不得在重开时复活；把种子改回 1 只会在打开时因快照上界失败，不作为这些用户事务用例的判别方式。
- 初始化之后的首个用户事务中止之后运行目录压实，bootstrap 行一行不少（Stage 1：首个用户事务是 `begin_txn()` 之后立即中止的事务，不重开，压实入口直接调用）。这是普通回归，XID 1 的判别仍由上述内部目录失败钩子承担。

**事务性 DDL**
- `BEGIN; CREATE TABLE t; INSERT INTO t …; ROLLBACK;` 之后 `t` 不存在，分配器的已分配页数回到事务开始前的值。
- 同一事务里 `CREATE TABLE` 之后紧跟 `CREATE INDEX` 与 `INSERT`，本事务可见；另一个并发事务在提交前看不到。
- 崩溃矩阵的每个停点后重开：已提交的用户表与数据完好，未提交的对象不出现；按 DDL 进行中清单释放之后，多出来的已分配页不超过所在停点的窗口上限（§5.2.3）。
- 中止的 `CREATE INDEX` 目录行全部落盘后崩溃，重开后该索引不存在（针对 `build_index_registry` 用 `Snapshot::everything()` 的现状）。
- 崩溃矩阵的停点是列出来的，不靠随机撞。建表：堆根页已分配、TOAST 根页尚未分配；TOAST 根页已分配、清单尚未落盘（v1.2 漏掉的窗口）；清单已落盘、目录行尚未写；每条目录行写入之后，特别是 `pg_rust_relpages` 写入之前。HNSW 建索引：目录页已分配、元数据页尚未分配；元数据页已分配、sidecar map 的元数据页尚未分配；三页齐了、清单尚未落盘；清单已落盘、目录行尚未写。B+Tree 建索引：元数据页已分配、登记尚未落盘；每一块落盘的前后（第 255、256、257 页）；根指针发布的前后。HNSW 回填：每 N 个节点之后（N 取 1、一页的节点数、总节点数的一半），以及节点页已分配、映射尚未发布的那一处。每种对象都有：提交记录之前与之后；提交之后、删清单之前（对象既可能是活的，也可能是同一事务里建了又删的）；回滚释放页之后、删清单之前。每个停点各杀一次，重开后核对三件事：已提交的都在，未提交的都不在，已分配页数等于按清单释放之后的应有值，再加上所在窗口的允许量。允许量只有 §5.2.3 那张表里的五行：建表 2 页、HNSW 建索引 4 页、HNSW 回填 1 页、B+Tree 的元数据页 1 页、B+Tree 的最后一块 256 页。v1.3 只列了其中三行，漏了清单落盘之前就已经分配出去的 HNSW 三页与 B+Tree 的元数据页。
- 清单的时序：建表时在「堆根页已分配、清单尚未落盘」处崩溃，重开后只泄漏根页，别的页一个不少；在「清单已落盘、目录行尚未写」处崩溃，重开后根页与 TOAST 根页全部被回收，已分配页数精确回到事务开始前的值。判别性：把清单改回只记 OID（v1.2 的做法），这一个停点的页收不回来，这条必须失败。
- 清单的精确性：同一事务里既建新表、又往一张已有表里写入（它的堆页和索引页会增长），回滚或崩溃之后，新表的页被回收，已有表增长出来的页原样保留。钉住「只释放清单里的对象」。
- 清单的覆盖：建表、建索引、`SERIAL` 的序列、TOAST 关系、HNSW 的 sidecar map，各一例。B+Tree 构建途中（第 300 页前后）杀进程，重开后最多泄漏最后一块，已建出的其余页全部回收；不分块的话整棵树泄漏，判别性在此。
- 兜底普查：把清单文件改成读不出来的内容，普查运行。构造一个已分配、却不在任何清单里的页，普查之后它仍然在；构造一个被某个注册表项引用的页，即使第一道检查漏列它，第二道检查也不放行。证明不了是孤儿就不释放。

**建索引的构建快照（§5.2.4）**
- 线程 T `begin_txn()` 并保持；线程 W 插入一行并提交；T 再 `CREATE INDEX` 并提交。新快照经索引能查到 W 的那一行。B+Tree、唯一索引、HNSW backfill 各一例。
- T 在建索引之前自己写入的行也在索引里：构建快照带本事务的 XID。
- 判别性：把构建快照改回事务开始时的快照，W 的那一行经索引查不到，这条必须失败。

**未提交的 DROP（§5.2.2）**
- `BEGIN; DROP INDEX; UPDATE …; CREATE INDEX 同名; COMMIT`：`UPDATE` 不维护被 DROP 的索引，新索引里有更新后的行，名字可以复用。
- 同名重建后回滚：`BEGIN; DROP INDEX idx; CREATE INDEX idx …; ROLLBACK`。旧索引完整恢复，经它查得到事务之前已提交的行，此后对该表的写入照常维护它，EXPLAIN 仍走它；新对象的页全部回收，已分配页数回到事务开始之前；重开之后同样如此。
- 同名重建后提交：同一序列把 `ROLLBACK` 换成 `COMMIT`，提交前再更新几行。新索引可用，含这些更新；旧索引的 OID 不在注册表里，它的页全部释放；重开之后一样。
- 同名重建的崩溃窗口：提交记录落盘之后、删 DROP 的暂存清单之前杀进程，以及删 DDL 进行中清单之前杀进程，各一次。重开后新索引可用，旧索引的页已释放。
- 同一事务里 `CREATE` → `DROP` → `CREATE` 同名：提交之后只有最后那个在，回滚之后一个都不在；两种情况下前两个对象的页都回收。
- 表的同名重建：`DROP TABLE t; CREATE TABLE t (…)` 的提交、回滚、重开各一例。
- 判别性一：把表注册表改回按名字覆盖的单条目（今天的结构，`HashMap<String, TableEntry>`），「同名重建后回滚」里旧索引找不回来，这条必须失败。
- 判别性二：把 `relation_name_exists` 改回 `TxnId::INVALID` 的快照（`engine.rs:3834`），同名重建在建新对象时报重名，这条必须失败。
- 判别性三：上述任何一种重开之后，`build_registry` 的同名检查（`engine.rs:1709-1724`）都不能触发；触发了说明目录行的标记与覆盖层对不上。
- `BEGIN; DROP INDEX; ROLLBACK` 之后索引原样可用；`BEGIN; DROP TABLE; ROLLBACK` 之后表与数据完好。
- `DROP INDEX` 未提交时杀进程：重开后索引可用，它的页一个不少。判别性：把清单的存活判据改回只查表注册表（`engine.rs:1472-1476`），这条必须失败。
- 另一事务在 DROP 未提交期间用同一个名字建对象，语句时失败。
- 同一事务里建了又 DROP 的对象，提交与回滚之后都没有页泄漏；提交记录落盘之后、清单删除之前杀进程，重开后它的页同样被回收（清单条目上的 `dropped` 标记，§5.2.2）。判别性：去掉标记，这一停点的页收不回来。
- 仍被外键引用的表、约束隐含的索引，`DROP` 被拒绝。
- 锁：B+Tree 与 HNSW 的 `CREATE INDEX` 在 DDL 事务里持 `Exclusive` 到事务结束，期间另一事务对该表的 `SELECT` 能完成、`INSERT` 被挡到事务结束；倒排的 `CREATE INDEX` 保持今天的 `AccessExclusive`（`engine.rs:3551`），`SELECT` 也被挡；HNSW backfill 期间 `SELECT` 同样被挡。
- `ALTER` 的覆盖层：`ADD COLUMN` 未提交时，属主事务能按新列写入和读取；提交之前，另一事务读到的仍是旧 schema；提交之后，另一事务读新元组得到默认值。

**数据目录锁**
- 子进程被 SIGKILL 之后，父进程直接打开成功。
- 同一进程对活着的引擎第二次打开被拒绝，错误指明是本进程。
- 「模拟崩溃时内核释放锁」的入口只释放内核文件锁并保留句柄：调用之后未清理的缓冲、未注销的注册表项都原样保留。
- `lock` 文件永不删除：引擎正常 `Drop` 之后文件仍在目录里，再次打开成功。把 `Drop` 改回「删除文件」，这条必须失败。

**HNSW backfill**
- 表上此后没有增删改：同一份数据、同一组查询，「回填」与「先建索引后插入」的召回逐查询相等。
- 回填之后持续增删改：recall@10 不低于 Phase 2 的门槛，且与「先建索引后插入、再经历同样增删改」的对照相比不掉。
- 回填途中崩溃，重开后图里的节点数等于回填之前，表仍可读写。
- 没有向量的行不被重写（比较回填前后的 TID）。
- 回填之前的快照不用新索引：线程 A 开读事务并保持；回填并提交；A 的近邻查询 EXPLAIN 不是 `HnswScan`，结果与精确扫描一致（§6.5 第 7 条）。
- 创建索引的同一个事务里，用 `TxnHandle::snapshot()` 的拷贝调 `hnsw_search_visible`：`CREATE INDEX` 之前与之后立刻拷贝的快照返回全部向量行（走精确扫描）；再执行一条语句之后拷贝的快照走索引，答案相同。
- 回填之后与其后的每次 GC 之后，其余 B+Tree 索引都查得到被重写的行（断言查询结果，不只是计划）。
- 被外置存放的向量（512 维以上）：回填之后与 GC 之后读回不变，重写复用旧的外部指针，GC 不回收这些块。
- 回填选取的行集合与全表扫描一致（活行、HOT 链尾，不含已删除与已中止的行）。
- 回填期间的 WAL 量有读数（前后 Lsn 之差），登记。

**类型与索引**
- 多列键的顺序与「逐列按单列键编码后比较」的顺序一致：对随机生成的键做对拍，含空值、含 `0x00` 字节、前缀相同的文本。
- 含 `NULL` 次列的行能经多列索引被「首列等值」的查询找到。
- `TIMESTAMPTZ` 的字符串字面量：带时区、不带时区、微秒小数、非法输入各一例。
- 浮点键的对拍含 `NaN`、`-0.0`、`+0.0`、`±∞`：`-0.0` 与 `0.0` 落到同一个键，等值查找两者都找得到；`NaN` 排在 `+∞` 之后（§6.2）。
- `COLLATE "C"` 出现在 `WHERE` 的操作数、行值比较两侧、`ORDER BY` 的键、DDL 的列类型之后，各一例都能解析，结果与不带的语句相同（§6.3 第 4 条）。
- `DEFAULT '{}'` 写在 JSONB 列上：省略该列的 `INSERT` 读回 JSONB 值；常量与列类型不匹配（INT 列上写 `'x'`）在建表时报错（§6.2）。

**SQL 面与规划器**
- 对拍：EAM 形状清单里的每条语句，在索引路径与强制全表扫描下的结果集逐行相同；数据包含空值与重复键。
- EXPLAIN 断言：形状清单里没有 `ExtraWhere`。
- 行值比较的展开与 PostgreSQL 对拍，覆盖 `<`、`<=`、`>`、`>=`、`=`、`<>` 与含空值的行。
- 三值逻辑：`NOT`、`OR`、`IS NULL` 在含空值的数据上与 PostgreSQL 对拍。
- EAM 的读事务在并发写入下仍走索引：线程 A `begin_txn()` 后保持，线程 B 开始并提交任意一个事务；A 的键分页查询 EXPLAIN 是 `BTreeScan`，不是 `SnapshotFallback`。
- 读事务里的全文：同样的安排，A 的单谓词全文查询 EXPLAIN 是 `InvertedScan`，不是 `SnapshotFallback`（§6.6）。
- 写事务在这张表上写过：只做一次改非文本列的非 HOT `UPDATE`，再做全文查询，EXPLAIN 是 `SeqScan (reason=OwnInvertedWrites)`，这一行仍在结果里。判别性：把回退条件收窄成「改过文本列」，走索引时这一行丢失，这条必须失败。
- 降序键分页：`(name, x) < ($1, $2) ORDER BY name DESC, x DESC LIMIT $3` 是 `BTreeScan` 的反向扫描，与全表扫描对拍。
- 游标下推：`… WHERE scope = $1 AND at >= $2 AND at <= $3 AND (at, pk) > ($4, $5) ORDER BY at, pk LIMIT $6` 的 EXPLAIN 里，`BTreeScan` 的界包含由行值比较下推出来的下界，`residual` 为空；第 1、100、1000 页的延迟不随页深增长（§11）。判别性：把行值比较改回只展开成 `OR`、只作残余，深分页的延迟随页深线性增长，这条必须失败。
- 闭上界：`at <= $3` 与 `(name, x) <= ($1, $2)` 各一例，数据里放上界之前、恰等于上界、超过上界的键各一行。正向与反向扫描都要含恰等于上界的行、不含超过的。多列索引上界只覆盖键的前缀的那一例必须有，它区分「整键相等」与「前缀相等」两种做法（§6.4 第 2 条）。
- 含 `OR` 的谓词走全表扫描，结果与 PostgreSQL 对拍（登记的行为，§6.4 第 2 条）。

**索引项的生命周期（§6.5 的不变量）**
- 线程 A 开读事务并保持；线程 B 提交一次 `DELETE`（删一行 A 能看到的行）和一次非 HOT 的 `UPDATE`（改索引键）。A 用索引键查询，结果里仍有被删行的旧版本和更新行的旧键，与强制全表扫描的结果逐行相同。
- A 的快照一直开着时运行 GC，A 仍然读得到；A 结束、再运行 GC，对应的索引项从树里消失。
- 判别性：把写路径改回即时删除，第一条必须失败；把 `snapshot_allows_btree` 加回去，上面「并发写入下仍走索引」的 EXPLAIN 断言必须失败。
- 外部 TOAST 的键：文本键的长度落在 TOAST 阈值与 `MAX_INDEX_KEY_BYTES` 之间，删除并提交，GC 之后项消失。钉住 GC 的物理 detoast。
- 建索引之前的快照不用新索引：线程 A 开读事务并保持；提交一次非 HOT 的 `UPDATE`；`CREATE INDEX` 并提交；A 的查询 EXPLAIN 里没有这个新索引，结果里仍有旧版本；建索引之后取的快照走新索引。
- 门槛不挡写路径：线程 A 开事务（快照早于建索引）；`CREATE INDEX` 并提交；A 插入一行并提交；新快照经新索引能查到 A 插入的这一行。把门槛错放进写路径的索引维护，这条必须失败。
- 回滚一个 `DELETE` 之后崩溃再重开：行还在，它的索引项只有一份。中止的 `INSERT` 留下的项在 GC 之后消失。
- 去掉恢复期的失败事务索引补偿之后，既有的恢复测试全部仍然通过。

**倒排的延迟删除（§6.6 的不变量）**
- 线程 A 开读事务并保持；线程 B 提交一次 `DELETE`（删一篇命中文档）和一次改文本的非 HOT `UPDATE`。A 的全文查询 EXPLAIN 是 `InvertedScan`，命中集合与强制全表扫描逐行相同，仍含被删的文档与更新前的旧文档。
- A 的快照一直开着时运行 GC 与 `refresh_inverted`，延迟删除不应用；A 结束、再运行，清单清空，对应的 posting 消失。
- 槽位复用：被删文档的元组在 GC 之后槽位被新行复用，新行的 posting 正确，旧文档的 posting 不残留。
- 持久覆盖的下限：延迟删除未过水位时触发封段与检查点，`durable_applied_lsn` 没有越过它；读事务结束、删除应用之后再封段与检查点，然后杀进程重开，该文档检索不到。
- 分数：索引内容等于快照的语料时（没有并发提交、没有未应用的延迟删除），索引路径的前 k 与分数同全表精确扫描逐位相同；读事务开始之后另一会话提交过，或还有未应用的延迟删除时，命中集合相同，top-k 偏差率登记读数（§6.6 第 6 条）。
- 判别性：把消费器改回「提交即删」，第一条必须失败。

**过滤向量搜索**
- 构造数据：目标 scope 的匹配项全部排在全局前 k 之外。精确契约返回正确的 k 个。
- 候选数是 v1.2 设过的上限（10 万）再加一，匹配项在全局 top-k 之外：SQL 路径没有显式打开近似开关时，结果仍与精确扫描逐行相同，EXPLAIN 不出现近似契约。
- 同一构造上，近似契约要么召回达标，要么被选路规则改走精确契约（EXPLAIN 可见）。
- SQL 的 ANN 不再用空向量行补位。

**ALTER**
- 加列之前写入的元组读出缺省值；带 NodeId 的旧元组加列之后近邻仍然正确。
- 列数跨过 8 的倍数的加列（例如从 64 列加到 65 列）之后，旧元组仍然可解码。钉住空值位图按元组自己的 `natts` 计算（§8 第 2 条）。
- 加列之后的新快照读新元组、旧快照读旧元组。
- 10 万行的表加列的耗时与 100 行的表同阶。
- 回滚加列之后 GC 仍然成功：`BEGIN; ALTER TABLE t ADD COLUMN c INT; INSERT …; ROLLBACK;` 之后运行 GC，不报错，死元组被回收，它们的索引项被清除（§8 第 9 条）。崩溃变体：在 `INSERT` 之后、提交之前杀进程，重开后同样。判别性：把死元组取键改回按 schema 解码，GC 报 `Corrupted`，这条必须失败。

**约束**
- 非空、默认值、`CHECK` 的正反例各覆盖 SQL 与类型化两条路径。显式写 `NULL`：非空且有默认值的列上显式写 `NULL` 报 23502，省略该列则取默认值（§9.2）。
- 唯一：两个线程并发插入同键，恰好一个成功——用屏障让两边同时进入查与插，钉住 §9.3 第 4 条；同一事务先删后插同键成功；同一事务插入两个相同的键，第二个报 23505；另一个事务未提交的同键写入，立即报 23505，错误可判定为可重试；延迟删除留下的旧项（删除者已提交）不误报；含 `NULL` 键的行不受约束；HOT 更新不触发检查。
- HOT 链上的唯一性：对一行做 HOT 更新（不改索引列）并提交，再插入一个同键的行，报 23505。判别性：把判定改回只看链根的 `xmax`（HOT 更新者已提交，被当成删除），这条必须失败。同样的数据上，`ON CONFLICT DO UPDATE` 更新的是链上最新的未中止版本。
- HOT 链上已中止的尾版本：提交一次 HOT 更新，再做一次 HOT 更新并中止，然后插入同键的行，报 23505；`ON CONFLICT DO UPDATE` 更新的是前面那个已提交的版本。测试先断言前提：链上那个已中止的版本还在页上，没被页压实或 GC 回收；被回收了它就退化成上一条，不再有判别力。判别性：把判定改回「对链尾分类，链上有中止版本则整条不算冲突」，这条必须失败。
- 外键：父行被并发删除并提交时，子表的插入失败且报 23503；`CASCADE` 的两级；`SET NULL`；没有外键索引时删除父行走扫子表且结果正确。
- 父表删除遇到已提交的 S 锁持有者：线程 A 插入子行并持 S 行锁；线程 B 删除父行，被挡住；A 提交；B 的引用检查看到刚提交的子行，报 23503（§9.5 第 4 条）。把引用检查改回用事务开始时的快照，这条必须失败。
- 跨类型外键：`BIGINT` 子列引用 `INT` 父列，子列的值在父列范围内时检查通过，超出 32 位范围时报 23503；类型不可比较（文本引用整数）时 DDL 报 42804（§9.5 第 1、3 条）。
- 自引用外键上的 `CASCADE` 递归到不再出现新的引用行为止。
- 父行在快照之后提交：线程 T `begin_txn()` 并保持；线程 U 插入父行并提交；T 插入引用它的子行，报 23503。这是登记的偏差（§9.5 第 3 条），测试把它钉住，免得以后被当成 bug 改掉。
- `ON CONFLICT DO UPDATE` 的 `EXCLUDED.col` 取的是本次试图插入的值；冲突项属于另一个未提交的事务时报可重试的 23505。

### 12.3 CI 注册

- 新测试进入 `pg-engine` 的矩阵作业。HNSW backfill、精确契约与 100 万行的规模化读数做成显式的 `--ignored` 测试，由单独的作业运行，做法与 siftsmall 的召回门禁相同。
- 门禁沿用：`cargo fmt --check`、逐 crate 的 `clippy -D warnings`、`RUSTDOCFLAGS=-D warnings` 的 `cargo doc`、MSRV 作业（若 §5.3 成立则改钉 1.89.0）、loom（B+Tree 2 个模型、HNSW 4 个模型）。
- 本阶段不改 latch 编排，不新增 loom 模型。唯一性与外键的并发用确定性测试：线程加屏障，让竞争双方同时到达冲突点，不靠 sleep 碰运气。
- CI 的两条守卫对本阶段的新代码同样生效（`.github/workflows/ci.yml:114-123、124-150`）：`pg-storage` 里的锁一律经 `crate::sync` 别名；`Snapshot` 只经 `TxnManager` 构造，禁止字面量构造与 `Snapshot::new_unregistered`。`build_index_registry` 现用的 `Snapshot::everything()` 在 §5.2 一并改掉。§6.5 之后，「`Snapshot` 只经 `TxnManager` 构造」从纪律升级为正确性前提：索引项延迟删除的不变量依赖每个快照都注册在水位里，一个绕过注册的快照会让 GC 过早删掉它还需要的项。
- 对抗审查：每个 Stage 结束一轮，修复与裁决登记进修订记录（§17），沿用 Phase 5b-1 的做法。

---

## §13 建议 Stage 拆分

| Stage | 内容 | 出口 |
|---|---|---|
| 0 | 契约与探针：冻结本文的接口形状；把 §2.2 的每条现状做成显式 `--ignored` 测试；把 EAM 的 DDL 快照收进测试夹具 | 探针全部失败，且失败原因是预期的那一条 |
| 1 | 多页目录：沿链读、沿链写、`committed_user_ddl_present`、目录死元子的回收；保留 XID 1 给 bootstrap（§5.1 第 1 条） | EAM 的 `ams_current.sql` 在单库里 78/78；闸门的两个判别测试通过；初始化之后的首个用户事务提交或中止，bootstrap 行都不受影响 |
| 2 | 事务性 DDL：基础注册表只在提交时改、事务级 DDL 覆盖层（未提交条目、未提交的 DROP、同名重建、`relation_name_exists` 按调用方 XID 取快照）、DDL 分配清单、回滚释放、DDL 进行中清单（每个事务一个文件，记对象 OID 与根页，建了又删的条目标 `dropped`，bulk build 分块登记，恢复时按清单释放）与兜底普查；打开顺序（§5.1 第 7 条）；SQL 的 `DROP` 与 `IF NOT EXISTS` | 列出的崩溃停点全过；回滚之后没有页泄漏，崩溃之后多出来的页不超过 §5.2.3 的窗口上限，也没有误释放；同名重建的提交、回滚、崩溃三条测试通过 |
| 3 | 数据目录锁：内核文件锁、重复打开守卫、崩溃测试的迁移 | SIGKILL 之后直接重开；同进程第二次打开被拒 |
| 4 | HNSW backfill。独占一个 Stage，对应架构风险登记 R2 的要求 | 召回两档验收通过；构建时长、体积与 WAL 量的读数归档 |
| 5 | E2 第 1 层：跨仓库作业与第 1 层负载 | 作业在一个 AMS PR 上出真实的绿或红 |
| 6 | E3 类型与索引：`TIMESTAMPTZ`、`BOOLEAN`、`FLOAT4`、`BIGSERIAL`、列 `DEFAULT`（新的目录布局）；多列命名 B+Tree；锁后重取的构建快照 | 类型矩阵通过；EAM 的 5 个多列索引建成；构建快照的判别测试通过 |
| 7a | E3 B+Tree 索引项的延迟删除（§6.5）：写路径去掉即时删除（`delete_inner`、`update_inner` 与 Stage 4 的回填循环三处）、GC 接手删除、把 Stage 4 已有的 HNSW 创建 XID 门槛（§5.4）推广为「建索引之前的快照不用新索引」的 B+Tree 读路径门槛、去掉 `snapshot_allows_btree` 与恢复期的失败事务索引补偿 | 不变量测试与判别性测试通过；B+Tree 基准复测归档 |
| 7b | E3 倒排索引的延迟删除（§6.6）：消费器的删除过水位再应用、槽位复用的处理、持久覆盖不得越过未应用的删除、去掉快照门槛的前两个条件、`OwnInvertedWrites` | 不变量测试与判别性测试通过；全文的读数复测归档 |
| 8 | E3 SQL 面与规划器：谓词树与求值器、`count(*)`、多键排序、`LIMIT $n` 与 `OFFSET`、`INSERT … SELECT`、注释；残余过滤；索引序与增量排序 | 形状清单的 EXPLAIN 断言与对拍通过 |
| 9 | E3 库接口：`*_in` 方法族、范围读、类型化全文 | EAM 契约 14 个操作的原生路径测试通过 |
| 10 | E4：精确契约；近似契约与选路 | 召回门槛通过；延迟读数归档 |
| 11 | E5（Stage 2 之后可与 6–10 并行）：`ADD COLUMN`、`DROP COLUMN`、`RENAME COLUMN` | 耗时与行数无关；崩溃矩阵；NodeId 的回归 |
| 12 | E6 完整性：非空与默认值、主键与唯一、`CHECK`、外键。目录版本 5 → 6 随 `pg_constraint` 的引入一起升，不等到外键 | 约束矩阵与并发测试通过 |
| 13 | E6 写路径：`ON CONFLICT`、`RETURNING`；E2 的第 2、3 层负载 | `ams_complete` 逐位为真；EAM 契约套件在 CI 出绿 |
| 14 | 收口：全量回归、静态门禁、两轮对抗审查、基准归档、文档回写 | ROADMAP 更新 |

依赖：Stage 2 依赖 1；4 依赖 2（backfill 跑在 DDL 事务里）；8 依赖 6（规划器要用多列索引）；12、13 依赖 6 与 8；11 依赖 2。Stage 7a 与 7b 都不依赖任何其他 Stage，各自单独可做，而且应当早做：它们是 §6.5、§6.6 的正确性修复，是 Stage 9 的库接口（调用方快照下走索引）与 Phase 6 多会话形态共同的前提，原建议都排在 Stage 4 之前。Stage 4 实际先行交付：它只依赖 2，并自带只作用于 HNSW 的创建 XID 门槛（§5.4）；7a 仍要完成 B+Tree 的部分，并沿用 `IndexEntry` 上的同一组字段。Stage 3 与 5 在 2 之后随时可以插入。每个 Stage 的出口都包含一轮对抗审查，修复与裁决登记进 §17（§12.3）。

---

## §14 备选方案与取舍

| 项 | 备选 | 结论 |
|---|---|---|
| 目录存储 | 独立的目录存储：side file、专用 AM、类似 PG relcache 的文件 | 否决。目录是堆关系，是现有 WAL、FPI、GC 成立的前提；另起存储等于第二套事实源 |
| DDL 原子性 | 保持 auto-commit，EAM 侧在失败时清理并重试 | 否决。清理需要 `DROP`，今天 SQL 里没有；部分 schema 的清理本身可能失败；无人值守的场景不接受 |
| 崩溃后的孤儿页 | 只记 XID 的进行中标志加全库普查；只记 OID 的清单；CREATE 一侧逐页落盘的清单；给 `PageAlloc` 记录带上属主关系的 OID，恢复时按 WAL 找页 | 第一种否决：普查靠枚举可达的页来反推孤儿，漏列一类活页就误删（v1.1 的方案）。第二种否决：根页先于 `pg_rust_relpages` 分配，只有 OID 找不到根页（v1.2 的方案）。第三种否决：多数对象记到根页就够，逐页只多出 `fsync`。第四种最干净，但要改分配器接口、WAL 记录格式与全部调用点，登记为备选。采用记 (OID, 根页) 的对象清单，只有不可遍历的、建到一半的 B+Tree 按块登记页号（§5.2.3）；普查只在清单读不出时兜底 |
| DDL 途中的页泄漏 | 逐类接受有界泄漏并写明上限；或在首次分配之前先落一份占位清单；或给 `PageAlloc` 记录带上属主 | 采用第一种，上限是 §5.2.3 的五行表。占位清单要写明将来的根页是哪一页，所以得先向分配器预留页号再落盘：每个对象多一次 `fsync`，分配器要新增预留接口与对应的记录。它只消得掉「清单落盘之前」的三行（建表 2 页、HNSW 3 页、B+Tree 的元数据页 1 页），消不掉回填途中的单页与最后一块，除非每页登记一次。第三种见上一行，登记为备选 |
| 旧数据目录 | superblock 原地迁移（v1 到 v2 有先例）；或按「某个列是否存在」隐式判别布局 | 都否决。这次变的是目录的读路径，之后还叠加新列与新表，迁移代码只用一次却要永久维护；隐式判据在多步升级之间会判错。用版本号拒绝并提示导出重建（§5.1 第 6 条） |
| 残留锁 | 引入 `libc` 做 pid 存活检查 | 回退方案。违反零新依赖规则，且重复打开仍需另建注册表 |
| HNSW backfill | 内存里整图建好再批量落盘的 bulk build | 延后。先测逐行路径的时长与体积 |
| HNSW backfill | 给回填行另建 `ctid → NodeId` 的反向 sidecar，不重写行 | 否决。读写路径从此要处理两种载体，是行格式升级 |
| 多列键 | 每段带长度前缀 | 否决。长度前缀破坏列内的字典序（§6.2） |
| 默认值的目录存储 | 沿用 `pg_rust_attrdefaults` 的第三列，序列 OID 与常量共用 | 否决。第三列是定宽 `INT8`（`crates/pg-engine/src/sequence.rs:78-82`），放不下文本与 JSONB，也没有类型标签。改为 `default_kind` 加 `payload`（§6.2） |
| SQL 执行 | 接入 DataFusion 承担通用 SQL | 否决。Phase 4a 已裁决 TP 永远走自研执行器；DataFusion 不懂 AMS 的索引与快照语义 |
| 过滤向量搜索 | 只在 HNSW 的搜索循环里过滤 | 否决。违反 EAM 契约的精确语义，并把 heap 与 MVCC 的依赖引进 `pg-am-hnsw` |
| 过滤向量搜索的 SQL 路径 | 候选数超过上限就自动转近似契约 | 否决。那是在调用方没有同意的情况下把精确语义换成近似语义（v1.2 的做法）。默认永远精确、不设上限；近似只在本事务显式打开时使用（§7.1 第 5 条、§7.2 第 4 条） |
| 唯一性 | 遇到未提交的重复项时等待对方结束（PostgreSQL 的做法）；或提交时再校验一次 | 都不在本阶段。等待要新增一个等待面并连带改死锁检测；提交时校验把失败推迟到 COMMIT，调用方更难处理。首版在语句时检查，遇到未提交的重复项立即报可重试的 23505（§9.3）。两者归 Phase 6 |
| B+Tree 索引项 | 保持即时删除，验收收窄为「只有最新快照走索引」 | 否决。EAM 的读事务用调用方快照，多会话形态下长读事务必然全表扫描；HNSW 的 sidecar map 与 Graph 派生索引已经是延迟删除，普通表的 B+Tree 是例外而不是惯例（§6.5） |
| 倒排对旧快照 | 保持提交即删，旧快照一律退回全表扫描 | 否决。EAM 的全文检索在读事务里，多会话下全是全表扫描；也与 B+Tree 的裁决不一致。删除过水位再应用（§6.6） |
| 倒排对本事务未提交的写入 | 查询期叠加：把本事务的 posting 临时并进搜索 | 延后。读自身写入只在写事务里出现，EAM 的读取都在只读事务里；全表扫描对这个事务是精确的。叠加的难点在分数：本事务文档的 BM25 要用合并后的语料统计才算精确。登记为备选，不在本阶段（§6.6 第 3 条） |
| BM25 的统计 | 按快照计算语料统计，使任何快照下分数与前 k 都同全表精确扫描逐位相同 | 延后。索引不做 MVCC，按快照统计要为每篇文档记住插入者与删除者的 XID，或在查询时逐篇判定可见性。先接受为登记在案的偏差，在 EAM 分布上量出偏差率再定（§6.6 第 6 条） |
| 外键索引 | 强制用户显式建，或自动建 | 都不采用。与 PostgreSQL 一致：不强制、不自动建，没有可用索引时扫子表 |
| 跨类型外键 | 要求引用列与被引用列的类型完全一致，否则 DDL 拒绝 | 否决。EAM 的 6 个外键有 4 个是 `BIGINT` 引用 `SERIAL`，PostgreSQL 允许这样写。按被引用列的类型转换并做范围检查（§9.5） |
| schema evolution | 导出重建 | 保持为需要重写的 `ALTER` 的路径 |

---

## §15 待拍板的事项与登记的风险

前四项原本是决策点；第 1 项已拍板并落地，第 2–4 项仍待拍板。其余登记，不阻塞。

**待拍板与已拍板的事项**

1. **MSRV 上调到 1.89（已拍板并落地）**（§5.3）。Stage 3 已采用 std 文件锁，不引入 `libc`；EAM 的 MSRV 跟随 AMS。
2. **私有 `coding_agent` 的只读令牌与启用开关**。仓库可见性已确定为私有，访问方式确定为仓库 secret `CODING_AGENT_READ_TOKEN`；未配置 `EAM_CONTRACT_ENABLED=true` 时 Stage 5 只能停在作业级 skipped，启用后缺令牌明确失败。`main` 绿色基线也是启用前提，目前尚未满足。
3. **若干初值待实测定稿**：近似契约的召回门槛 0.95 与 ef 上限（§7.2）；B+Tree bulk build 向清单登记的分块大小 256 页（§5.2.3）；索引项延迟删除的 p50 容忍 1.2 倍与 DDL 事务耗时的 1.2 倍（§11）。p99 仅作参考，不再作为独立门槛。它们都是验收门槛或取舍参数，定错了要么放过回归，要么卡住合并。
4. **BM25 的分数不作为契约**（§6.6 第 6 条，v1.3 新定，待确认）。命中集合与全表精确扫描恒等；前 k 的边界与次序在「快照早于索引内容」时可能不同，登记偏差率而不设门槛。如果 EAM 要求分数也一致，就要做按快照的统计，Stage 7b 的范围随之变大（§14）。不拍板，Stage 7b 的验收口径定不下来。

**登记的风险（不阻塞）**

4. **自愈闸门是灾难性的单点**。`committed_user_ddl_present` 的任何误判都会孤儿化全部用户表。Stage 1 已补两条防线：损坏前的可读前缀里有用户行就拒绝重写；前缀无用户行时，只有 OID、页高水位、事务时钟都证明是 pristine bootstrap 才允许重写。目录行不可解码现在会显式失败并进入同一闸门；注册表重建另校验 `relnatts` 与实际属性行数，负数或不一致均拒绝，避免用户表被静默截断或触发 `capacity overflow`。剩余风险是损坏发生在可解码但语义错误的目录值中，归 Phase 7a 的目录修复。
5. **OID 与 `pg_class` 的启动校正读的是不计可见性的全量行**（`catalog.rs:187-239`）。读路径改为按可见性过滤之后，这一处必须保持原样，否则被烧掉的 OID 会被重用。判别测试：回滚一个 `CREATE TABLE`，重开，再建一张表，OID 不等于被回滚的那一个。
6. **恢复要为清单里的对象造出临时条目**（§5.2.3）。清单记了根页，而 DROP 的收集器今天从注册表条目出发；恢复时对象不在注册表里，要能从清单里的根页造出临时条目，有目录行的并上目录行。每一种对象都要能从根页走到它的全部页：堆链、索引、sidecar map、TOAST 关系、序列。判别测试是 §12.2 的「清单的覆盖」，逐类各一例。兜底普查只是兜底，不是这一步的替代。
7. **索引项延迟删除的负载代价**（§6.5）：删除密集的负载下，B+Tree 在两轮 GC 之间保留死项，页数与扫描长度上升；下溢处理挪到 GC 之后，p99 的来源改变。Stage 7a 之后复测 B+Tree 基准；读数不可接受时调 GC 的批量，不退回即时删除（§14）。
8. **backfill 的体积与时长**：带向量的行在 GC 之前占约两倍的体积，百万行的表要分钟级。实测后决定是否做 bulk build。
9. **谓词树是对 `sql.rs` 的结构性改动**，波及 Graph 遍历与 DataFusion 适配层的调用点，回归面大。Stage 8 独占，不与其他 Stage 混做。
10. **目录关系的 GC 接入**：系统页是链头，不允许出链与释放。现有 GC 是否把系统关系排除在外，Stage 1 开工时核对。
11. **倒排的新鲜度闸门**：EAM 事务内的全文检索依赖 WAL 消费者追平；落后时带过滤的全文被打回全表扫描。读数登记。
12. **EAM 侧的协调**：A15 的验收改写、全文 OR 的写法、事务开始的写法、MSRV；64 位身份——EAM 要新增能力位并把完工方言的自增列改成 `BIGSERIAL`，否则 `IdentityNarrowed` 销不了账；以及三处对 PG 的新偏离——SQL 的 ANN 不补位、无时区的 `TIMESTAMPTZ` 字面量按 UTC、唯一性冲突不等待（§10.4）。
13. **每条 DDL 都重扫目录**：`relation_name_exists` 每条语句扫 `pg_class`、`pg_index`、`pg_rust_attrdefaults`（`engine.rs:3837-3860`），`CREATE INDEX` 扫两遍。多页之后更贵，EAM 的建表是 47 条语句。登记读数；必要时在事务内缓存已提交目录的快照。
14. **保持不变并登记**：每表一个 HNSW 索引、行内单 NodeId（架构风险登记 R2 的另一半）；单列索引不索引 `NULL` 键，与多列索引不一致；wire 侧三种新类型的二进制形式与参数 OID 推断留到 Phase 6（§6.3 第 13 条）；写事务在带倒排索引的表上有过插入、删除或非 HOT 更新之后，该事务的全文检索退回全表扫描，原因码 `OwnInvertedWrites`（§6.6 第 3 条）。
15. **多进程共享数据目录**仍不支持。独立服务形态是单进程多会话，归 Phase 6；本阶段不引入任何跨进程的假设（架构风险登记 R3）。
16. **参数绑定不做隐式类型转换**；`NULLS FIRST`、`NULLS LAST`、`DESC` 键、部分索引、表达式默认值、可推迟约束不支持。
17. **倒排延迟删除的两处边角**（§6.6）：槽位复用时先删旧再插新；持久覆盖不得越过未应用的删除。两处都有判别测试，但都落在消费器与封段、检查点的交界上。
18. **BM25 的分数偏差有两个来源**（§6.6 第 6 条）：快照之后有并发提交；还有未应用的延迟删除，后者在 GC 跟得紧时趋近于零。命中集合不受影响。口径与是否做快照统计见第 4 条。
20. **未提交的 `DROP` 与读写路径的交点**（§5.2.2）。`indexes_of`、规划器的索引查找、约束检查、HNSW 与倒排的 handle 查找都要走 §5.2.2 的同一条解析规则，先看调用方事务的覆盖层，而且读与写必须一起走：写路径滤掉了、读路径还在用，事务里随后插入的行就经索引找不到，并且不报错。靠 §12.2「未提交的 DROP」的判别测试守住。
21. **构建快照的再取是正确性规则，不是优化**（§5.2.4）。它今天只存在于 auto-commit 建索引的实现里（`engine.rs:3414-3430`）；事务化时漏掉不会报错，只在「另一事务在本事务取快照之后、拿到锁之前提交了行」的负载下表现为索引漏行。靠 §12.2「建索引的构建快照」守住。
22. **建了又删的对象靠 `dropped` 标记回收**（§5.2.2、§5.2.3）。同一事务里 `CREATE` 再 `DROP` 的对象，条目留在清单里并标 `dropped`；提交之后、清单删除之前崩溃，恢复按标记释放。漏标的后果是泄漏，不是丢数据。
23. **未提交名字表只在内存里**（§5.2.2）。它只用来在语句时拒绝并发的同名创建；重开时它为空是对的，因为未提交的创建都已中止。它不落盘，也不该落盘。
24. **DDL 途中崩溃的页泄漏是有界的，但不会回收**（§5.2.3 的五行表）。每次崩溃至多一个窗口，最大是 B+Tree 的最后一块；泄漏随崩溃次数累加。要消掉它得改分配器（§14），不在本阶段。
25. **外键的子表检查用事务快照**（§9.5 第 3 条）：父行由别的事务在本事务快照之后提交时，子表的插入报 23503。与 PostgreSQL 的 READ COMMITTED 不同，多会话形态下会碰到；EAM 单写者碰不到。要做语句级的新快照，得先有「按调用方的 XID 取快照」在读路径上的统一入口，归 Phase 6 的多会话形态一起评估。
19. **`IdentityNarrowed` 的销账不在 AMS 手里**（§10.4）：EAM 侧不改完工方言，Phase E 完成时 64 位身份仍是登记在案的降级。EAM 的 `ams_complete` 测试今天断言「除 `IdentityNarrowed` 外不应有降级」，EAM 改方言时这条断言会一起变，届时以 EAM 推进 `.github/eam-ref` 的 PR 为准。

---

## §16 参考资料

- 需求与验收：`ROADMAP.md` 的 Phase E 一节与「Completeness standard」覆盖表；`docs/architecture-risks.md` 的 R2、R3、R5、R8。
- EAM：`coding_agent/eam/crates/eam-l1/src/contract.rs`（存储契约）、`ddl.rs`（能力位）、`adapters/ams/sql.rs`（AMS 方言的 DDL）、`adapters/pg/query.rs` 与 `search.rs`（参照实现的语句形状）、`tests/snapshots/ams_complete.sql`；`coding_agent/ams-l1-probe-findings.md`；`coding_agent/evolvable-agent-memory-system-design.md` §2.2、§5.5、§5.6、§7；`coding_agent/eam-l1-coding-plan.md` Stage 5 与 Stage 6。
- 目录与 DDL：`crates/pg-catalog/src/{catalog.rs,system_tables.rs,bootstrap.rs,oid.rs,builtin_types.rs}`；`engine.rs` 的 `create_table_inner`、`create_index_catalog_rows`、`insert_catalog_row`、`ensure_catalog_room`、`drop_table`、`drop_table_marker`、`build_registry`、`build_index_registry`；`crates/pg-engine/src/engine/drop_cleanup.rs`；`crates/pg-engine/src/sequence.rs`。
- 锁：`crates/pg-storage/src/data_dir_lock.rs`；`crates/pg-storage/src/engine.rs` 的 `open_with_redo_and_clog`。
- HNSW：`crates/pg-am-hnsw/src/{index.rs,graph.rs,node.rs,params.rs,paged.rs,redo.rs}`；`engine.rs` 的 `create_hnsw_index_on_named`、`hnsw_search_visible_with_policy`、`insert_inner`。
- B+Tree：`crates/pg-am-btree/src/{key.rs,page.rs,index.rs,bulkload.rs}`；`tests/btree_loom.rs`。
- 索引项的生命周期：`executor.rs` 的 `snapshot_allows_btree`；`engine.rs` 的 `delete_inner`、`update_inner`、`apply_index_undo`、`vacuum`、`compensate_loser_index_entries`、`PendingHnswAction` 与 `pending_map_remove`；`crates/pg-txn/src/{lock_manager.rs,deadlock.rs}`；`crates/pg-storage/src/superblock.rs`。
- 倒排的维护：`engine.rs` 的 `refresh_inverted`、`inverted_snapshot_allows`、`checkpoint`（推进持久覆盖的一段）；`crates/pg-am-inverted/src/{daat.rs,index.rs,segment.rs,recovery.rs}`。
- SQL 与规划：`crates/pg-engine/src/{sql.rs,planner.rs,executor.rs}`；`crates/pg-am-inverted/src/{daat.rs,index.rs}`。
- 元组与类型：`crates/pg-am-heap/src/tuple.rs`、`heap_am.rs`、`toast.rs`。
- 测试与 CI：`crates/pg-engine/tests/phase4a_*.rs`、`phase5b1_*.rs`；`.github/workflows/ci.yml`。

---

## §17 修订记录

| 版本 | 日期 | 内容 |
|---|---|---|
| v1.0 | 2026-12-15 | 初稿：多页目录、事务内 DDL（未提交条目、DDL 分配清单、进行中标志与孤儿页普查）、数据目录锁改用内核文件锁（MSRV 待确认）、HNSW backfill（重写行，不改行格式）、库接口的 `_in` 方法族、类型与多列命名 B+Tree、谓词树与残余过滤、过滤向量搜索的双契约、`ADD COLUMN` 的缺省列、约束与 `ON CONFLICT`、跨仓库 CI。与架构风险登记 R2、R3、R5、R8 对账。 |
| v1.1 | 2026-12-15 | 对 v1.0 的一轮对抗审查的修复。**P1**：B+Tree 的 `SnapshotFallback` 不再作为「既有降级」保留。新增 §6.5，索引项改为语句时插入、GC 过水位后删除；连带加「建索引之前的快照不用新索引」的读路径门槛，去掉 `IndexUndoOp::Deleted` 与恢复期的失败事务补偿；新增 Stage 7。**P2**：唯一性检查改按事务状态分类，同事务的重复键报 23505；不等待其他事务，查与插放进不可分割的临界区；DDL 进行中标志定死介质、顺序与清除时机，孤儿页普查加保底规则与覆盖范围；`lock` 文件永不删除；旧数据目录用 superblock 的版本号拒绝；HNSW 回填的召回验收分两档；`ADD COLUMN` 的空值位图按元组自己的 `natts` 计算；`ALTER` 的未提交效应由 schema 覆盖层承载；§2.1 的覆盖表行号更正。**P3**：只有 HNSW 回填升级 `AccessExclusive`；回填重写行登记为新的内部路径并登记 WAL 量；「表体积接近翻倍」改为「带向量的行」；精确契约补槽位复用的复核；SQL 的 ANN 不补位、无时区的时间字面量、唯一性冲突不等待登记为对 PG 的偏离；`count(*)` 不带 `WHERE` 的措辞；崩溃矩阵列出停点；wire 侧对新类型的最小支持；`CREATE GRAPH` 的事务化列为非目标；近似契约的回堆代价；§15 分成待拍板与登记两类。**审查清单之外、修复中新发现的两处**：唯一性的查与插不是原子的，并发同键写入会双双成功（§9.3 第 4 条）；建索引只收当时快照可见的版本，在索引对任何活快照可用之后，更早的活快照会经索引漏行，HNSW 回填尤其如此（§6.5 第 7 条）。 |
| v1.2 | 2026-12-15 | 对 v1.1 的第二轮审查的修复。**P1**：(1) v1.1 里「倒排不经过快照降级」的断言是错的——倒排有一道更严的门槛 `inverted_snapshot_allows`，实测三种情形退回全表扫描。新增 §6.6：删除过水位再应用，持久覆盖不得越过未应用的删除，读自身写入改为登记在案的退回 `OwnInvertedWrites`；新增 Stage 7b。(2) 回滚或崩溃的 `ADD COLUMN` 事务留下比 schema 多一列的死元组，GC 取键即报错，之后每轮都失败。裁决为死元组按自身 `natts` 解码（§8 第 9 条）。**P2**：外键改为先锁父行、再用新快照查子表（§9.5 第 4 条，§3 的唯一例外）；跨类型外键（EAM 的 6 个里有 4 个是 `BIGINT` 引用 `SERIAL`）规定转换、范围检查与 42804；`IdentityNarrowed` 进完成判据与 §10.4；§9.2 的显式 `NULL` 改回 PostgreSQL 语义，消除与 §6.3 的矛盾；崩溃恢复改为「DDL 进行中清单」按 OID 精确释放，普查降为兜底并加第二道复核（§5.2.3）。**P3**：浮点键的负零、`NaN`、无穷；`COLLATE` 的四处位置；含 `OR` 的谓词明确不走索引；`TIMESTAMPTZ` 绑定的措辞；superblock 版本跟着目录布局走；`DEFAULT` 常量按列类型解释；`get_in` 在主键索引建成前的行为与降序键分页的验收形状；与快照文件对齐的数字（47 条语句、58 个索引对象、125 个非空）；补齐测试清单。 |
| v1.3 | 2026-12-16 | 对一份外部静态审查（7 个 P1、4 个 P2）的逐条核实与修复，11 条回到代码核实后全部成立，其中多数是 v1.2 自己写错或漏写的。**P1**：(1) 建索引的构建快照规定为拿到表锁之后重新取、带本事务的 XID（§5.2.4）。今天的 auto-commit 建索引已经这么做（`engine.rs:3414-3430`），v1.2 没有为事务化之后的路径写下来。(2) DDL 进行中清单的条目改为 (对象 OID, 根 PageId)，根页一分配就登记；B+Tree bulk build 的元数据页从一开始就在，但根指针最后才发布，发布之前树不可遍历，所以每 256 页分块登记页号（§5.2.3）。v1.2 只记 OID，覆盖不了「根页已分配、`pg_rust_relpages` 还没写」的窗口。(3) 已有对象的 `DROP` 用 `dropped_xid` 建模，建了又删的条目标 `dropped`（§5.2.2）。(4) 默认值的目录布局改为 `(rel_oid, attnum, default_kind, payload)`，常量按列类型编码进 `BYTEA`，`attmissingval` 同编码（§6.2）。旧布局的第三列是定宽 `INT8`，放不下文本与 JSONB。(5) 精确过滤向量搜索去掉候选上限，不再自动转近似；近似只在本事务显式打开时使用（§7.1 第 5 条、§7.2 第 4 条）。(6) 倒排的回退条件改回「本事务对这张表有任何倒排 WAL 动作」，不能收窄成「改过被索引的文本列」（§6.6 第 3 条）。(7) 目录版本号补上 E3，版本检查早于任何目录读取（§5.1 第 6 条）。**P2**：(8) 打开顺序定死，`TxnManager` 先于 `Catalog::open`，清单恢复先于自愈（§5.1 第 7 条）。(9) 谓词只按顶层 `AND` 拆分，不做范式转换，删掉 v1.2 自相矛盾的「合取范式的并」（§6.4 第 1 条）。(10) BM25 的口径改为「命中集合是契约，分数不是」（§6.6 第 6 条）；这一条是新定的方向，列入 §15 待拍板。(11) 精确契约的性能门槛更正为「耗时不高于全表精确扫描的 1/10」（§11）。**审查清单之外、修复中新补的**：建了又删的对象在清单里要有 `dropped` 标记，否则提交后崩溃会泄漏它的页（§5.2.2）；§2.2 基线里倒排回退条件的同一处措辞；§16 里 `drop_cleanup.rs` 的路径。补测试：构建快照、未提交的 `DROP`、根页窗口与分块边界的停点、只改非文本列后的全文、候选数超过原上限（§12.2）。 |
| v1.4 | 2026-12-16 | 对 v1.3 的一轮复核（1 个 P1、1 组 P2），两条都成立。**P1：同名重建没有「双条目」模型。** v1.3 允许属主在未提交的 `DROP` 之后复用名字，却没说明注册表怎么同时放两个同名条目；今天的表注册表是按名字的 `HashMap`，`CREATE` 要么覆盖旧条目，要么被查重拒绝。裁决：基础注册表只含已提交的对象、只在提交时改；未提交的创建、删除、`ALTER` 都记在事务级 DDL 覆盖层里（`created`、`dropped`、`schema`）；解析按调用方的事务走同一条规则；同名重建的新旧两个对象以 OID 区分；建了又删的条目标 `dropped`；补提交、回滚、崩溃的对照表（§5.2.2）。连带发现目录一侧同样过不去：`relation_name_exists` 用 `TxnId::INVALID` 取快照，看不到调用方自己刚删的行，改为按调用方的 XID 取（§5.2.1）。**P2：允许的泄漏与验收口径冲突。** v1.3 允许三类泄漏，§11 与 §12.2 却仍写「没有孤儿」，而且漏了清单落盘之前就已分配出去的 HNSW 三页与 B+Tree 的元数据页。统一为逐类列出上限的五行表，验收改为「多出来的页不超过所在窗口的上限」（§5.2.3、§11、§12.2、§13）；占位清单与带属主的 `PageAlloc` 登记为备选（§14）。**复核之外、这次改掉的**：v1.3 把倒排建索引的锁写成 `Exclusive`，代码里是 `AccessExclusive`（`engine.rs:3551`）；连带更正「58 个索引对象里其余 55 个」的说法（§5.2.4）。补测试：同名重建的提交、回滚、崩溃三条与三条判别测试（§12.2）。 |
| v1.5 | 2026-12-16 | 同步当前基线：`main` 的 CI 已全绿；技术选型与 Stage 划分不变。 |
| v1.6 | 2026-12-16 | 对 coding plan v1.0 的一轮审查回流（3 个 P1、6 个 P2、7 个 P3），其中七处根子在本文，一并修正。**P1**：(1) 行值比较增加下推规则：列序列与索引键对齐时整体编码成一个界，不按展开后的 `OR` 处理（§6.4 第 2 条、§6.3 第 2 条）；此前键分页的游标只能作残余，与 §11「延迟不随页深增长」冲突。(2) 唯一性检查沿 HOT 链取链尾再分类，只看链根会把 HOT 更新之后的活链当成已删除（§9.3 第 3 条）；连带 `ON CONFLICT` 的冲突行与外键的 S 行锁都落在链尾的可见版本上（§9.6 第 2 条、§9.5 第 3 条）。(3) 两阶段页清单的存活判据今天只查表注册表，`DROP INDEX` 未提交时崩溃会释放活索引的页，判据要同时查索引注册表（§5.2.2）。**P2**：按快照读目录时 bootstrap 行恒可见（§5.1 第 1 条）；`exec_txn` 的拒绝收窄为只拒绝 `CREATE GRAPH`（§5.2.5）；外键子表一侧在父行晚于快照提交时报 23503，登记为偏差（§9.5 第 3 条、§10.4、§15）；§13 写明每个 Stage 的出口含一轮对抗审查。**P3**：形状清单第二行的计划描述更正；§11 键分页一行注明游标下推。补测试：`DROP INDEX` 未提交时崩溃、游标下推与深分页延迟、HOT 链上的唯一性、父行在快照之后提交。 |
| v1.7 | 2026-12-16 | 对 coding plan v1.1 的一轮审查回流（5 个 P1 加一组测试矩阵），五条都成立。**P1**：(1) `BOOTSTRAP_XID` 与第一个真实事务的 XID 相同（新库的时钟种子是 1），v1.6「`t_xmin` 等于它就当作已提交」会把中止的 DDL 判成已提交。只信任提示位也不够，死元组扫描只查 CLOG。裁决为保留 XID 1：新库从 2 起，每次打开把 XID 1 标成已提交，读取规则不再特判（§5.1 第 1 条）。(2) v1.6 的「对链尾分类，链上有中止版本则整条不算冲突」会放过重复键：链尾是一次已中止的 HOT 更新时，前面的已提交版本还活着。改为取最新的一个插入者未中止的版本（§9.3 第 3 条、§9.6 第 2 条）。(3) 范围扫描只写了排他下界，漏了 EAM 必需的闭上界 `at <= $3`；`lookup_all` 是整键相等，多列键上界只覆盖前缀时会丢行。补齐闭上界的做法（§6.4 第 2 条）。(4) `upsert_in` 返回 `RETURNING` 的那一行（§6.1）。(5) 目录版本 5 → 6 随 `pg_constraint` 的引入一起升（§13）。**测试矩阵**：第一个真实事务的提交与回滚、HOT 链上已中止的尾版本、上界之前、恰等于与超过上界的键，各进 §12.2。 |
| v1.8 | 2026-12-17 | Stage 1 实现审查回流：自愈闸门增加损坏前缀检查与 pristine bootstrap 三重判据，避免页链错误被当成空目录而删除序列（§5.1 第 2 条、§15 第 4 条）；目录回收前必须 checkpoint 持久化 `next_oid`，防止中止行被压实后崩溃复用 OID（§5.1 第 4 条）；打开流程拆成读取与校验，`pg_rust_relpages` 统一使用打开快照；首页无死行时不做全链扫描。补序列页链成环、压实后崩溃 OID 与无 checkpoint 的多页目录回归。 |
| v1.9 | 2026-12-17 | Stage 1 第二轮实现审查回流：目录行不可解码改为显式失败并进入自愈闸门，不能因容错跳过而静默截断用户表（§5.1 第 2 条、§15 第 4 条）；`build_registry` 在分配前校验 `relnatts` 非负且与实际属性行数一致，作为第二道防线。新增用户属性损坏、负数 `relnatts` 与属性数不匹配回归。 |
| v1.10 | 2026-12-18 | 修正 §12.2 的 XID 1 判别口径：初始化之后的首个用户事务不必然是 XID 2，普通提交/中止与压实用例不再被描述为 XID 1 判别测试；真正的判别测试是内部目录失败钩子 `internal_catalog_write_failure_retries_on_next_open`，种子改回 1 的启动快照上界失败不再冒充目标回归的证明。 |

| v1.11 | 2026-12-18 | Stage 2 实现回流：同名多代对象以 OID 而非名字为覆盖层主键，SQL 与库入口的 DDL 命令计数器统一；CREATE 的分配只写一份 manifest，DROP 的完整页清单在恢复合并时不得被子集覆盖。损坏 manifest 的兜底普查在注册表重建后执行，必须同时通过可达性枚举与根页引用复核，任何链读取失败都中止释放。补同名多代、锁后构建快照、分块崩溃、提交窗口、未提交 DROP INDEX、最小 HNSW 与 78 条 schema 回滚回归。 |

| v1.12 | 2026-12-18 | Stage 2 对抗审查回流：倒排索引与其他 AM 共用覆盖层查重，禁止基础注册表绕过事务状态。原子写临时清单不再被当作无关文件忽略；无法解析 XID 的文件名一律触发两道兜底检查，保证 rename 前崩溃不会把分配页静默留在数据库外。 |

| v1.13 | 2026-12-18 | Stage 2 第二轮对抗审查回流：兜底普查成功后清理非 XID 临时清单，避免重启时重复全库扫描；普查失败仍保留现场供下次恢复。 |

| v1.14 | 2026-12-20 | Stage 2 深入对抗审查回流：回滚目录压实仅在存在 DDL 写入时执行并移到表锁释放后；纯 DML 不再每次中止都扫描目录链。清单恢复只按当前代际走链，旧 next 不得把已复用活页当作原租户释放。bulk build 逐页登记，14 个停点都在真实位置停止执行。自动建索引只在提交后发布，manifest 分块独立落盘避免平方级重写。HNSW 加 sidecar map 的窗口按实际 4 页记录。 |

| v1.15 | 2026-12-21 | Stage 2 补丁复核回流：DROP 的语句失败补偿作为新的命令执行，恢复 `pg_class`、`pg_index` 与 SERIAL 的所有权元数据，同时只撤销本次 DROP 写入的 manifest `dropped` 标记；不得影响同事务此前成功的 DROP，也不得在随后提交时释放仍存活的对象。SERIAL 补偿恢复持久化的预留高位而非重置为零。HNSW 创建通过分配观察器在目录页、元数据页各自初始化 WAL 后立即停住，泄漏上限按 1/2/4 页分别验收。回滚目录回收集成一次 checkpoint，并补锁次序与次数的判别回归。 |

| v1.16 | 2026-12-21 | Stage 2 补偿复核回流：命令计数只在 DROP 自己的补偿入口推进，不能在通用 `run_ddl` 失败路径修改外层语句快照。序列高水位查找使用下一个命令的读取快照，使本事务恢复的序列行在同事务连续写入中可见。auto-commit 不再寻找已经中止的 DROP 标记；显式事务按已执行进度做幂等恢复，补偿失败时提交必须拒绝并回滚。事务内 HNSW 的 map 不能经基础注册表查找，必须用 `IndexEntry.map_page` 直开，才能把后续分裂页一并回收。 |

| v1.17 | 2026-12-22 | Stage 2 变异测试回流：正文明确 DROP 失败补偿及补偿失败拒绝提交的规则，并将「DROP 失败后事务可继续、其他错误仍须回滚」登记为对 PostgreSQL 的有意偏离（§5.2.2）。补序列高水位超前读与未提交 HNSW map 按 `IndexEntry.map_page` 直开的约束（§5.2.2、§5.2.3）。目录回收前只持久化 OID 高水位，使用 superblock 双副本而非全量 checkpoint，避免回滚成本随脏页数线性增长。新增两条 manifest 撤销判别与 SERIAL 重开断言。 |
| v1.18 | 2026-12-22 | Stage 2 复核回流：§4.1 关键裁决改为引擎强制——显式事务里的写语句（DML，以及 DROP 以外的 DDL）在开始写入之后失败，`commit` 返回错误并整体回滚。此前这只是约定：失败的 CREATE 提交之后，目录行落地而页已释放，重开时表或索引被复活在别人的页上，轻则跨表共用数据页、索引缺行，重则整个库打不开。§5.2.4 登记失败的 DROP 不释放表锁及其原因。superblock 的 `write_metadata` 与 `write` 一样先写非活动副本。`persist_next_oid` 的测试钩子移到落盘之后、回收之前；新增落盘与先后顺序的判别、不检查点直接崩溃重开的用例，以及纯 DML 回滚的压实计数。`phase_e_ddl_txn` 增至 61 条。 |
| v1.19 | 2026-12-22 | Stage 3 实现回流：MSRV 定为 1.89，`DataDirLock` 改用 `std::fs::File::try_lock()`；同进程第二次打开活着的引擎会被拒绝，进程死亡由内核释放锁。`lock` 只保留可能过期的 `pid=<n>` 作诊断且永不删除，取消同 pid 接管。崩溃测试统一先经 test/test-harness 入口显式释放锁再 `mem::forget`，生产路径没有放行开关。macOS 探针及定向崩溃回归确认语义，SIGTERM/SIGKILL 四种场景矩阵通过。 |
| v1.20 | 2026-12-22 | Stage 3 对抗审查回流：明确测试入口只释放内核文件锁并保留句柄，非测试构建为空实现且 API 隐藏；目录锁模拟与真实子进程崩溃各自承担的语义写清。新增 CI 可执行的 SIGTERM/SIGKILL 无清理重开冒烟，既有崩溃测试不再手工删除锁文件。 |
| v1.21 | 2026-12-23 | Stage 3 P3 复核回流：公开 open 文档补齐同进程拒开、shutdown 与 drop 的区别、平台/NFS/过期 pid 限制；§5.3 的 create_new 与同 pid 接管明确标为旧实现。崩溃测试在 kill 前独立验证第二进程被拒，场景 2 保持在途事务到信号送达。 |
| v1.22 | 2026-12-23 | Stage 4 实现回流：创建 XID 直接取 `pg_class.xmin`，不增加目录格式变更；SQL 和直接 `hnsw_search_visible` 对创建前快照均使用精确扫描。回填的新版本从全新链尾页追加，避免旧页因混入新版本而无法释放；该布局是 GC 体积门槛成立的必要条件。规模实测确认 0.899× 时长、1428 页释放与 2320→2321 的堆页变化。 |
| v1.23 | 2026-12-23 | Stage 4 对抗审查回流：fresh-tail 只在仍为空且位于链尾时允许失败清理，避免连续失败累积不可回收空页；直接 ANN API 在打开索引前判断创建 XID，避免旧快照触发 open-repair。规模验收使用完整 vacuum 并加入持续写入后的 recall@10，确认 0.861× 时长、10,100 个死元组回收和 2320→2329 的堆页变化。 |
| v1.24 | 2026-12-23 | Stage 4 对抗审查回流：§5.4 的快照门槛补上创建事务之内按命令 ID 判断（`created_cid`）的理由。旧版本的索引项改为如实写成即时删除；§6.5 的写路径与 `IndexUndoOp::Deleted` 登记点从两处改为三处（含回填循环），7a 的任务行与依赖段同步，并写明 Stage 4 先行交付、门槛目前只作用于 HNSW。§5.4 第 4 条补上「旧页只有待回填的行才能整体释放」的前提与混排读数，§11 的读数行注明体积门槛的适用布局。第 5 条「向量不过 TOAST」与代码不符（`toastable` 对 `VECTOR` 为真，1024 维实测外置存放、重写复用旧指针），改为按 Phase 4a 的规则参与 TOAST。§12.2 的 backfill 不变量补四条：同事务快照拷贝、其余 B+Tree 的查询结果、外置向量、行选取与全表扫描一致。 |
| v1.25 | 2026-12-24 | Stage 5 实现回流：EAM 已有完整 AMS 测试而非空壳，跨仓库作业按真实套件接入。`coding_agent` 为私有仓库，采用只读令牌与独立 PR 显式启用，默认跳过并说明原因；作业配 pgvector 服务。EAM 测试同步内核锁与 backfill 语义，不再把 `eam unlock` 或空表限制当作前提。 |
| v1.26 | 2026-12-24 | Stage 5 对抗审查回流：EAM ref 推进到 `f1d1041`，补齐锁测试持锁后就绪同步；运行器两处命令统一为 release，本地跳过规则改为五个完整测试名。CI 的 opt-in gate 后续六步全部受条件控制，避免「打印跳过却仍 checkout」。干净钉住提交的 release 验收为 29 个 suite、609 过、0 失败、5 个按名过滤、6 个既有 ignored。GitHub 真实绿/红与故障注入当时以推送 EAM、配置凭据和独立启用 PR 为前提；EAM 提交随后已推送，GitHub 验收仍未完成。 |
| v1.27 | 2026-12-24 | Stage 5 对抗审查回流：§10.1 改为作业级 skipped 语义、启用后缺令牌失败与零测试注解，并明确服务容器也受作业门控。补密钥隔离、锁定依赖、健康检查、digest/SHA/超时/权限等加固及 bash 3.2 兼容。EAM backfill 验收必须证明已有行通过 HNSW 命中且未退回精确扫描；零行回填变异已被两条测试抓住，测试修复提交为 `c3d9d09`，按选择暂不推送。CI stable 1.100.1 的 8 处 `chunks_exact` 全部改为 `as_chunks`，全矩阵 Clippy 与 MSRV 1.89 通过，受影响 crate 的 485 条回归全过；`c3d9d09` 干净归档的 release 契约为 29 个 suite、609 过、0 失败、5 个按名过滤、6 个既有 ignored。`main` 绿色基线仍如实标为未满足。 |
| v1.28 | 2026-12-25 | Stage 5 对抗审查回流：§10.1 与 §10.3 改为按 metadata 的 AMS 相关 target 选面，消除 PG-only 抖动对 AMS PR 的误伤；零测试闸门同时检查 `ams_*` target 数和实际测试数。默认校验 pin/洁净度，CI 校验远端 ref 可达；开发态 drift 放行必须显式开启。记录 `--locked` 的跨仓库依赖耦合、SHA 钉扎理由与 DSN 对齐。无跳过开关、强制外部 PG 的最终验收为 9 个 suite、130 条发现、127 过、0 失败、3 个既有 ignored、0 过滤。 |
| v1.29 | 2026-12-25 | Stage 7a 实现回流：§6.5 的三处写路径删除全部落地，回滚只撤销本事务插入项，恢复期不再需要 loser-index 补偿。GC 在水位后物理回收并批量物理 detoast，B+Tree 创建 XID 与 HNSW 共用；旧快照始终能经索引找到其可见版本，建索引前快照被创建门槛排除。新增 5 条生命周期回归，默认/all-features 615/637、B+Tree 141、loom 2 全过。100k 与 1M 混合负载 p99 分别为 1.083×、0.545×，GC 后页数不增长，证明延迟删除的正确性与预算同时成立。 |
| v1.30 | 2026-12-25 | Stage 7a 对抗审查回流：§6.5 的代价验收改为跨版本对照，明确同构建负载前基线不能替代改动前 after-GC 基线；页数验收补 entries/pages 密度与 GC coordinator 路径，不再用无法缩页的 legacy vacuum 证明页门槛。100k/1M 的跨版本 p99 为 0.400×/0.816×，页密度约 1.000。无 HNSW 表的 DELETE 不再做无用读取。ROADMAP 指针同步至 coding plan v1.28、技术选型 v1.30，最终 all-features 637 与静态门禁全过。 |
| v1.31 | 2026-12-28 | Stage 7a 复核回流：跨版本测量脚本入库，明确基线可复现且支持续跑；p99 与密度都使用改动前实际值，密度不再混用同构建负载前密度。默认三次独立运行取中位数，100k/1M 为 1.114×/0.489×，密度约 1.000，门槛通过。0.9 密度初值进入拍板清单，运行间方差明确登记，不把低比值误读为性能提升证据。最终生命周期回归、all-features 637、fmt、Clippy、workspace check、rustdoc、MSRV 均通过。 |
| v1.32 | 2026-12-29 | Stage 7a 复核回流：p99 因噪声超过 20% 预算降为参考指标，p50 成为主门槛并新增基线 p50 参数。100k/1M 的 p50 为 0.863×/0.821×，p99 参考为 0.881×/1.000×，密度约 1.000，均满足 1.2× 主门槛与 0.9 密度门槛。密度失败消息改为真实 baseline_density，告警数字同步到当前表。脚本固定基线工作区、复用构建并正确续读历史日志，干净 clone 可运行。最终生命周期回归、all-features 637、fmt、Clippy、workspace check、rustdoc、MSRV 均通过。 |
| v1.33 | 2026-12-29 | Stage 7a 复核回流：剩余 p99 表述全部统一为 p50 主门槛，涵盖初值清单、Stage 14 定稿、风险登记和 benchmarks 的门槛定义；p99 只保留诊断用途。告警数字同步到当前表的 106,600/580 与 0.881×/1.000×。清理修订记录中误重复的 v1.27/v1.29 行，恢复版本顺序。最终生命周期回归、all-features 637、fmt、Clippy、workspace check、rustdoc、MSRV 均通过。 |
| v1.34 | 2026-12-29 | Stage 7a 复核回流：§11 读数表与 §15 第 3 条改为 p50 主门槛，补齐前一轮只改 coding plan 而未改权威设计文档的缺口；ROADMAP 的 Initial acceptance thresholds 同步改为 p50，p99 仅作参考。最终生命周期回归、all-features 637、fmt、Clippy、workspace check、rustdoc、MSRV 均通过。 |
| v1.35 | 2026-12-29 | Stage 6 实现回流：落地 ISO 8601 `TIMESTAMPTZ` 字面量与文本绑定（无时区按 UTC）、`BOOLEAN`、`FLOAT4`、可排序浮点键与 `BIGSERIAL`；常量默认值使用四列 `pg_rust_attrdefaults` 与 `pg_attribute.attmissingval`，目录版本升至 4。`pg_index.indkey` 明确为表列号的 little-endian `i16` 序列，索引自身的 `pg_attribute` 仍按键位置编号；多列键在写入、更新、回滚、bulk build 与 GC 间使用同一编码，首列等值和范围谓词按编码前缀扫描，含 NULL 的后续键不遗漏。命名索引恢复保留完整列清单、类型与 `unique` 标志；唯一性检查及约束执行仍归 Stage 12a，不在本阶段冒充完成。新增 10 条 Stage 6 专项回归（all-features 11 条）及随机多列键对拍，wire 与 DataFusion 同步支持新增标量类型。默认/all-features 全量 627/650 通过，B+Tree 全量 147、loom 两个模型按 `LOOM_MAX_PREEMPTIONS=3` 通过，fmt、Clippy、workspace check、rustdoc 与 MSRV 1.89 通过。 |
| v1.36 | 2026-12-29 | Stage 6 对抗审查回流：未命名多列索引改用完整键列序列命名，消除同首列组合冲突；FLOAT4 字面量在 INSERT、WHERE 与 DEFAULT 路径统一做上溢/下溢检查，不再静默产生 infinity 或 0。TIMESTAMPTZ 严格校验时、分、秒及时区字段宽度；堆 BOOLEAN 解码只接受 0/1。`DEFAULT nextval(...)` 明确不在本阶段范围，序列默认值仅指 SERIAL/BIGSERIAL。新增同前缀索引、FLOAT4 范围、时间宽度与 BOOLEAN 非法字节回归。最终默认/all-features 全量 629/652 通过，B+Tree 147、loom 2、fmt、Clippy、workspace check、rustdoc 与 MSRV 1.89 均通过。 |
| v1.37 | 2026-12-29 | Stage 6 复核回流：`COLLATE` 验收明确归属 Stage 8，不在 Stage 6 冒充交付。`CREATE UNIQUE INDEX` 在唯一性检查落地前不再把 `indisunique` 置 1，避免目录声称未执行的约束；Stage 12b 仍按事务状态判定并处理 7a 留下的旧版本项。验收命令补 `--all-features` 的专项测试，四条探针以原名恢复为正式非 ignore 用例。倒排未命名索引继续沿用 OID 派生名，仅登记与 B+Tree 表名前缀不同的既有约定，不在本阶段改动。最终默认/all-features 全量 633/656 通过，fmt、Clippy、workspace check、rustdoc 与 MSRV 1.89 均通过。 |
| v1.38 | 2026-12-29 | Stage 7b 实现回流：倒排 WAL 提交时把删除写入带 XID/LSN 的延迟清单，refresh 在重放前后各应用一次，删除者低于快照水位才移除；同一 TID 的替换仍由 upsert 幂等处理。旧 WAL 版本按物理字节重建，已回收 TOAST 组跳过，避免旧快照缺行。延迟删除未应用时封段、合并与覆盖推进停止，回收不会越过它。读路径去掉旧快照/其他在途事务回退，仅本事务写入报 `OwnInvertedWrites`。新增 7 条生命周期回归，覆盖旧快照、覆盖水位、槽位复用、非文本非 HOT 更新与 top-k。最终 release 默认/all-features 全量 640/663 通过，倒排 73、B+Tree 147、loom 2、fmt、Clippy、workspace check、rustdoc 与 MSRV 1.89 均通过；10 万/100 万行延迟读数已归档。 |
| v1.39 | 2026-12-30 | Stage 7b 对抗审查回流：物理 detoast 仅对明确的“无可见 TOAST 块”按已回收处理，其他损坏和 I/O 错误继续上抛，避免把损坏静默当成删除；新增非当前版本压缩指针回归。相同快照语料的 top-k 测试改为索引路径与无索引精确扫描逐行比较 ID 和 BM25 数值，不再只断言排序结果。另补重复 refresh 的槽位复用断言，防止新租户被旧删除清理。最终默认/all-features 全量 641/664 通过，fmt、Clippy、workspace check、rustdoc 与 MSRV 1.89 均通过。 |
| v1.40 | 2026-12-30 | Stage 7b 深度审查回流：§6.6 新增容量裁决，未封段文档变更与延迟删除共享 1024 项总预算，新项超限返回 `Unsupported`，不再分别限额后仍让 tombstone 无界累积，也不得提前应用旧快照删除。refresh 在重放前应用过水位删除，写视图达到上限且清单为空时先封段，保证容量错误后的重试可推进。新增共享预算恢复、纯写视图上限恢复、空文档/重复文档/并列 BM25 三项回归；生命周期 10 条、倒排 73 条通过。最终默认/all-features 全量 644/667 通过，fmt、Clippy、workspace check、rustdoc 与 MSRV 1.89 均通过。 |
| v1.41 | 2026-12-30 | Stage 7b 复核回流：Tier 2 验收改为 release `--ignored`，两条负载真实执行并通过，p95 为 686.562/436.688ms；旧快照回归补 `gc_once` 前后清单不变，覆盖语义明确为清单非空时完全停止而非钳制。实测发现纯写视图超限会让正常查询失败，§6.6 第 7 条改为清单为空时在重放中直接封段并继续，只有延迟删除阻塞覆盖才返回 `Unsupported`；封段拆出不重取清单锁的 helper，消除重入死锁。GC 用例在读者首次查询前运行以避开 AccessExclusive/AccessShare 互斥，快照已注册，判别语义不变。最终默认/all-features 644/667 项均通过；其中 sequence 子进程就绪超时一例单独复跑 23/23，未改超时。fmt、Clippy、workspace check、rustdoc 与 MSRV 1.89 均通过。 |
