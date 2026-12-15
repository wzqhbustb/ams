# Stage Spec — 各阶段实现规格与 PG 对照

> 记录每个 Stage 的交付内容、设计决策理由、以及与 PostgreSQL 的取舍。
> 本文档与 `docs/phase1-m2-tech-selection.md`（设计选型）、`docs/phase1-m2-coding-plan.md`（编码计划）配套：选型文档记录"打算怎么做"，本文档记录"实际怎么做的"。

---

## Stage L：Snapshot + curcid + Disk ClogBuffer + VisibilityOracle

**状态**：✅ 完成（M2b，commit `ad0395a`）
**工期**：预估 7–10 天
**验收**：§7.2 六用例 oracle 测试 7/7；ClogBuffer 集成测试 13/13；TP 负载 8 帧命中率 ≥95%（criterion）

### 交付内容

1. **Snapshot（`pg-txn/snapshot.rs`）**
   - §7.1 全字段：`xmin / xmax / xip`（SmallVec 32 内联槽）/ `current_xid` / `curcid`
   - 纯 XID 判定，无 LSN 参与（v2 修订 P2-8 移除 v1 的 `snapshot_lsn`）
   - `TxnManager::snapshot()` 在同一把 active-set 锁内同读 XID 时钟与活跃集合，`xmin <= xip[i] < xmax` 结构不变式由构造保证

2. **Disk ClogBuffer（`clog_buffer.rs` + `clog_file.rs`）**
   - 段文件 `clog/clog-{segment:08}.log`，128 MiB/段 = 2.68 亿 XID；首次 touch 稀疏预分配，未触碰区域读零即 `InProgress`，无需存在性检查
   - 4-bit/XID（高 nibble = 偶数 XID）：`0=InProgress / 1=Committed / 2=Aborted / 3=SubCommitted`（M3 保留）
   - SLRU：8 KiB 页 × N 帧 clock-sweep（默认 8 帧 = 12.8 万 XID 窗口，可配 [4, 1024]）；第一轮只逐干净帧，脏帧给第二次机会，整圈无解才带写回逐脏帧
   - 持久性（§6.4 / v2.3-21）：`set_state` 只标脏；驱逐写回**不 fsync**；唯一 fsync 点是 checkpoint Begin/End 之间的 `flush_dirty()`（`ClogFlush` trait 钩子）；`unsynced_segments` 兜底"驱逐写回但从未 fsync"的段（L 评审 P1 修复）
   - 崩溃丢失的 bit 由 `TxnCommit/TxnAbort` WAL redo 幂等重建
   - 单把 `RwLock` 护全部帧（"正确但粗"，分片是 Phase 7b）；自带 hits/misses 可观测量

3. **VisibilityOracle（`visibility.rs`）**
   - `Visibility` 三态（`Visible / Invisible / Uncertain`）；`Uncertain` 为 M2c 行锁等待预留，M2b 永不返回
   - `PgVisibilityOracle` 实现 §7.2 全判定**含 curcid 分支**——但 L 时仅在 oracle 层 + 单测；heap 实际调用的自由函数 `is_visible` 仍是 M2a 兼容版（无 `t_cid` 参数），executor 接线归 Stage O
   - hint bits：四变体枚举 + `set_hint_bit` trait 就位，默认 no-op（回写通道 Phase 7）

4. **begin 原子性修复（L 评审 P1）**
   - XID 时钟分配与活跃集插入合并到同一把锁内（对标 PG"释放 XidGenLock 前先注册 ProcArray"），消除"alloc 了但没 insert"的 SI 违例窗口，附确定性回归测试

5. **Engine 集成**
   - 装配顺序：ClogBuffer → storage recovery（注入同一 CLOG，redo 幂等写入终态）→ checkpoint ClogFlush 钩子 → M2a `clog-snapshot.bin` 一次性迁移（缺失 = no-op，损坏 = 硬错误）→ Catalog → HeapAM/TxnManager
   - M2a 的内存 `TrackingClog`（225 行）整体删除
   - commit/checkpoint barrier 保留承重：防"commit WAL 落在 begin_lsn 之前（replay 不重放）但 `set_state` 落在 checkpoint CLOG flush 之后"的两不沾窗口

### 设计理由

**1. 为什么 4-bit/XID 而非 PG 的 2-bit？**
每 XID 独占 nibble，无位掩码竞态、无跨 XID 读改写。代价是段密度减半（128MB/2.68 亿 XID vs PG 32MB/2.56 亿），磁盘换简单。不存 commit_lsn——判定纯靠 XID 关系。

**2. 为什么独立 ClogBuffer 而不复用 M1 BufferPool？**
CLOG 页无 `pd_lsn`/`pd_checksum`，混进按 `PageId` 索引、带 checksum/redo 路径的 BufferPool 会破坏其语义。

**3. 为什么 fsync 收紧到 checkpoint 单点？**
commit 路径持久性全靠 WAL 记录；CLOG bit 的 fsync 全部摊到 checkpoint。配合 commit barrier 保证"已 checkpoint 回收的 WAL 前缀对应的 bit 必然已 fsync"。崩溃丢失由 redo 重建，语义闭合。

**4. 为什么 curcid 在语句开始前 +1？**
同语句 self-scan 共享同一 curcid，`t_cid < curcid` 对本语句写入为假 → 跳过自身，天然 Halloween 保护；下一语句递增后前语句写入变为可见（§7.1 Q4 / v2.3-3）。

### 与 PostgreSQL 的 trade-off

| 维度 | PostgreSQL | pg_rust (Stage L) | 取舍理由 |
|---|---|---|---|
| XID | 32-bit + wraparound/freeze | **64-bit**，无 wraparound、永不 freeze | xmin/xmax 各 8B（PG 4B）；无 vacuum freeze 概念 |
| CLOG 编码 | 2-bit/XID，位级 CAS | **4-bit/XID**，nibble 直读直写 | 密度减半换无锁简单 |
| SLRU 结构 | pg_clog SLRU，commit 路径也可能写回 | 结构同构（8KB 页/段/clock-sweep），fsync 收紧 checkpoint 单点 | 崩溃丢失由 WAL redo 重建兜底 |
| 快照一致性 | ProcArray 细粒度协议 | 单把 active-set 互斥锁 | M2b 规模够用；分片 Phase 7b |
| cmin/cmax | 双字段 + combo CID | **单 `t_cid`** + 分支对称判定 | combo CID 场景（同语句插删对外可见性）不处理，M2b 裁剪 |
| SSI | 可选可串行化 | **不做** | Phase 7d |

### 已知残留与后续归队

- engine scan/auto-commit 仍用 `Snapshot::everything()`，oracle/curcid 协议就位但未接线 → **Stage O 落地**
- 自由函数 `is_visible` 无 curcid 分支、heap 不盖 `t_cid`（Halloween 保护在生产路径未激活）→ **Stage O 落地**
- `txn_manager()` 后门绕过 commit barrier（注释声明 UB）→ M2c 下沉 barrier 进 TxnManager
- ClogBuffer 全局单锁 → Phase 7b 分片；hint bit 回写 → Phase 7
- 无 checkpoint ATT 快照 → **Stage N 加 AttProvider**

---

## Stage M：B+Tree AM 单线程 + Split 三步 WAL + 阻塞式 CREATE INDEX

**状态**：✅ 完成（M2b，414 个测试全绿，含 3 个崩溃点恢复测试）
**工期**：预估 10–14 天
**验收**：`btree_split_crash` 3/3；100 万 INSERT + CREATE INDEX ~14.9s（≤ 30s）；redo 幂等重放 10 次一致

### 交付内容

1. **页格式与 key 编码**
   - 复用 Stage G 的 slotted page（"一种页格式服务所有 AM"兑现）
   - 16B special 区：`btpo_prev`(0..8) / `btpo_next`(8..16)（Blink 兄弟链）
   - `pd_flags` bit 8..11 = `btpo_level`（0=leaf）、bit 12..15 = `btpo_flags`（LEAF / ROOT / DELETED / SPLIT_INCOMPLETE）
   - 保序 key 编码：Int4/Int8 用 sign-bit 翻转大端序；Text/Bytea 用原始字节序
   - 内部页 entry = `key ++ child_page_id(8B)`；叶子页 entry = `key ++ tid(10B)`；无 64B TupleHeader（索引条目无 xmin/xmax，§7.3）
   - LP 数组按 entry 保序（支持页内二分），重复 key 以 `(key, tid)` 全序决胜

2. **Split 三步 WAL 协议**（核心交付）
   - `BTreeSplitPrepare=5`：锚点 + `SPLIT_INCOMPLETE` 置位 + `left_old_next`（补 spec 的洞：左页 post-Prepare 镜像落盘后原 next 读不回，必须随 payload 携带）
   - `BTreeSplitCopy=51`：payload 极简（`copy_start_slot + left_page_pre_lsn`），redo 从 left_page **重算**搬运内容，幂等锚点 `left_page.pd_lsn == pre_lsn`
   - `BTreeSplitCommit=52`：父页插入 `(separator_key, right_page)` 分隔键 + 清 `SPLIT_INCOMPLETE`
   - 落盘纪律：**右页先 flush 才释放左页 latch**——保证左页 pre-copy 镜像永远可恢复，"左已截断但右缺拷贝"在结构上不可能（出现即 `MetadataCorrupted` 硬失败，不静默）
   - Copy 应用 = 左页重建压实（非裸截断 LP 数组——裸截断的死空间会让触发 split 的 insert 仍放不下），在线/redo 共用同一函数保证字节级一致

3. **读/写路径**
   - 点查：meta → root → 下降到叶（latch coupling 骨架），叶子内二分
   - 范围扫：叶链 `btpo_next` walk；下降过程内部层右跳、叶层**双向 sibling walk**（stale 分隔键兜底——兄弟链是 ground truth，分隔键只是提示）
   - 内部页 slot 0 = ∅(-inf) 标记（PG P_HIKEY 惯例，见下"设计理由"）
   - 单线程全路径独占 latch；`validate()` 做全序子树边界校验（`last < first`）

4. **阻塞式 CREATE INDEX（bulk load）**
   - 全表扫 → `(key, tid)` 全序排序 → 叶子 100% 写满自左向右 → 内部层自底向上（slot 0 = ∅）→ 每页一条 post-image FPI（~22MB WAL / 1M entries）→ **meta 记录最后写**（中途崩溃只剩孤儿页，零半成品）
   - 实测：1M entries ≈ 1.02s，比逐条 insert 快约两个数量级

5. **Engine 集成**
   - `Engine::create_index(table, column) -> Oid` / `index_lookup(table, column, key) -> Option<Tid>`
   - catalog 写入：`pg_class`(relkind='i', relam=403) + `pg_attribute`(兼任"索引哪列") + `pg_index`(page 5) + `pg_rust_relpages`(meta 页位置)
   - **DML 事务内同步维护索引**（review 后补齐）：insert/delete/update 与被维护表的索引在同一 auto-commit 事务内原子完成（NULL key 跳过）
   - redo registry 追加 5 个 btree handler（Insert/Delete/SplitPrepare/SplitCopy/SplitCommit）

6. **Review 修复清单**（三轮对抗审查后）
   - DML 同步维护索引（P1：修复前索引"建成即陈旧"）
   - `split_prepare` 的 `SPLIT_INCOMPLETE` 防护（禁止对未完成分裂的页二次分裂，否则旧右孪生永久孤儿化、毁掉 M2c CLR 收尾前提）
   - root 代际校验（防止旧句柄创建第二 root 覆写 meta 导致半树不可达）
   - Copy redo 静默跳过分支硬化（右页已持拷贝→重建左页；双侧不符→硬失败）
   - CatalogFull 预检前移（build 前按真实编码预检 4 行）
   - `create_new_root` 的 level ≥ 0x0F 显式报错（4-bit 溢出变契约）
   - `set_flag` 静默吞错改 `Result`；`apply_prepare/commit_left` 补全零页 init 守卫

### 设计理由

**1. 为什么 split 用"声明意图 → 可重算执行 → 提交"三步？**
分裂是跨页多步操作（左截断 + 右搬运 + 父插入），崩溃可落任意中间点。三步把"原子性"翻译成 WAL 语义：Prepare 给幂等锚点；Copy 利用"给定左页状态 + 起始 slot，搬运内容确定"的事实让 payload 保持 O(20B)（半页数据可能 10KB，记进 WAL 太奢侈）；Commit 显式标记不归点。配合 `SPLIT_INCOMPLETE`，崩溃后的任何前缀都能被 redo 精确续上或安全跳过。

**2. 为什么 Copy 的 redo 是"重算"而非"搬运"？**
redo 不是把 WAL 里的数据抄回页面，而是重新执行搬运操作。WAL 体积最小化 + 重放天然幂等（`pd_lsn == pre_lsn` 说明"还没动过"才执行）。代价是必须严格维护"左页 pre-image 可恢复"的落盘纪律——这个前提在 review 后从注释升级为有硬失败背书的协议。

**3. 为什么内部页 slot 0 用 ∅(-inf) 标记？**
内部页分隔键会 stale（删除推高孩子 low key、分裂改变边界）。真实 low key 作标记会 stale-high（逆序插入时把孩子藏到标记左边），∅ 标记只会 stale-low，由叶层双向 sibling walk 兜底。Blink 的设计核心是"分隔键是提示不是真理，兄弟链才是 ground truth"——`validate()` 因此检查全序链而非父键区间。

**4. 为什么 bulk load 不用 split 协议而直接铺页 + FPI？**
split 的 Copy redo 语义是"从既有左页重算搬运"，bulk load 的页是全新内容，语义不符。每页一条 post-image FPI 比逐条 insert 快两个数量级；meta 最后写让中途崩溃只剩孤儿页、零半成品。

**5. 为什么索引条目不参与可见性判定？**
索引只有 `(key, tid)`，没有 xmin/xmax。悬空引用（指向已删/abort 的行）由 heap 层可见性判定天然屏蔽（§7.3 契约）。索引不复制 MVCC 状态。

### 与 PostgreSQL 的 trade-off

| 维度 | PostgreSQL | pg_rust (Stage M) | 取舍理由 |
|---|---|---|---|
| Split WAL | 单条 `xl_btree_split` 记录，右页内容随记录携带（block data） | **三条记录**，右页内容不记、redo 重算 | WAL 体积更小；借鉴 PG 全部锚点语义（`firstrightoff`↔`copy_start_slot`、incomplete-split 标志）但骨架自构 |
| 并发 | Blink latch coupling 读 + 乐观/悲观写 | **M2b 全单线程**（整路径独占），M2c 才做 Blink 并发（Stage Q，含 loom） | 先把协议骨架和恢复正确性做对，并发后上 |
| 内部页分隔键 | high key 完整键 + tid tiebreaker（PG ≥12） | key-only 分隔 + ∅ 左脊柱 + sibling walk 兜底 | 简单；已知残留：重复 key 跨内部页边界（~20 万同 key）退化，M2c 上 tid 分隔符根治 |
| CREATE INDEX | 在线建索引（读写不阻塞） | **阻塞式**（全表扫+排序+bulk load），无表锁（扫描期间新写入不进索引，已文档声明） | M2b 规模下正确性优先；在线建索引归 Phase 7 |
| 页合并 | 有（balance merge） | **不做**（只分裂不合并） | M2b 明确裁剪；删除只回收 tuple 不回收页 |
| 唯一索引 | 执行层唯一性检查 | `indisunique` 字段就位**不执行** | 归 Stage O/后续 |
| 索引维护 | DML 自动维护所有索引 | review 前"建成即快照"，**修复后** DML 事务内同步 | 对抗审查抓出后补齐，避免语义炸弹 |
| DROP INDEX | 支持 | **不支持** | 后续 stage |
| MVCC 集成 | 索引无可见性，靠 heap 回查 | 同 PG（§7.3 契约） | 一致，无取舍 |

### 已知残留与后续归队

- 重复 key 跨内部页边界（~20 万+ 相同 key 门槛）：结构可读但退化 → ~~M2c tid 分隔符根治~~ **延期**（M2c 未交付；Stage T 改由"完整 (key,tid) 链序落位 + locate 空页左跳"在线兜底跨边界重复 run 场景；根治归 M2c+/Phase 7）
- ~~`BTreeSplitCLR` / `finish_incomplete_split`（未完成分裂收尾）→ M2c undo（Stage S）~~ **已交付**（Stage S + 修复轮的 Move/NoMove/Unlink 三态与级联）
- ~~BTreeDelete 在线语义（现在只有 redo handler；trait delete 为 O(n) 链扫兜底）→ M2c~~ **已交付**（Stage Q 并发化 delete：归属重验证 + 有界重试；Stage T 边界修复进一步加强）
- 唯一索引执行、DROP INDEX、多列索引 → 后续 stage
- SQL 层入口（`CREATE INDEX` 语句、planner 索引选择）→ Stage O

---

## Stage N：ARIES Analysis + Redo + CheckpointEnd v1/v2 迁移

**状态**：✅ 完成（M2b，commit `3435ce6`；448 测试全绿）
**工期**：预估 5–7 天
**验收**：`aries_analysis_redo` 8/8（10 万 record analysis+redo 2.24s ≤ 10s）；`checkpoint_v1_v2` 迁移测试通过

### 交付内容

1. **Analysis（`pg-storage/analysis.rs`）**
   - `find_latest_checkpoint_end`：从 superblock `checkpoint_lsn` 起扫，取最后一个**已完成**的 CheckpointEnd（悬空 Begin 天然忽略）
   - `run_analysis`：ATT/DPT 快照文件 seed 基线 + 扫到 WAL 尾；带 `txn_id` 的记录入 ATT、Commit/Abort 移除；DPT `or_insert` 保留首次脏页 LSN
   - `for_each_touched_page`：bincode 前缀解码只取 PageId，不解 tuple/FPI 全载荷（11 种 page-modifying 类型逐一比对字段序）

2. **Redo 统一分发**（Stage D 机制，本 stage 接线验证）：严格 LSN 序；FPI 与其他 handler 同一 `RedoRegistry`；未注册类型硬失败（v2.3-24）

3. **CheckpointEnd v2**
   - 6 字段：`checkpoint_lsn / next_page_id / next_txn_id / next_oid / att_file / dpt_file`
   - v1/v2 分派 `flags >> 4`（M1 冻结的记录头 `flags` 是 u8，版本号占高 4 位，低 4 位留记录级 flag）；未知版本硬错误（前向 crash 保护，v2.3-17）
   - v1 默认 `next_oid=16384`；权威源仍是 superblock，record 值永不消费（write-only，防未来误信）
   - v1 记录永不改写，升级靠 M2 自己 emit v2 自然完成

4. **ATT/DPT 快照文件**
   - `meta/{att,dpt}-{lsn:016}.snapshot`，bincode + CRC32，`write_atomic`（temp + fsync + rename + 目录 fsync）
   - 三步硬序：`fsync(快照文件) → wal.append(CheckpointEnd) → flush_to(end_lsn)`，superblock 最后更新（与 §3 P1-5 commit 硬序同风格）
   - prune 保留最近 3 组 + **superblock 当前组**（防连续夭折 checkpoint 的孤儿组挤出有效基线）；文件名解析接受任意长度数字串
   - 快照缺失/CRC 损坏 → 独立降级为空基线全扫描

5. **B+Tree split redo 四态硬化**（review 修复）
   - `== anchor` 正常重放，应用后 **`pool.flush(right)`**——redo 路径补齐线上"右页先落盘才放左 latch"纪律，关闭"恢复期间部分刷盘再崩溃变砖"窗口
   - both-past 幂等跳过（修掉旧代码误截 post-copy 插入的真 bug）；左落后右已有 → 重建左页；其余 → 硬失败
   - 删除错误的 `apply_split_move_to_right_only`（其前提状态不可达，可达时反把硬失败降级为静默损坏）

6. **WAL 全零洞防护**（Stage B 遗留，review 抓出）
   - `reserve_and_append` 原子化：单次锁持内完成时钟推进 + 写段，消除 reserve→append 窗口
   - reader 遇全零 header 前探一个 header 宽度，后有非零数据 → `MetadataCorrupted` 硬失败（不再静默截断、不再让新 WAL 覆盖洞后已提交记录）

7. **Buffer pool 两处竞态修复**
   - P2-1：`pin_mut` 持 guard 期间即标脏——fuzzy checkpoint 不再漏"已写 WAL 但 guard 未 drop"的页
   - P2-2：flush 失败 `first_dirty_lsn` 改 min-merge 恢复（取最旧锚点，防 rec_lsn 高估跳 redo）；`flush_frame` 对 replayed-LSN 页跳过 `flush_to`

8. **ATT 正确性接线**
   - `AttProvider` trait + `TxnManager` 实现；recovered ATT 在 redo 重建 CLOG 后过滤（去已知终结成员，闭合 §11.4 快照竞态）
   - pg-engine `commit_barrier`：commit 硬序与 checkpoint 互斥；无 barrier 的 storage-only 路径文档明确标注 unsafe（M2c 下沉进 TxnManager）

### 设计理由

**1. 为什么 redo LSN 恒等于 `checkpoint_lsn`（而非 `min(DPT.rec_lsn)`）？**
双向钳制（coding plan Stage N 实现修订注）：不能更晚——redo point 与首个脏页记录之间的 `TxnCommit/Abort` 必须重放以重建 CLOG；不能更早——DPT 快照摄于 CheckpointBegin，条目 rec_lsn 均 < begin_lsn，而完成的 checkpoint 在 emit End 前已将这些页全部刷盘，其 WAL 段可能已被回收。DPT 仍完整返回（观测 + 未来 Undo 用）。

**2. 为什么不做显式 Heap Undo？**
无终止记录的 XID 在重建 CLOG 中读作 `InProgress`，MVCC 下与显式 `Aborted` 等效——"过滤"替代"补偿"，省掉整个 undo/CLR 子系统（B+Tree 结构变更的 CLR 收尾归 M2c Stage S）。

**3. 为什么 ATT/DPT 存独立文件而非塞进 CheckpointEnd payload？**
大 ATT（10 万级 XID）进单条 WAL 记录太奢侈；CheckpointEnd 只带文件名引用，快照文件独立 atomic write + 独立降级。

**4. CheckpointEnd 新于 superblock 怎么办（crash 在 flush_to 与 superblock 写之间）？**
不用 WAL 里更新的 End，而是合成 v1 等价空基线锚点、从 superblock redo point 全量重建——保守但确保两个 redo point 之间的记录全覆盖。

### 与 PostgreSQL 的 trade-off

| 维度 | PostgreSQL | pg_rust (Stage N) | 取舍理由 |
|---|---|---|---|
| 恢复模型 | 无 ATT/DPT 概念，从 checkpoint redo 点全量重放 | 教科书 ARIES Analysis 建 ATT/DPT，但 redo 起点恒等于 `checkpoint_lsn` | 效果与 PG 等价；DPT 为 M2c Undo/CLR 预留观测面 |
| Heap Undo | 不做（abort = CLOG 标记，非教科书 ARIES） | 同 PG：不做，`InProgress ≡ Aborted` | 语义等效，省掉补偿日志 |
| Checkpoint 元数据 | `pg_control` 内嵌 checkpoint 记录 | superblock（双副本）+ CheckpointEnd v2 + ATT/DPT 独立快照文件 | ATT/DPT 独立文件支持大事务数；PG 无此需求 |
| 格式迁移 | 大版本 `pg_upgrade` 离线迁移 | v1/v2 在线 decode 分派，v1 永不改写 | 单文件格式内渐进升级 |
| CLOG 持久化 | checkpoint 时 CheckPointCLOG | 同（Begin/End 之间 `flush_dirty`） | 一致，无取舍 |
| 恢复扫描 | 单遍 redo | 三遍（find_latest / analysis / replay） | 可读性优先；合并是已知优化项 |

### 已知残留与后续归队

- ATT 空基线降级对"begin 前已无 WAL 活动的空闲事务"不完整（崩溃后空闲事务无 WAL 记录可扫描；**核销说明（Stage T)**：该情形无实际危害——空闲事务无任何写入需要补偿，CLOG 读作 InProgress 语义等价，Stage S undo 落地后此边角无消费者；降序重试旧快照仍是可选项）
- `open_at` 起始段缺失时硬失败，文档承诺的 warn + 空基线降级未实现（灾难-only 路径，多段丢失无测试）
- `reserve_and_append` 时钟推进后 encode/IO 失败可留 >32B 洞，reader 前探（仅 32B）漏检（待修：推进前校验 payload 长度 + IO 失败毒化 writer）
- analysis/replay 的 catch-all 对 `MetadataCorrupted`/`WalReadFailed` 仍 warn+break（engine 路径由 writer open 先行拦截，pub API 直接调用有静默截断风险）
- 恢复三遍全量扫描可合并（find_latest 可短路）
- both-past 跳过的回归测试输入不含 post-copy 插入，对新旧行为不可区分（待补强）
- 测试缺口：小段 + 段回收、快照 CRC 损坏降级、孤儿快照、checkpoint 介入 split 三步、恢复中二次崩溃
- `evict_frame` 刷盘失败帧泄漏（pre-existing，非本 stage 引入）→ **已修复**（Stage Q 终审：改为先刷盘后摘映射）
- ~~coding plan Stage N 表格 `flags >> 12` 系笔误（实现为 `>> 4`），待回写~~ **已核实**：`>> 12` 出自 tech-selection §11.4（其假设 `WalRecord.flags: u16`，版本号占高 4 位）；M1 已冻结 32B 记录头为 `flags: u8`，实现实际取 u8 高 4 位 `flags >> 4`（`pg-storage/src/wal/record.rs` `CheckpointEndRecord::decode`，偏离原因已在 `CHECKPOINT_END_VERSION_V2` 文档注释注明），coding plan Stage N 表格已如实记录 `>> 4`，无需再回写
- ~~kill -9 撕裂尾部被误判 WAL corrupted~~ **已修复（Stage T 压测抓出）**：writer 被 kill 时记录只写了前缀、预分配段的未写部分读回全零 → CRC 失败被当中段损坏。修复：`is_torn_tail` 双重判定（header LSN == 读取位置 + 记录之后全零）放行撕裂尾部，中段真损坏维持硬报错；真实现场前后对照验证 + 两个确定性单测

---

## Stage O：SQL parser + M2b 综合验证（M2b 出口）

**状态**：✅ 完成（496 测试全绿；M2b 出口，`phase1-m2b` tag 待打）
**工期**：预估 7–10 天
**验收**：`m2b_integration` 20/20 + `si_isolation_50_txn`（50 线程 SI 硬断言）；§7.2 SQL 层 4 用例（2 个 RETURNING 用例子集 N/A，由 pg-txn 单测覆盖）；INSERT+COMMIT **4.24ms**（≤5ms）；索引点查 **~927K QPS**（≥100K，criterion `m2b_perf`）

### 交付内容

1. **硬编码 SQL parser（`pg-engine/sql.rs`）**
   - 子集：`BEGIN / COMMIT / ROLLBACK / CREATE TABLE / INSERT（多行，可选列清单）/ SELECT [WHERE eq/lt/gt] [ORDER BY 单列 ASC|DESC] [LIMIT N] / UPDATE (WHERE) / DELETE (WHERE) / CREATE INDEX`
   - tokenizer → AST → Datum 全程无字符串拼接（无注入面）；标识符统一折叠小写（同 PG 未加引号语义）；可选单末尾分号
   - 不支持清单（`--`/块注释、quoted identifier、多语句、RETURNING、JOIN、聚合、`<=/>=/<>`）在模块文档如实列出

2. **`exec(Option<&TxnHandle>, sql)` + `TxnHandle`**
   - auto-commit 传 `None`，显式事务传 handle；`commit/abort` consume self（abort 后不可用是**编译期**保证）；`RefCell<Snapshot>` 使 handle `!Sync`
   - Drop 自动 best-effort abort（持 `commit_barrier` + 失败 warn 日志）；`instance_id` 校验防跨 Engine 实例混用
   - `exec(None)` 收到 BEGIN/COMMIT/ROLLBACK 显式报错（review 修复：原静默 Ok 是"测试全绿、数据悄悄持久化"型 footgun）
   - 显式事务内 DDL 显式拒绝；语句中途失败无语句级回滚，唯一安全操作是 `abort()`（已文档化）

3. **curcid executor 接线**（Stage L 协议落地）
   - 每语句开始前 `advance_curcid()`；新 tuple `t_cid = curcid`；`stamp_deleted` 盖删除时 curcid
   - 自由函数 `is_visible` 重写为完整 §7.2（`xmin==self / xmax==self` 分支激活，v2.3-3 / Q4）
   - `begin_txn` 一次快照全事务复用（SI）；auto-commit 每语句新快照（等价 RC）

4. **Halloween 双保险**：UPDATE/DELETE 先物化全量扫描再逐行写 + `t_cid == curcid` 分支

5. **索引事务性**（review 拦路虎修复）
   - `index_lookup` 可见性掩码：`lookup_all` 走叶子链枚举重复 key 全部 TID，逐个回堆 §7.2 判定，第一个可见胜出
   - per-txn 索引 undo 日志：`Inserted/Deleted` 按 XID 记录（UPDATE = 两条），abort / Drop / auto-commit 失败三处**逆序**回放（Inserted → `(key,tid)` 精确删，Deleted → 重插）；commit 丢弃；undo 失败 best-effort + warn
   - **恢复侧 loser 补偿**（Stage T 压测发现，并发 crash 轮 + checkpoint 线程复现）：在线 abort 有 undo 日志兜底，但 kill -9 落在"索引维护已落 WAL、commit/abort 记录未落"的窗口时，恢复后 loser 的索引**删除**无补偿——索引条目物理消失（xid=0 记录无条件重放）而堆元组经 CLOG 过滤仍可见，可见行丢索引项（loser 的插入方向由可见性掩码兜底，无需处理）。修复：open 时扫描 WAL，收集 loser 的 HeapDelete/非 HOT HeapUpdate 受害 tid，按堆页字节重算 `(key, chain_root_tid)` 幂等重插（存在性检查防重复；回归 `m2b_index_txn.rs::crash_mid_delete/update_compensates_index_entry`，修复前红）。扫描起点（复核追加）：redo_start 只对 DPT 采样时仍脏的页回拉，受害页被驱逐后可落在 redo_start 之前、同一 retained 段内——记录可跨段、段首非边界，故经 CRC resync 探针回卷到段内首个记录（回归 `crash_loser_delete_before_redo_start_compensated`）。已知边界：记录所在段已被回收时不可补偿（需跨多 checkpoint 的手持长事务）
   - 8 个专项测试（`m2b_index_txn.rs`）：insert/delete/update-abort 三向发散全部钉死，修复前必然失败

6. **崩溃自动化**：`m2b_crash_rounds` 子进程 kill -9；偶数轮全量精确比对，奇数轮前缀持久性验证（"至多 1 行多余"由 seed 设计保证逻辑严密）；默认 25 轮（CI），`M2B_CRASH_ROUNDS=1000` 为验收配置（~30–60 分钟，手动）

7. **Review 修复清单**（四轮对抗审查后）
   - 索引事务性（见 5）；`exec(None)` 事务语句报错；i64→i32 静默截断改 `try_from` 报错（插入错值 + WHERE 查错行双危害）
   - Drop abort 补 barrier + warn；标识符大小写规则统一；尾部分号；`instance_id`；`lookup_all` 跨 7 叶 3000 重复项测试
   - 负例测试（畸形 SQL / 未知表 / 类型不匹配 / 事务内 DDL）；§7.2 用例注释去虚报（case2/3 标 N/A）；`exec_crash_recovery_basic` 正名 `exec_clean_shutdown_reopen`

### 设计理由

**1. 为什么硬编码 parser 而非引入 sqlparser crate？**
子集极小（约 10 种语句形态），零新增依赖，tokenizer→AST 直译。它是 Phase 4a DataFusion 到来前的一次性脚手架——控制依赖面优先于表达能力。

**2. 为什么 TxnHandle consume-self？**
commit/abort 后句柄不可用由类型系统保证，消灭"use after abort"整类错误；`!Sync` 阻止跨线程共享同一事务上下文。

**3. 为什么索引 undo 用逆操作回放而非 PG 式"留着等 vacuum"？**
pg_rust 的 DELETE 是物理删索引条目（M2b 无 vacuum 回收死条目），abort 必须能恢复条目；插入侧悬挂条目与 PG 同构（可见性掩码兜底）。逆序回放是必须的：同事务 INSERT(k,t)+DELETE(k,t) 正序回放会留下悬挂项。

**4. 为什么默认 SI 而非 PG 的 RC？**
Agent 场景长事务多读，SI 避免语句间视图漂移；M2b 实现上 auto-commit 每语句新快照即等价 RC，两种语义同构复用。

### 与 PostgreSQL 的 trade-off

| 维度 | PostgreSQL | pg_rust (Stage O) | 取舍理由 |
|---|---|---|---|
| 默认隔离级别 | RC | **SI**（begin_txn 一次快照） | §8 决策；SSI 留 Phase 7d |
| cmin/cmax | 双字段 + combo CID | 单 `t_cid`（同语句插删对外判定为不可见，方向保守） | M2b 裁剪；扫描全物化使分歧不可达 |
| 语句级回滚 | 子事务 | **不做**：语句失败唯一安全操作是 abort() | M2b 无子事务，已文档化 |
| RETURNING | 支持 | **不支持**（§7.2 case2/3 由 pg-txn 单测覆盖） | 出口裁剪 |
| 索引删除 | DELETE 不动索引，vacuum 回收死条目 | DML 时物理删条目，abort 逆操作恢复 | M2b 无 vacuum；条目即删即净 |
| 索引可见性 | index scan 回堆判定 | `index_lookup` 回堆 §7.2 掩码（同构） | 一致；但 SQL SELECT 暂不走索引（无 planner），点查仅程序化 API |
| 索引 abort | 插入侧悬挂条目留待 vacuum | undo 回放立即清除；undo 失败仅 warn（掩码兜底） | M2b 无索引一致性修复工具 |
| 事务内 DDL | 事务性 DDL | **显式拒绝** | 目录改动无 undo，M2b 裁剪 |
| SQL 方言 | 完整 SQL | 硬编码子集 + 不支持清单 | Phase 4a DataFusion 前的脚手架 |

### 已知残留与后续归队

- `index_lookup` fresh-snapshot：显式事务内无 read-your-writes（文档 WARNING 已明示；上层逻辑应走 `exec`）
- undo 回放失败仅 warn，无索引一致性修复工具 → 后续 stage
- redo 不恢复 `t_cid`（良性：写入事务不可能活过崩溃；子事务/语句级回滚到来时重审）
- hint bit 回写仍未接线 → Phase 7；`set_hint_bit` 占位
- 唯一索引不执行、DROP INDEX、多列索引 → 后续 stage
- 1000 轮崩溃验收配置需手动执行（默认 25 轮过 CI）；mid-checkpoint kill 仅概率性覆盖，无确定性保证
- `exec_auto` 的 SELECT / CREATE INDEX 不走 commit barrier（只读路径，已注释说明）
- 锁管理器、行锁 xmax 协议、B+Tree 并发、HOT update、ARIES Undo/CLR → **M2c（Stage P–T）**

---

## Stage P：LockManager 表锁 + 行锁 xmax 协议 + SELECT FOR UPDATE

**状态**：✅ 完成（M2c 开篇，534 测试全绿；未提交）
**工期**：预估 5–7 天
**验收**：`lock_manager` 8/8（4×4 全矩阵）；`row_lock_wait_wake` 8/8；100 线程并发 UPDATE 同一行终值精确无 lost update；无冲突 UPDATE ~11.2K TPS（30K 未达——per-commit fsync 物理上限，与 M2a 无锁基线 11.6K 持平，证明锁路径零额外开销；bench 头部如实声明）

### 交付内容

1. **表级 LockManager（`pg-txn/lock_manager.rs`）**
   - 4 模式 grant 矩阵（§9.2）；键为 `pg_storage::Oid`（遵守"pg-txn 不依赖 pg-catalog"硬约束）
   - `LockEntry` = granted 集 + FIFO wait 队列；`can_grant` 三道闸门：已持同级或更强 → 幂等放行 / 队列非空且非队头 → 必等（**反饿死**：兼容模式也不许插队）/ 与其他持有者无冲突
   - 升级原地 max 强度；冲突升级保留旧授权排队（与 PG 一致，互升死锁归 Stage R）
   - `release_all(xid)` 清授权 + 清队列项（防死 XID 队头毒化）+ 顺序预授权兼容连续队头；2PL：持锁到事务结束，只升不降
   - `table_lock_state()` 内省快照 = Stage R 表锁半边 wait-for 图的输入

2. **行锁等待设施（`pg-txn/manager.rs`）**
   - `row_wait_registry: Mutex<HashMap<Xid, Xid>>`（waiter → waiting_on）+ Condvar
   - `wait_for(self, blocking)`：谓词直查 active set（不依赖注册边），吸收虚假唤醒，醒来自清边；self-wait 报错；锁序 registry→active（唯一合法嵌套方向，已注释）
   - `end_txn`：commit/abort 共用尾部，`set_state → active 移除 → notify_all` 严格序（广播必在 CLOG 置位之后，被唤醒者重读 CLOG 必见终态）
   - `RowWaiter` 窄 trait 供 heap 层注入（比传整个 TxnManager 窄，便于测试）

3. **commit barrier 下沉 TxnManager**（兑现 Stage L/N 的 M2c 计划）
   - `commit_txn/abort_txn` 内部对整个硬序持 barrier 读守卫；checkpoint "Phase 0" 持写守卫覆盖临界段（begin_lsn 捕获 → ATT/DPT 采样 → CLOG flush → WAL 回收），范围与下沉前逐点相同
   - pg-storage 侧沿用 AttProvider/ClogFlush 模式：`set_commit_barrier` 共享 `Arc<RwLock<()>>`
   - pg-engine 删除自有 barrier 字段及全部守卫点；`txn_manager()` 后门的 checkpoint UB 按构造消除（残余：裸调 commit 不释放表锁，已文档化）

4. **行锁 5 步 xmax 协议（`pg-am-heap/heap_am.rs`）**
   - `row_lock_gate` 在页写 latch 下判定：INVALID/self → Proceed；Committed → `TupleConcurrentlyUpdated`（新错误，与 TupleNotFound 明确区分）；Aborted → Proceed；InProgress → **latch 内注册等待边**后返回 Wait（5a 先于 5b，绝不丢唤醒）
   - delete/update/lock_tuple 改 restart 循环：Wait 时 drop 全部 latch → `wait_row_lock` → 重回步骤 1（"CAS"由页 latch 天然提供，无需原子指令）
   - 崩溃豁免：InProgress 且不在活跃集 → 重读一次 CLOG（happens-before 经 active mutex 传递闭合）后才认定崩溃覆盖——修掉了实现期发现的"CLOG 置位与活跃集移除之间的误判窗口"真 bug
   - 未安装 RowWaiter 时完全保留 M2b 旧行为（heap_abort_visibility 等既有测试原样通过）

5. **HEAP_XMAX_LOCK_ONLY + SELECT FOR UPDATE**
   - `HEAP_XMAX_LOCK_ONLY = 0x1000`（PG 同构）：xmax 置位但非删除——全部 t_xmax 读者（scan/live gate/vacuum 扫描/redo/engine 掩码）逐一核对正确屏蔽；真删除章清 LOCK_ONLY（live + redo 两侧）
   - `lock_tuple`：同一 5 步协议盖 lock-only 章，**不写 WAL**（与 PG 一致；带锁章页面落盘后崩溃，恢复出死 XID 锁章，读者屏蔽、写者经崩溃豁免覆盖，无永久阻塞）
   - parser：`FOR UPDATE` / `FOR SHARE` 子句（LIMIT 后、Eof 前）；exec：filter/ORDER BY/LIMIT 之后、投影之前逐行加锁（与 PG 一致只锁返回行）；FOR SHARE 报 `Unsupported`（multixact 占位）；auto-commit FOR UPDATE 锁随语句结束释放

6. **表锁接线（pg-engine）**
   - 全路径覆盖：exec 各臂 + 公共 DML/DDL；SELECT→AccessShare、DML+FOR UPDATE→RowExclusive、CREATE INDEX→Exclusive（整个 build 单事务化）、CREATE/DROP TABLE→AccessExclusive
   - 释放点：auto_commit 成功/失败双路径 + TxnHandle commit/abort/Drop 五处全核对
   - `lock_table_entry` helper：取锁成功后**重验 registry**（name→OID 一致），配合 drop_table"事务内摘除 registry 先于 commit 放锁"的排序，关闭 TOCTOU

7. **Review 修复清单**（三路对抗审查后）
   - **create_index 快照在 Exclusive 锁等待前获取 → 索引永久缺行**（高）：闭包内取锁后重取快照，测试补 `index_lookup(id=2)` 断言（修复前必红）
   - **跨页 UPDATE 双 latch AB/BA 死锁**（中）：两个 latch 一律按 PageId 升序获取，重 pin 后重查空间 + `new_slot` 最终持锁后计算
   - **table_entry → lock_table TOCTOU**（中）：向已 drop 表的已释放页写入；修复见 6
   - **自真实删除章被补 LOCK_ONLY 复活行**（中）：gate 加 `for_lock` 细分——自 LOCK_ONLY 重锁幂等放行，自真实删除章上锁报错
   - 文档类：wait_for 无超时语义、锁序注释、stamp_lock_only 的 t_cid 有损性、FOR UPDATE 值序加锁死锁面、auto_commit panic 策略

### 设计理由

**1. 为什么"CAS"不需要原子指令？**
页 write latch 使"读 xmax → 判定 → 盖戳"天然原子。§9.1 的 CAS 语义由 latch 串行化提供，等待路径只需保证"注册先于放 latch"。这与跨页 update 既有的"放 latch → 重验"结构同形，改动面最小。

**2. 为什么锁章不写 WAL？**
锁是纯内存语义：崩溃后事务不存在，锁无需恢复。带锁章页面落盘后崩溃，恢复出的死 XID 锁章对读者被 LOCK_ONLY 屏蔽、对写者经崩溃豁免覆盖——WAL-less 既正确又省去 FOR UPDATE 的写放大。XID 64 位单调无复用，排除"陈旧锁章撞上复用 XID"。

**3. 为什么 barrier 下沉用共享 `Arc<RwLock<()>>` 而非 trait+guard 对象？**
与 `set_att_provider`/`set_clog_flush` 的 setter 模式一致且最简单；guard 对象方案卡在生命周期上，收益只是类型层面的抽象。

**4. 为什么 FIFO 公平队列？**
无公平性则 AccessExclusive（DDL）在持续读流下饿死；代价是兼容模式也不许插队（并发 AccessShare 吞吐略降），M2c 规模下正确性优先。

### 与 PostgreSQL 的 trade-off

| 维度 | PostgreSQL | pg_rust (Stage P) | 取舍理由 |
|---|---|---|---|
| 死锁 | wait-for graph + 100ms 检测 + victim abort | **无检测无超时**，锁环 = 挂起 | 归 Stage R；等待边结构（`wait_edges`/`table_lock_state`）已按可消费形状预留 |
| 行锁等待唤醒 | 锁队列按序授予 | 唤醒后与全新写者**平等竞争**盖戳，可饥饿 | 与 PG 行为一致；公平队列留待需要时 |
| 并发更新冲突 | EvalPlanQual 重查（RC）/ could-not-serialize 报错（RR+） | 无 EPQ，`TupleConcurrentlyUpdated` 由调用方新快照重试 | 等价 PG RR 语义；EPQ 是执行器工作，后续 stage |
| FOR SHARE | multixact 共享锁 | **解析后报 Unsupported** | multixact 是独立子系统，占位归后续 |
| 锁章持久化 | LOCK_ONLY 不写 WAL | 同 PG | 无取舍 |
| 表锁自省 | pg_locks 视图 | `table_lock_state()` 程序化 API | 系统表形态归 Phase 6 |
| 升级死锁 | 检测器兜底 | 存在且不处理（同 PG 语义，无检测器） | Stage R |
| 快照读 | 普通 SELECT 不需要表锁以上的东西 | 同；但 `Engine::scan`/`index_lookup`（无所属 XID 的裸 API）连 AccessShare 都不取 | 无 XID 无法 key 锁；DDL 竞态缺口已文档化 |

### 已知残留与后续归队

- **任何行锁/表锁等待环 = 永久挂起**（无检测无超时）→ **Stage R 死锁检测**（接口已预留：`wait_edges` + `table_lock_state`）
- 无冲突 UPDATE 30K TPS 未达（~11.2K，fsync 物理上限；group commit 批窗口/ramdisk 可证锁路径非瓶颈）→ 性能归 Phase 7b
- 唤醒后盖戳无公平性，高竞争下个别事务可饥饿 → 需要时再做
- `lock_tuple` 覆盖 `t_cid` 有损（同语句自插后自锁使行对本语句不可见；当前 executor 不重扫，不可达）→ 子事务/EPQ 到来时重审
- 闭包 panic 跳过 `release_all`（锁 + XID 泄漏，进程级故障策略）→ 已文档化，或后续 catch_unwind
- 裸 `txn_manager()` commit 不释放表锁 → 已文档化；Stage R 落地前考虑守卫包装
- B+Tree 并发（latch coupling + Blink 读写路径 + loom）→ **Stage Q**
- 跨页 UPDATE 空间复查重启无上界（实践中对手有进展必终止）→ 观察项

---

## Stage Q：B+Tree 并发（latch coupling + Blink）+ loom

**状态**：✅ 完成（549 测试全绿；未提交）
**工期**：预估 7–10 天
**验收**：`btree_concurrent` 8/8（含 100 线程 smoke + 小池驱逐风暴 + watchdog 防死锁）；loom 2 模型 20,393 个交错全绿（`LOOM_MAX_PREEMPTIONS=3` 命令通过，模型 1 自钳 2 档已披露）；soak smoke（60s × 32 写 + 4 扫，release）无 miss；TPS 对照臂证明 latch 非瓶颈（见下）

### 交付内容

1. **Latch 拓扑铁律**（index.rs 模块文档：死锁自由的根基）
   - 只向 **DOWN**（root→leaf）与 **RIGHT**（左→右兄弟）获取 latch；绝不向上；持有任何 latch 时绝不向左（左跳一律 drop-then-acquire）
   - Split 按 left→right 持双页；父页绝不在持有子页 latch 时新获取；pessimistic pass 全程持 root 写 latch ⇒ 在线 split 彼此完全串行，读者与乐观叶子插入仍并发

2. **读路径真 crabbing**
   - `descend_to_leaf_guard`：持父读 latch pin 子页再放父（修掉 Stage M"先放父再拿子"的并发窗口）
   - 耦合右跳：持当前页 pin 右兄弟再放当前页；空右孪生（Prepare 未 Copy）跳过语义保留；`MAX_CHAIN_HOPS` 保留
   - 读/扫路径全部消费下降返回的叶 guard（消除 drop-再-pin 窗口）

3. **写路径 optimistic**
   - 读耦合下降 → `pin_leaf_for_write` 在写 latch 下**重验证叶子归属**（并发 split 挪走 key 区间则耦合右跳重 pin；左边界被抬高则 drop 后左跳）→ 去重 + 插入同一 latch 持有期完成（无重复洞）
   - 无 upgrade API（parking_lot 未暴露，且 drop-and-re-pin 的重验证本就不可避免）

4. **写路径 pessimistic + 空间预留**
   - 叶满 → 放全部 latch → `refresh_root_from_meta` → `descend_write_path` 从根耦合写 latch 下行，每层重验证（ROOT 旗校验、SPLIT_INCOMPLETE → Retry、右属 → Retry）
   - **空间预留**：`reserve_split_page` 在触碰 split 对之前分配右页，失败 → 释放重启（不裸抛 Err）
   - 三步 WAL 协议逐字节保留（Prepare/Copy/Commit 公有包装 + `*_on_guards` 内部实现）；flush-right-before-release-left 纪律不变；`split_commit_guarded` 沿已持有路径上行 Commit，WAL 记录与 Stage M 同序同内容
   - 重试预算 `MAX_INSERT_RESTARTS=256`；错误文案区分三种耗尽原因（并发风暴瞬态 / post-crash 不完整 split / stale 内部分隔键间隙）

5. **loom 模型检查**（pg-storage `sync` cfg 别名层）
   - `not(loom)` = 原样 re-export parking_lot（零成本 no-op）；`loom` = loom 原语薄包装（~40+ 调用点零改动）；**Arc 刻意不别名**（`Arc<dyn Trait>` 协变在 stable 不可行，且引用计数非竞争面）
   - loom 下 stub：WAL 后台 worker 不启动、flush_to 内联无 fsync、flush_frame 状态迁移（保留 meta→content 嵌套调度点）、setup fsync no-op（macOS F_FULLFSYNC 是探索速度杀手）；**真实 latch 编排全部在模型中运行**
   - 模型 1（2 写 1 读线性一致）：6,551 交错全绿（自钳 2 档，测试头披露）；模型 2（2 写竞争 split + root 提升）：13,842 交错满 3 档全绿

6. **并发测试与 bench**
   - `btree_concurrent.rs` 8 个：disjoint inserts 逐 key 点查、split 风暴精确计数、并发 scan no-miss（先快照 committed 集再扫描，竞态安全）、重复键 lookup_all、root 分裂竞赛、分配失败注入重启、**小池驱逐风暴**（16 帧强制 split+CLOCK 驱逐交织）、1h soak（`#[ignore]`，env 可调）
   - 全部带 watchdog（死锁回归 = 测试失败而非挂起）
   - `m2c_btree_tps.rs`：auto-commit 100T ≈ 6.6K TPS；**single-txn 对照臂 100T ≈ 13.5K TPS**（摊掉 per-commit fsync，超 m2a 无索引基线）——证明 15K 未达由 fsync/组提交路径主导，**非 B+Tree latch 竞争**

7. **Review 修复清单**（三轮对抗审查后）
   - **delete 的 WAL 记录写错页面**（高，确定 bug）：`pin_leaf_for_write` hop 后 WAL 仍写下降时的旧 PageId → redo 静默丢删除或误删无辜条目；修复为 `guard.page_id()` 重绑定 + 并发 split 中删除 + 崩溃恢复测试
   - **内部层左跳跨父边界 → cascade 把 downlink 插进错误父页**（高，潜在）：cascade 用栈中父页前先验证其确实持有指向 left 的 downlink（不满足响亮报错）；写路径内部层左跳改 Retry；场景入 Known limitations
   - **cascade 中途分配失败 → 子树永久楔死**（中）：`BufferPoolFull` 折叠进重试预算；边界入文档
   - **split_copy 的 flush(st.right) 驱逐窗口冒泡 PageNotFound**（中）：视为成功（当时注释声称"驱逐器必先完成 WAL-before-data 刷盘才摘页表项"——终审发现该顺序描述与实际相反，见下条终审修复）
   - **flush() 干净页快路径破坏 split_copy 耐久契约**（高，第三轮）：并发 flusher 清 dirty 但 fsync 在途时第二个 flush 早退 → 掉电可致 left-past/right-missing 不可恢复（checkpoint 变体可静默陈旧）；修复 `FrameMeta.flushing` + Condvar——并发 flush 等待在途 flush 完成耐久决策后才返回
   - **evict_frame 摘页表项先于刷盘，PageNotFound 容忍失效**（高，终审阻断项）：驱逐顺序原为 ①置 evicting → ②摘映射 → ③flush_frame，窗口 [摘映射, fsync 完成] 内 split_copy 拿到 PageNotFound 提前放行 → 掉电可致 redo Commit downlink 指向空右页（索引静默丢 key）。修复 `evict_frame` 改为**先 flush_frame 后摘映射**（`evicting` 已拒新 pin，映射留着无碍）；flush 失败时清 `evicting` 保留映射传播错误——**顺带修复 Stage N 遗留的"flush 失败帧永久泄漏"**（旧顺序下失败即丢映射、脏内容永久不可达）。与 H1 的 flush_done 握手组合后：split_copy 的 flush 要么找到映射并等待在途驱逐刷盘完成、要么在驱逐者刷盘完成后才见 PageNotFound，两条路径都耐久
   - **根分裂复用 freelist 回收页无 FPI → 恢复后根页损坏**（高，第三轮）：回收页磁盘上是前任内容（`pd_upper != 0`），redo 的 `init_if_fresh` 失效；修复 `create_new_root` 补 `log_page_init`（与 `create` 同模式）
   - **分裂点按条数不按字节 + 不感知待插 entry → PageFull 楔死**（高，第三轮）：新增 `choose_split_slot` 按 PG `_bt_findsplitloc` 思路把 pending entry 字节纳入切点约束（含存在性论证）；父页 downlink 路径同理；side-choice 统一 `entry_cmp` 全序
   - **(key,child) tie 的页号单调假设被 freelist 复用打破**（中，第三轮）：right-ownership 命中时先查父页 downlink 存在性，有则耦合右跳（写楔死降级为多一跳）；insert 叶满一律升级悲观；validate 仅在分隔键相等时容忍乱序
   - **validate 用 handle 缓存 root → 静态树误报**（中，第三轮）：抽 `root_from_meta` 只读函数，open/refresh/validate 共用
   - **undo 重插继承 insert 虚假失败面**（中，第三轮）：`insert_with_budget` 参数化预算，undo 走独立大预算（1<<20），失败日志升 error
   - **split Commit 的周期 FPI 落在 Commit 记录之后 → FPI redo 回滚已提交 split**（P0，Stage T 压测发现）：`split_commit` / `split_commit_guarded` 原先**先 append Commit 记录、后 pin_mut 修改页**；checkpoint 在 Copy→Commit 间开启新 FPI 周期时，pin_mut 触发的周期 FPI 位于 Commit 之后却含提交前镜像（SPLIT_INCOMPLETE 未清）——违反"FPI 内容必须包含所有 LSN < FPI 位的修改"不变式。FPI redo 无条件整页恢复并把 pd_lsn 补过 Commit LSN，Commit redo 的 pd_lsn 守卫跳过清标志/插 downlink → undo H3 页扫描误判已提交 split 为未完成，发伪造 CLR 向父页重复插 downlink。修复：Commit 在固定记录 WAL 位置**之前**用 scoped `pin_mut` 预触其修改的每页（parent→left 降序）打出到期 FPI，append 后改用 `BufferPool::pin_mut_without_fpi` 重取做 apply（被否决的替代方案"持 left latch 跨 append/父页修改直到 apply"会与乐观路径 right-hop/coupling 编排死锁，btree_concurrent 2/2 挂死实证）。复核追加关闭第三方残余：乐观/悲观写路径（`pin_leaf_for_write`/`descend_write_path`）改 `pin_mut_without_fpi` 取锁，且对 SPLIT_INCOMPLETE 页**整段持有期跳过 `ensure_fpi`**——窗口内写按 Stage S 设计放行但绝不发 FPI（无 FPI 即无 stale 镜像；`btree_undo_clr` 两个 in-window 测试为此契约）。初版"flagged 且 FPI 到期才升级"的混合方案因 check-then-emit TOCTOU（判定读 checkpoint_lsn 与 ensure_fpi 重读之间可插入新周期）被复核否决，且 `ensure_fpi` 先补发再升级为时已晚。guarded 根分支对 new_root 的 apply 原先仍是裸 `pin_mut`（fresh 假设在 checkpoint 于 create_new_root→apply 窗口刷过新根时失效，stale FPI 会静默丢弃 slot-1 downlink 且 undo 无法修复），已补 new_root 预触 + `pin_mut_without_fpi` apply。确定性回归 `btree_split_crash.rs::test_btree_split_commit_fpi_precedes_commit_record` / `test_third_party_write_on_committing_leaf_escalates_without_fpi` / `test_btree_split_commit_guarded_root_branch_new_root_fpi_order`（test-hooks 钩子驱动在线根提升交错；均修复前红、修复后绿）
   - 测试类：注入钩子改 thread-local 防并行消耗、loom 桩补调度点、loom 注释修正、TPS 归因对照臂、**m2c_index_concurrent E2E**（索引表 + 并发 DML + 随机 abort + split + 周期 checkpoint + validate/对拍）、并发 flush 单测、混合大小 key 楔死场景、freelist 乱序写路径、回收页根分裂崩溃恢复

8. **CI 与工程化**（设计终审后）
   - CI 修复：`--all-features` 会启用 loom 致全部非模型测试 panic（提交必红）——pg-storage/pg-am-btree test 步骤改默认 features；新增 loom job（`LOOM_MAX_PREEMPTIONS=2`）+ parking_lot grep 守卫
   - `SPLIT_ALLOC_FAILURES` 注入钩子 feature 门控（`test-hooks`，默认关闭，dev-dep 自引用供测试）
   - MSRV 1.86 + `--all-features` 编译 loom 0.7 本机实证通过

### 设计理由

**1. 为什么读路径必须改成真 crabbing（而不是沿用"先放父再拿子"？**
单线程下放父拿子无妨；并发下 parent split 可在窗口内插入，下降会走错子树。crabbing 的代价是父子 latch 短暂重叠（DOWN 序，无死锁面），换来每一层决策都在 latch 保护下。

**2. 为什么乐观写不做 latch upgrade？**
parking_lot 未暴露 upgrade；更根本的是 drop-and-re-pin 之后**无论如何都要重验证**（叶子可能已被 split）——upgrade 省下的只是锁转换，省不掉重验证，引入新 API 得不偿失。

**3. 为什么 pessimistic 全路径写 latch 而不是"安全节点"优化？**
spec（§13.2）就是从根全路径 X latch；split 是稀有路径（乐观路径承担绝大多数插入），串行化 split 换取协议推演的简单性。root 写 latch 同时天然串行化 root 提升，代际校验得以保持简单。

**4. 为什么 loom 层不别名 Arc？**
loom 的 `Arc` 在 stable 上无法做 `Arc<dyn Trait>` 协变，强行别名会级联到全部下游 crate；引用计数不是竞争面，排除它让 cfg 层收敛在 pg-storage 一个 crate 内。

### 与 PostgreSQL 的 trade-off

| 维度 | PostgreSQL (nbtree) | pg_rust (Stage Q) | 取舍理由 |
|---|---|---|---|
| 读并发 | latch coupling（同） | 同（crabbing + Blink 右跳） | 一致 |
| 写路径 | 乐观叶写 + 悲观重走（同） | 同（悲观为**全路径** X latch；PG 有"安全节点"提前释放优化） | 简单优先；split 稀有，性能归 Phase 7b |
| 模型检查 | 无 | loom 2 模型 2 万+ 交错 | PG 无此实践；覆盖 loom 能力边界（多级级联 split 未覆盖，由压力测试兜底） |
| 页合并/压实 | vacuum 触发 merge | **不做**；1-entry 页死空间仅 split 可回收（M2b 既有边界，审查中实测踩到） | 归 M2c+/Stage S |
| 未完成 split 收尾 | 无 CLR（PG 靠 _bt_finish_split 在线收尾） | **不做**（SPLIT_INCOMPLETE 在线拒二次分裂；cascade 中途失败 = 子树写不可用） | 归 Stage S（CLR） |
| 并发 TPS | — | 15K 未达（auto-commit 6.6K，fsync 主导；对照臂 13.5K 证明 latch 非瓶颈） | 硬件 fsync 天花板；batch commit 归 Phase 7b |
| validate | amcheck（可在线，带锁等级） | **静止态检查**（并发写入期 SPLIT_INCOMPLETE 非腐败） | M2c 语义差异已文档化 |

### 已知残留与后续归队

- loom 模型未覆盖多级树的父页递归 split（状态空间限制；由线程压力测试覆盖）→ 需要时专项模型
- 1h soak 未实际执行（60s smoke 通过；命令已文档化 `BTREE_SOAK_SECS=3600`）
- **insert 左跳越界修复（Stage T 压测抓出）**：insert 下降/落叶的左跳曾不受限，可把新条目写过分隔键到左侧页——churn 负载下孪生页被抽干成"黑洞空页"，探测在空页终止返回假 EntryNotFound。修复：insert 专用下降（`descend_to_leaf_for_insert` / `position_for_insert`），左跳限制在同键 run 内；定位型操作（lookup/delete）保持全左跳。回归测试 `btree_insert_left_hop.rs`（红→绿）
- `btpo_prev` 链接陈旧（split 不更新 `old_next.prev`，prev 恒指最旧左页）：右链是 ground truth 所以无正确性影响，但"born-left 重复键 + 空孪生"极端组合下读路径可能漏条目 → 后续 stage 评估
- 叶页死空间永不回收（`remove_entry_at` 只缩 LP 数组）：churn 负载下叶页因死空间反复分裂（上述左跳 bug 的放大器）→ 压缩回收涉及 slotted-page/WAL 不变式，单独评估
- stale 内部分隔键间隙（内部最左子被 delete 抬高 + probe 落间隙）→ 预算耗尽响亮 Unsupported，不自愈 → Known limitation，根治归 Stage S（CLR/分隔键维护）
- validate 的盲区：同父页下相等分隔键的两个子树被对调时不报警（无代码路径能产生；查找经链 hop 自愈）→ 接受
- commit barrier 写 guard 覆盖整个 checkpoint（commit 停顿随 split 脏页增多拉长；文档已对齐，收窄归 Phase 7b）
- CLOG 全局单锁（命中也写锁 + 锁内 I/O）；allocation_lock 下等组提交 fsync → 均归 Phase 7b 性能项
- 1-entry 页死空间压实（page compaction）→ 排入 M2c+ 路线图
- 死锁检测（表锁 × 行锁 × 页 latch 三层等待）→ **Stage R**
- CI：已加 loom job（`LOOM_MAX_PREEMPTIONS=2`，模型 1 自钳披露）与 parking_lot grep 守卫；1h soak 不进 CI → 需要时 nightly
- `SPLIT_ALLOC_FAILURES` 注入钩子已 feature 门控（`test-hooks`，默认关闭，dev-dep 自引用供测试）

---

## Stage R：死锁检测

**状态**：✅ 完成（M2c，工作区测试全绿；未提交）
**工期**：预估 3–5 天
**验收**：`deadlock_detection` 11/11（2/3/4 事务环 + 行锁环 + 混合环 + 共享 victim 双环 + churn soak）；检测延迟实测 99–106ms（≤200ms）；tick p99 ≈ 204–229µs（≤5ms）；检测线程 busy/wall ≈ 0.05–0.07%（<1%）

### 交付内容

1. **DeadlockDetector（`pg-txn/deadlock.rs`）**
   - 后台线程 100ms tick（`EngineConfig.deadlock_detector_interval` 可配）：快照双源 → 迭代式三色 DFS 找环（确定性按 XID 排序）→ 环内 max XID 为最年轻 victim → **撕裂快照复核**（重读双源，环上每边仍在且 victim 仍 active）→ mark + 双 condvar 广播
   - tick 整体 `catch_unwind` + panic 计数（线程不死）；tick 耗时环形缓冲供性能验收；`stop()` 幂等、Drop 兜底 join、stop flag + notify 即时唤醒（shutdown 不等一个 tick）
   - **硬边策略**：行边 = `wait_edges()`；表边 = 等待者 → 所有模式冲突的持有者；FIFO 排队顺序不产生边（PG soft-edge 队列重排超出 M2c，模块文档记录了该盲区与"硬边足以发现纯冲突环"的论证）

2. **Victim 中断通道**（兑现 Stage P 的 TODO）
   - `DeadlockVictims`（`Mutex<HashSet<Xid>>` 共享注册表，**叶锁**：合法嵌套只有 registry→victims 与 entries→victims）
   - `wait_for`：每轮迭代在 registry 锁内**先查 victim flag**——命中则消费 flag、清自己的等待边、返回 `TxnError::DeadlockVictim`
   - `LockManager::acquire`：同构——命中则消费、摘出等待队列、`regrant_heads`（不授予与 victim 仍持有锁冲突的请求）+ 广播，返回 `LockError::DeadlockVictim`；已授予锁保留（2PL），由调用方 abort 路径 `release_all`
   - 标记幂等：`end_txn` 清 stale flag；tick 开头清理已结束 XID 的残留 flag（覆盖 mark-晚于-clear 竞态）
   - 错误管线：`TxnError::DeadlockVictim` → `HeapError::DeadlockVictim`("deadlock detected")→ EngineError；显式事务语义同 PG——当前语句失败，调用方必须 abort

3. **引擎接线**
   - `Engine::open`：创建共享 victims 注册表 → TxnManager/LockManager 各装一份 → 最后启动检测器；`shutdown` 先停检测器再停 storage
   - auto-commit 路径的 deadlock 错误走既有"语句失败 → index undo → abort → release_all"通用通道，零新机制

4. **Review 修复清单**（三轮对抗审查，未发现高危）
   - `end_txn` 锁序注释补 registry→victims 嵌套（文档与代码矛盾）
   - victim 消费路径与 `try_acquire` 的 `entry().or_default()` 空 LockEntry 泄漏（改 `get_mut`）
   - 检测器性能：`table_lock_states` 跳过无等待者的表（克隆成本从总锁数降到竞争锁数）；同一 tick 的 re-verify 复用单次快照
   - 性能测试抖动修复：CPU 预算断言改按生产 100ms interval 实测 40 tick（原 10ms 加速口径余量太薄）
   - engine 模块文档补"虚假 DeadlockVictim 可能性"说明
   - `interval=0` 忙循环（第三轮）：`start` 入口钳制到 1ms 下限 + 测试钉住
   - Torn-snapshot 文档扩写（第三轮）：复核快照自身亦撕裂（never-coexisted 混合环可通过复核），误标概率非零但语义安全
   - `start` 的 `Arc::ptr_eq` 防呆断言（设计终审建议）：三处共享同一 victims 注册表从文档承诺变开发期断言
   - 测试补强（第三轮）：共享 victim 双环（钉住 is_marked 跳过分支）、churn soak-lite（8 线程 3 秒，实测 477 次 victim abort、panic=0、终态全排空）

### 设计理由

**1. 为什么 victim 标记制而非检测器直接 abort？**
victim 通常正阻塞在 wait 里，第三方线程直接拆它的事务会与 victim 自身执行并发。标记 + 唤醒 + victim 自报错（PG 同款形态）让所有清理（index undo、CLOG、release_all）走已有的调用方 abort 路径，零新机制。

**2. 为什么周期 tick 而非 PG 的惰性触发（deadlock_timeout 后阻塞者自查）？**
我们的等待图是双源（row_wait_registry + LockManager），让被阻塞事务自己合并快照会污染 hot path；周期 tick 换取 ≤200ms 的检测延迟（agent 场景敏感），成本被验收约束在 CPU <1%（实测 0.07%）。

**3. 为什么复核后仍接受残余误杀？**
双源快照非原子：复核通过到 mark 落地之间环可能消散且 victim 已合法拿锁继续运行——其下一次 wait 会虚假失败。语义上安全（可重试错误）、概率极低、与 PG 在 deadlock_timeout 竞争下的可观察行为一致；用`end_txn` 清理 + tick 开头清理把残留窗口压到最小。

**4. 为什么 FIFO 排队不产生边？**
环只能由 hold-and-wait 构成；排在前面的等待者本身不持有锁，等待者→等待者的边不构成死锁。PG 的 soft-edge 队列重排会破坏我们的反饿死公平性承诺，明确不做。

### 与 PostgreSQL 的 trade-off

| 维度 | PostgreSQL | pg_rust (Stage R) | 取舍理由 |
|---|---|---|---|
| 触发 | 惰性（`deadlock_timeout` 默认 1s，阻塞者自查） | **周期 tick（100ms 后台线程）** | 检测延迟 ≤200ms vs 1s 级；成本常开但被验收约束 |
| 等待图数据源 | 统一锁表（XID 虚拟锁入同一锁表），大锁下一致快照 | 双源（row_wait_registry + LockManager），非原子快照 + 复核 | 行锁等待不进锁管理器是 Stage P 的热路径取舍 |
| 边类型 | 硬边 + 软边，软环尝试队列重排 | **仅硬边** | 软环罕见；重排破坏 FIFO 反饿死承诺 |
| Victim 选择 | 触发检测的进程自己 | **环内最年轻（最大 XID)** | 保护老事务；代价是跨线程标记竞态（幂等 + 清理兜底） |
| 检测成本 | 无死锁时零成本 | 常开（实测 0.07% CPU，p99 204µs） | 快照只克隆受竞争的表 |

### 已知残留与后续归队

- 虚假 DeadlockVictim 残余窗口（复核→mark 间隙）→ 接受，语义安全，已文档化
- 软边环（纯 FIFO 排队构成）不检测 → 观察项。**核销（Stage T)**：死锁注入压测 1000 环（含无环对照组）全绿，未出现软环形态；维持不检测
- `lock_timeout` / NOWAIT / SKIP LOCKED 无（wait_for 无超时参数）→ Phase 6 协议层需求出现时评估"XID 虚拟锁统一进 LockManager"的重构
- pg-txn 无 tracing 依赖，tick panic 只计数不告警 → 可观测性归 Phase 7a
- SQL 层表达不出纯表锁环（显式事务内 DDL 被拒，AS/RE 互不冲突）→ engine 级表锁环测试用原始 XID 驱动，已注明

---

## Stage S：HOT update + ARIES Undo（B+Tree CLR）+ Multixact 简版

**状态**：✅ 完成（M2c，已提交 ddc1ae6；其后两轮评审修复均已落地：第一轮 C1/C2/H3，第二轮 H1/H2/H4/H5 + B1–B10，工作区测试全绿）
**工期**：预估 7–10 天
**验收**：`btree_undo_clr` 13/13（含修复轮的 9 个状态矩阵测试）+ `btree_split_crash` 5/5 + `hot_update` 5/5 + `hot_chain` 4/4 + `m2c_locks` 16/16 + `m2c_index_concurrent`（并发 DML 抓出 HOT 链递归读锁死锁，见设计理由 6）全绿；`m2b_crash_rounds` 25 轮（CI 口径）全绿，每轮携带 B+Tree leaf/root split、HOT/非 HOT update、`FOR SHARE`；`cargo test --workspace` 601 测试 + `cargo clippy --workspace --all-targets -- -D warnings` 全绿

### 交付内容

三条互相独立的轨道 + 一条把三者压进同一个崩溃流的集成验收。

1. **Multixact 简版（`FOR SHARE`）**
   - `HEAP_XMAX_IS_SHARE = 0x4000`（`t_infomask`），始终与 `HEAP_XMAX_LOCK_ONLY` 同时置位：共享锁与排他锁的区分不引入独立 multixact 段，完整 multixact 推迟 Phase 6
   - `lock_tuple_shared` 走与 `lock_tuple` 同构的 §9.1 restart 门；LOCK_ONLY 位在可见性判定中屏蔽 `t_xmax`，被共享锁定的行照常可见
   - **share/share 真正共存（第二轮修复 H5）**：堆 AM 内维护内存持有者注册表 `(page_id, slot) → XID 集合`。行锁本就无 WAL，注册表同为易失状态，崩溃后与锁章语义一同消失（死 XID 章经崩溃豁免视为 aborted），自洽。首位持有者盖 `t_xmax` 章，后续 FOR SHARE 只注册不覆盖章（`ProceedNoStamp`）；写者/FOR UPDATE 请求者逐一等待**全部**存活持有者（每次 restart 重估集合）；同事务 FOR SHARE → FOR UPDATE/写升级等待其余持有者；对已持排他锁的行再 FOR SHARE 不降级。注册表惰性清理（持有者事务结束不主动移除，下次过门时修剪）
   - SQL 侧 `SELECT ... FOR SHARE`；`m2c_locks::for_share_locks_row_and_stays_visible` 钉住，H5 语义由 `for_share_coexists_with_for_share` / `writer_waits_for_all_share_holders` / `for_share_upgrades_within_same_txn` / `for_share_upgrade_deadlock_detected` 钉住

2. **HOT update**
   - `HEAP_HOT_UPDATED`（旧版本）/ `HEAP_ONLY_TUPLE`（新版本）+ `t_ctid` 前向链，链不跨页
   - `hot_eligible` 判据：表上**所有**索引列取值不变（由调用方断言）；旧页是否有空位由 AM 自行判定（第二轮修复 B7 文档澄清）——有空位则同页追加新版本并跳过索引维护，空位不足则回退跨页非 HOT 路径
   - `HeapHotUpdate` WAL 记录（`page_id, old_slot, new_slot, new_tuple, xmax`）+ pd_lsn 守卫的幂等 redo（10x 重放回归测试，B1）
   - 可见性侧：`index_lookup` 与 scan 在旧版本不可见时沿 `t_ctid` 跟链**直到链尾**（第二轮修复 H1：原先硬编码 8 跳上限，9+ 次同页 HOT 更新的行会从 scan 和 index_lookup 同时消失——无 vacuum 系统链只增长。三处链跟随统一为 pg-am-heap 的两个共享 helper：前向 `follow_hot_chain`、反向 `hot_chain_root`，均以页内 slot 数为环保护上界，越界报 `Corrupted`；`hot_chain_root` 顺带把每跳全页扫描改为一次 `t_ctid→slot` 映射，B6）
   - **索引维护缺陷修复**：`HEAP_ONLY_TUPLE` 自身从未获得索引项，因此对它的改键 update / delete 必须退掉**链根**的索引项。原实现按后代 TID 删除，报 `EntryNotFound` 并让索引与堆失去一致；新增 `Engine::hot_chain_root`（页内反向遍历 line pointer 到首个非 `HEAP_ONLY_TUPLE` 版本，HOT 链不跨页所以搜索是页局部的），回归测试 `dml_on_a_hot_descendant_retires_the_chain_root_entry`
   - **CREATE INDEX bulk load 缺陷修复（第二轮修复 H2）**：bulk load 的 heap scan 产出的是可见版本——HOT 链尾——按链尾建项会让后续改键 update / delete 经 `hot_chain_root` 删除时永远 `EntryNotFound`。修复：建项前把可见版本映射到链根（create_index 持 Exclusive，无并发写者竞态）。回归测试 `create_index_over_hot_chains_then_delete_is_consistent`

3. **ARIES Undo + B+Tree CLR**
   - `UndoHandler` trait + `UndoContext`（`pg-storage/recovery.rs`）：handler 由 `pg-engine` 注入，因为 `pg-storage` 不能反向依赖 AM crate
   - `HeapUndoHandler`：堆无需逐条撤销（MVCC 天然屏蔽），唯一动作是把 ATT 每个 XID 在 CLOG 盖 `Aborted`——崩溃可能根本没写出 `TxnAbort`（深审修复 B3 文档化：该盖章无 WAL 记录、无显式 flush，首次 checkpoint 的 `ClogFlush` 钩子落盘前仅存在于内存；此前崩溃无害——下次恢复从 WAL 重推同一 ATT 并重盖，标记幂等，且缺 CLOG 项本就读作 `InProgress`（MVCC 不可见），与 Stage N"无显式堆 undo"决策一致）
   - `IncompleteSplitTracker`：redo 期间由 Prepare/Copy/Commit/CLR handler 维护（`mark_prepare` / `mark_copy` / `clear`），redo 结束后剩下的就是需要 undo 补齐的 split；`mark_prepare` 记录 Prepare 的 LSN，填入 CLR 的诊断字段 `redo_ref_lsn`（第二轮修复 B8）
   - `BTreeUndoHandler`：按 level 降序（叶先于父，深审修复 B4：同级 split 再以左页 id 为决胜键，CLR 发出顺序跨恢复字节确定）对每个未完成 split 调 `finish_incomplete_split`；只到 Prepare 的 split 用 `choose_split_slot_readonly` 重算中点。**H3（第一轮修复）**：undo handler 无条件运行并额外**扫描已分配页上的 `SPLIT_INCOMPLETE` 标志**——Prepare 早于 checkpoint 的 split 在重放窗口内不留记录，但标志已持久化在页上
   - `BTreeSplitCLR` 记录（判别式 50）把 Copy + downlink + 清 `SPLIT_INCOMPLETE` 合成一条幂等记录；字段序为 `left_page / right_page / level / copy_start_slot / redo_ref_lsn（诊断用）/ parent_page / parent_insert_slot / new_root_page / meta_page / separator_key`（深审修复 B5：`separator_key` 移至**末尾**——analysis 阶段只对定长前缀做前缀解码，bincode 标准配置无长度上限，CRC 通过的坏长度前缀会触发无界分配；Stage S 新增判别式、pre-release，布局变更无迁移负担。`BTreeSplitCLRRecord::decode` 另加 `MAX_CLR_SEPARATOR_KEY_BYTES`（≈2698 + trailer）上限作纵深防御）
   - **C1 收尾计划按当前页内容决定（第一轮修复）**：右页有 entry = Copy 已完成（NoMove，永不重复搬运，分隔键取右页首项）；右页从未写过 = 搬运 `left[copy_start_slot..]`（Move）；右页写过但已空 = Copy→Commit 窗口内右半被删光，**unlink** 放弃分裂（把空右页摘出兄弟链、只清标志，CLR 的 parent/new_root/meta 置 INVALID）
   - **C2 级联（第一轮修复）**：父页放不下 downlink 时 undo 先分裂父页——递归至根——每级由自己的 CLR 完成；恢复单线程，任意级联前缀在下一次恢复时重新收敛
   - **`apply_split_clr` 单一实现**：undo 路径与 `BTreeSplitClrRedoHandler` 调同一个函数，逐页 pd_lsn 守卫，收敛性是结构性的而非两份手写代码的巧合
   - **`finish_incomplete_split` 改为 log-then-apply**：只读收集 → append+flush CLR 拿到 LSN → apply → 按 right→(new_root/parent/meta)→left 的顺序刷盘。任何页字节都不在 CLR 的 LSN 存在之前被改动
   - **undo 期页修改的撕页防护（第二轮修复 H4）**：undo 阶段在 `checkpoint_lsn` 播种**之前**运行是刻意的——提前播种会让 `pin_mut` 在 undo 期间发 FPI，而 FPI 会把 pd_lsn 顶过已 append 的 CLR 的 LSN，使 apply 的逐页幂等守卫跳过 CLR 欠下的修改（实测 `btree_undo_clr` 两个 H3 测试即如此失败）。正确做法：`emit_and_apply_clr` 在 append CLR **之前**为每个将被修改的页显式 append 前像 `FullPageImage` 记录——FPI 重放无条件恢复前像（正是撕页修复语义）并把 pd_lsn 补到 FPI 自己的 LSN（仍低于 CLR），CLR 再干净地重放其上。为保证逐轮恢复收敛（FPI 重放会把页 pd_lsn 顶到 FPI 的 LSN），CLR 的 NoMove/unlink 分支现在也给右页盖 CLR 的 LSN

4. **集成崩溃验收（`m2b_crash_rounds`）**
   - `ixt(id INT, name TEXT)` + `name` 上的 B+Tree；索引键宽约 500B → 每叶仅约 15 项，一轮几十次插入即产生多次叶分裂与一次根分裂，kill 落点因此可能正处于 split 协议中途
   - 同一 op 流混入 HOT update（只改无索引的 `id`）、非 HOT update（改索引列 `name`）、`FOR SHARE`；每个 op 最多新增一行，以维持父进程 mid 模式 `extras <= 1` 的前缀持久性不变式
   - 每轮恢复后除既有的行内容比对外，追加：`validate()` 通过、每个已提交 `ixt` 行都能经索引查到、`ixt` 行数 > 30 时 `tree_level() >= 1`（否则该轮没有真正跑到 split 恢复，宁可响亮失败）

### 设计理由

**1. 为什么 undo 只补齐 split，不回滚堆元组？**
§11.3 的简化 undo：堆的可见性判据是 `CLOG[xmin]`，把 ATT 成员盖成 `Aborted` 即让其全部写入不可见，逐条物理回滚是纯浪费。B+Tree 不同——`SPLIT_INCOMPLETE` 的右兄弟已在 `btpo_next` 链上但没有 downlink，这是**结构**破损，不是可见性问题，必须补齐。

**2. 为什么补齐（redo-style）而不是回滚 split？**
Prepare 已经把左页标 `SPLIT_INCOMPLETE`、右页初始化完毕，Copy 可能已把上半 entry 搬走。往回退需要把 entry 搬回并释放右页；往前推只需补 downlink。PG 同样选择"下一个访问者补齐"，我们只是把补齐时机固定在恢复期。

**3. 为什么 undo 也必须 log-then-apply？**
先改页再写 CLR 会留下"左页已 rebuild、右页已收到 entry、WAL 里没有 CLR"的状态；下一次崩溃恢复的 undo 会把同一批 entry 再搬一次。这正是本 stage 修掉的真实缺陷（右页 452 项而非 226 项，scan 返回 678 行而非 452 行），根因有两处叠加：`apply_split_copy` 是**追加**语义而 CLR redo 无条件传 `move_to_right = true`；`finish_incomplete_split` 从未给右页盖 CLR 的 pd_lsn，于是重放时 Prepare 的右页初始化被跳过、CLR 又追加一遍。
**幂等不变式**：`move_to_right = right_lsn < clr_lsn`。左页已过 CLR 而右页没有 = 搬走的 entry 无处可寻，报 `Corrupted` 而不是静默丢数据。

**4. 为什么 HOT 的索引维护要找链根，而不是给后代补一个索引项？**
给后代补索引项就等于不做 HOT。PG 用页内 line pointer 重定向解决同一问题；我们的链不跨页，所以按 `t_ctid` 反向搜一页即可定位链根，且链上所有版本共享同一索引键（HOT 的前提就是索引列不变），链根的索引项携带的正是调用方读回的那个键。

**5. 为什么用宽索引键而不是批量插入来制造 split？**
父进程的 mid 模式要求每个 op 最多多出一行，批量插入会直接破坏这条不变式。把键 padding 到 500B 让每叶只装约 15 项，于是单行插入也能密集触发分裂。

**6. 为什么 HOT 链遍历必须复用已 pin 的页，而不能再 pin 一次？**
`parking_lot::RwLock::read()` 不可重入：同一线程持读锁期间再取读锁，只要中间有写者排队就自锁，而它还攥着外层读锁不放，整个 buffer pool 随之雪崩。首版 HOT 链遍历（`HeapAM::scan` 与 `Engine::heap_tuple_visible`）对 `chain_tid.page_id` 重新 `pin`，在 `m2c_index_concurrent` 的 6 写者 + checkpoint 并发下必然死锁（实测卡满 600s 看门狗，同一测试在 Stage R 基线只需 6.1s）。修法是直接读外层已 pin 的页——`HEAP_HOT_UPDATED` 只由同页快路径 `stamp_hot_update` 盖，**HOT 链永不跨页**，因此复用是语义使然而非权宜；`t_ctid` 若指向别页即为损坏，直接终止遍历。

### 与 PostgreSQL 的 trade-off

| 维度 | PostgreSQL | pg_rust (Stage S) | 取舍理由 |
|---|---|---|---|
| 共享行锁 | multixact 段（多持有者共存） | **`t_infomask` 单 bit（`HEAP_XMAX_IS_SHARE`）+ 堆 AM 内存持有者注册表（H5）** | 锁本就无 WAL，注册表同为易失状态、崩溃即消失，语义自洽；完整 multixact（持久段、成员溢出页内）推迟 Phase 6 |
| HOT 旧版本 | line pointer 转 REDIRECT（由 prune 回收） | **保留旧元组，靠 `t_ctid` 跟链**（LP REDIRECT 在本系统**没有生产者**——spec 偏差，B4 已注明；redirect 跟随分支加 slot 数上界防坏页栈溢出） | 无 vacuum/prune，页内死空间不回收 |
| HOT 索引项回收 | vacuum 回收，update 期间不删索引项 | **改键 update / delete 即时删链根索引项** | 无 vacuum，只能即时维护；代价是需要 `hot_chain_root` 页内搜索 |
| 未完成 split | 下一个访问该页的读者/写者补齐 | **恢复期 undo 阶段补齐 + CLR** | 在线路径不必处理"别人的半成品"；代价是恢复多一个阶段 |
| Undo 范围 | 逐条物理 undo（含 CLR 链） | **仅 CLOG 盖 Aborted + 结构补齐** | MVCC 屏蔽让堆 undo 变成空操作 |

### 已知残留与后续归队

- `BTreeSplitCLRRecord.redo_ref_lsn` 仅诊断用；redo 窗口内见到的 Prepare 其 LSN 已记入 `IncompleteSplit` 并填入 CLR（B8），仅 H3 页扫描发现的 split（Prepare 早于重放起点）保持 `Lsn::INVALID`；CLR 循环保护实际由逐页 pd_lsn 守卫承担 → 若将来出现嵌套 CLR，需要真正记录参考 LSN
- ~~HOT 链深度上限硬编码为 8；超长链的尾部版本在 `index_lookup` 中判不可见（scan 不受影响）~~ **已修复（H1）**：原说法有误——8 跳上限同时影响 scan 与 `index_lookup`（9+ 次同页 HOT 更新的行从两者一起消失）。现在两处前向跟随统一走 `follow_hot_chain`，跟到链尾、以页内 slot 数为环保护上界；回归测试 `hot_chain_deeper_than_8_hops_visible_via_scan_and_index`（engine 级 scan + index_lookup）与 `test_hot_update_chain_20_followed_to_end`（heap 级）
- 无 page prune / vacuum：HOT 链把页填满后即退化为跨页非 HOT update → M2c+ 路线图
- undo 阶段的两处全页扫描（`scan_split_incomplete_pages` O(allocated_pages)、`find_parent_page` O(N × allocated_pages)）：恢复单线程且罕见、只读 pin，阶段内可接受；大库恢复 I/O 可闻时再优化（P2-1/P2-2）
- share 持有者注册表（H5）条目在真实 delete/update 盖戳时由 gate 的 `note_stamp_overwrite` **即时摘除**（非惰性）；惰性修剪只覆盖崩溃持有者残留（死 XID 章视为 aborted 兜底）——盖章在摘除后失败会在两者间留一个无注册项的锁章，仅延迟等待、无正确性影响（P2-4 实测澄清）
- `m2b_crash_rounds` 默认 25 轮（CI 口径），plan 的 1000 轮口径需手工跑 → Stage T 的崩溃自动化承接
- ~~Multixact 简版记不住共享锁持有者集合，因此不支持"多个事务同时持共享锁后其中之一升级"~~ **已修复（H5）**：堆 AM 内存持有者注册表支持 share/share 共存与升级等待；仍归 Phase 6 的是完整 multixact（持久段、成员集合溢出的页外存储、崩溃后仍精确的持有者恢复——当前注册表崩溃即弃，靠"死 XID 章视为 aborted"兜底，与无 WAL 锁章的设计一致）
- **✅ C2 级联路径专项深审（2026-08-28,Phase 2 前置清偿）**：`finish_incomplete_split` / `ensure_downlink_slot` / `split_page_in_undo` / `apply_split_clr` 全路径逐行审计，**未发现正确性缺陷**。此前未独立验证的关键声明逐条复核成立：① `choose_split_slot` 返回值域限定 `(1..count)`（index.rs:3144），级联右页首项读取不存在越界面；② 落侧选择 `entry_cmp(.., false)` 走内部页 `(key, child)` 全序，与在线级联同规则；③ level 降序 + 左页 id 决胜键的排序使级联永不撞上仍带 `SPLIT_INCOMPLETE` 标志的页（`split_page_in_undo` 的响亮报错确为不可达防御）；④ 互为递归深度以 4-bit level 上界（`ensure_root_promotion_fits` 双调用点齐备）；⑤ 级联每级独立 CLR + 前像 FPI + 完整刷盘，崩溃于级联中途的再收敛（重放已完成 CLR 为幂等空转、原始 split 重推导落点）逻辑闭合；⑥ redo 与 undo 共享 `apply_split_clr` 且 CLR redo 清 tracker，与 H3 页扫描的标志判据互不矛盾。测试覆盖映射（`btree_undo_clr` 13/13 绿，57s）：三种收尾计划（Move/NoMove/Unlink）、C1 窗口内插入落左/落右、窗口内删除、级联父满/级联中途崩溃注入/多级级联、H3 扫描双形态——无覆盖缺口。两条非阻塞观察：**(a)** 级联产生的孤儿页（unlink 的空右页、崩溃轮次间重复分配的右孪/新根保留页）按轮泄漏数页，与"既定泄漏"哲学一致但未在泄漏清单中显式列名，已补记于此；**(b)** `choose_split_slot` 的 `PageFull` 兜底在 undo 期意味着恢复失败（库打不开）——键长上界论证其不可达，但它是"恢复响亮失败"面，若将来放宽 `MAX_INDEX_KEY_BYTES` 需重估

---

## Stage T：100 并发压测 + Benchmark + M2c 综合验证（M2c 出口）

**状态**：✅ 完成（release 全量 621 测试全绿；M2c 出口）
**工期**：预估 5–7 天
**验收**：见下"验收终账"；C 类全过，P 类按 §20 下调并归因落盘（`docs/phase1-m2-benchmarks.md`）

### 定位

验证型 stage：无新机制，交付压测/基准/文档，并用它们把前五个 stage（P/Q/R/S + 存储底座）第一次全部放在一起长时间压。**它抓出 5 个此前全绿测试发现不了的真 bug**——这是本 stage 的核心价值。

### 交付内容

1. **压测设施**（全部带 watchdog，回归=失败而非挂起）
   - `m2c_stress.rs`：N 连接混合负载（INSERT/HOT UPDATE/DELETE/点查 + 显式事务 + 后台 checkpoint），sleep 配速；终态堆↔簿记逐行比对 + 索引 validate + 泄漏三连查；env 可调（CI 30s/16conn）
   - `m2c_deadlock_stress.rs`：随机 2–4 事务环（Barrier 保证闭合）+ 无环对照组；断言恰好一个最年轻 victim、有界延迟、零误报、零泄漏
   - `m2b_crash_rounds.rs` 并发子进程变体：多线程写（含索引表/HOT/持续分裂）+ 后台 checkpoint，随机点 kill -9，逐线程前缀持久性 + 恢复一致性校验
2. **Benchmark 集合**：验收命令 5 个 bench 全部就位 + 补 `heap_mixed`、`btree_split`；`docs/phase1-m2-benchmarks.md` 落盘（每项 target + 实测 + 未达标归因 + 长跑实际执行记录）
3. **压测抓出并修复的 5 个 bug**（全部带红→绿确定性回归测试）
   - **checkpoint/FPI 竞态（P0）**：split Commit 先 append 后 pin_mut，新 FPI 周期在窗口开启 → FPI 落在 Commit 之后但含提交前镜像 → 恢复复活未完成 split。修复：Commit 修改页全部 pre-touch（FPI 先于 Commit 记录落 WAL）+ apply 走 `pin_mut_without_fpi`；第三方写者路径 flagged 页整段跳过 FPI（TOCTOU 安全）
   - **恢复侧 loser 索引补偿缺失（P0，预存）**：kill 落在索引维护与 commit 之间 → 可见行永久丢索引项（在线 abort 有 undo 日志，恢复路径无对应物）。修复：`compensate_loser_index_entries`（从 WAL 收集 loser 受害 tid，按堆页字节重算 (key, chain_root)，幂等重插 + CRC resync 回卷扫描起点）
   - **WAL 撕裂尾部误判 corrupted（高）**：预分配段的零填充使撕裂尾"看起来完整"但 CRC 失败 → 重开硬失败。修复：`is_torn_tail` 双重判定（header LSN == 位置 + 记录之后全零）；已知局限（payload_len bit-rot 放大场景）文档化，根治（header 自 CRC）归后续
   - **insert 左跳越界（高）**：新条目可写过分隔键，churn 把孪生页抽干成"黑洞空页" → 假 EntryNotFound。修复：insert 限同键 run 内左跳
   - **并发重复 run 跨边界乱序（高，release 50% 复现）**：陈旧 prev 链 + 边界落位乐观检查竞态 → (key,tid) 链序倒置且 validate 的相等-separator 豁免放过了它。修复：`nearest_nonempty_left`（prev 降级为提示、向右走 ground-truth 链找真左邻）+ slot-0 落位在左邻写闩内原子化 + 乐观/悲观两路径同一判定 + validate 新增全链 `last < first` 严格序检查

### 验收终账

| 验收项 | 结果 |
|---|---|
| 全量回归 | ✅ debug 618 + release 621 全绿（含 loom) |
| 1000 轮崩溃（含 split-in-progress） | ✅ 3043s |
| 并发崩溃 × 激进 checkpoint | ✅ 40 轮连跑全绿（修复后） |
| 保底压测 50conn×100tps×30min | ✅ 1802.7s，终态一致、零泄漏 |
| 挑战压测 100conn×60min | ⚠️ 未执行（命令已文档化） |
| 死锁注入 1000 环 | ✅ 每环恰好 1 victim、对照组 0 误报、延迟 ≤78ms |
| 性能 P 类 | 按 §20 下调：WAL 18.3MB/s、并发 INSERT 6.6K（均 fsync 封顶，对照臂证明非 latch/锁竞争）；读路径全部超标（点查 1.05M QPS、BP 随机读 2.1M ops/s、CLOG 命中 98.4%/100%） |
| 回归传承（M1/M2a/M2b） | ✅ 含在全量中，无弱化（抽查确认 Stage S/T 对既有测试只有增强） |

### 已知残留与后续归队

- 挑战档长跑与并发 crash 1000 轮未执行（时间成本；命令在 benchmark 文档）→ 需要时手动
- torn-tail 的 header 无自 CRC（payload_len 被 bit-rot 放大的残余误截窗口）→ 结构性修复归后续（PG xl_crc 模式）
- `btpo_prev` 陈旧链（prev 恒指最旧左页）已从"纯文档"升级为被 `nearest_nonempty_left` 实际依赖提示——残余窗口（左侧全空时的 TOCTOU）有 validate 全链检查兜底 → 后续 stage 评估 prev 维护
- 叶页死空间不回收（churn 分裂放大器）→ 压实/合并归 M2c+/vacuum(M3)
- **已知 flaky（M3 Stage A 期间发现，预存）**：`btree_concurrent` 套件在 release 下存在间歇性失败。观测记录：早期实测 15 跑出现 **5 个不同测试** flaky（`concurrent_disjoint_inserts_all_found` 丢 key 0 占 2/15，疑 root split 路径丢失更新）；边界落位修复（乱序治理）后复测 15 跑仅 `concurrent_duplicate_keys_lookup_all` 失败 1 次——说明多数 flaky 与该修复同源，但**仍有残余**。干净 HEAD worktree 复跑可复现，零依赖 pg-txn，非 Stage A 回归 → 单开修复会话处理（重点：剩余重复键并发路径），未阻塞 Stage A 收口
- 所有性能 P 类未达标项的根治（batch commit、O_DIRECT、io_uring）→ Phase 7b

---

## Stage A（M3）：快照注册表 + horizon

**状态**：✅ 完成（debug 全量 636 绿 + clippy/loom-check 全绿；S2 性能验收通过）
**工期**：预估 3–4 天
**验收**：六路径注册覆盖 / 泄漏自由 / horizon 并发与原子性专项 / 100 线程 churn 全部带 watchdog 落地；**性能（S2 协议，5×300s 取均值）：87.2 txn/s vs M2c 基线 86.8（+0.5%，噪声界 ±3% 内，无统计显著回归）——注册开销不可测，R2 通过**

### 交付内容

1. **注册与构造原子化（B1，tech-selection §3.3 v1.3）**
   - `TxnManager` 新增 `TxnShared { active, snapshot_xmins: BTreeMap<TxnId, usize> }`（xmin → 引用计数），active set 与 registry 合并进**同一把锁**（`crates/pg-txn/src/manager.rs`）；`snapshot()` 在读取 active set + XID clock 的**同一临界区**完成 xmin 注册，签名改为 `snapshot(current_xid) -> (Snapshot, SnapshotGuard)`，guard `Drop` 减计数、归零删键
   - caller-wrapper（先构造后注册）形态按 B1 否决，反例（U xid=15 未注册 → vacuum 取空 registry horizon → 删除者提交 → U 必见行被回收）写入 `snapshot()` 的 doc
2. **反枚举护栏（v1.4 口径）**
   - `Snapshot` 五个字段收为 `pub(crate)`；外部读取走访问器（`xmin()/xmax()/xip()/current_xid()/curcid()`），engine.rs 约 21 处与 heap_am.rs 17 处字段访问随迁
   - `Snapshot::everything()` 保持 pub，是明确的**不注册**特例（目录引导 `Engine::open` + 测试路径）；doc 明示 xmin=0 注册即 horizon 钉死
   - pg-txn 集成测试的全字段构造走 `#[doc(hidden)] Snapshot::new_unregistered`（crate 内实现，CI grep 不拦）；测试/bench 的 writer 场景改造用 `set_current_xid`/`set_curcid`
   - 计数断言：`TxnManager::live_registered_snapshots()`（AtomicUsize 镜像）== registry 引用计数和（静息点断言，`snapshot_registry.rs` / `m3_snapshot_coverage.rs`）
   - CI grep（loom job）：`Snapshot[[:space:]]*\{` 字面构造（豁免"整行即 `-> Snapshot {` 签名"）与 `impl Snapshot` 块均禁止出现在 `crates/pg-txn` 之外；模式只用 POSIX 字符类（`\b`/`\s` 在 BSD grep 下静默失效——设计终审发现原护栏从未真正生效，已修复并做正反注入验证：现状绿、注入 crate 外字面构造被拦）
3. **六调用点适配**：`begin_txn`（guard 随 `TxnHandle`，commit/abort/Drop 注销）、`auto_commit`（`_snap_guard` 绑到帧尾，成功与失败两路径都注销）、`create_index` re-snapshot（`_re_guard` 随外层闭包）、纯 SELECT / `Engine::scan` / `Engine::index_lookup`（guard 随调用帧）
4. **horizon API**：`TxnManager::oldest_snapshot_xmin()`（registry 最小键；registry 空则取 **active set 最小 XID**——覆盖 begin→snapshot 窗口的结构性修正（review P2，PG OldestXmin 同构：backend xid 与快照 xmin 都参与水位）；二者皆空才取 `txn_id_clock.current()`）+ `Engine::oldest_snapshot_xmin()` 透传
5. **panic 语义（O1 决定：不加护栏）**：默认 unwind 策略下 panic **会**执行 guard 的 `Drop`，快照正常注销、horizon 不受影响；仅 `panic=abort`/`mem::forget` 跳过 Drop → horizon 永久偏低（vacuum 退化为不回收，安全但失效），与 `auto_commit` 既有 panic 策略代价一致。写入 `SnapshotGuard` 与 `auto_commit` 的 doc（review F1 修正：初版误写为"panic 跳过 Drop"，与 unwind 实际行为相反）
6. **测试**：`pg-txn/tests/snapshot_registry.rs`（注册/注销/引用计数、空 registry→clock horizon、horizon=min key、everything() 不注册、并发注册注销无漂移、**B1 原子性专项**——horizon 永不越过任一已返回未销毁快照的 xmin）；`pg-engine/tests/m3_snapshot_coverage.rs`（六路径注册覆盖、auto_commit 失败路径与 TxnHandle::Drop 泄漏自由、**auto-commit DML 快照先于锁等待注册**（v1.4 路径）、100 线程 churn 归零）；全部并发用例带 watchdog

### 与 PG 的 trade-off

| 维度 | PG | 本实现 | 取舍 |
|---|---|---|---|
| 快照登记 | 每后端 ProcArray 自有槽位，无共享锁 | 全局单 mutex 的 `BTreeMap` registry | 临界区变长是新共享热点（§11 R2）；S2 判定无统计显著回归则维持，超标备选分片 registry（xmin 聚合仍取全局 min） |
| horizon | OldestXmin 综合 backend xid / KnownAssignedXids 等多源 | registry 最小键；空取 XID clock 当前值 | 单源语义更简单；安全论证靠 XID 单调性（§3.3 v1.2 重写版），不允许改回"集合包含"式 |
| panic 路径 | 后端退出即清理 proc 条目 | unwind 会执行 guard Drop 正常注销；仅 panic=abort/forget 使 horizon 永久偏低 | 决定（§11 O1）：与 auto_commit 既有 panic 泄漏 XID/锁的进程级失败策略代价一致，不加护栏（review F1 修正了初版的错误描述） |

### 已知残留与后续归队

- registry 全局单锁在高并发短查询下是共享热点（§11 R2）→ **S2 已判定通过**（87.2 vs 86.8，噪声界内；数字见 `docs/phase1-m2-benchmarks.md` 基线条目与本文"验收"行）；分片 registry 备选保留
- panic 泄漏 horizon 无护栏（已决定的语义）→ 若未来改进程级 panic 策略需重估
- `#[doc(hidden)] Snapshot::new_unregistered` / `set_current_xid` / `set_curcid` 是全字段构造/改写逃生口（供 pg-txn 集成测试与 AM 测试）；CI grep 只拦 crate 外的构造，crate 内新增关联构造函数靠 review 把关
- horizon 自省目前仅 API（`oldest_snapshot_xmin()`）；§6.2 的指标暴露归 Stage E（可观测性）
- vacuum 本体（取 horizon 一次、全程使用）归 Stage C/D

---

## Stage B（M3）：HeapCleanup WAL + redo + §4.6 槽位寻址重构

**状态**：✅ 完成（debug 全量 651 绿 / 1 已知 flaky（首次全量）；修复轮后复跑 654 绿 / 0 失败，含 F1–F5 新增用例；clippy 全绿；loom 用例不受影响——pg-am-heap/pg-storage 本无 loom feature，仅 pg-am-btree 的 loom 用例经 `cargo check --features loom` 验证不受影响；未 commit——等用户确认）
**工期**：预估 5–6 天
**验收**：payload roundtrip / `first_fit_slot`·`add_tuple_at` 单测 / `add_tuple` 组合行为等价（双页逐字节对比）/ `test_heap_cleanup_redo_converges`（在线 vs 重放整页 8192B 逐字节一致）/ `test_heap_cleanup_redo_idempotent`（同记录重放 10× 幂等，含链 unlink 变体）/ `test_slot_reuse_after_compact_redo_*` 四路径（insert / HOT / 同页非 HOT / 跨页落中部压实页）全部崩溃重放按 WAL 承载 slot 复现、无 diverged / analysis DPT 分类（压实页 + unlink 前驱页，不含重链目标页）全部落地。**回归**：m2b crash rounds 4/4 绿（R4 门槛在 §4.6 重构后、compact 落地前先行验证过一次，收口时复验）；首次全量 651 passed / 1 failed（失败项为已登记 flaky，详见下），**修复轮后终审复跑 654 passed / 0 failed**——失败项为 stage_spec 已登记的 `btree_concurrent` 预存 flaky（`concurrent_hundred_thread_smoke` 丢 key 0，与登记的 root-split 丢失更新疑似同源；本 stage 未触碰 pg-am-btree，pg-storage 改动纯增量；该测试单独重跑 5 次 4 过 1 挂，flaky 特征吻合）。**性能**：criterion 基对比不可用（`target/criterion` 基线来自更早 stage、机器又在并发跑全量回归：e2e -78% / no_fsync +26% 均为噪声，不可解释）；结构性论证——重构为纯重排，WAL 字节量与 I/O 不变，`first_fit_slot` 的 LP 扫描与被拆掉的 `add_tuple` 内部 first-fit 扫描同构，insert 路径净工作量不变

### 交付内容

1. **§4.6 槽位寻址重构（R4 前置，行为中性）**
   - `SlottedPage::first_fit_slot(page) -> Option<u16>`（纯读，corrupt header 下钳制 `pd_lower` 防越界）+ `add_tuple_at(page, slot, bytes)`（`slot == slot_count` 追加新 LP；`slot < slot_count` 仅允许回收 `Unused`；其余 `InvalidSlot` 硬错）（`crates/pg-am-heap/src/slotted_page.rs`）；`add_tuple` 退化为二者组合，对外行为不变（`slot_addressing.rs` 双页逐字节等价测试钉死）
   - 四处在线路径全部改为"先 `first_fit_slot`（或 `slot_count`）选 slot → 写 WAL（slot 随记录承载）→ `add_tuple_at` 落位"：insert、HOT update、同页非 HOT update、跨页 update（`heap_am.rs`；跨页路径 slot 选择保持在最终双 latch 落定之后，反向扫描使压实后中部页成为 update 落点）
   - 三个 redo handler 全部改调 `add_tuple_at(page, rec.slot, ..)`：HeapInsert、HeapUpdate（同页 + 跨页两分支）、HeapHotUpdate（`redo.rs`）；"预测—断言"耦合删除，slot 不可用即 `MetadataCorrupted` 硬失败（语义与旧 diverged 检查一致）
   - **WAL 布局核查结论**：`HeapInsertRecord.slot_id`、`HeapUpdateRecord.new_tid`、`HeapHotUpdateRecord.new_slot` 本就已承载 slot——**无磁盘格式变更**
2. **`HeapCleanup = 8` payload**（`pg-storage/src/wal/record.rs`）：`(page_id, unlink_prev_page, unlink_next_page, dead_slots[])`；判别式 8 即 Stage-0 预留值，未新增占号。字段顺序不变量沿用 CLR B5 先例：三个定长 page id 在前、`dead_slots` 定 LAST——analysis 只前缀解码定长字段，不信任变长 Vec 的长度前缀；`MAX_HEAP_CLEANUP_SLOTS = (PAGE_SIZE-32-16)/4` 防御性上界随 decode 强制。unlink 两字段取 `PageId::INVALID` 哨兵（Stage B 在线侧只产压实形态，unlink 字段为 Stage C 页回收预留）
3. **`SlottedPage::compact()`**（`slotted_page.rs`）：kill list 先校验后落笔（严格升序 / 越界 / 非 Normal·Dead 即硬错）；存活元组字节拷出→数据区清零→按 slot 升序向 `pd_special` 重排→LP 原位改指（flags/len 保留）；dead slot LP 置 `Unused`（`delete_tuple` 语义）；`pd_lower` 不动、`pd_upper` 吸收全部空洞。**LP 条目不移动不重排**（§4.1 阶段 4，slot 号是 TID 组成部分）
4. **`HeapCleanupRedoHandler`**（`pg-am-heap/src/redo.rs`）：压实页与前驱页各自独立 `pd_lsn` 幂等守卫（两页落盘时机可不同，同跨页 HeapUpdate 策略）→ 调**同一个** `compact()`（同参数、升序 dead_slots，§4.5 重放收敛="重放=重执行同一物理操作"）；unlink 分支 `set_next_page(prev, unlink_next_page)`。注册进 `heap_redo_handlers()`（Stage 0 硬失败约定：记录与 handler 同 stage 交付）；`Engine::open` 经该函数自动获得
5. **analysis DPT 分类**（`pg-storage/src/analysis.rs`）：`for_each_touched_page` 新增 `HeapCleanup` 臂——压实页 + unlink 前驱页（`INVALID` 过滤），重链目标页本身不被修改故不入 DPT；`every_record_type_is_classified_for_the_dpt` 护栏同步迁移
6. **测试**：`pg-am-heap/tests/slot_addressing.rs`（7）；`pg-storage/tests/heap_cleanup_wal.rs`（3：roundtrip / 构造器+decode 双层拒绝 / DPT 分类端到端走 `run_analysis`）；`pg-am-heap/tests/heap_cleanup_redo.rs`（8：converges / idempotent×10 / 四路径 slot 复用 / checkpoint-介于-之间 FPI 顺序收敛 / 非升序 kill list 恢复硬失败）
7. **对抗性 review 修复（F1–F5）**
   - **F1（中）在线 compact 模板 FPI 顺序倒置**：测试 helper 原为 append HeapCleanup → pin_mut；当压实是 checkpoint 周期内对该页首次触碰时，`pin_mut` 发的压实前 FPI 会获得比 HeapCleanup 更大的 LSN，恢复端 FPI 无条件回滚把压实静默撤销、后续按 slot 落位的 redo 撞 Normal 槽 `MetadataCorrupted` 硬失败（目录变砖）。修为 **pin_mut → append → compact → stamp pd_lsn**；补 `test_compact_after_checkpoint_replay_converges`（checkpoint 介于 seed 与 compact 之间），红绿验证成立：旧顺序下恢复以 `MetadataCorrupted("heap redo: invalid slot 1")` 硬失败
   - **F2（低-中）`set_next_page` 改返回 `Result`**（`slotted_page.rs`，与 `next_page` 对称，`checked_header` + `pd_special` 几何校验硬错）：redo 的 unlink 分支作用于磁盘恢复页（不受信来源），原 debug_assert 在 release 下可被损坏页触发越界 panic 或写进元组区；在线调用点（`heap_am.rs::extend_chain`）与测试一并迁移
   - **F3（低）`WalRecord::heap_cleanup` 构造器硬校验**：非升序 / 超 `MAX_HEAP_CLEANUP_SLOTS` 直接 `Err`（原仅 debug_assert；WAL-first 协议下毒记录先落盘、之后每次恢复硬失败变砖）；decode 上界保留为第二层防御
   - **F4（低）`AccessMethod::redo_handlers()` 死代码地雷**：一行委托 `heap_redo_handlers()`（原返回 3 个旧 handler，缺 HotUpdate/Cleanup）
   - **F5 测试补强**：F1 配套 checkpoint 用例 + 负面向（字节手术构造非升序 dead_slots 的 CRC 合法记录 → 恢复硬失败、非 panic、非静默，错误信息点名 ascending 契约）；`compact()` 文档新增 kill-list 契约——调用方（Stage C vacuum）保证不杀仍被 `t_ctid` 引用的 HOT 链成员，否则留下指向 `Unused`（会被回收复用）槽位的悬挂链；**第三轮审查扩写（N1）**：契约还须覆盖链根——"链上仍有存活成员时不得杀链根"（链根无 `t_ctid` 指向它、指向它的是索引条目；杀根 = 存活成员从 seqscan 与索引扫描双双不可达 + 槽回收后索引返回错行）。链活性判定归 `scan_dead_tuples` horizon + 链分组（tech-selection §4.4），当前无在线生产者触发路径，Stage C 照抄前已修订

### 与 PG 的 trade-off

| 维度 | PG | 本实现 | 取舍 |
|---|---|---|---|
| slot 分配 | `PageAddItem` 返回 offset number，调用方立即持锁写 WAL | 在线先选 slot 再写 WAL，slot 由记录显式承载 | redo 不依赖在线 writer 行为巧合；compact 产生 Unused 后必然分歧的旧"预测—断言"形态被 §4.6 禁掉 |
| 页内压实 | `compactify_tuples` 重排 LP 数组（itemid 按 offset 排序，靠 redirect 保 TID） | LP 数组一律不动，只移 tuple 字节 | 无需 LP_REDIRECT 机制，索引条目与 HOT t_ctid 天然稳定；代价是压实不回收 LP 本身（与 PG 一致） |
| 压实 WAL | PG 不单独记 vacuum WAL（HEAP2_CLEAN 记录含 redirect/死亡信息） | 单条 `HeapCleanup` 物理记录 + 同一 `compact()` 重放 | 重放收敛靠"同函数同参数"，无平行重放逻辑可漂移 |

### 已知残留与后续归队

- `HeapCleanup` 在线侧尚无生产者：Stage B 的"在线 compact"由测试直接驱动（模板为 **pin_mut（可能发该页本周期的 FPI，必须先于 HeapCleanup 落 WAL，否则恢复端 FPI 无条件回滚会把压实静默撤销、后续按 slot 落位的 redo 撞占用槽硬失败——review F1 修复）→ append HeapCleanup → compact() → stamp pd_lsn**，Stage C 必须照抄此顺序）；vacuum 本体（horizon → scan_dead → 索引清理 → reclaim 调 compact + unlink）归 Stage C/D
- 空页识别与 unlink 记录的在线产生（含 `unlink_prev/next` 填充）归 Stage C 页释放阶段；redo 侧本 stage 已支持并有幂等测试
- **Stage C 前向提醒（第三轮审查）**：在线 unlink 摘除页必须与 heap AM 的 `pages` 内存缓存剔除**同步**——否则 `acquire_page_with_room` 可能把新行插入已摘除页（物理 redo 仍收敛，但行逻辑不可达）；另：redo 的 unlink 分支不清被摘除页自身的 next 指针（"前驱旧镜像"状态下链读作 prev→P→X，P 为空页，walk 正常终止，无断言触发——此形态合法）
- criterion INSERT 基线对比本次不可用（基线陈旧 + 并发负载）→ 如需 S2 式正式验收，在干净机器上重存 Stage A 基线后复测
- `btree_concurrent` 预存 flaky 依旧（本次全量撞上 `concurrent_hundred_thread_smoke` 一例，单测重跑 4/5 过）→ 沿用 Stage A 残留条目，单开修复会话处理
- ~~`AccessMethod::redo_handlers()` 只返回三个旧 handler~~ → **review F4 已修**：一行委托 `heap_redo_handlers()`，单一事实源（该 trait 方法仍无调用点，但不再是落后两份的地雷）

---

## Stage C（M3）：Vacuum 核心（trait / 链分组 / 压实接线 / 页释放）

**状态**：✅ 完成（debug 全量 669 绿 / 0 失败（= Stage B 出口 654 + 本 stage 新增 15，含 R1/R2 回归）；clippy `--workspace --all-targets -D warnings` 全绿；loom 不受影响——pg-am-heap/pg-storage 本无 loom feature，`cargo check -p pg-am-btree --features loom --tests` 验证通过；rustdoc 无新增警告（8 个 pre-existing 私项链接警告与 HEAD 持平）；未 commit——等用户确认）
**工期**：预估 5–7 天
**验收**：`vacuum_chain_grouping`（5：普通死元组自身映射含 NULL 列 / 全死 HOT 链只回链根且为链根列值 / 部分死链零输出 / 全死页逐条输出 / aborted 插入按规则 1 分组）；`vacuum_reclaim`（7：slot 置 Unused + 空洞回收 + first-fit 复用 / 空页 unlink→freelist→缓存剔除→复用无串扰 / 空链头只压实不摘除 / 部分死链零回收 / **相邻双空页连续摘除回归**（红绿验证：naive 左邻实现下链头 next 指向已释放页，测试红）/ **页 id 序 ≠ 链序的泛化回归**（LIFO freelist 复用拼出链序 [1,4,3,2,5]，链相邻双空页按页 id 序处理，前驱解析仍按链序取最近仍在链左邻，红绿对照成立）/ 读者-压实并发 watchdog 用例——每次读要么全旧要么全新，绝无半压实页）；`vacuum_crash_windows`（3：**崩溃窗口②**——HeapCleanup 落盘、PageFree 未写 → 恢复后被摘页脱链且不在 freelist（既定单页泄漏，`free_page` 补 free 成功证明其不在 freelist）+ 链遍历与堆扫描一致 + `scan_dead_tuples` 为空；**多页压实中途崩溃收敛**——在线 reclaim（两页压实 + 一页 unlink+free）崩溃后重放，两存活页 8192B 逐字节一致、链重链 A→C 复现、被释放页回 freelist；**R2 回归**——checkpoint → reclaim 含 unlink → flush → 崩溃 → 重放收敛，前驱页 unlink 前镜像 FPI 必须先于 HeapCleanup，旧顺序下必红）

### 交付内容

1. **compact 模板提升（Task 0，单一事实源）**：`HeapAM::compact_page(page_id, dead_slots, unlink_prev, unlink_next)`（`crates/pg-am-heap/src/heap_am.rs`）——**pin_mut（本周期的压实前 FPI 必须先于 HeapCleanup 落 WAL，review F1）→ append HeapCleanup → 同一 `SlottedPage::compact()` → stamp pd_lsn**；unlink 时**前驱页的 pin_mut 提到 append 之前**（其 unlink 前镜像 FPI 同样必须先于记录，见 R2），随后在前驱页自有 latch 下 `set_next_page` + 同 LSN stamp（两页落盘时机可不同，redo 侧各自 pd_lsn 幂等守卫，同跨页 HeapUpdate 策略）。Stage B 测试 helper `online_compact` 已迁移为薄委托（`heap_cleanup_redo.rs`），FPI 顺序只存在于这一个地方
2. **`Vacuumable` trait 扩展**（`access_method.rs`，§4.4 形状）：`collect_index_keys`（只读）+ `reclaim`（纯物理）**两个方法，拒不合并**——融合形态会把索引清理挤到压实之后，违反 §4.1 顺序不变量；`scan_dead_tuples` 不动；`notify_indexes` 不进 trait（索引知识在 engine 层）
3. **链分组 helper**（`HeapAM::classify_dead_tuples`，单页单 pin）：按页分组输入 → 每 slot 读一次 header → `HEAP_ONLY_TUPLE` 成员经 `hot_chain_root` 反走定位链根 → 链根沿 `t_ctid` 前走收全链（slot_count 有界、越界/脱页即终止、耗尽即 Corrupted，与 `follow_hot_chain` 同契约）。**死性判定不重做**——`dead` 集合成员身份即逐成员裁决（`scan_dead_tuples` 已套用过 horizon 规则）；helper 只做结构判定：全链成员 ∈ dead set 才算全死链。产出 `DeadClassification { index_keys, kills }`，`collect_index_keys` 与 `reclaim` 消费**同一份**结果，只读侧与物理侧结构上不可能分歧
4. **`collect_index_keys` 实现**：普通死元组 → (自身 tid, 自身列值)；全死链 → (链根 tid, 链根列值)；部分死链一律不返回。列值经 `decode_tuple(bytes, rel.columns)` 全列解码（`Engine::delete_inner` 同路径的 AM 侧形态）；NULL 列保持 `None`，跳过发生在 engine 编码 key 处（既有约定）。全程只读 pin，必须先于 reclaim（压实后 key 读不出）
5. **`reclaim` 实现**：kills 按页（BTreeMap 稳定序）逐页 `compact_page`；压实后全空页（kill 数 == 非 Unused slot 数）且非链头 → 前驱取链序缓存左邻 → **unlink（进同条 HeapCleanup）→ 缓存剔除 → `free_page`（PageFree + freelist），顺序不可逆**：先 free 后 unlink 的崩溃窗口会留下"页同时在链上与 freelist"，页被复用后链上出现活元组 = 结构性损坏；现顺序最坏只是单页泄漏（窗口②口径）。**链头永不摘除/释放**（`RelationDesc::first_page` 是目录与 `seed_from_chain` 的锚），空链头只压实。所有页修改记录 `txn_id = INVALID`（vacuum 非事务，`WalRecord::heap_cleanup` / `page_free` 既有语义，重放不依赖任何事务结局、analysis 不进 ATT）
6. **缓存剔除（Stage B 前向提醒的落实）**：`HeapAM::evict_page` 按单页粒度从 `pages` 缓存移除已摘页（先于 `free_page`）；测试直接验证——摘除后的小插入经反向扫描**绝不**落进已摘页（若缓存残留，尾部空页必被选中）
7. **页分配器接线**：`HeapAM` 新增 `page_allocator: Option<Arc<pg_storage::sync::Mutex<PageAllocator>>>` + `set_page_allocator`（`set_row_waiter` 同款 install-once-before-sharing 形态；锁类型走 `pg_storage::sync` 别名层，crate 边界规则）；`Engine::open` 装配（engine.rs 5c）
8. **设计偏移（对 §4.4"reclaim 不需要链知识"的一处有意收紧）**：`reclaim` 内部用**同一个**分组 helper 重新推导 kill 集，而非盲信输入清单——engine（Stage D）会把 `scan_dead_tuples` 的原始输出直接传给 `reclaim`，其中含部分死链的死亡成员；不过滤则违反 `compact()` kill-list 契约（杀仍被 `t_ctid` 引用的成员 = 悬挂链）。过滤使"部分死链零回收"成为结构保证而非调用方自律；`vacuum_reclaim.rs::reclaim_never_touches_partially_dead_chains` 钉死
9. **对抗性 review 修复（R1，中）相邻空页连续摘除的前驱选择**：初版取链序快照的直接左邻为前驱——A→B→C 三页中 B、C 同轮皆空时，C 的 unlink 记录把**已摘除的 B** 的 next 改写为 None，而活链 A.next 仍指向随后被 free 的 C（allocator 复用后链上出现他人活元组 = 结构性损坏）。修为：摘除前驱 = 最近的**仍在链上**的左邻（`removed` 集合跳过本轮已摘页；链头永不摘除，扫描必终止）；回归测试 `consecutive_empty_pages_unlink_to_live_predecessor` 红绿验证成立（naive 实现下 A.next 残留指向已释放页，测试红）
10. **对抗性 review 修复（R2，高）unlink 前驱页的 FPI 顺序**：初版 `pin_mut(unlink_prev_page)` 排在 append HeapCleanup **之后**——前驱页是本 checkpoint 周期首次触碰的冷页时（vacuum 回收冷页是典型工况），其 unlink 前镜像 FPI 获得比 HeapCleanup 更大的 LSN；崩溃重放时 FPI 无条件覆盖、把前驱页回滚到"仍指向被摘页"，而 PageFree 照常重放把被摘页放上 freelist → 复用后链指向他人活页 = 结构性损坏。修为：unlink 时前驱页 pin_mut **先于** append（两 latch 同持无 AB/BA——vacuum 持表级 AccessExclusive 无并发写者、redo 单线程，已文档化）；确定性回归 `unlink_prev_fpi_precedes_heap_cleanup_across_checkpoint`（checkpoint → reclaim 含 unlink → flush → 崩溃 → 重放收敛）红绿验证成立（旧顺序下恢复后页 A 回滚到 unlink 前镜像、与在线字节不符，测试红）
11. **文档修正（review 低优先级两条）**：`Vacuumable::reclaim` trait doc 补**互斥前提**——`scan_dead_tuples`/`collect_index_keys`/`reclaim` 之间不得有并发写（Stage D 的 AccessExclusive 保证；无锁使用是调用方责任，并发插入会在流水线中途回收的 Unused slot 上复用，使 kill 清单与已解码 key 失配）；`reclaim` 内 allocator 前置检查的注释改写为真实理由（缺 allocator 是可前置判定的配置错误，保持错误原子性——压实+摘除后半 applied 的释放无法被重试干净恢复：killed slot 已 Unused，重分类找不到 kill 对象、永不再进 unlink/free 分支）

### 与 PG 的 trade-off

| 维度 | PG | 本实现 | 取舍 |
|---|---|---|---|
| HOT 死链回收 | 部分死链 LP_REDIRECT 重定向 + 整链回收 | 只做整链回收；部分死链原样保留 | LP 重定向是 on-disk 格式变更（页格式已冻结，变更须带 migration），归 Phase 7；代价是部分死链空间滞留到整链死亡（§4.2 已论证有界） |
| 空页释放 | `lazy_vacuum` 摘页还空间给 relation 内复用 | unlink → 缓存剔除 → `free_page` 还 allocator（可跨 relation 复用） | 两笔 WAL 间有崩溃窗口②（单页泄漏，既定取舍）；消除窗口需把 unlink 并进 PageFree payload = on-disk 变更，判定不值 |
| vacuum 事务性 | vacuum 在非事务的专用机制下运行，页修改 WAL 同样非事务 | 记录 `txn_id = INVALID`，redo 无条件重放 | 语义一致；analysis 不进 ATT，无 undo 负担 |
| 死元组清单 | `LVDeadTuples` 物化 + 内存上限触发多轮 | `Vec<Tid>` 全量物化（离线模式） | 在线化时改迭代器（access_method.rs TODO 维持，归 Phase 5b） |

### 已知残留与后续归队

- **崩溃窗口② 单页泄漏**（既定取舍）：unlink 与 free 两笔 WAL 之间崩溃 → 页脱链且不在 freelist，永久泄漏直至手工干预；`vacuum_crash_windows.rs` 钉死精确口径。备选已记录：空页留链零窗口；消窗需改 PageFree payload（on-disk 变更，不值）。**注**：review F1（记为 R2）曾在此窗口之外另发现"前驱页 FPI 排在 HeapCleanup 之后"的重放回滚通道（链指向已释放页 = 结构性损坏），已修复并有确定性回归（交付内容第 10 条）；现窗口② 的残留口径仅为单页泄漏，无一致性问题
- **部分死链空间滞留**（§4.2 代价）：死版本滞留到整链死亡才回收，`follow_hot_chain` 遍历成本同滞留 → 归 LP 重定向 + 格式演进（Phase 7）
- **reclaim 缺 allocator 即报错**：未 `set_page_allocator` 的 `HeapAM`（纯 AM 测试构造）遇空页释放时 `InvalidArgument` 硬错——压实部分不受影响；engine 装配路径已接线
- **索引清理 / `Engine::vacuum` 五阶段流水线**归 Stage D：`collect_index_keys` 产出的 (tid, 列值) 需 engine 侧逐索引 `delete`（EntryNotFound→Ok），本 stage 只交付 AM 能力
- **WAL 流量观测**：vacuum 产生与死行数成正比的 WAL（§4.5 代价）+ FPI 放大 → ~~量化归 Stage G benchmark（N5）~~ **已在 Stage G 落盘**（`docs/phase1-m3-benchmarks.md` N5 节：最坏档 FPI 占 64.1%、总 WAL 2.05× 于对照档）

---


## Stage D（M3）：索引清理 + `Engine::vacuum` 端到端

**状态**：✅ 完成（debug 全量 74 目标 684 绿 / 0 失败（= Stage C 出口 669 + 本 stage 新增 15，含 1 个 btree 回归用例）；clippy `--workspace --all-targets -D warnings` 全绿；loom 两模型红为**预存**（M2 出口提交 31fe4b8 同红，二分证据见残留条），与本 stage 改动无关；未 commit——等用户确认）
**工期**：预估 4–6 天
**性能（S2 协议，`M2C_STRESS_SECS=300 M2C_STRESS_CONNS=100 M2C_STRESS_TPS=100` release × 2）**：89 / 87 txn/s，均值 88.0 vs M2c 基线 86.8（+1.4%，噪声界 ±3% 内，无统计显著回归）——vacuum 叠加 Stage A 注册开销后度量通过
**验收**：`m3_vacuum_e2e`（11：空表 / 无死行表 / 纯死行表（页数 4→1、freelist +3、再插入零新页分配）/ HOT 链（全死链整链回收 + 部分死链零回收）/ 多索引表精确清理量（10 死行 × k 索引 + 6 非 NULL × v 索引 = 16 次 EntryNotFound 容忍，NULL 跳过）/ TableNotFound / **失败路径锁释放**（drop 先排队、vacuum 拿到已死 OID 的锁后 re-check 失败，无锁残留）/ **pin 住 horizon 的端到端防线**（显式事务注册快照钉住 horizon → vacuum 零回收；unpin 后再 vacuum 才回收）/ **阻塞顺序**（holder AS → vacuum AE → inserter RE 的 FIFO 队列，纯 SELECT 与新 BEGIN 期间照跑，无死锁，watchdog）/ **并发纯 SELECT 一致性**（4 读者 × 3 次 back-to-back vacuum，每次扫描恰好 600 行活行，绝无半压实页或复活行）/ **阶段④中途失败注入**（双索引表 + 各一条悬挂 loser 条目；腐蚀第二索引 meta 页使 open 失败——第一索引的删除已持久化、堆未动、维护 XID 出 active set、零锁残留；修复后下一轮 vacuum 以 EntryNotFound 容忍收尾并实际删除第二索引的悬挂条目，窗口①语义的非崩溃版））；`m3_vacuum_crash_windows`（2：**崩溃窗口①**——阶段④索引清理 WAL 落盘、HeapCleanup 未写 → 恢复后索引扫描与堆扫描一致、悬挂 TID 不解析到错误行、下一轮 vacuum 以 EntryNotFound 容忍收尾并 reclaim；**崩溃 loser INSERT 悬挂条目**——恢复后裸 `lookup_all` 见条目、`index_lookup` 被可见性屏蔽、vacuum 实际删除（`index_entries_removed == 1`）后裸探测为空）；`m3_vacuum_churn`（1：固定行数表 30 轮 UPDATE/DELETE/INSERT 批 + 每 5 轮 vacuum + 2 个崩溃注入轮（窗口①手驱 + 在飞 INSERT 批 loser 条目由恢复后 vacuum 实际清除），堆页数收敛（后半程 ≤ 前半程峰值 +3 且 ≤30 页）、每次 vacuum 后无可回收垃圾、freelist/压实复用（稳态高水位增长按**率**判定：≤0.25 页/轮 + 8 页绝对余量，随 soak 长度缩放——review 修复，原 ≤8 页绝对阈值按 30 轮标定、200 轮 soak 必败；实测漂移源为已声明的 btree 无页合并 ~0.18 页/轮）、终态扫描与簿记逐行相等；watchdog 保护；**200 轮 release soak 实测通过**（`M3_CHURN_ROUNDS=200`，8.4s；界 = 8 + 100/4 = 33 页，review 实测漂移 18 页 ≈ 0.18 页/轮在界内））。**churn 抓出并修复 1 个 M2 潜伏 bug**（见交付内容第 3 条，红→绿验证成立）

### 交付内容

1. **`Engine::vacuum(table) -> Result<VacuumStats>`**（`crates/pg-engine/src/engine.rs:1832`）：§4.1 五阶段流水线——① `auto_commit` 风格维护 XID 下取 `AccessExclusive` 表锁（`lock_table_entry` 含 post-lock registry re-check；`create_table`/`drop_table` 同款：分配 XID → 进 active set → 成功与失败两条路径都走 `release_all(xid)`），随后经 `oldest_snapshot_xmin()` **取一次 horizon 全程使用**（锁等待结束后取，锁持有者已全部退出；在飞无锁读者由快照注册表覆盖；XID 单调性保证未来快照 xmin ≥ horizon）→ ② `scan_dead_tuples(horizon)` → ③ `collect_index_keys`（只读）→ ④ 推模式索引清理：每 (tid, 列值) × 每注册索引 → 取索引列（NULL 跳过）→ `encode_key` → `BTreeIndex::delete(key, tid)`，**`EntryNotFound` 视为 Ok 且仅在此调用点**（§4.3：eager 维护早已删除常规死行条目，真实删除对象基本只有崩溃 loser 悬挂条目；btree delete 本身契约未动）；vacuum **不记 index undo**（物理维护操作，幂等，绝不被 reverse-apply）→ ⑤ `reclaim`（压实 + unlink + free，kill 集内部重推导，调用方不过滤）。**不死锁论证落地**：等待期间入度恒 0（零持有），获准后不再申请第二把表锁（阶段 2–5 只持短暂页 latch）。`VacuumStats`（engine.rs:377）：`dead_tuples / index_keys / index_entries_removed / index_entries_already_gone` 四计数，`lib.rs` 导出
2. **并发共存正确性**：vacuum 进行中纯 auto-commit SELECT / `Engine::scan` / 新 BEGIN 不被锁挡（它们本就不取表锁）；horizon 防线（Stage A 注册）保证其快照看不到被回收版本——pin/unpin 用例端到端钉死；显式事务 SELECT/DML 按 FIFO 有序阻塞至 vacuum 结束（死锁检测器对 vacuum 等待零误报——入度 0 不可能成环）；`table_lock_state` 断言 vacuum 后零锁残留
3. **churn 抓出的 M2 潜伏 bug（高，红→绿验证）——split-copy redo 的回收页 FPI 回归误报腐败**：churn 第二轮崩溃注入的恢复硬失败 `split copy redo: left page is past the copy ... but right page still lacks it; the moved entries are lost`。根因链：vacuum 是**首个 freelist 生产者** → split 右页可以是带前任身份磁盘历史的回收页，且其前任身份在重放窗口内留有**旧 FPI**；重放时旧 FPI 无条件整页恢复，把右页池内镜像**回退到其磁盘镜像之后**（前滚只重建到 Copy 记录处），而左页（窗口内无 FPI）直接载入了"已过 copy"的最新磁盘镜像——Copy redo 的不对称守卫把"左已过、右池内缺"误判为腐败。该守卫的"不可达"论证只覆盖**磁盘**状态（在线 flush 纪律：右页 post-copy 先于左页 post-copy 落盘），不覆盖被 FPI 回归的**池内**状态。修复：`BTreeSplitCopyHandler` 该分支改为 `BufferPool::force_reload_from_disk(right)`（pg-storage 新增，重做专用：池内镜像回退为盘上镜像、清 dirty 防回归镜像被回刷、逐字段对齐 `alloc_frame` 的 load-from-disk 约定）采纳耐久的 post-copy 盘上镜像并校验 `pd_lsn ≥ copy LSN`；盘上镜像也缺才维持硬失败（真腐败）。**为何 1000 轮 m2b crash rounds 没抓到**：无 vacuum 时新页全部来自高水位线、无前任身份 FPI；且 m2b 轮次持续 checkpoint，重放窗口短。确定性回归 `btree_split_crash.rs::split_copy_redo_right_page_regressed_by_stale_fpi`（构造：C1 checkpoint → 左叶生于 C1 后（窗口内无 FPI）→ P 的前任身份 FPI + free → split 复用 P 为右页 → 全量 flush → 崩溃 → 恢复；含二次崩溃幂等重放），红绿验证成立（回退修复后恢复硬失败、恢复修复后全绿）
4. **过时注释清理**：`heap_tuple_visible` 的"HeapAM never reclaims slots"假设改写为 vacuum 时代的不变式（slot 复用只经 reclaim，且 §4.1 顺序保证指向它的索引条目先删后放；窗口① 崩溃后由下一轮 vacuum 在复用前补删）
5. **Stage D review 修复清单**（终审后）：
   - churn 稳态高水位断言从固定 ≤8 页改为率式（≤0.25 页/轮 + 8 页余量，随轮数缩放；200 轮 soak 实测后半程涨 18 页 = 0.18 页/轮，为已声明的 btree 漂移，非堆泄漏）
   - watchdog 的 worker panic 消息改为先 downcast `&str`/`String` 再携带（原 `Any { .. }` 丢断言信息；`m3_vacuum_churn.rs` 与 `m3_vacuum_e2e.rs` 两处）
   - 新增阶段④中途失败注入用例（见验收行）
   - `BufferPool::force_reload_from_disk` 的注释出处从 `flush_frame` 更正为 `alloc_frame` 的 load-from-disk 路径（逐字段对齐对象）

### 与 PG 的 trade-off

| 维度 | PG | 本实现 | 取舍 |
|---|---|---|---|
| vacuum 锁 | `ShareUpdateExclusive`（在线，不挡 DML） | `AccessExclusive`（离线停写窗口） | §2 既定代价；在线/渐进 vacuum 归 Phase 5b |
| 锁载体 | 专用 VACUUM 伪事务 | auto-commit 风格维护 XID + `release_all` | 复用既有 DDL 先例，零新机制 |
| 索引清理 | `lazy_vacuum_index` 批量回调 | 推模式逐条 `BTreeIndex::delete`，EntryNotFound→Ok | §4.3：eager 维护下绝大多数条目早已不在树上；批量接口归 Phase 5b |
| 无锁读者与页回收 | PG 读者也取 AccessShare，被 AccessExclusive 挡住 | 纯 SELECT 无锁放行，靠快照注册表 horizon 防线 | tech-selection §2 既定：水位线问题由 Stage A 解决，非锁问题 |
| horizon | GetSnapshotData 时算 OldestXmin | 锁授予后取一次全程使用 | §3.3 单调性论证；vacuum 自身快照注册使 horizon 略保守（等待期 xmin 被钉住），安全方向 |

### 已知残留与后续归队

- **loom 模型测试预存红（非本 stage 回归，二分定位 + 已实证复核）**：`btree_loom` 两模型在当前工具链下失败（`loom_two_writers_one_reader_linearizable` 报 "page 2 entries out of order at slot 1"、`loom_split_with_concurrent_writers` 报 "key 0 lost across the split"）。二分证据：在 M2 出口提交 31fe4b8（Stage Q 记录"loom 2 模型 2 万+ 交错全绿"的同一提交）上**同样失败** → 失败前移至 M2 之后的环境/工具链漂移（Stage A–C 只 `cargo check` 未实际运行 loom），与本 stage 改动无关（本 stage 未触碰 latch/split 编排）。**实证复核（2026-08-24)**：当前树与 31fe4b8 的隔离 worktree 各跑 CI 命令（`LOOM_MAX_PREEMPTIONS=2`），两侧同红且耗时一致（~22s/侧，非状态空间爆炸，是快速硬失败）。**并档（2026-08-25)**：`btree_concurrent::concurrent_small_pool_split_eviction_storm` 的 solo flaky（实测 23 跑 2 败，~9%）失败信息 "scanner missed committed key 0" 与 loom 的 "key 0 lost across the split" **同族**——疑同一底层 bug（并发 split 丢 key 0），两个条目合并为同一单开修复会话的排查对象，不再按"容忍的 flaky"处理。根因定位与修复单开会话处理，不阻塞 Stage D
- **split-CLR redo 的同构不对称窗口**（本次未触发，理论残留）：`apply_split_clr` 的"左页已过 CLR 而右页没有"分支同样假设池内状态即磁盘状态；触发需"回收右页 + 窗口内旧 FPI + split 中途崩溃 + 恢复后再崩溃"四连，比 Copy 路径窄得多。修复模式相同（`force_reload_from_disk`），归后续 stage 按需处理
- **回收页的撕页暴露**：`new_page` 对复用页仍设 `needs_fpi=false`（"新页无旧镜像"假设对复用页不成立——其前任镜像在盘上）；Stage Q 只给 `create_new_root` 补了 `log_page_init`。kill -9 测试模型撕不了页缓存 pwrite，纯断电模型才暴露 → **不在本阶段处理，列入后续 checkpoint/FPI 加固专项的处理清单**（新建该 stage 时作为其输入项；候选修复：split_prepare 对复用右页补 log_page_init）
- **无锁读者撞上跨 relation 页复用的理论窗口**：纯 SELECT 走链时若读到"unlink 前旧 next 指针 → 页已释放并被他表复用"，MVCC 过滤（新元组 xmin 晚于读者快照）使其读不到错行，最坏是一次可重试的解码错误；本 stage 测试未构造出该交错 → 观察项，根治（读者侧 chain 代际校验）归 Phase 5b 在线 vacuum
- **churn 验收口径偏差**（对 coding-plan 任务表）：计划写"vacuum 后 `scan_dead_tuples(最新 horizon)` 返回空"——HOT 更新负载下部分死链的死前缀**合法滞留**（§4.2 不 prune），该字面口径不可达；精确化为"无可回收垃圾"（`collect_index_keys(scan_dead_tuples)` 为空）+ 滞留量有界（≤ 活行数），已写入 churn 测试注释
- **窗口① churn 轮次的阶段④ WAL 为空**：churn 的已提交删/改条目都被 eager 维护先行删除，手驱阶段④全部 EntryNotFound；"索引清理 WAL 有实质内容"的窗口① 变体由 `m3_vacuum_crash_windows.rs`（loser 条目）覆盖
- **性能口径**：vacuum 叠加 A 注册开销后的 churn TPS 对比见 `docs/phase1-m2-benchmarks.md` 基线条目与本 stage 验收行（S2 协议）
- **WAL 流量观测**（压实 FPI 放大，N5）~~归 Stage G benchmark~~ **已在 Stage G 落盘**（`docs/phase1-m3-benchmarks.md` N5 节）
- **(FPI, record) 间 checkpoint begin 微窗口**（2026-08-31 M4 Stage A 对抗审查登记）：checkpoint begin 落在 `log_page_init`（FPI）与 Prepare 两条相邻 append 之间时，redo 从 begin LSN 开始会跳过该 FPI——全系统所有 `ensure_fpi` 调用对同型存在（非 A1 修复引入），A1 已把暴露面收窄到纳秒级窗口；候选根治：redo 点 = min(begin_lsn, DPT 最小 rec_lsn)，或 FPI+owning record 对 checkpoint_lsn 发布原子化。随 Phase 7a 加固专项一并处理（ROADMAP 附录 A2）
- **`force_reload_from_disk` 信任撕裂盘镜像的 pd_lsn**（`crates/pg-am-btree/src/redo.rs:254-258`,Stage D 遗留，2026-08-31 M4 Stage A 对抗审查登记）:Copy redo 的 anchor-mismatch 分支以 `disk_lsn >= record.lsn` 放行盘上镜像，但撕裂页的 pd_lsn 本身不可信；根治需页校验和或 Copy 后对右页补 post-image FPI。随 Phase 7a 加固专项一并处理（ROADMAP 附录 A2）

---

## Stage E（M3）：可观测性（pg-waldump / Engine 自省 API / QueryStats / pg-diag）

**状态**：✅ 完成（debug 全量 709 绿 / 0 失败（= Stage D 出口 684 + 本 stage 新增 25：交付物测试 18 + 终审修复 F1–F4 测试 7；含 m2a/m2b crash rounds 与 crash_recovery 三个子进程崩溃 harness 回归）；clippy `--workspace --all-targets -D warnings` 全绿；fmt 全绿；loom 未实际运行（沿用 Stage D 登记的预存红条目）；未 commit——等用户确认）
**工期**：预估 3–4 天
**验收**：`pg-storage/tests/waldump.rs`（3：全记录族可解析（heap/btree/txn/checkpoint/HeapCleanup/reserved 逐条一行、关键字段解码、reserved 打印原始 payload 不报错）/ LSN 过滤边界精确包含 / 跨段读取 + 数据目录与段目录两种入参形态）；`pg-engine/tests/m3_introspection.rs`（4：表锁等待 + 行锁边 fixture → `wait_edges` 精确合成 / CLOG 与 BufferPool 已知命中序列计数精确、Engine 命中率与组件计数一致 / 并发快照钉住 `oldest_snapshot_xmin`、提交后水位按注册存活快照推进）；`pg-engine/tests/m3_query_stats.rs`（5：容量溢出丢最老 / exec 单点覆盖 auto-commit 与显式事务两路径（含失败语句 rows=0、parse 失败不入列）/ typed API 不产生条目 / capacity=0 关闭统计）；`pg-engine/tests/m3_diag_cli.rs`（2：活跃事务 + 锁等待 fixture 下 `txn`/`locks` 报告文本逐项断言 / 编译产物二进制双子命令冒烟（空引擎实例 = M3 单进程边界语义））

### 交付内容

1. **`pg-waldump`**（`crates/pg-storage/src/bin/pg-waldump.rs`，§6.1 选型 (a)：与 WAL 格式同 crate、零新依赖边）：人类可读 dump，每条记录一行 `lsn= prev= xid= type=Name(N) len= <关键字段>`；`--start-lsn/--end-lsn` 闭区间过滤（十进制或 `0x` 十六进制）；位置参数同时接受数据目录（自动取 `wal/` 子目录）与段目录；`--segment-size` 须与写入端 `wal_segment_size` 一致（默认 16 MiB）。遍历复用恢复同款 `WalReader`（段间跳转、撕裂尾部=干净 EOF 全部继承）；**错误策略与 recovery 相反**（§6.1"尽量多展示"）：reserved 类型（`SegmentSeal`=110/`SegmentMerge`=111 及 Phase-2+ 逻辑索引类型 100–103、`TxnBegin`=20）打印原始 payload 十六进制不报错；payload 解码失败仍打印头部字段 + 原始字节；只有"无法越过"的记录（未知判别式 = 更新版本二进制所写、中段 CRC 失败）才停在该 LSN 并报告——之前记录已全部输出
2. **Engine 自省 API**（`engine.rs`，§6.2 全部只读拼装、零新增机制）：`active_xids()` → `TxnManager::active_xids`；`wait_edges()` → **`pg_txn::deadlock::wait_for_edges` 提为 pub 并导出**（row 边 `TxnManager::wait_edges` + 表边 `LockManager::table_lock_states` 的合成为单一事实源——诊断面与死锁检测器消费同一份图，结构上不可能漂移）；`table_lock_state(oid)` → `LockManager::table_lock_state`；`oldest_snapshot_xmin()`（Stage A 透传已存在，本 stage 进自省面）；`clog_hit_rate()` → `ClogBuffer::hit_rate`；`buffer_pool_hit_rate()` → 下方新增计数器
3. **Buffer Pool 计数器**（§6.2 唯一实现缺口）：`BufferPool` 补 `hits/misses: AtomicU64` + `hits()/misses()/hit_rate()`（`buffer_pool.rs`），与 `clog_buffer.rs:156-175` 逐行同构（Relaxed 序、`0.0`-before-any-pin 语义）。计数点：命中 = `try_pin_resident` 成功（`locate_or_load` 快路径与 `alloc_frame` 双检路径共用此单点，每次成功 pin 恰计一次——双检成功即"并发 loader 抢先载入"，无读盘、是真命中）；未命中 = `alloc_frame` 的 load-from-disk 分支（读盘前自增，读失败也计——未命中度量的是"无驻留镜像"）。`new_page` 分配不计（无查找无读盘），redo 专用 `force_reload_from_disk` 不计（页本已驻留）
4. **`QueryStats` ring buffer**（`crates/pg-engine/src/query_stats.rs`，§6.3 选型 (b)）：容量默认 1000（`EngineConfig::query_stats_capacity` 可配，0 = 关闭统计），每条 `{query 文本, latency(Duration), rows(影响/返回行数), path(ExecutionPath), timestamp(SystemTime)}`；单把 `parking_lot::Mutex` 护 `VecDeque`，溢出 `pop_front` 丢最老；读 API `entries()/len()/is_empty()/capacity()`。**`Engine::exec` 单点埋点**（latency 覆盖整个 exec 调用（parse + 执行）；auto-commit 与显式事务两路径天然同覆盖；失败语句记 rows=0；parse 失败在埋点之前返回、不入列）。`ExecutionPath` 七变体（`SeqScan/IndexLookup/Insert/Update/Delete/Ddl/TxnControl`）；`IndexLookup` 为预留——M3 SQL 执行器只有 seq scan（`exec_select`→`scan_inner`），typed `Engine::index_lookup` 按 §6.3 约定**不**入统计
5. **`pg-diag`**（`crates/pg-engine/src/bin/pg-diag.rs` + 渲染逻辑在 lib 侧 `crates/pg-engine/src/diag.rs`，S1）：`txn` 子命令（active_xids + `oldest_snapshot_xmin` + clog/buffer-pool 命中率）、`locks` 子命令（完整 wait-for 图 + 竞争表的 granted/FIFO 等待队列）。渲染函数落 lib 使 CLI 精确输出可进程内 fixture 断言；二进制只是薄壳。**M3 边界文档化**：独立进程打开数据目录看到的是自己刚恢复的空闲引擎实例（单进程诊断）；跨进程 live 诊断归 Phase 4a 经 pg-wire 暴露同一 §6.2 面。指向 live server 数据目录的误用由 F1 的排他锁硬拒绝（见下）

### 与 PG 的 trade-off

| 维度 | PG | 本实现 | 取舍 |
|---|---|---|---|
| 数据目录排他 | `postmaster.pid` + kill(pid,0) 活性检测 | `{data_dir}/lock`（`create_new`/O_EXCL + holder pid，F1） | 零新依赖约束排除 libc/fs2（std 无 flock，MSRV 1.86）；崩溃残留需手动删，活性检测归后续 |
| WAL dump | `pg_waldump` 独立工具，rmgr 注册解码 | `pg-waldump` 挂在格式所属 crate（§6.1 (a)），未知/保留类型打印原始字节 | M3 只有一个 CLI，单建 tools crate 是过度组织；未来工具增多再迁 (b) |
| 查询统计 | `pg_stat_statements` 系统表（持久、跨进程） | exec 层内存 ring buffer（1000 条、溢出丢最老、重启即失） | 系统表化要走 heap/WAL/MVCC 全家桶且自引用（统计表的查询也产统计），归 Phase 6（§6.3）；ring 语义对"诊断最近慢查询"够用 |
| 统计覆盖 | 所有 utility/PL 路径 | 只覆盖 SQL 文本路径（`exec` 单点）；typed API 不入统计 | §6.3 既定口径；typed API 无 SQL 文本可记 |
| 锁/事务自省 | `pg_locks` / `pg_stat_activity` 视图（共享内存跨进程） | 进程内只读 API + CLI 薄壳；独立进程只见空引擎 | 单进程口径 S1 既定；跨进程 live 诊断归 Phase 4a（pg-wire 管理通道） |
| BP/CLOG 命中率 | `pg_stat_bgwriter` / `pg_statio` 计数器表 | 组件内 AtomicU64 + `hit_rate()` 只读方法 | 零新机制；计数不进目录表（同上行） |

### 终审修复（F1–F4）

- **F1（高）数据目录排他锁**：`pg-storage` 新增 `data_dir_lock` 模块——`StorageEngine` 打开时以 `create_new`（O_EXCL）创建 `{data_dir}/lock`（内容 `pid=<n>`，仅供错误消息与同 pid 判定），引擎值 Drop 时删除（声明为结构体最后字段，子系统全部释放后才放锁）。第二个**进程**打开同一目录干净报 `InvalidOperation`（"already in use … remove the stale lock file"）。**选型论证**：flock 语义（fd 生命周期=进程生命周期、崩溃自动释放）需要 libc/fs2，被 §10 零新依赖约束排除（std 的 `File::lock` 1.89 才稳定，MSRV 1.86）；且**任何同进程排除都会打破测试套件的崩溃惯用法**——约 100 个崩溃恢复测试以 `mem::forget(engine)` + 同进程重开模拟 kill -9，被遗忘引擎的 Drop 不执行，锁文件与 flock fd 都不会释放。因此同 pid 冲突（只能是该惯用法）视为残留锁**回收**（warn 级日志），异 pid 一律拒绝。真实跨进程崩溃残留（m2a/m2b crash rounds 与 crash_recovery 的子进程 SIGKILL 后立即重开）由 harness 在回收子进程后删除残留锁文件——恰好扮演文档化的运维清理动作。代价（文档化）：① 真崩溃残留需手动删文件（错误消息明示；kill(pid,0) 活性检测——PG postmaster.pid 的形态——需 libc，归后续）；② 同进程双开活引擎不拦截（F1 的实际危害面是第二进程，如 pg-diag 打向运行中 server）。接线点：`open_with_redo_and_clog`（ensure_data_dir 之后、superblock 探测之前）与 `recover_with_redo_handlers`（先取锁再读任何文件）；`recover` 系列拆出私有 `recover_inner` 承接已持有的锁。测试：`pg-storage/tests/data_dir_lock.rs`（3：异 pid 锁拒绝+手动清理后放行 / 干净关闭放锁可重开 / forget 重开同 pid 回收）+ 模块单测（2）+ `m3_diag_cli.rs::pg_diag_against_live_engine_dir_is_rejected`（pg-diag 子进程打向活引擎目录 → 非零退出 + "already in use"；holder 关闭后放行——真跨进程端到端）
- **F2（低）capacity=0 跳过 entry 构造**：`Engine::exec` 埋点在 `query_stats.capacity() == 0` 时不再构造 `QueryStatEntry`（避免每语句一次 String clone；`engine.rs`）
- **F3（低）查询文本无上限 → 截断 1 KiB**：`QueryStats::record` 单点截断至 `MAX_QUERY_TEXT_BYTES = 1024`（UTF-8 字符边界回退；ring 内存上界 ≈ capacity × 1 KiB）；lib 导出该常量；单测 `query_text_is_truncated_to_cap`（含多字节字符跨界）
- **F4（低）locks_report 非原子快照**：`diag.rs` 补 doc——边列表与表状态来自先后两次独立快照（与 `wait_for_edges` 内部分源加锁同构），并发下可瞬时错位，诊断用途可接受，死锁检测器同此性质

### 已知残留与后续归队

- **F1 残留①：崩溃残留锁需手动删**（既定第一版）：kill -9 后 `lock` 文件残留，下次打开报可操作错误（点名持有者 pid 与删除指引）；自动活性检测（kill(pid,0)）受零新依赖约束归后续——若未来允许 libc 边或 MSRV 升至 1.89（`File::lock`），改 flock/postmaster.pid 全语义
- **F1 残留②：同进程双开活引擎不拦截**（同 pid 回收是崩溃测试惯用法的前置）；进程内误开属编程错误，靠 review 把关
- **跨进程 live 诊断不可达**：`pg-diag` 独立进程看到的是自己的空引擎实例（M3 口径 = "诊断面以 CLI 形式可用"，测试/单进程场景）；live server 诊断归 **Phase 4a**（经 pg-wire 暴露 §6.2 自省面，coding-plan"遗留与归队"S1 注记）
- **waldump 撕裂/中段损坏覆盖注记**：撕裂尾部=干净 EOF、中段 CRC 失败=停止并报 LSN 的行为**继承自 `WalReader`**，由 `wal/reader.rs` 既有单测覆盖（`read_torn_tail_record_with_zero_remainder_returns_none` / `read_crc_failure_with_records_after_still_errors` 等）；`waldump.rs` 集成测试覆盖全记录族、LSN 过滤边界与 reserved 类型，未单独构造 bin 层撕裂 fixture（底层语义已有确定性测试，bin 只是透传）
- **真正未知判别式（更新版本二进制所写的 WAL）在 dump 中报错停止**（记录边界不可读，无法越过），与 §6.1 要求的 reserved 类型（判别式已知、仅无 handler）不报错不同——前者会打印已走到的全部记录后报 LSN
- **`ExecutionPath::IndexLookup` 预留无生产者**：SQL 执行器无索引访问路径（`exec_select` 恒 seq scan）；planner 索引选择归后续 stage
- **QueryStats 重启即失 + 溢出丢最老**（§6.3 既定代价）；系统表化归 Phase 6
- **waldump 需要显式 `--segment-size`** 匹配非默认段长的数据目录（段长不在段文件内自描述；superblock 化段长元数据归后续）
- **统计埋点性能口径**：验收为"对 exec 路径开销不可测"（churn 对比抽查）——埋点 = 一次 Mutex push + 两次时钟读，相对 WAL append/页 I/O 不可测；~~正式 S2 数字归 Stage G 收口 benchmark~~ **已在 Stage G 落盘**：收口 S2 86.0 vs 基线 86.8（-0.9%，噪声界内，`docs/phase1-m3-benchmarks.md`）
- **loom 两模型预存红**沿用 Stage D 登记条目（本 stage 未触碰 latch/WAL 编排；BufferPool 计数器走 `crate::sync` 别名层，loom 构建不受影响）
- **19 个 pre-existing rustdoc 警告（跨 6 crate：pg-storage 5 / pg-txn 2 / pg-catalog 1 / pg-am-heap 7 / pg-am-btree 3 / pg-engine 1）**：本 stage 零新增；CI doc job（`RUSTDOCFLAGS=-D warnings`）对其必红——**按用户节奏逐步消解，不阻塞本 stage 收口**；消解时顺带注意 pg-engine 的一处来自 Stage D 的 `Self::auto_commit` 私项链接


## Stage F（M3）：pg-wire（v3 最小协议 + 连接管理 + SQL 透传）

**状态**：✅ 完成（本 crate 28 绿：wire_protocol 24 + wire_clients 4；clippy `-p pg-wire --all-targets --all-features -D warnings` 绿；fmt 绿；doc job（`RUSTDOCFLAGS=-D warnings`）对 pg-wire 绿、零新增警告；`cargo tree` 抽查零新运行时依赖；终审修复 F1/F4 落地、F8 补强测试 2 条；F7 修复合入本 stage（commit 失败回退 abort + 双路径红绿回归测试，`m2b_index_txn` 13 绿）；**最终全量回归 739/0**（权威计数 740 = 739 可运行 + 1 ignored；早期一轮 736/1 的唯一失败为 `btree_concurrent::concurrent_small_pool_split_eviction_storm`；**注意（P3-1 修正）**：该测试 solo 实测 23 跑 2 败（~9%），失败信息 "scanner missed committed key 0" 与 loom 预存红（"key 0 lost across the split"）**同族**——"仅全量并行下偶发"的措辞不准确，它意味着 CI 的 pg-am-btree test job 约每 11 次红 1 次；已与 loom 红条目并档，疑同一底层 bug，单开修复会话排查而非容忍；与本 stage 无关（未触碰 pg-am-btree）；未 commit——等用户确认）
**工期**：预估 5–7 天（+1–2 兼容余量未动用）
**验收**：`pg-wire/tests/wire_protocol.rs`（24：启动四码 framing + 常规帧 `Q`/`X`/未知 tag + 畸形帧拒绝 / 超大声明长度在上限处拒绝为 Protocol 错而非分配（F1 红绿对照：旧实现会放行后撞 EOF-Io 错）/ `Q` 串 NUL 后多余字节报 Protocol 错（F4）/ 全部后端编码器 golden bytes + RowDescription/DataRow 结构断言 / 六类型文本编码 + NULL 协议标记 / BEGIN→begin_txn、COMMIT→commit、ROLLBACK→abort 映射 + exec 零到达（QueryStats 无 BEGIN/COMMIT 条目佐证）/ 事务中 BEGIN 报 25001 且句柄存活 / 无事务 COMMIT/ROLLBACK 报 25P01 / **带活事务断开连接 → XID 自动回收（F8）** / **CancelRequest 会话级关连（F8，真 socket）** / 多语句按序 auto-commit + 首错截断余串 / 探针语句 42601 报错不断连 / 空查询 EmptyQueryResponse / 全类型 SELECT 端到端（schema 驱动 OID + 文本值 + 5 NULL 标记））；`pg-wire/tests/wire_clients.rs`（4，rust-postgres 真 TCP 硬门槛：全 CRUD + BEGIN/COMMIT/ROLLBACK + 多语句串 / 探针 SET、SELECT version() 报错不断连 / 六类型文本 roundtrip / 4 并发客户端各自表 CRUD + 交错显式事务——全部挂 120s watchdog）

### 交付内容

1. **新 crate `crates/pg-wire`**（workspace member，依赖 pg-engine；§7.1）：只做协议编解码 + 连接管理 + SQL 透传，零执行逻辑。运行时依赖仅 pg-engine/thiserror/tracing（全部已在 workspace 依赖图内，§10 零新运行时依赖成立）；dev-dependency 引 `postgres` 0.19（rust-postgres 同步封装，§10 允许的测试驱动客户端）+ tempfile + uuid（fixture 构造，已在图内经 pg-am-heap）
2. **手写编解码**（`src/codec.rs`，§10 选型 (b)）：启动阶段无 tag 帧（v3.0=196608 / SSLRequest / GSSENCRequest / CancelRequest 四码分发）+ 常规阶段 1B tag + 4B 长度帧；长度字校验上限分档——启动包 10000（PG `MAX_STARTUP_PACKET_LENGTH` 同款）、常规消息 64 MiB，且**分配随读入 8 KiB 分块增长**（声明长度永不全额预分配，终审 F1 修复；声明超上限拒绝为 Protocol 错而非分配）；干净 EOF 区分于截断帧（前者=正常关连，后者=协议错误）。后端编码器全部追加进调用方 buffer，一个 ReadyForQuery 周期一次 `write_all` 落盘
3. **启动协商**（`src/session.rs`）：SSLRequest→`'N'`、GSSENCRequest→`'N'`（§7.2"忽略"落地为"拒绝加密但必回字节"——无 GSS 的 PG 也回 `'N'`，真不回字节 libpq 会永久阻塞）、CancelRequest→直接关连（§7.2 非目标，PG 消费完 cancel 包同样关连）、StartupMessage→AuthenticationOk（trust）→ParameterStatus 最小集（server_version=16.0 / server_encoding / client_encoding / DateStyle / integer_datetimes / standard_conforming_strings / is_superuser / session_authorization，外加回显 application_name）→ReadyForQuery
4. **事务拦截**（`src/session.rs`）：`BEGIN`/`COMMIT`/`ROLLBACK` 由 pg-wire 层解析（复用 engine 的 `sql::parse`——同一解析器保证拦截面与 exec 面零漂移）后映射到 `Engine::begin_txn`/`TxnHandle::commit`/`abort`，**不透传 exec**（engine.rs exec_auto/exec_txn 对三者硬报错）；每连接至多一个 `TxnHandle`；事务中 BEGIN 报 25001（PG 是 WARNING 续跑，此处硬错误——"报错不破坏现状"口径内且客户端更易观测）且句柄原样存活；无事务 COMMIT/ROLLBACK 报 25P01；连接断开/Terminate 时 `TxnHandle::drop` 自动 abort，XID 不泄漏
5. **多语句串**：`split_statements`（pub，可单测）按顶层 `';'` 切分，单引号字面量与 `''` 转义正确跳过；语句按序执行（auto-commit 各自独立，显式事务内共享该连接句柄）；首条错误截断余串（PG simple-protocol 语义）发 ErrorResponse 后照常 ReadyForQuery；全空串回 EmptyQueryResponse
6. **结果渲染**：RowDescription（schema 驱动类型——SELECT 的表名经 `Engine::describe_table` 解析出真实 table OID/attnum/列类型；解析不到时回退到首个非 NULL 值推断，再回退 TEXT）+ 文本 DataRow（NULL=长度 -1 协议标记）+ CommandComplete（`SELECT n`/`INSERT 0 n`/`UPDATE n`/`DELETE n`/`CREATE TABLE`/`CREATE INDEX`/`BEGIN`/`COMMIT`/`ROLLBACK`）。SQLSTATE 映射只保留客户端可行动的区分：42P01/42P07/0A000/42601，其余 XX000
7. **类型文本编码**（`src/types.rs`，§7.2）：INT4/INT8 十进制、TEXT 原样、NULL 协议空值、Bytea `\x`+小写 hex（恰为 PG 文本格式，OID 17 如实上报）、**Timestamptz 报 INT8 OID 配 µs 整数编码、Uuid 报 TEXT OID 配标准串编码**（见 trade-off 表）；`Datum::External`（TOAST 指针）响亮报错——M3 读路径不解析 TOAST
8. **线程模型**（`src/server.rs`，§7.3）：`std::net::TcpListener` + 每连接一个命名 std 线程 + `Arc<Engine>`，零 tokio；accept 后即 set_nodelay；会话失败（I/O 或协议违规）只关该连接并 warn 日志，accept 循环与其余连接不受影响；连接线程 detached（进程即生命周期属主，与全仓库一致）
9. **O5 编译期断言**（`src/lib.rs`）：裸 fn `assert_engine_send_sync` 钉死 `Engine: Send + Sync`（无 static_assertions crate）；该性质一旦失效线程模型即不健全，编译期直接拒
10. **CI 接线**（P2-5 修正）：`.github/workflows/ci.yml` 的 clippy/test/doc 三个 crate matrix 加入 pg-wire（fmt job 无 matrix，`cargo fmt --all` 天然覆盖；msrv job 为 `--workspace --all-features` 同样天然覆盖）；pg-wire 零 features，test job 走 all-features 分支（loom 豁免分支先例不涉及，已在 ci.yml 注释注明）

### 与 PG 的 trade-off

| 维度 | PG | 本实现 | 取舍 |
|---|---|---|---|
| Timestamptz/Uuid 的 RowDescription OID | 真 OID（1184/2950）配各自文本格式 | **OID 与线上字节自洽**：µs 整数报 INT8(20)、标准 UUID 串报 TEXT(25) | §7.2 只钉值编码不钉 OID；报真 OID 则无任何 stock 客户端能把 µs 整数解成 timestamptz（psycopg2 的 1184 cast 直接炸），roundtrip 验收不可能成立。真 OID + PG 文本时间戳格式归 Phase 4a |
| 协议面 | Extended Query / COPY / 认证 / CancelRequest / TLS 全家桶 | 仅 Simple Query 最小闭集（§7.2 既定非目标） | M3 目标是"驱动能连上跑 CRUD"；扩展面归 Phase 4a（独立 crate 的立意即协议演进不污染 engine） |
| 事务中 BEGIN | WARNING 级别，事务继续 | ERROR 25001，事务继续（句柄不动） | "报错不破坏现状"验收口径内；硬错误对客户端更易断言 |
| 语句失败后的显式事务 | 进入 aborted 态，只接受 ROLLBACK（ReadyForQuery 报 `'E'`） | 无 failed-txn 态：事务保持 `'T'`，后续语句照常执行（M2b 语义——失败语句已写行留在事务内，安全收口只有 abort） | engine 无子事务是既定 M2b 边界，wire 层不虚构 `'E'` 语义 |
| GSSENCRequest | 不支持时回 `'N'` | 回 `'N'`（§7.2 字面为"忽略"，落地为"不加密但必应答"） | 真忽略（零响应）libpq 永久阻塞——解释性落地，已注 session.rs 文档 |
| 连接数 | fork 进程/连接 | std 线程/连接 | §7.3 既定：千级连接线程爆炸归 Phase 4a 再评估 runtime；M3 不做连接数压测 |

### 终审修复（F1–F8）

- **F1（中）声明长度即分配 = 内存 DoS 面**：原实现长度校验（旧上限 1 GiB）通过后立即 `vec![0u8; len]`——5 字节头声明 1 GiB 即触发等额分配并阻塞持有。修复（`codec.rs` `read_body`）：① 上限收紧——启动包 10000（PG `MAX_STARTUP_PACKET_LENGTH` 同款，自 8.0 即此值）、常规消息 64 MiB（SQL 子集无大对象字面量，绰绰有余）；② 分配随读入 8 KiB 分块增长，声明长度永不全额预分配，任一时刻内存上界 = 对端实际已发字节 + 一块余量。测试 `oversized_declared_length_rejected_before_allocation`：1 GiB / 64 MiB+1 / 10001 声明均拒绝为 Protocol 错（红绿对照：旧实现会放行分配后撞 EOF-Io 错）；贴上限但 body 不到则 Io 错（上限放行、分块读取零大额预分配）
- **F4（nit）`Q` 消息 NUL 后多余字节静默忽略 → Protocol 错**（PG "invalid string in message" 同款）：cstring 必须占满整帧，拖尾字节 = 对端 framing bug，不静默丢弃。测试 `query_trailing_bytes_after_nul_rejected`
- **F8 测试补强**：`drop_session_mid_txn_reclaims_xid`（BEGIN 后 drop session，`TxnHandle::drop` 自动 abort → `active_xids` 归零，XID 不泄漏钉 horizon）；`cancel_request_closes_connection`（真 socket 发 CancelRequest → 服务器无应答关连，客户端读到干净 EOF，会话线程 Ok 返回）

### 已知残留与后续归队

- ~~三家手动矩阵未跑~~ **已归档（Stage G，2026-08-27）**：psql 19devel / psycopg2 2.9.12 / node-postgres pg 8.23.0 三家 CRUD + BEGIN/COMMIT/ROLLBACK 全部通过，探针报错清单与新发现（psycopg2 隐式事务包 DDL 撞 M2b 边界）落盘 `docs/phase1-m3-benchmarks.md` 手动矩阵节；CI 硬门槛维持只有 rust-postgres（`wire_clients.rs` 4 测试全绿）。手动 server 载体 = Stage G 新增的 `crates/pg-wire/src/bin/pg-server.rs`（`wire_clients.rs` 头部文档原建议的 "a tiny bin"）
- **psql catalog 探针固有落差**（§11 R3）：`\d` 等元命令与 `pg_type` 族查询答不出，口径 = "报错不断连 + 基本 CRUD 可用"，M3 不承诺交互体验
- **Extended Query 非目标**（§7.2）：rust-postgres 的 `query`/`execute`（走 Parse/Bind/Execute）不可用，测试一律走 `simple_query`/`batch_execute`；驱动侧参数化查询归 Phase 4a
- **TOAST 值读路径不可达**：`Datum::External` 上报 Encode 错误（响亮失败非静默错值）；TOAST 解析归 Stage I 既定归属
- **结果集整体缓冲（F2 点名）**：一个 `'Q'` 周期的全部响应进单个 Vec 再一次 `write_all`——大结果集峰值内存 ~2×（engine 物化的行 + 编码后的帧），且客户端中途断开要等全量算完才察觉。engine 本就物化全部行（`QueryResult::Rows`），无额外渐近开销；流式 DataRow 归 **Phase 4a**
- **slow-loris / 连接上限 / 线程不 join / 优雅关闭（F3 点名，§7.3 既定代价的具体形态）**：连接无读超时也无总数上限——慢速对端（slow-loris）可永久占住一个连接线程（线程模型下每连接一线程，占满即拒新连接）；连接线程 detached 不 join；无优雅关闭路径，且 accept 循环失败后 `Engine`（含 DataDirLock）要存续到最后一个连接线程退出才释放。M3 目标是"驱动能连上跑 CRUD"非公网服务；读超时/连接上限/关闭握手归 Phase 4a 与 runtime 再评估一并处理
- **只认 protocol 196608（F5 记录项）**：3.x 次版本请求硬错误而非回 `NegotiateProtocolVersion`——PG18 前 libpq 默认协商 3.0 不受影响；客户端显式 `max_protocol_version=latest` 会撞。归 Phase 4a 协议扩展面
- **database 参数不校验（F6 记录项）**：trust 模式下任何 dbname 均可连（单数据目录即库的既定形态）；多数据库/校验归后续阶段
- ~~`commit()` 失败路径泄漏 XID（F7 记录项，非本 stage 引入，登记）~~ **已修复（Stage F 收口期）**：`TxnHandle::commit` 在 `commit_txn` 失败时回退为 best-effort abort——先回放索引 undo（与 `abort()`/`Drop` 同纪律）再翻 CLOG 位，XID 不再泄漏、horizon 不再被钉死；注入钩子 `pg_txn::manager::test_hooks::set_commit_txn_force_fail`（doc-hidden thread-local）+ 回归测试 `m2b_index_txn::commit_failure_falls_back_to_abort_and_reclaims_xid`（红绿对照成立：修复前 XID 留在 active set 断言必红）
- **BackendKeyData 不发**（无 CancelRequest 支撑，§7.2 非目标）；个别驱动若强依赖 key data 会在取消路径上失败，正常查询路径不受影响
- **19 个 pre-existing rustdoc 警告**沿用 Stage E 登记条目（本 stage 零新增，pg-wire 的 doc job 单独验证为绿）

---

## Stage G（M3）：接口预留 + M3 收口（M3 出口）

**状态**：✅ 完成（回归与 S2 数字见下；未 commit——等用户确认；`phase1-m3` tag 经用户确认后打）
**工期**：预估 3–4 天
**验收**：debug 全量 **743 绿 / 0 失败 / 1 ignored**（= Stage F 出口 739+1 + 本 stage 新增 3 个编译桩/状态机测试 + 修复会话新增 1 个 slot-0 回归测试；743 为根治修复后收口轮实测）；release 全量 **743 绿 / 0 失败**（slot0 回归测试非 debug-only,release 档同计）；`m2b_crash_rounds` 4 绿（69.9s）；**loom 双模型绿（~250s,CI 口径 `LOOM_MAX_PREEMPTIONS=2`)**——`loom_two_writers_one_reader_linearizable` / `loom_split_with_concurrent_writers` 随 flaky 家族根治一并转绿（详见"已知残留"✅ 根治条目；此前 26s 快速硬失败的预存红登记保留作历史记录）；`m3_vacuum_crash_windows` 2 绿（O2 回归复核）；`m2b_index_txn` 13 绿（F7 复核）；**S2 收口（`M2C_STRESS_SECS=300 M2C_STRESS_CONNS=100 M2C_STRESS_TPS=100` release × 3）：86 / 86 / 86 txn/s，均值 86.0 vs M2c 基线 86.8（-0.9%，噪声界 ±3% 内，<5% 上限内）——注册 + vacuum + 统计埋点全栈无统计显著回归，§12.5 通过**；clippy `--workspace --all-targets -D warnings` 绿；`cargo fmt --all --check` 绿；200 轮 churn release soak 复跑绿（8.74s）；**release 档 flaky 清偿（终审发现，Stage C 引入、非本 stage 回归）**：`vacuum_reclaim::readers_during_compaction_see_no_half_compacted_page` 为 release-only 概率性 flaky（实测 solo release 10 跑 4 败，debug 5/5 过）——reader 线程缺启动栅栏，release 下 4-tuple 页的 reclaim 快于线程调度，reader 首次被调度时 `stop` 已置位、零迭代返回，`reads > 0` 断言 flake（测试设计缺陷，非产品 bug；页一致性断言本身只在有读时才有意义）。修复 = reader 首个完整读 pass 后发 `started` 信号、主线程等信号后再 `reclaim()`（watchdog 口径保持：等不到信号 FAIL 而非挂起）；修复后 solo release 30/30 + debug 5/5 全绿

### 交付内容

1. **SegmentedStorage 接口预留**（tech-selection §8，`crates/pg-storage/src/segment.rs` 新模块）：`SegmentId(u64)` newtype + `SegmentState { Active, Frozen, Sealed, Merging, Retired }` 单向状态机（唯一可执行件 = 纯谓词 `can_transition_to`，使单向性可测且实现期无法静默扩边）+ `SegmentedStorage` trait（`create_segment/freeze/seal/merge`，逐方法状态机前置条件入 doc）。**WAL payload 契约落 doc**（`wal/record.rs` 的 `SegmentSeal=110`/`SegmentMerge=111` 变体注释）：Seal 载单个 segment id；Merge 载输入 id 列表（按 merge 顺序）+ 目标 id，redo 幂等语义写明。判别式为 Stage 0（M1+M2 基线）既有预留（`from_u8` 可解析、无 handler 恢复硬失败），本 stage **零新增占号、零 handler、零实现**；编译桩测试（`stub_impl_compiles` / `state_machine_is_one_way`）证明 trait 形状可实现
2. **Tier 2 接口预留**（tech-selection §9，`crates/pg-storage/src/tier2.rs` 新模块）：`WalTailReader` trait（`tail_from(start: Lsn) -> Box<dyn Iterator<Item = Result<WalRecord>> + '_>`，§9 既定 iterator 形状；doc 契约钉死——只吐已 flush 记录、严格 LSN 升序恰好一次、拉取式天然背压（至多一条在飞、禁止内部无界缓冲）、到 flush 前沿返回 `None` 不阻塞、断点续传 = 以末条 LSN 后继再次 `tail_from`、物化 iterator 形状实现期可改回调/流式）+ `WatermarkRegistry` trait（`watermark(index_oid) -> Option<Lsn>` / `set_watermark(index_oid, lsn)`；doc 注记实现期需单调不回退）。`AccessMethod` 加 `fn freshness(&self) -> Option<Lsn> { None }` 默认方法（`pg-am-heap/src/access_method.rs`）——**默认 None = 现有 AM 零改动零行为变化**（heap/btree 为同步维护，恒新鲜，None 即正确答案；无调用方）
3. **O2 验证清偿（只验证不实现，计划既定）**：显式回归**已存在**，归档引用并关闭 O2——`pg-engine/tests/m3_vacuum_crash_windows.rs::crash_loser_insert_entry_removed_by_vacuum`（崩溃孤儿插入：事务在飞 kill -9 → 恢复（`HeapUndoHandler` 标 ATT 残余成员 ABORTED 于 CLOG）→ `scan_dead_tuples` 规则 1 收集（`stats.dead_tuples == 1`）→ vacuum 回收（`dead_tuples(u64::MAX)` 归零 + 悬挂索引条目实际删除）；红绿口径由 Stage D 建立）+ churn 的 `crash_with_inflight_inserts` 注入轮（批量形态，`index_entries_removed == BATCH`）。本 stage 复核两测试当前绿，O2 关闭
4. **F7 核销（Stage F 已修，本 stage 归档）**：commit 失败 XID 泄漏已在 Stage F 收口期修复（`engine.rs` `TxnHandle::commit` 失败回退 best-effort abort + auto_commit 同纪律）；回归 `m2b_index_txn.rs::commit_failure_falls_back_to_abort_and_reclaims_xid` / `auto_commit_commit_failure_reclaims_xid` 本 stage 复跑全绿（13/13），归档关闭
5. **O4 清理**：移除 `pg-storage/Cargo.toml` 的 tokio 死依赖声明（全仓库 `.rs` 零使用复核成立——grep `tokio` 于 src/tests/benches/build.rs 零命中）；`cargo tree --workspace --edges normal` 运行时依赖图 **tokio 归零**（残留 tokio 仅在 pg-wire 的 dev-dependency 链：rust-postgres 驱动 → tokio-postgres，§10 允许的测试驱动，不进运行时图）；全量回归双档全绿（见验收行）
6. **benchmark 落盘**：`docs/phase1-m3-benchmarks.md`（格式对齐 M2 文档）——churn 页数有界（30 轮 + 200 轮 soak）、注册开销（A：87.2 vs 86.8）、vacuum 叠加 TPS（D：88.0 vs 86.8）、waldump 吞吐（smoke ~249K records/s / ~66 MB/s）、**WAL 字节量观测（N5 首次量化：最坏档 FPI 占 64.1%、总 WAL 2.05× 于对照档；240 轮长程 62.7% 稳态复证）**、Stage G 收口 S2、手动三客户端矩阵。测量载体：`pg-engine/examples/m3_wal_bytes_probe.rs`（N5 探针，可复现）+ `pg-wire/src/bin/pg-server.rs`（手动矩阵固定端口 server，`wire_clients.rs` 头注原建议的 tiny bin 落地）
7. **手动矩阵归档（N6）**：psql 19devel / psycopg2 2.9.12 / node-postgres pg 8.23.0 三家 CRUD + 事务全过，探针报错清单（`\d`、`SELECT version()` 报错不断连）与新发现（psycopg2 默认隐式事务包 DDL 撞 "DDL inside explicit transactions is not supported in M2b" 边界，autocommit 模式全过——`wire_clients.rs` 头注已补 autocommit 指引）落盘 benchmark 文档；Stage F 残留条目标记已归档
8. **收口清单登记**（Stage E 终审建议）：① Stage E 性能抽查 S2 数字并入 Stage G 收口 S2 行（stats 埋点开销随全栈度量，低于噪声界）；② README 补 QueryStats 口径一句（typed API 不入统计，§6.3 另注）

### 与 PG 的 trade-off

| 维度 | PG | 本实现 | 取舍 |
|---|---|---|---|
| segment 生命周期 | 无对应物（PG 堆/索引非 segment 架构；LSM 系（如 RocksDB）有 compaction 状态机） | `SegmentedStorage` trait + 单向五态机，只定契约不实现 | §8 既定：接口先行锁 Phase 3/5 方向；签名返工风险接受（预留即承诺，改动过修订记录） |
| WAL 逻辑复制/订阅 | logical decoding slot + output plugin | `WalTailReader` 拉式 iterator 预留（断点 = 调用方自管 LSN） | §9：极简形态供 Tier 2 异步跟随；背压靠拉取模型，无 slot 状态；物化形状实现期可返工 |
| 索引新鲜度 | PG 索引同步维护、恒新鲜，无 freshness 概念 | `freshness()` 默认 None（同步 AM 恒新鲜即 None），Tier 2 实现期接 WatermarkRegistry | §9：带默认实现的方法而非新 trait，现有 AM 零改动 |

### 已知残留与后续归队

- ~~**loom 模型测试预存红照旧（诚实登记，验收命令暂不通过）**~~ **已根治（2026-08-26 修复会话）**：随 flaky 家族根治一并转绿，loom 双模型现 CI 口径全绿（~250s）——见下方 ✅ 根治条目。历史登记：`LOOM_MAX_PREEMPTIONS=2 cargo test -p pg-am-btree --features loom --test btree_loom` 两模型曾稳红（`loom_two_writers_one_reader_linearizable` / `loom_split_with_concurrent_writers`，"key 0 lost across the split" 族）；二分证据（M2 出口提交 31fe4b8 同红，M2c 之后工具链/环境漂移；Stage D 已并档 `btree_concurrent::concurrent_small_pool_split_eviction_storm` 的 solo flaky 为同一底层 bug 嫌疑）经根治会话证实——根因确为并发 split 丢 committed key（slot-0 落位判定陈旧），见下方根治条目的根因分析
- **flaky 家族成员清单（统一登记，替代此前分散条目）**：以下为同一底层 bug（并发 split 丢 committed key，签名均为 "scanner missed committed key" / "key 0 lost across the split"）的全部已知形态与实测频率——① `btree_loom::loom_two_writers_one_reader_linearizable`（稳红，~22s 快速失败）；② `btree_loom::loom_split_with_concurrent_writers`（稳红，同上）；③ `btree_concurrent::concurrent_small_pool_split_eviction_storm`（solo ~9%，实测 23 跑 2 败）；④ `btree_concurrent::concurrent_hundred_thread_smoke`（全量并行负载下偶发，solo 重跑 3/3 过，本次 Stage G 终审后又现 1 例：scanner missed committed key，btree_concurrent.rs:423）；⑤ `btree_concurrent::concurrent_duplicate_keys_lookup_all`（边界落位修复后 15 跑 1 败）。~~**家族意味着 CI 的 pg-am-btree test job 约每 11 次红 1 次**——登记不构成容忍，修复会话是该家族唯一的出口~~ **已根治（见下条 ✅ 条目）**：修复后家族四测试 release 各 20/20 连跑全绿 + 根治后全量回归 743/0 零失败，上述频率记录保留作历史
- **✅ 家族已根治（2026-08-26 修复会话）**：根因 = `pin_leaf_for_insert` 的 slot-0 落位判定在"释放闩锁探测左邻域 → 重新取锁"的窗口内变陈旧——并发插入恰在窗口内占领 cur 左沿（slot 0），按陈旧判定落位会（a）破坏页内 `(key,tid)` 序（loom 模型 1 的 "entries out of order")、(b) 进而跨分裂丢 key（模型 2 与家族全部签名）、(c) 把精确重复插入静默落位而非报 DuplicateKey。修复（index.rs `pin_leaf_for_insert`）：重取锁后**重验证 slot-0 判定**（cur 首条目仍大于探针才落位，否则重启落位——重算 slot 落内部位置直接返回）。确定性回归 `slot0_insert_revalidates_after_relatch_window`（test hook `SLOT0_WINDOW_PARK` 把并发插入钉死在窗口内）。验证：loom 双模型绿（250s,CI 口径）+ 家族四测试 release 各 20/20 + 全量回归（见 Stage G 收口轮）。此前各条目（预存红、~9%、每 11 次红 1 次）保留作历史记录
- **预留签名可能返工**（§8/§9 既定代价）：merge 或需携带 LSN 区间、`WalTailReader` 或改回调/流式——预留即承诺，改签名过修订记录
- **预留 trait 零调用方**（设计使然）：`SegmentedStorage`/`WalTailReader`/`WatermarkRegistry` 仅编译桩测试消费；`freshness` 默认 None 无覆盖需求（默认值即契约）。实现期（Phase 2/3/5）首批调用方落地时补真测试
- **手动矩阵不进 CI**（N6 既定）：客户端版本随环境漂移，CI 硬门槛维持 rust-postgres 一家；复跑命令在 benchmark 文档与 `wire_clients.rs` 头注
- **m3_wal_bytes_probe 为测量工具**：example 非测试，无断言；N5 数字为单次实测（负载确定性高，复跑方差小），非 CI 门槛

---

## Stage A（M4）：pg-am-hnsw 地基（encoding / distance / PRNG / 参数校验）+ A1 清偿

**状态**：✅ 完成（本 crate 52 绿；clippy/fmt/doc 全绿；全量回归见验收行；PHASE2-M4-StageA commit 随本次收口建立）
**工期**：预估 3–4 天（v1.3 上修，含 coverage plumbing 半天）
**验收**：`pg-am-hnsw` 52 测试全绿（encoding 编解码往返 + load-validation 负例全家 / distance 三度量 f64 累加器对拍 / rng 几何分布与显式种子确定性 / params 构造期校验负例——含收口期新增 m_max0 两枚）；A1 红→绿测试两枚（`pg-am-btree/tests/btree_split_crash.rs:550-712`：FPI 先于 Prepare 断言 + 手工撕页恢复）修复前红、修复后绿；clippy `-p pg-am-hnsw --all-targets -D warnings` 绿；`cargo fmt --all --check` 绿；doc（`RUSTDOCFLAGS=-D warnings`）绿；全量 workspace 回归 797 绿 / 0 失败（= M3 出口 743 + 本 crate 52 + A1 测试 2）。**验收第 2 条（CI 全 job 绿且新 crate 在三 matrix 实际执行，查日志非绿勾）需 push 后由 CI 闭环**——本地零命中护栏结论见交付内容 4，CI 侧覆盖在 commit 后自动生效（护栏走 `git grep`，untracked 不参与）

### 交付内容

1. **新 crate `crates/pg-am-hnsw`**（workspace member，1634 行 / 8 文件，52 测试全绿）：
   - `params.rs`（152 行）：`NodeId` newtype（§3 稳定性契约：稠密递增 / 永不复用 / 快照往返稳定）+ `HnswParams` 构造期校验（§4.2/§4.4）。**含 m_max0 契约空白闭合（2026-08-31 收口期，原登记"归 Stage B 开工前评估"提前清偿）**：`m_max0 >= m` 校验入 `HnswParams::new` 与快照头 load 双路径（`encoding.rs` 头校验重跑，违例报 `Corrupted`），负例测试两枚；tech-selection §3 登记条随 v1.7 闭合
   - `encoding.rs`（859 行）：冻结快照字节流原语（§3）——header / node-record 编解码、CRC32 前缀约定（§7，与 pg-storage WAL/checkpoint 同 crate `crc32fast`）、完整 load-validation 清单（`node_count` 上界校验、`level_count == top + 1` 恒等式、非有限分量拒绝等）；对抗 review 的 P1-1（decode `node_count` 上界）/ P1-2（`params_from_header` 的 `ef_search_default` 改显式入参）/ P2-1（`!is_finite()` 加固）落此
   - `distance.rs`（285 行）：L2² / cosine / 负内积，f32 元素 + f64 累加器标量循环（§5）——不可重结合 f64 链即跨平台确定性机制，禁 fast-math 类优化
   - `rng.rs`（215 行）：手写显式种子 xoshiro256** + 几何分布 level 抽取（§4.1）；不用 `rand` crate（§10）
   - `error.rs`（51 行）：`HnswError`（thiserror，workspace 惯例）
   - `graph.rs` / `snapshot.rs`：占位模块（Stage B / Stage C 主体，lib.rs 头注已写明归属）
2. **A1 清偿（回收页撕页暴露，ROADMAP 债表 A1 划销）**：审计确认唯一未覆盖消费者 = btree 在线 split 右页；在 `pg-am-btree/src/index.rs` `split_prepare_on_guards` 单一收口点补 `log_page_init`（post-image FPI）；`new_page` 统一处理方案经论证否决（FPI 双门控时序，理由见 `buffer_pool.rs:424` 注释）
3. **CI 注册五件事一次做全**（coding-plan §8.2 v1.3）：① workspace `members` 加 pg-am-hnsw；② clippy / test / doc 三 crate matrix 加 crate（fmt 单 job 无 matrix、msrv 为 workspace 级 `cargo check --workspace --all-features`，两者天然覆盖）；③ loom 豁免分支归类——本 crate 无 loom 模型、零 features，走非 loom 分支（ci.yml 注释注明）；④ 护栏核对（结论见下条）；⑤ coverage job 新建（tarpaulin，Linux-only runner，cobertura.xml artifact 上传——本机 macOS 不可跑，Stage E 覆盖率判定以 CI 报告为准）
4. **grep 护栏核对结论（CI 任务④"预期零命中，写明核对结论"落盘，本地实测含 untracked 新 crate）**：四条全零命中——① `use parking_lot` 直引（sync-alias 护栏适用范围）；② `Snapshot {` 字面构造；③ `impl Snapshot` 块；④ `Snapshot::new_unregistered(` 调用（快照模块类型命名用 `SnapshotHeader` / `SnapshotFile` 复合名，按 v1.3 具名 hazard 规避 Snapshot 护栏误伤）。另核 `HashMap` / `parking_lot` 全量：源码零命中（唯一命中为 `graph.rs:15` 注释 "HashMap/HashSet iteration order is banned"——即禁令条文本身）

### 与 pgvector·hnswlib 的 trade-off

| 维度 | pgvector / hnswlib | 本实现 | 取舍 |
|---|---|---|---|
| 存储形态 | pgvector 页式磁盘索引（接入 PG buffer/WAL）；hnswlib 纯内存 + 自有 save/load | Stage A 纯内存 + 冻结快照字节流格式；WAL/buffer-pool 接入归 M5 | §2 既定：先把确定性内核与冻结格式钉死，存储接入晚一个 milestone；pg-storage 依赖边缓至 M5（P2-2 修正，直依赖冻结 {thiserror, crc32fast}） |
| 随机数 | hnswlib 用 `std::mt19937` 默认种子 | 手写 xoshiro256**，显式种子贯穿 | §4.1/§10：确定性三前提之一（可复现测试 + 快照可重放），不引 `rand` crate |
| 距离计算 | hnswlib SIMD（SSE/AVX）+ f32 累加 | 标量循环 + f64 累加器，禁重结合优化 | §5：跨平台/跨编译器位级确定优先于速度；性能优化留待 benchmark 驱动另行评估 |
| 参数校验 | 构造期弱校验，非法参数运行期才暴露 | 构造期全量校验 + 快照 load 重跑头校验（`m_max0 < m` 拒载） | §4.2/§4.4：契约违例在边界处响亮失败，不进图结构 |
| 快照格式 | hnswlib 自有二进制（无版本化演进契约） | 冻结字节流 + CRC32 前缀 + 完整 load-validation 清单 | §3/§7：格式即契约，坏载响亮 `Corrupted` 而非静默错图 |

### 已知残留与后续归队

- **encode 侧两个拒绝分支实际不可达（nano 登记，本条即登记）**：`encoding.rs:190`（`level_count > 255`）与 `encoding.rs:205`（单级邻居数 > 65535）——几何分布层级上界与 m_max/m_max0 参数上界使两分支在合法参数下不可达；Stage E tarpaulin 报告会显示未覆盖，届时用 `#[cfg(test)]` 构造触达或在覆盖率门槛登记豁免
- **MSRV 1.86 本机不可验（P3-6 登记）**：开发机无 1.86 工具链，MSRV 仅靠 CI msrv job 把关；代码未用新语法/新 API，风险低
- **审计分支归属偏离 plan v1.3（P3-5 登记）**：方案要求"审计 PR 只含 rustdoc + stage_spec，M4 文档从 merge 后的 main 另开 PR"；实际 `444ab9b` 已把 M4 文档（coding-plan / tech-selection）提交到审计分支，且混入 `bench-nightly.yml`（D7）与 Phase 1 收尾残留。merge 策略（整支 merge 接受偏离 vs 拆分）待用户决策
- **Stage C 提交拆分偏离（2026-09-03 登记）**：coding-plan v1.12 登记的三笔拆分计划（StageB → pg-engine F7 flake 修复独立 commit → StageC）未完全执行——用户实际提交为两笔（`bef5267` StageB、`3c5326f` StageC），pg-engine flake 修复（`m2b_index_txn.rs`，36 行）混入了 StageC commit。影响限于历史可读性，无代码风险；记录为既成事实，后续 stage 恢复拆分纪律
- **graph / snapshot 为占位模块**：HNSW 核心算法（论文 Algorithm 1/2/4/5，§4/§6，含 shrink 逻辑消费 m_max0）归 Stage B；`save`/`load` 文件 API（§7）归 Stage C
- **pg-storage 依赖边缓至 M5**（P2-2 既定）：M4 直依赖冻结 {thiserror, crc32fast}，M5 WAL/buffer-pool 集成时才有真实消费者

---

## Stage B（M4）：HNSW 核心算法（graph.rs 算法主体 + 属性四件套 + 暴力对拍）

**状态**：✅ 完成（crate 71 测试双档全绿；clippy/fmt/doc 零警告；全量 workspace 回归见验收行；未 commit——等用户确认，message 前缀 `PHASE2-M4-StageB`）
**工期**：预估 4–6 天
**验收**：`cargo test -p pg-am-hnsw` **71 绿 / 0 失败**（Stage A 52 + B1 新增 12 + B2 新增 7）；`--release` 同绿（对拍套件 release 7.4s / debug 102.5s——release 为大图耗时口径）；已知小图逐步对拍全绿（8 节点手工推演 trace，含 shrink/遮挡/tie/断边逐步断言）；属性四件套全绿（矩阵见交付内容 3）；合成对拍全等（dim{2,16,128}×N{1k,10k} + 960 维冒烟）；simple vs heuristic A/B 开关可编译可运行（`new_with_neighbor_selection`，数据 Stage D 采）；clippy `-p pg-am-hnsw --all-targets -D warnings` 绿；fmt 绿；doc（`RUSTDOCFLAGS=-D warnings`）绿；`HashMap|HashSet|parking_lot` grep 算法路径零命中（唯一命中为模块文档禁令条文）；对抗审查一轮：**P1 零** / P2×1（文档侧，已修订）/ P3×3 / nano×2（见残留）

### 交付内容

1. **`graph.rs` 算法主体**（17 行占位 → 1168 行，实现 ~560 + 测试 ~600）：§6 SoA 布局（vectors 连续 arena / 每节点层级 / 逐层邻接表恒按 NodeId 升序 / entry_point / max_level）；`insert`（Algorithm 1：NodeId 稠密递增 + `next_level` 抽签 + 空图首节点成入口 + 逐层贪心下降 + 各层选择/双边连接/超限 shrink + 入口更新仅当新节点更高）；`search`（Algorithm 2/5：候选 min-heap `Reverse<Cand>` + 结果 max-heap，`Cand` 全序 = `(distance, NodeId ascending)`，break 条件距离-only 与论文一致；逐查询只校验 `ef ≥ k`，`ef=None` 走构造缺省）；`select_neighbors`（Algorithm 4：`extend_candidates=false` 全层 + `keep_pruned=true` 按距离升序补位；**选择侧与收缩侧同一函数**，`Cand::dist` 单点承载参考点角色——shrink 侧以 owner 向量重算距离）；visited = `Vec<u64>` bitset；入口校验 funnel 到 `metric.distance(v,v)` 自距离（复用 §5 冻结校验唯一实现，NaN/±inf/cosine 零向量/维度错全覆盖）；u32 NodeId 耗尽提前一格拒绝（保 INVALID 哨兵）
2. **A/B 对照开关**：`NeighborSelection { Heuristic, Simple }` + `#[doc(hidden)] new_with_neighbor_selection`（运行时构造参数，不进公开 API 契约——Stage D probe 同二进制环境变量切档用）；`Hnsw::new` 恒 Heuristic
3. **属性测试四件套**（`tests/hnsw_properties.rs` + `tests/common/mod.rs`，多 seed × 多 dim × 多 N 矩阵）：① 入口可达（默认参数区间 10 cell 全成立；**参数区间事实**入注释——极端参数 M=2/M_max0=2/ef_c=4 下 shrink 斩断桥接边，N=300 有向可达仅 3，另设钉死测试断言该已知行为）；② 不对称率口径建立（**默认参数聚合 15.35%，逐 cell 8.9%–17.1%**——M6 复用）；③ 层分布卡方（N=20k，M=4×2 seed + M=16×1 seed，尾箱按期望 <5 合并、df=bins−1、α=0.001 标准表，全过）；④ ef 单调性（k=10，ef 阶梯 {10..320}，3 cell × 64 查询，**聚合均值不降**口径）
4. **合成数据暴力对拍**（`tests/hnsw_bruteforce.rs`）：MixtureGen 高斯/均匀混合（复用 crate xoshiro，零新依赖）；`ef=节点数` flood 与暴力 oracle 全等（L2 主矩阵 + Cosine cell + k=10 前缀切片 + 960 维 N=1k 冒烟）；§8.3 诊断顺序（先连通性后距离）写入代码与注释
5. **对抗审查两轮 + 修复清零**：第一轮 P1 零（Algorithm 1/2/4/5 逐行无偏差——break 键、堆方向、shrink 参考点、下降起始层、M_max0/M_max 口径、keep_pruned 基准、入口更新时机逐项排除）；**P2-1（文档侧，已修订）**：M6「不对称率 <1%」字面口径被 ② 的实测基线证伪（shrink 单侧删边固有不对称，hnswlib/pgvector 同量级），ROADMAP Phase 2 验证标准 + ROADMAP-changes A5/§3.1 改**增量口径**，tech-selection §9 落盘基线，ROADMAP 债表 D10 登记清偿；**P3-1** 注释笔误（40→300 节点）已修；**P3-2** oracle 局限注记已落 `common/mod.rs`；**P3-3** visited 分配登记（见残留）。**第二轮（换攻击面：负距离/退化数据/极端参数/确定性缝隙/整数边界/Stage C 读面，行为 bug 仍为零）**：P1-1 `HnswParams` 字段私有化（pub 字段可经字面量/事后变异完全绕过 §4.2/§4.4 校验——与 m_max0 空白同类；16 处 getter 化，含首轮机械漏改的 9 处）；P3 手工推演注释块三处中间推理修正（期望表与代码均正确，错在推导文字：step 5 幻影候选 `(25,0)` 与遮挡归功、step 4 伪平局"钉死严格性"不成立、step 7 括号注自相矛盾）+ prop3 seed 201 卡方 17.516 登记补落测试注释；nano×6 全修（rng m≥2 release 行为入 doc / 入口追踪测试补入口身份断言 / simple 模式注释过强改写 / Cand 注释维度上界改述 / 卡方临界表覆盖界注记 / lib.rs 头注分期）。另：第二轮前的顺手修复——insert 去 clone（先连边后发布新节点邻接，语义等价论证入注释）、`into_sorted_vec` 化、邻接非扁平 CSR 登记（见残留首条）。**第三轮（beam 决胜序/快照层级校验/属性断言强度）**：P1 `search_layer` 准入改完整 (distance, NodeId) 决胜（满 beam 等距小 id 置换大 id worst——原距离-only 让平局席位取决于发现序；break 提前终止保持论文距离-only）+ 手工构造图边界测试（红→绿成立）；P2 §3 校验清单第 10 条补层级归属（level-L 边要求目标 `level_count > L`）+ 合法 CRC 越层级边负例——新校验当场抓获 encoding fixture 自身的语义非法（node 2 的 level-1 边指向只有 level 0 的 node 1，fixture 生而带病，随修）；P3×3：prop1 补 directed 断言（原名实不符：只断言 undirected）、prop2 加 [0.05, 0.30] 回归带守护 15.35% 基线（原 `missing <= total` 形同虚设）、A/B 开关 `#[doc(hidden)]` 措辞精确化（reachable but unsupported：下游可调但零稳定性保证）

6. **第四轮审查（快照良构性/读写对称/测试强度）+ 修复清零**：**P2-1** §3 校验清单补第 11 条——邻接表良构性（严格升序无重复无降序 / 无自环 / 度数 ≤ m_max(level)）：`push_edge` 的 binary_search 以规范序为前提，缺失时 Stage C 重建会静默插错位；实测 `[1,1,0]` 畸形流可干净通过旧 decode；**P2-2** 写入/读取对称——`validate_graph_data` + `SnapshotHeader::validate_construction_params` 提取为读写共用，encode 先验后写（原 encode 接受自己读不回的头部：`node_count:0, entry_point:7` 可正常编码、decode 才失败；负例 `encode_rejects_unloadable_header` 钉死）；**P3×3**：prop4 ef 阶梯补 64（§12 门槛值，原阶梯恰好跳过）+ 0.95 绝对下限（原只断言单调，均匀退化也能过）；对拍/属性的查询集改同分布（沿同一 MixtureGen 流续抽——另起生成器会重抽簇心，实测 recall@10 0.989 vs 1.000 @ ef=64）；IP 图层面覆盖补齐——`flood_search_ip_metric_respects_reachable_component`：ef=N 洪泛恰返回有向可达分量（1889/2000 钉死为区间观测，IP 非度量下部分可达合法）且逐位全等。四轮合计：P1×2 / P2×4 / P3 与 nano 若干，全部修复或登记清零。（过程如实登记：第四轮重构 `directed_reachable_count` 时曾引入 `.len()` 误用——计数恒等 node_count，被 prop1 极端参数钉死测试当场抓获（directed 300 > undirected 9 在数学上不可能），钉死测试正是为此而设；已修为逐位计数并复跑全绿）

### 与 pgvector·hnswlib 的 trade-off

| 维度 | pgvector / hnswlib | 本实现 | 取舍 |
|---|---|---|---|
| 排序决胜 | hnswlib 距离比较为主，并列行为实现定义 | 全链路 `(distance, NodeId ascending)` 全序（堆 Ord / 最终排序 / 补位） | §4.1 确定性三前提：同 seed 同插入序列 = 字节级同构图，测试钉死 |
| visited 结构 | hnswlib visited-list pool + 代际戳复用 | 每次 `search_layer` 调用分配 `Vec<u64>` bitset（1M 节点 = 125KB/次） | M4 无并发无复用需求，简单优先；Stage D 基准若显示分配可测再做代际戳复用（P3-3 登记） |
| 启发式开关 | hnswlib 无开关固定启发式 | `NeighborSelection` A/B 对照路径 doc-hidden 并存 | §4.3 A/B 实验用；不进公开 API，simple 路径随时可删 |
| 双向边不对称 | 同型固有（shrink 单侧删边），文档不承诺阈值 | 实测基线 15.35% 落盘，M6 验收改增量口径 | 口径冲突由 M4 实测提前引爆（P2-1），避免 M6 红灯误诊 |
| M_max0/M_max | hnswlib：select 侧 M、shrink 侧 M_max/M_max0 | 同语义全程统一（select 含第 0 层用 M，shrink 第 0 层 M_max0） | 忠实论文/hnswlib；审查逐项核对无偏差 |

### 已知残留与后续归队

- **邻接存储非扁平 CSR（第二轮 review D1 登记）**：`vectors` 是真连续 arena，但邻接为 `Vec<Vec<Vec<NodeId>>>`——每节点每层一个独立小堆分配（1M 节点 ≈ 百万级小 allocation），缓存局部性与建图耗时可能在 Stage D 的 1M benchmark 显形；届时用数据决定是否改扁平 CSR（offsets + 连续边数组），改动同时波及 §3 编码对应与 node_adjacency 读面，需过修订记录
- **visited bitset 每调用分配**（P3-3 登记）：insert 每层 O(N) 清零；release 全套 1.4s 实测无碍；Stage D 建图耗时进预算时改 `&mut` 复用 + 代际戳
- **暴力 oracle 经 `g.vector(id)` 取向量**（P3-2 登记，注记已落代码）：arena 索引 bug 会使对拍两侧同错（tautology 于向量内容；覆盖率/排序不受影响）；缓解件 = distance 已知答案测试 + 手工图独立 positions 对拍
- **nano×2 登记**：`search_layer` 多 entry point 初始 results 可超 ef 不修剪 + 重复 ep 重复入堆（当前唯一调用形态为单元素 slice，不可达；Stage C/D 若引入多入口调用需走同一 admission 路径）；`push_edge` 重复边 release 静默跳过（debug_assert 仅调试期，不可达防御）
- **prop3 seed 201 卡方统计量 17.516（p≈0.004）偏小概率侧**：α=0.001 下通过且确定性成立，已如实登记于测试注释
- **`search` 空图 + `k > ef` 返回 `Err("ef < k")` 而非空集**（2026-09-01 第三轮 review 登记）：graph.rs 先查 `ef < k` 再查空图，故文档"空图返回空向量"仅在 `ef ≥ k` 或 `k = 0` 时成立；语义自洽（`ef ≥ k` 是唯一逐查询不变式，先于空图校验生效），非 bug，属文档口径略含糊
- **`prop1_known_disconnect_at_extreme_params_pinned` 钉死精确计数（directed=3 / undirected=9）**（2026-09-01 第三轮 review 登记）：确定性强但脆弱，任何算法/PRNG 改动会击穿；意图（把 M=2 断裂固化为"已知行为"而非隐藏）正确，属可接受回归钉
- **Stage D 前置提醒（2026-09-01 第三轮 review 登记）**：`flood == brute-force` 对拍的前提是第 0 层连通；属性① 已把"全节点可达"如实收窄为默认/近默认参数区间事实，Stage D 的 recall harness 应保持"先验连通性、后验 recall"的诊断顺序（B2 已示范；R1 fallback 上调参数方向为增连通，无风险）
- **Stage C 需要 `pub(crate) fn from_parts(...)` 重建入口**（graph 私有字段对 snapshot 模块不可见）：Stage C 开工时加，B1 刻意未预埋
- **Cosine/IP 的 recall 质量验证归 M6**（§12 v1.2 既定）；M6 删除/并发/增量不对称率验收同归 M6
---

## Stage C（M4）：快照序列化 + 加载（snapshot.rs 文件 API + 往返等价 + 损坏文件套件）

**状态**：✅ 完成（2026-09-02；crate 123 测试双档全绿；workspace 868 绿 / 0 失败；clippy/fmt/doc 零警告；未 commit——等用户确认，message 前缀 `PHASE2-M4-StageC`；前置 Stage B commit 同样待确认；pg-engine F7 flake 修复拆独立 commit）
**工期**：预估 1–2 天
**验收**：`cargo test -p pg-am-hnsw --test snapshot_roundtrip` **40 绿 / 0 失败**（debug ~41s / release ~3.4s）；`cargo test -p pg-am-hnsw` 123 绿双档（75 lib + 3 bruteforce + 5 properties + 40 snapshot）；`cargo test --workspace` 868 绿 / 0 失败；clippy `-D warnings` / fmt / `RUSTDOCFLAGS=-D warnings` doc 全绿；无新依赖、无 HashMap/parking_lot/rand、无裸 `Snapshot` 类型（护栏 grep 零命中）；对抗审查**七轮**：第一轮 P2×1（内存峰值架构项）；第二轮 P1/P2 零；第三轮（用户外审）P1×2 + P2×4；第四轮（用户外审）P2×2 + P3×1；第五轮（用户外审）P1×1 + P2×1 + P3×1；第六轮（用户外审）P1×1 + P2×1 + P3×1；**第七轮（用户外审）口径×2**（均为安全方向、非行为缺陷），全部修复清零（见交付内容 4–11）

### 交付内容

1. **`snapshot.rs` 文件 API**（19 行占位 → 613 行）：`save(graph, path)`——levels 摘要（1B/node）+ `BodyEncoder` 逐节点流式直写（BufWriter + 增量 CRC32，两遍线性 O(n)），同目录 `.tmp-<pid>-<counter>` 临时文件（**`OpenOptions::create_new`**——O_EXCL 不跟随预置符号链接，撞名重试上限 1024，只清理自建文件）+ rename 原子发布（POSIX 替换语义）；**不 fsync**（M4 快照是 benchmark/reload 格式，持久化归 M5 WAL，rustdoc 写明）。`load(path, metric, ef_search_default)` / `load_with_budget(..., LoadBudget)`——**普通文件闸门**（FIFO/设备/目录响亮 `InvalidArgument`，根除 metadata 长度下溢 panic）+ **预算双闸门**（`max_file_bytes` 字节预算 + `max_memory_bytes` 内存预算——后者按 `encoding::max_memory_estimate` 的 cap 导出保守上界在物化前拒绝；`load` = unlimited 薄封装，可信基准便利；非可信来源必须用预算版）+ **六段校验序**（预读 29B 定长前缀 → header decode/参数重跑 → `ef_search_default` 提前校验 → node_count 体积交叉检查 **[min, max] 双侧**（min = 最小记录长除法，max = `max_records_size` 按第 11/12 条 cap 导出的 records-only 格式合法上限（第七轮口径修正：与 body_bytes 同口径，不再含 25B header——"声明小、实际大"的尾随垃圾不读就拒）→ 封顶全量读（`take(min(预算, 天花板)+1)`，封死 TOCTOU 拉大窗口）+ CRC + `decode_snapshot_body` 完整清单 → Cosine 零向量适配检查）→ 拆 SoA → `from_parts` 重建；**metric 不进快照（§3 冻结），调用方供给，错配静默改变语义但不可能 panic**（Cosine+零向量在 load 处响亮拒绝）；`load` 不设预算（可信本地基准便利封装），**非可信来源必须用 `load_with_budget`**——契约写入 rustdoc；decode 后立即 `drop(bytes)` 削 1× 文件峰值。模块文档新增**格式事实冻结声明**（Stage C 为第一个实际写盘生产者，§3 自此事实冻结，再改 = `FORMAT_VERSION` 升版 + 修订记录）与**威胁模型声明**（CRC 防 bit-rot 不防恶意）
2. **`graph.rs` 重建入口与只读契约**（1251 → 1356 行，纯增量）：`pub(crate) fn from_parts(...)`——Stage B 残留条"Stage C 需要 from_parts 重建入口"闭合（唯一调用点 `snapshot::load`；read_only=true、selection=Heuristic、rng 惰性 seed=0；仅廉价 debug_assert，真实校验全部由 decode 清单承载，证据链经审查逐项追过，release 下无缺失校验）；`read_only` 字段 + `insert` 单点把关 → `InvalidOperation`（全 crate `&mut` 路径仅 `insert`/`push_edge`/`shrink`，后两者私有且只被 `insert` 调用，单点即完备）；`pub fn is_read_only()`。`error.rs` 新增 `Io(#[from] std::io::Error)` 变体（Stage C 引入）
3. **测试套件 `tests/snapshot_roundtrip.rs`（40 枚）**：往返等价矩阵（三度量 × 3 seed × dim{2,16,128}，N≈1k + 自定义 params cell）——params/node_count/entry_point/max_level 全等 + 逐节点 vector（`to_bits` 位级，±0.0 可分）与 node_adjacency 全等 + 逐查询 `(NodeId, f64)` 序列全等（无 epsilon：同一冻结距离函数作用于位等 arena）；ef 真两档（每度量一个 cell 以 `ef_search_default=128` load）；边界形态空图/单节点/多层各一；只读契约；**`save(load(x)) == x` 字节级回归钉** + **v1 golden bytes 格式钉**（174B 固定 fixture，红 = 格式漂移必须升 FORMAT_VERSION）；损坏文件负例 15+ 条（位翻转/截断/短于前缀；合法 CRC 伪造：bad magic/version、参数越界、entry_point 越界、max_level 不符、空图非哨兵、flags/reserved 非 0、NaN/±inf、邻接五类畸形、level_count 超 64 cap（解析点前置拒绝）、node_count 巨大（长度交叉检查）、64MiB 尾随垃圾（max 侧不读就拒）+ **空图 + 1B 尾随的精确边界钉**（第七轮：records-only 天花板为 0，1 字节即越界，预读拒；旧口径下此用例走 ChecksumMismatch）、Cosine 零向量）——逐条 `matches!` 断变体 + 判别性消息子串，无 panic；decode 清单 12 项项项有负例；安全/并发：symlink 植入两枚、覆盖已存目标、失败无残留、I/O 错误分类（目录/FIFO/设备 → `InvalidArgument`，ENOENT → `Io`，截断 → `Corrupted`）、预算双闸门（字节 + 内存估计，探针复现）、8 线程并发 save + 并发 load（reader 活性 + **时间重叠证明**：Ok 返回点 `saves_in_flight > 0` 才计数——第七轮修正：采样严格在返回点、先于 `assert_identical`，断言期间才启动的 save 不计入重叠）
4. **对抗审查一轮 + 修复清零**（P1 零）：**P2-1** save/load 内存峰值 ~3× 文件（1M gist ~4GB 快照下 save 峰值 ~16GB，OOM 风险）——修复：encoding.rs 新增 `BodyEncoder<W: io::Write>` 流式编码器（增量 CRC + 4B 占位 + finish 时 seek 回填，盘上字节布局与 `wrap_crc32(body)` 完全一致 = 格式冻结不动），`validate_graph_data` 拆三个共享 helper（`validate_record_basics` / `validate_entry_and_max_level` / `validate_adjacency`），写读两路组合同一组实现——**单一编码器 + 单一校验实现**（Stage B「两侧同一函数」教训的同型纪律）：`encode_snapshot_body` 降为薄封装，新增单测断言流式输出 == 一次性输出、增量 CRC == 一次性 CRC；decode 行为一字未变（既有负例单测原样全绿为证；唯一行为细节：多重缺陷流的报错顺序可能前移，单缺陷语义与文案不变）；save 峰值降至 graph + 1B/node + 单条记录 + BufWriter 缓冲；load 侧做廉价一半（`drop(bytes)`），流式 decode 登记残留（见下）。**P3-3** 并发 save 同目标：临时名加进程内 `AtomicUsize` 计数，进程内并发安全（各自独立临时名，最后 rename 者赢），跨进程不保证入 rustdoc。**nano×3**：`.tmp-*` 崩溃残留入 rustdoc / `forged_max_level_mismatch` 测试 needle 改判别性子串（`"!= entry node's top level"`）/ "full validation checklist" 措辞对齐 decode-only 边界（magic/version/CRC/截断只在 decode 侧）
5. **主编排复核 + 对抗审查第二轮（均 P1/P2 行为缺陷零）**：主编排通读发现 **P3**——`BodyEncoder::push_record` 原不校验调用方 levels 摘要与实际记录的一致性（pub API 契约缺口：摘要撒谎会写出 decode 自己拒绝的 body，属第四轮"读写不对称"同型；两个现存调用点天然一致故不可达）——已修为真实校验（`neighbors.len() == levels[i]+1`，非 debug_assert）+ 负例 `body_encoder_rejects_summary_record_disagreement`（红→绿成立：初版负例误选本就 level-0-only 的 node 1 未触发，改对 node 0 撒谎后命中）。**第二轮（换攻击面：流式/decode verdict 差分 ×105 组缺陷、I/O 与文件系统边角实测、伪造头 OOM 探针、整数溢出路径、护栏与依赖冻结复跑）**：14 单缺陷 + 91 双缺陷组合 encode/decode 双路 verdict **105/105 一致全拒零发散**；I/O 边角（目录目标/缺父目录/只读文件覆盖/0644 权限与 pg-storage `write_atomic` 同口径/真实小卷 ENOSPC/`/dev/null`）全部响亮报错无 panic 无残留；`node_count=u32::MAX` 伪造头 25µs 内被除法上界拒绝（无乘法溢出路径、无 OOM）；仅余文档级——**P3** 归档计数滞后（97→98、842→843，即本条所在节）、**nano×3**（`saturating_sub` 注释机制描述被新一致性检查抢先、u32 守卫 "before→at" 措辞、并发读首次 save 见 ENOENT 补注）全部修复清零
6. **验证期抓获并修复一枚 Phase 1 存量 flake（与 Stage C 无关，如实登记）**：workspace 复跑中 `pg-engine --test m2b_index_txn` 的 `commit_failure_falls_back_to_abort_and_reclaims_xid` panic（"commit_txn failure hook already armed"）——F7 修复（Stage F）引入的进程级 `ARMED` 声明与同二进制内另一枚武装测试（`auto_commit_commit_failure_reclaims_xid`）在默认并行调度下竞态，latent 自 Stage F；修复：文件级 `Mutex` + RAII guard（`CommitFailHookGuard`，锁内武装、Drop 卸防、毒锁 `into_inner` 恢复）序列化两枚测试，15 连跑全绿；钩子的全局声明语义保留（仍防跨测试误武装）；**该修复与 Stage C 无关，commit 时拆独立提交**
7. **第三轮审查（用户外审）+ 修复清零**——两条 P1 均为**安全/健壮性级**，前两轮未覆盖这两个攻击面，如实记录：**P1-1** save 可预测临时名 + `File::create` 跟随预置符号链接 → 共享可写目录下任意文件覆写（外审探针实测 victim 被改）；修复：`OpenOptions create_new`(O_EXCL 绝不跟随/截断)+ 撞名重试上限 1024 + 只清理自建文件，cfg(unix) symlink 实测两枚（植入 513 个 symlink 全部存活、victim 逐字节不变；全区间植入 → 响亮 `InvalidOperation`)。**P1-2** L2 快照（合法含零向量）以 Cosine load → search 路径 `expect(ZeroVector)` panic——"arena 向量均过 metric 入口校验"不变式在 `from_parts` 重建路径缺失；修复：load 校验第 6 条（Cosine 逐节点自距离漏斗，响亮 `InvalidArgument`),metric 契约细化为"错配静默改变语义但**不可能 panic**"。**P2×4**:load 校验顺序重构为六段式（预读 29B 定长前缀 → header decode → **ef_search_default 提前校验** → node_count×最小记录长除法交叉检查 → 全量读 + CRC + 完整清单 → cosine 适配）——不可信大文件在 ef/长度检查处快速失败，不读 body；校验清单新增第 12 条 `level_count ≤ 64`（几何分布硬上界 53 @ M=2,64 双倍余量；掐灭"255 空层 × 24B Vec 头"的绝对值放大，病态形态 ~12× 比值系 SoA 逐层 Vec 固有，结构性修复 = 扁平 CSR，残留登记）;rename 覆盖语义平台口径入 rustdoc（POSIX 原子替换；Windows 目标已存在则 `Io` 失败——失败安全方向；M4 平台 = CI matrix)。**P3 批**：往返矩阵补自定义 params cell（防序列化硬编码）、**v1 golden bytes 钉**（174B 固定 fixture 逐字节常量，红 = 格式漂移必须升 FORMAT_VERSION)、`assert_identical` 位级化（`to_bits`,+0.0/−0.0 可分）、覆盖已存目标/失败无残留/8 线程并发 save+load 三枚测试。**文档同步修正**（本节前两条表述随第三轮证伪更新）："load 峰值 ≈2× 文件"改两段式（现实形态 ≈2× / 病态合法形态 ~12×,cap 后绝对值 ~1.5KB/node);"对抗审查两轮 P1/P2 零"改三轮实录
8. **第四轮审查（用户外审）+ 修复清零**：**P2-1** load 对剩余文件无上限 `read_to_end`（64MiB 尾随垃圾探针 RSS 峰值 ~68MB，稀疏超大文件可 OOM）——修复：**格式导出体积上限** `encoding::max_body_size`（按已验证 header 的 m/m_max0/dim/node_count + 第 11 条度数 cap + 第 12 条层级 cap 计算合法最大体积；超界即尾随垃圾，**不读 body 就拒**；合法性论证：encode 产出精确体积、decode 本就拒尾随字节，[min, max] 区间不缩小合法接受集，只把"读完再拒"提前为"不读就拒"）；实测：合法文件 + 64MiB 尾随 → 毫秒级 `Corrupted`，合法用例（含 golden、64 层 cap、27 cell 矩阵）无一误伤。**P2-2** level cap 校验过晚（decode_node_record 先按 ≤255 层分配嵌套 Vec，解完才查 64）——修复：cap 前移到解析点（读出 level_count 字节立即拒，零分配），与 `validate_record_basics` 的第 12 条构成"两道防线、一条规则、一个常量"。**P3** prefix `read_exact` 错误分类：`UnexpectedEof` 保持 `Corrupted`（截断），其他 kind（EISDIR/权限）归 `Io`（对齐 error.rs 声明；load(目录) 实测 `Io`）。**测试活性**：并发 reader 循环至至少一次 Ok（上限 10_000 次防死循环），消除"全程 ENOENT 空转通过"窗口。**文档措辞**：load 的 "single pass" 改"常数个串行线性遍（O(n) 总量）"（预读/decode/cosine 校验/拆分四遍）；本节前两条交付项的过时实现细节（`fs::read`/行数/测试数）随第四轮全部刷新
9. **第五轮审查（用户外审）+ 修复清零**：**P1** 非普通文件长度下溢 panic——FIFO/设备 metadata 长度为 0 但可读出前缀，原 `file_len - 29` 在 debug 下 `attempt to subtract with overflow`（违反"损坏输入不 panic"契约）；修复：open 后 `is_file` 闸门（响亮 `InvalidArgument`）+ `saturating_sub` 纵深，cfg(unix) mkfifo 探针实测 Err 不 panic（/dev/null 与目录随之归 `InvalidArgument`，ENOENT 仍 `Io`——分类变迁留痕测试注释）。**P2** 体积上限仍可由"声明大、实际真大"的不可信 header 放大（node_count=100k + 128MiB 稀疏文件探针 RSS ~135MB；极端字段组合上限 ~PB 级）——修复：`load_with_budget(path, metric, ef, max_bytes)` 调用方硬预算（读 body 前拒 + `take()` 封顶读），`load` 降为不设预算的薄封装（可信基准便利，威胁模型写明非可信来源必须用预算版）；探针复现用例（1MiB 预算拒 128MiB 稀疏文件）。**P3** 公共 codec 写读不对称：`encode_node_record` 原接受 65 层而 decoder 拒——补 `MAX_LEVEL_COUNT` 检查（"two guardrails, one rule, one constant"），负例单测钉边界（64 过 / 65 拒）。**测试**：并发读写改造为**保证重叠**（writer 不收工直到 reader 至少成功一次 Ok 且逐次全等，`total_saves ≥ 2` 断言重叠窗口内必有多次写）。**文档勘误**：golden 钉 174B（本节前记录误写 336B，外审核对抓获）、save "单遍" 改两遍线性、graph.rs 行数同步
10. **第六轮审查（用户外审）+ 修复清零**：**P1** 长度竞态二次下溢——读封顶路径仍有裸 `read_cap_total - 29`（陈旧 metadata / `max_bytes < 29` 触发）；修复：预算下限前置（< 29B 在 open 前拒）+ 全部长度运算抽纯函数（`body_len`/`read_cap`）全 saturating——单测先红后绿，还真抓到我方遗漏的一处 `29 + max_body` 在 u64::MAX 下的裸 `+` 溢出。**P2** 字节预算 ≠ 内存预算（合法 6.75MiB/64 层快照 RSS 90.1MiB，字节预算封不住 SoA 物化放大）——修复：`LoadBudget { max_file_bytes, max_memory_bytes }` 双闸门 + `encoding::max_memory_estimate`（cap 导出保守上界，物化前拒绝）；**口径决策（主编排接受，如实记录）**：估计按 64 层计费，1M gist 估 ~19.2GB ≈ 现实峰值 2.4×——预算闸门宁严勿宽，虚高项（逐层 Vec 头与邻接 id 按 cap 双计）注释写明，Stage D 若设内存预算按保守上界或 unlimited。**P3** codec 第三轮不对称：`encode_node_record` 接受 NaN 而 decoder 拒——补逐分量有限性检查（独立使用对称防线），NaN/±inf 负例钉死。**并发测试**：`total_saves ≥ 2` 不证明时间重叠——改 `saves_in_flight` 仪表 + "Ok 返回点仪表 > 0" 才计重叠，writer 收工以重叠发生为条件。长度算术纯函数化 + 边界单测（0/28/29/30/u64::MAX 组合全不 panic）
11. **第七轮审查（用户外审）+ 修复清零**——四条均为**口径/证明强度/登记类**问题，方向安全、无行为缺陷：**(a) 并发重叠证明弱于文档措辞**——`saves_in_flight` 采样点在 `assert_identical` 之后，断言期间才启动的 save 也会被计入重叠，与"Ok 返回点仪表 > 0"的声明不符；修复：采样严格前移到 load 返回 Ok 的瞬间（断言之前），测试注释同步。（b) **check 5 max 侧口径差 25B**——`max_body_size` 返回 header+records（`unwrap_crc32` 意义的 body），而 `body_bytes` 是 file_len − 29 的 records-only，比较跨口径使预读闸门松 25B（安全方向：多读 ≤25B 后被 CRC 拒，合法接受集不缩；但"精确格式上限"的声明不成立）；修复：encoding 新增 `max_records_size`（header-exclusive 对应物，pub + 单测钉 `max_body_size − 25` 与空图归零语义），check 5 max 与 `read_cap` 同用 records-only 口径（`read_cap` 本就自带 +29 前缀，此前等于 header 被双计）；空图 + 1 字节尾随的精确边界测试钉死（修复前 ChecksumMismatch、修复后预读 `Corrupted`，红→绿成立）。（c) **NeighborSelection 不进快照且残留未登记**——`from_parts` 硬编码 Heuristic（§3 格式无该字段）；今日无行为影响（只读图不走 selection），但开放续插后 Simple 建的图会静默按 Heuristic 续插——与 metric 残留同类；修复：残留清单"续插语义开放问题"条目扩为 seed/read_only/selection 三处改点 + from_parts rustdoc 留痕。（d) **save/load 目录分类不对称未写明**——load(目录) → `InvalidArgument`（is_file 闸门），save(目录) → `Io`（rename EISDIR）；均响亮，但 rustdoc 未解释；修复：save rustdoc 补分类说明（不对称是刻意的——原子替换协议不预检目标，预检即 TOCTOU 谎言），既有 `save_failure_leaves_no_temp_residue` 测试补"目录目标原样未动"断言。crate 121 → **123**（lib +1 单测、snapshot_roundtrip +1 边界测试），workspace 866 → **868**

### 与 pgvector·hnswlib 的 trade-off

| 维度 | pgvector / hnswlib | 本实现 | 取舍 |
|---|---|---|---|
| 快照格式 | hnswlib 内存布局转储（无版本化、无校验和，随版本漂移） | §3 自定义定宽格式 + CRC32 前缀 + 12 项 load 校验清单（第 12 条 level_count ≤ 64 为第三轮新增） | §7 既定：格式自研可控、坏文件响亮报错；对标走同数据集各自建图比 recall，不互换二进制 |
| 写盘方式 | hnswlib 一次性转储 | 流式编码（BodyEncoder）+ 临时文件原子 rename | 峰值内存 O(graph) 而非 O(3×文件)；不 fsync——持久化语义归 M5，快照只是基准/调试通道 |
| load 后续插 | hnswlib 允许（PRNG 状态丢失，图与未中断路径不同） | 保守拒绝（`InvalidOperation`） | coding plan 钉死：不在现场发明续插语义；开放需回推选型升版定语义（新 seed 续插 vs 显式拒绝） |
| load 内存峰值 | hnswlib 一次性读入 | NodeRecord 物化 + arenas：现实形态 ≈ 2× 文件；病态合法形态（dim 极小 + 大量空层）~12×（SoA 逐层 Vec 头固有，cap 64 后绝对值 ~1.5KB/node） | 廉价一半已做（drop 文件字节）；流式 decode + 扁平 CSR 归 Stage D 评估（见残留） |

### 已知残留与后续归队

- **load 内存峰值：现实形态 ≈ 2× 文件，病态合法形态 ~12×**（review P2-1 剩余半边 + 第三轮 P2-2 口径修正）：`decode_snapshot_body` 物化全部 NodeRecord 再拆 SoA；1M gist 快照（~4GB）属现实形态，峰值 ~8GB 量级；病态形态（dim=1 + 多空层）的放大来自 `Vec<Vec<Vec<NodeId>>>` 逐层 Vec 头（24B/层 vs 盘上 2B/层），校验第 12 条（level_count ≤ 64）已把绝对值封在 ~1.5KB/node，比值不变——**结构性修复 = 扁平 CSR 邻接 + 流式 decode，归 Stage D 跑批前评估**，连同 §11 R3 ~4GB 内存门槛与跑批机器规格一并定夺
- **load 威胁模型声明**（第三轮 P2-1 登记）：CRC 防 bit-rot 不防恶意篡改，load 假设非对抗来源；对抗加固（大小预算 / 流式校验）归后续需要时再立
- **pg-storage `io.rs::write_atomic` 同款 `File::create` 可预测临时名模式**（第三轮 P1-1 的外溢登记）：crash 路径语义（崩溃残留 tmp 的存在性假设）需单独评估，未随 Stage C 修改；归 Phase 7a 加固专项评估
- **续插语义开放问题**（tech-selection v1.6 待决）：load 后图只读；若未来开放，改点为 `from_parts` 的 seed=0、`read_only`、`selection` 三处（2026-09-02 第七轮补登记：**NeighborSelection 不进 §3 快照格式，`from_parts` 硬编码 Heuristic**——今日无行为影响（只读图不走 selection），但开放续插后 Simple 建的图会静默按 Heuristic 续插，与 metric 不进快照的残留同类，续插语义定夺时必须一并裁决：格式升版携带 selection vs 显式拒绝）
- **1M load < 5 分钟（§12 口径，含校验）未实测**：归 Stage D 跑批；代码路径无已知超线性项（save 两遍线性——levels 摘要 + 流式编码，O(n)；load 为常数个串行线性遍——预读/decode/cosine 校验/拆分，总量 O(n)）
- **`.tmp-*` 崩溃残留**：进程在 create 与 rename 间崩溃留下临时文件，下次运行不自动清理（无害，rustdoc 已写明清理模式）
- **跨进程并发 save 同目标不保证**（进程内已安全）：调用方串行化，rustdoc 已写明
- **metric 不进快照 = 静默错配不可检出**（§3 冻结的固有代价，rustdoc 与交付项 1 已声明，此处补登记）：load 的 `metric` 入参与建图不一致时，快照没有任何 bit 可检出——距离语义静默改变，recall 数字静默作废。**Stage D 的 recall harness / benchmark 加载器必须在调用点钉死 metric**（每个数据集固定映射：sift/gist → L2)，与"先验连通性、后验 recall"同级的诊断纪律；M5 若把 metric 落入 catalog/reloptions，此残留自然消解（格式不动，metric 是运行时属性）

## Stage 0（M5）:WAL 基建三件套 + 页初始化链 + 依赖边 + CI 核对

**状态**:✅ 完成（2026-09-11 落码，多轮审查闭环（逐轮回流段见下）;pg-storage 全部套件绿（lib **205** + 各集成套件）,pg-am-hnsw **144** 全绿（92 lib + 3 bruteforce + 5 properties + 1 page_init + 3 recall_siftsmall + 40 snapshot_roundtrip),workspace 全量绿；clippy/fmt/doc 三档绿；未 commit——等用户确认，message 前缀 `PHASE2-M5-Stage0`)
**工期**:预估 2–3 天
**验收**:`cargo test -p pg-storage --test wal_record_type_discriminant` 3/3 绿（ALL_TYPES 25→32，三层测试自动生效；104 等未分配值拒绝不受影响）;`cargo test -p pg-storage` 全绿；`cargo run -p pg-storage --bin pg-waldump -- --help` 打印 usage 并 exit 0(2026-09-11 审查 P3-1 修复后实测;unknown option exit 1);`cargo test -p pg-storage --test waldump` 3/3 绿（2026-09-12 二轮 P3-2:HNSW 七解码臂进 `dump_covers_every_record_family` 执行验证，逐字段断言）;`cargo test --workspace` 全绿；`cargo clippy --workspace --all-targets -- -D warnings` / `cargo fmt --all -- --check` 绿

**审查回流（2026-09-12，二轮 verdict FAIL → 全量修复）**:P1 回收页整页清零（init_* 起手 `page.fill(0)`——FPI 是整页后像，旧租户字节不进 WAL/磁盘）;P2-1 七种 payload 共享**有界、完整消费**解码 API(`decode_hnsw_payload`，伪造长度前缀无巨量分配、尾随字节响亮拒绝，waldump 七臂全部改走）;P2-2 pd_lsn 契约断言（log_page_init 返回 lsn == 页 pd_lsn，恢复后与 FPI 一致）;P2-3 NodeId 合法性（u32::MAX 仅空图 MetaUpdate(entry_point=INVALID, max_level=0）合法，node/owner/neighbor/tombstone/dirappend/publishlive 全拒）;P3-1 coding-plan 基线 v1.12→v1.13;P3-2 waldump 执行验证补齐（原"解码臂随 crate 编译"口径升级为执行覆盖）

**审查回流（2026-09-14，三轮 verdict FAIL → 全量修复）**:P2 有界解码机制重写——二轮版依赖 bincode serde"拒绝伪造长度即零分配"，实证不实（serde cautious size_hint 在输入耗尽前仍预分配至 1 MiB；旧测试只钉了"报错"没钉"零分配");改为**预解码闸门** `bounded_seq_gate`：先解标量前缀（定游标）→ 手读尾随 Vec 的 varint 长度 → `claimed > 剩余字节 / 元素最小编码宽` 在分配前拒绝（f32 定宽 4B、varint 整数最小 1B——首版取 u32=4B 误杀小值邻居的合法 payload，往返测试当场抓出）；顺带立解码侧契约校验（vector.len()==dim、neighbors.len()==count，构造器纪律的不可信输入镜像）。P3×3:coding-plan 两处旧口径（"已定稿 12 版"→13、waldump 验收注释"解码延至 Stage C"→执行验证已承接）;waldump.rs 补 MetaUpdate/Tombstone/DirLink/PublishLive 四臂的逐字段断言（归档"七臂逐字段"自此属实）;tech-selection 头部状态矛盾消除（"草案/待复核"→已经用户终审，与 coding-plan 前置口径对齐）

**审查回流（2026-09-14，四轮 verdict FAIL（无 P1)→ 全量修复）**:P2-1 门禁自身工程化——三轮版手维护 wire layout（两个 Prefix 结构体）与 varint 规则（手写 reader)，与真实解码存在漂移面；改为**单一共享前缀结构体** `HnswSeqPrefix`（两 payload 标量布局相同，bincode 位置编码故一构两用；漂移由往返测试钉死——加字段不同步即红）+ **线长经共享 `bincode_config()` 解码为 u64**（手写 varint reader 删除，config 变更时门禁与真实解码同进退）。P2-2 SetNeighbors 伪造长度断言升级为必在闸门（消息含 "claims"，与 NodeInit 同级）。P3-1 语义不符 payload 预分配拒绝——门禁新增 wire 长度 == 声明 dim/count 的分配前比较（合法大小但语义造假不再先分配后拒绝），补字节翻转测试（篡改 dim/count 字节，断言在闸门失败）。P3×3:coding-plan Stage 0 CI 行"waldump 仅随 crate 编译"→ 执行验证承接口径；tech-selection 头部轮次表述统一（四轮闭环定稿）+ §13 去"草案";stage_spec 数字校准（lib 203→204、payload 测试 2→3 枚、pg-am-hnsw 总 144 分解）+ tarpaulin 口径读准（只插桩 pg-am-hnsw,Stage 0 的 pg-storage 侧代码无覆盖率数字背书，由既有 test matrix 承接）

**审查回流（2026-09-14，五轮 verdict P3×3 → 全量修复）**:① coding-plan CI 清单 #3"waldump 编译 + 解码臂"→ 补执行验证表述（tests/waldump.rs 七分支逐字段断言）;② page_init.rs 测试注释机制纠错——2026-09-11 nano-3 注释虚构了"tenant A 的 pre-image FPI 把页清零"机制（该 FPI 不存在，junk 无 WAL)；缺 init FPI 时恢复的真实终态是**盘上 junk**(page_type 读 0xABAB)，承重断言是 page_type == PAGE_TYPE_DIR 的相等断言（junk 或零页皆红）,!= 0 检查只记述零页残态一种形状；③ pd_flags 偏移硬编码消除——pg-storage page.rs 新增 `page_pd_flags`/`set_page_pd_flags` 访问器（与 page_pd_lsn 同纪律，布局唯一属主）,pg-am-hnsw page.rs 的写/读全部改走访问器，不再出现 12..14 字面量

**审查回流（2026-09-14，六轮 verdict 1 P2 + 3 P3 → 全量修复）**:P2 门禁漂移面根除——四轮的 `HnswSeqPrefix` 仍是独立维护的 wire 前缀，"漂移不可静默"宣称不成立（误读长度恰好与 tail 相等时可静默通过）；结构性解法：payload struct 改为**自身携带标量头**（新增 pub `HnswSeqHead`,NodeInit/SetNeighbors 记录 = head + 序列，wire 布局逐字节不变——bincode 位置编码），门禁解码的正是记录自身包含的类型，加字段则门禁与解码器结构性同进退，非测试钉。构造器/waldump 两臂/往返测试同步（`r.dim`→`r.dim()`、`r.meta_page_id`→`r.head.*`)。P3×3:① pg-am-hnsw page.rs 单测残留的 `page[12..14]` 字面量与"entry area 不属清零契约"注释（与二轮 P1 整页清零契约直接冲突）——断言改走访问器，注释对齐整页契约；② tech-selection 头部"四轮"与已登记五轮不一致——头部状态行改**非计数口径**("多轮审查闭环，逐轮回流见 stage_spec 归档"，消除每轮必改的 churn);stage_spec :1148 状态行同步

**审查回流（2026-09-14，七轮 verdict 1 P2 + 3 P3 → 全量修复）**:P2 DPT 分析臂去布局重复——NodeInit/SetNeighbors 的 touched-page 解码原手解两个 PageId（跳过 meta 取次字段，重复假定 HnswSeqHead 布局，字段调整即追踪错页）;改 `decode_prefix::<HnswSeqHead>` 解记录自有头类型取 `head.page_id`，与六轮同一纪律（布局单源）。P3×3:① 补 **golden bytes 钉**(`hnsw_payload_golden_bytes`)——嵌套 head 记录与旧扁平布局逐字节相等的格式冻结（head varint 字节 + vec 长度 + f32 LE 逐字节断言）,lib 204→205;② coding-plan 两处"十轮"→ 十一轮（:27 硬约束速查、:88 工程规则，与选型 v1.13 一致）;③ tech-selection v1.13 修订记录 nano③ 保留已被五轮证伪的"tenant pre-image FPI 清零"机制解释——更正为真实机制（缺 init FPI 恢复盘上 junk）并交叉引用五轮回流段

**审查回流（2026-09-14，八轮 verdict P3×3 → 全量修复）**:① 数字再校准——stage_spec 状态行 lib 204→**205**（七轮 golden 钉入库）、payload 编解码测试 3→**4 枚**（补登 `hnsw_payload_golden_bytes`);② DPT 穷举测试行号引用 :796→**:854**（代码位移）四处：coding-plan :112/:287、tech-selection :737、stage_spec 交付内容 ①（历史修订记录行保留当轮行号不改）;③ record.rs 两处手写 INVALID 检查（DirAppend.target_page、DirLink.next_page）改复用 `reject_invalid_page_id` 单一实现（错误消息口径随之统一为 "{record} {field} must be a real page")

### 交付内容

1. **判别值注册三件套（选型 §10.1 WAL 接入清单）**:① `wal/record.rs`:`WalRecordType` 新增 7 变体（121–127,HnswNodeInit/SetNeighbors/MetaUpdate/NodeTombstone/DirAppend/DirLink/PublishLive),`from_u8` 同步；7 个 payload struct(bincode standard）与 7 个构造器（对齐 `btree_insert` 先例，构造器做入参响亮校验：dim>0/vector 长度与 dim 一致/分量有限/level ≤ 63、count==len/严格升序/无自环（经 owner node_id 判定，v1.12 的校验载体自此真实存在）、max_level ≤ 63、非法目标页拒绝）;LogicalHnsw=100 保持无生产者/handler（选型 §4.1 既定）。② `analysis.rs`:`for_each_touched_page` 注册 7 类型（touched 口径：NodeInit/SetNeighbors → payload 的节点 page(meta_page_id 只读不算 touched);MetaUpdate → meta_page_id;Tombstone/PublishLive → 节点 page;DirAppend → 目录尾页；DirLink → 旧尾页）,PAGE_MODIFYING 穷举分类同步（:854 穷举测试自动把守）；行为测试用例 7 条（对齐既有 cases 模式）。③ `bin/pg-waldump.rs`:7 类型解码臂从 reserved-hex 移出，逐字段打印
2. **payload 编解码测试**(`record.rs` 单测 4 枚）:`hnsw_payloads_roundtrip_field_by_field`(7 种 payload encode→bincode decode 逐字段断言；自包含规则钉死：NodeInit/SetNeighbors/MetaUpdate 必带 meta_page_id,SetNeighbors 必带 owner node_id,v1.12;Tombstone 只测格式，语义 M6)+ `hnsw_payload_golden_bytes`（嵌套 head 与扁平布局逐字节相等的 golden 钉，2026-09-14 七轮 P3-1)+ `hnsw_constructors_reject_bad_arguments`（非法入参逐条响亮拒绝：页字段 PageId::INVALID、NodeId::INVALID(node/owner/邻居，仅空图 MetaUpdate 例外）、level > 63、升序/重复/自环）+ `hnsw_bounded_decoders_reject_forged_lengths_and_trailing_bytes`（有界解码闸门：伪造长度必在预分配闸门失败、wire 长度与声明 dim/count 不符预分配拒绝、尾随字节拒绝——2026-09-14 四轮机制）
3. **页初始化链（选型 §8.1 步骤 1 / §10.3,v1.9 P1)**:`pg-am-hnsw/src/page.rs`——三类页类型常量（NODE=1/DIR=2/META=3，挂 `pd_flags`,pg-storage 文档的 AM-specific 字段；0 = 未初始化非法页）、`init_node_page`/`init_meta_page`/`init_dir_page`(32B PageHeader 起手；目录页另写 §7.1 自描述头：version=1/flags/reserved/ordinal/count=0/next=INVALID,24B 格式常量）、`log_page_init`(post-image FPI + stamp pd_lsn——**post-image 内容 = 初始化后的合法 HNSW 页头，不是零页**;A1 契约 buffer_pool.rs:424-442，回收页与新分配页同链无例外）。**回收页断电恢复测试**(`tests/page_init.rs`):freelist 分配→写 junk→flush→释放→再分配（断言同 id 回收）→ init + log_page_init → `mem::forget` 模拟 kill -9 → `open_with_redo_handlers` 恢复 → 页头为 HNSW 目录页初始化态、零 junk 残留（红→绿语义：去掉 log_page_init 即红）
4. **依赖边两条（选型 §2,coding-plan Stage 0 交付物行）**:pg-am-hnsw → pg-storage(Cargo.toml,M4 预留注释的消费点；page.rs/redo.rs 首用）;pg-engine → pg-am-hnsw + 空骨架 `hnsw_redo_handlers()`(redo.rs，返回空 Vec,Stage C 填本体）注册进 `Engine::open` 的 extend 链（engine.rs:692-693——接线从第一天可编译，注册动作只发生一次）
5. **错误通道**:`HnswError` 新增 `Storage(String)` 变体（M5 依赖边的 pg-storage 失败映射基线；Stage C 写路径可按需细化分类）
6. **CI 核对结论（零新增 job 预期，核对而非假设）**:pg-am-hnsw 已在 ci.yml clippy/test/doc 三 matrix(M4 注册）;pg-storage 新增测试（判别值钉表、analysis 行为用例）随既有 pg-storage test matrix 覆盖，无 per-test 注册点；pg-waldump 是 pg-storage 的 bin target，随 crate 构建编译，**HNSW 七解码臂的执行验证由 `tests/waldump.rs` 承接**(2026-09-12 二轮 P3-2——初稿此处仅"编译验证"即宣布无缺口，口径过强，已补执行覆盖）;coverage(tarpaulin)job 只对 pg-am-hnsw 插桩（`cargo tarpaulin -p pg-am-hnsw`,ci.yml:145-165)——**覆盖口径要读准**:Stage 0 的 pg-am-hnsw 侧代码（page.rs/redo.rs）纳入统计，pg-storage 侧 M5 新代码（record.rs/analysis.rs/waldump，本 stage 大头）**不在**该 job 插桩范围内，其质量承接 = pg-storage 既有 test matrix 的测试覆盖，无覆盖率数字背书。**预期零新增 job 成立**，无"绿但没跑"缺口

### 与 pgvector·hnswlib 的 trade-off

| 维度 | pgvector / hnswlib | 本实现 | 取舍 |
|---|---|---|---|
| 索引 WAL 形态 | pgvector 复用 PG 的生理 WAL（页级） | 生理记录 on 节点页（选型 §3，与全部现存 AM 同构） | 恢复走页不重跑算法，30s 上限路径清晰；pgvector 的 ivfflat/hnsw 各有页协议，我们统一一种 |
| 页初始化 | PG 的 generic page init（无跨租户残留问题） | 显式 post-image FPI 初始化链（A1 契约） | freelist 复用页的旧租户映像是自建 freelist 的固有风险，初始化链是唯一防线，测试钉死 |

### 已知残留与后续归队

- **redo handler 本体 ×7**:Stage C 交付；Stage 0 注册空骨架，M5 数据不存在前重放遇 HNSW 记录硬失败（未知 handler,recovery.rs:303 既定行为）——响亮而非静默
- **`HnswError::Storage` 为格式化消息基线**:Stage C 若需判别性分类（调用方分支处理）再细化
- **meta 页字段布局**:Stage B 交付物；Stage 0 只定类型标签与初始化
- **payload 预算核算**(§4.3,dim ≤ 1791 时最大单记录 < 8KB）未经真实大记录压测：归 Stage C 写入路径落地时的实测

## Stage A(M5)：访问器收口 + 物理应用原语 ×7 + 校验 funnel

**状态**:✅ 完成（2026-09-14 落码（commit `c3f0ab1`)+ 四轮审查闭合（2026-09-15 第四轮，含格式修订：PublishLive/Tombstone payload 补 dim)+ 五轮审查闭合（2026-09-15 第五轮，含格式修订：124/127 payload 补 meta_page_id + flags 版本半字节）+ 六轮审查闭合（2026-09-15 第六轮：dim == meta.dim 上移 redo 前置门——四/五轮的审计降级口径作废）+ 七轮审查闭合（2026-09-15 第七轮：P3 文档漂移×5，纯文档轮代码零改动）;pg-am-hnsw lib **117 绿**(M4 的 92 + 本阶段 25 新增）;pg-storage lib **207 绿**无回归、waldump 3/3、判别值 3/3;clippy -D warnings / fmt / doc 三档绿；四~七轮修复未 commit——等用户确认，message 前缀 `PHASE2-M5-StageA`)
**工期**:预估 3–4 天
**验收**:`cargo test -p pg-am-hnsw` **169 绿 / 0 失败**;`cargo test -p pg-am-hnsw --release --lib` 117 绿；`cargo clippy -p pg-am-hnsw --all-targets -- -D warnings` 绿；`RUSTDOCFLAGS="-D warnings" cargo doc -p pg-am-hnsw --no-deps` 绿；`cargo test -p pg-storage --lib` 207 绿 + `--test waldump` 3 绿（依赖面无回归；四轮起 PublishLive/Tombstone payload 携带 dim、五轮起携带 meta_page_id 且 flags 版本化 v1——waldump 两臂同步打印并传 flags 解码）

**审查回流（2026-09-14,verdict PASS 附条件 → 条件项全部闭合）**:P2-1 append_node 缺 vector 长度守卫（dim+1 静默写坏 state/level-0 区、更大长度 panic、dim−1 静默补零）→ 入口 `vector.len() != dim → Corrupted`（结构守卫，与 set_neighbors 容量守卫同级）;P2-2 条目切片边界守卫补全（set_neighbors/entry_neighbors region 切片、state 字节索引五个消费点经 `state_byte`/`state_byte_mut` 助手、entry_vector、append_node 的 pd_lower 下溢，全部一行级 Corrupted;in-bounds 错误 dim 结构性不可检——条目不存 dim,§7.2——归 funnel 的 meta.dim 校验，注释立文）;P3-1 新增 redo 形态 `apply_node_at(slot, …)`（空闲创建/INITIALIZING 覆写幂等字节全等；LIVE 覆写与 gap slot 响亮拒绝）,append 形态留正常路径；P3-2 meta page 形态收窄（32B 头 + raw 字段区，LP 永不使用；选型 §6 已回写）;P3-3 slot 态校验归属 Stage C handler 侧（validate.rs 注释立文）;P3-4 DIR_ENTRIES_PER_PAGE 813 → 公式导出；nano×2(LP 引用 :262-269→:298;l_max 补 m≥2 前提）;裁断①选型 §10.2 补原语签名口径（页 buffer + NodeGeometry 值对象——clippy arity 的结构性解法，非 allow);裁断② LP 布局 golden pin 防线（上移 pg-storage 登记 Stage B 候选）。新增测试 +5,lib 102→107

**审查回流（2026-09-14，二轮 verdict PASS 附条件 → 条件项全部闭合）**:P2-1 页内容边界钳制（一轮 P2-2 同类漏网——pd_lower/pd_upper/LP off+len 来自无 checksum 的页内容，bit-rot 页可致 redo 路径 slice panic，探针实证）:read_lp 入口钳制（pd_lower ∈ [32, PAGE_SIZE] 且 LP 对齐）+ off/len 返回前钳制，append_node/apply_node_at 增 pd_upper ≤ PAGE_SIZE 守卫——页内容来源的三处边界自此全部响亮；P3-1 tech-selection §10.2 原语 bullet 列表按落地签名重写（v1.7 遗物与口径段双重矛盾，handler 作者照写会全错）;P3-2 裁断 set_neighbors/entry_neighbors 统一 `NodeGeometry` 签名（API 单约定，arity 反降）;P3-3 LP golden pin encode 断言改字面量 0x00C0_9F40（公式化期望与实现同式自指，M4 "oracle 局限"同型）;nano l_max 补 m=2 → 53 边界钉。攻击未遂登记：entry_size 碰撞自洽（write_entry 按记录几何整写 + funnel dim 校验上游拦截）、INITIALIZING 覆写清 tombstone 合法（tombstone 只落 LIVE 条目）、dir_append 腐坏 count ≥813 响亮 InvalidOperation

**审查回流（2026-09-14，三轮 verdict 用户终审 P3 → 修复）**:源码行号漂移一批（docs 五处 + pg-am-hnsw 两处注释，逐项核实；analysis.rs:854 穷举测试与 engine.rs:646 RedoContext 构造核实仍准确不改；修订记录表历史行号保留当轮值）

**审查回流（2026-09-15，四轮 verdict 用户终审 2 P1 + 2 P2 + 4 P3 → 逐条实证后全量修复）**:P1-1 append_node 选槽与应用耦合（先改页后得 slot，违反 WAL-first"选槽 → WAL append → 应用")→ 新增非修改式 `select_slot(node_page, len)`,append_node 改为 select_slot + apply_node_at 组合；P1-2 **格式修订**——PublishLive/Tombstone payload 仅 page/slot/node，无状态 redo 下 4·dim 状态字节物理不可寻 → 两 payload 补 `dim: u16`（构造器 dim=0 响亮、golden 钉补 124/127 位置钉、waldump 两臂打印、analysis.rs 零影响——dim 追加末尾首字段不动）,dim ↔ meta.dim 一致性同型降级 §11.3 审计（邻接良构断言 a–e→a–f，可求值性约束四项→五项）;P2-1 read_lp 仅整页钳制 → 补元组区 [pd_upper, pd_special) 校验（伪造 LP 指向 LP 数组/空闲区/越 pd_special 皆响亮，publish/tombstone/邻接写靶区限死元组区）;P2-2 append 路径 pd_lower 无 4 字节对齐检查 → 共享 `append_bounds`（撕裂 pd_lower 曾静默圆整槽位计数）;P3-1（前轮已判修复但未落入 c3f0ab1 的遗留）write_entry 的 `top_level & 0x3F` 静默掩码 → 响亮 Corrupted（先于任何字节写入，拒绝时页不染）;P3-2（同遗留）L_max 公式双处手写 → rng.rs 导出单一来源 `l_max(m)`,validate.rs 与 next_level debug_assert 委派；P3-3 dir_append 忽略 node_id 且非幂等（N=3 重放每次追加）→ node_id 键控幂等（hwm==id 追加 / hwm>id 幂等跳过返回条目位置 / hwm<id 间隙响亮 / id 早于页基址响亮；header count > 容量与 ordinal checked_mul 溢出响亮）——coding-plan "每原语 N=3 字节全等"对 dir_append 自此真正成立，非仅 handler pd_lsn;P3-4 读侧 entry_neighbors/entry_vector 每次调用分配 Vec → `neighbor_iter`/`vector_iter` 零分配借用迭代器（ExactSizeIterator）为 Stage C 搜索热路径形态，Vec 版改 .collect() 封装，region/count 校验收拢 checked_region(_mut)/checked_count 单一实现。新增测试 +8(top_level 拒绝/select_slot 纯性+组合等价/对齐拒绝/元组区三向伪造拒绝/dir_append 幂等三态+满页跳过/dir_link N=3/迭代器等价+负例）,lib 107→115，全套件 159→167;golden pin 测试的伪造 LP 顺带补 pd_upper 设置（元组区校验的连带）

### 交付内容

1. **访问器收口（graph.rs，纯重构零行为变更，§10.2 任务 1)**:`insert` 的邻接长度读（:442 区域）与 `search_layer` 的邻接遍历（:578 区域）改走 `neighbors()`；新增私有 `neighbors_mut(node, level)` 作为 adjacency arena 的**唯一写入 funnel**,`insert` 自身列表发布、`push_edge`、`shrink` 三处写入全部收口；收口后全文件直接 arena 索引只剩三个访问器自身（:369/:378/:391)。M4 既有 92 lib + 40 snapshot + 5 properties + 3 bruteforce + 3 recall 全绿为行为钉。**未做** select_neighbors/search_layer 的自由函数泛型化（那是 Stage C 页驻查询行的明确落点，coding-plan 任务分工）
2. **物理应用原语 ×7 + 选槽(`apply.rs`,pub(crate))**:`append_node`（步骤 3：按抽取 level 定长分档预留——level 0 按 m_max0、上层按 m,§7.2 容量公式 `4·dim+1+(2+4·m_max0)+L·(2+4·m)`;state 位布局 top_level:6+state:1(bit6)+tombstone:1(bit7)，写入侧 top_level > 63 响亮 Corrupted；各层 count=0；页内槽位分配（自研最小 line-pointer 读写——**布局从 pg-am-heap/src/line_pointer.rs:16 再导出**,pg-am-hnsw 禁依赖 pg-am-heap（选型 §2)，与 pg-storage 的 MAX_HEAP_CLEANUP_SLOTS 再导出同纪律）；四轮起 = `select_slot` + `apply_node_at` 的组合）、**`select_slot`**（四轮 P1-1：非修改式选槽——WAL-first 次序的载体，正常路径选槽 → 写进 WAL 记录 → append/flush → apply)、`dir_append`（步骤 4:10B 条目（PageId u64+SlotId u16)+ count+1;813 满页响亮 InvalidOperation;**四轮 P3-3 起 node_id 键控幂等**——hwm==id 追加 / hwm>id 幂等跳过 / hwm<id 间隙响亮）、`set_neighbors`（步骤 5/6：**原位**改写，count+内容覆写 + 预留尾部清零（幂等字节级成立的机制）;越预留 = Corrupted 结构守卫）、`apply_meta`（步骤 7:entry_point/max_level 字段覆写；两个字段位置冻结为 META_OFF_ENTRY_POINT=32 / META_OFF_MAX_LEVEL=36,Stage B 在其周围扩展完整 meta 布局）、`publish_live`（步骤 8,bit6 置位）、`dir_link`（步骤 2,next 指针）、`apply_tombstone`(124 承载，bit7 置位，语义 M6)。**原语零校验**(§10.2 v1.9 层次明文），仅保留 buffer-overrun 结构守卫（页满/缺槽/越预留/vector 长度/state 与 region 边界/pd_lower 对齐/LP 元组区界——四轮回流后守卫面补全）;redo 形态 `apply_node_at` 与正常路径 `append_node` 分化（审查 P3-1);读取侧访问器（entry_top_level/entry_is_live/entry_is_tombstoned + **零分配迭代器 `neighbor_iter`/`vector_iter`**——四轮 P3-4,Stage C 搜索热路径形态；entry_neighbors/entry_vector 为其 .collect() 封装）供测试与 Stage C/D 消费。测试 22 枚（正常应用 + 幂等 N=3 页字节全等 + 813 满页边界 + 63 层上限与 64 响亮 + 满容量写满 + 溢出/缺槽负例 + 四轮回流 8 枚：top_level 拒绝/select_slot 纯性/对齐拒绝/元组区伪造拒绝/dir_append 幂等三态+满页跳过/dir_link N=3/迭代器等价 + 五轮回流 1 枚：dir_append_round5_guards——pd_special 坏值/hwm 溢出/幂等后像相符通过+不符拒绝）
3. **校验 funnel(`validate.rs`)**:`MetaView` 内存 meta 结构（dim/m/m_max0/metric;Stage B 的 meta.rs 换页化实现，同型替换）;`validate_node_init`(dim 一致 / L_max=⌊53·ln2/ln m⌋ 边界钉（m=4 → 26，双侧）/ 有限性 / Cosine 零向量（M4 distance.rs:76 同 funnel,ZeroVector 变体原样上抛；L2/IP 零向量合法）)、`validate_set_neighbors`(count==len / 层容量 / level ≤ top_level / 升序 / 无重复 / 无自环（owner,v1.12))、**`validate_state_dim`**（六轮 P1:124/127 的 dim == meta.dim **redo 前置门**——Stage C handler 经 payload meta_page_id 读 meta 核对后才调原语；审计拿不到历史 payload，四/五轮的"降级 §11.3"口径作废）。**可求值性约束注释钉死**(§10.1 v1.10)：依赖链导出 HWM/目录映射的校验不进 redo 路径，归 Stage D 审计——改线 = 协议修订。测试 3 枚（全负例矩阵）
4. **lib.rs 挂出**:apply/validate 以 `#[allow(dead_code)] pub(crate)` 挂出——非测试消费方（redo handler/正常写入路径）归 Stage C，当前唯一调用者是单测（tests/common/mod.rs 同型先例）
5. **签名落地说明（如实登记，非文档改动）**:§10.2 v1.7 签名中的 PageId 参数（meta_page_id/node_page/dir_tail_page）在原语层落实为**页 buffer 参数**——纯应用原语不做 I/O，页定位 → buffer 的解析由调用方（Stage C 的 redo handler pin 页后）完成；append_node 的定长分档需要 dim/m/m_max0 三个几何参数（从 meta 传入），比 v1.7 签名多带但语义同源

### 五轮回流（2026-09-15，用户终审 1 P1 + 3 P2 + 2 P3，全部属实并修复）

1. **P1(124/127 payload 补 meta_page_id)**:§11.3 open-time 审计（dim == meta.dim）必须能从 payload 自定位 meta 页——无此字段则错误 dim 改写错误字节且无法可靠发现。`HnswNodeTombstoneRecord`/`HnswPublishLiveRecord` 末尾补 `meta_page_id: PageId`(record.rs:447-450/:488-491)；构造器首参加参（与 NodeInit 的 meta-first 约定一致）过 `reject_invalid_page_id`;apply.rs 原语签名不变（纯页内手术，不读 meta);§11.3 f 条改写为"payload 自带 meta_page_id，审计可自定位 meta 核对 dim"
2. **P2(flags 版本半字节，照 CheckpointEnd 先例）**：新增 `HNSW_STATE_VERSION_V1 = 1` / `HNSW_STATE_V1_FLAGS`(record.rs:418-436 区域）——覆盖 124/127 两条 state-bit 记录；flags=0 = 预版本化开发格式（Stage 0/早期 Stage A,dim/meta_page_id 入场前），从未随任何 release 落盘，故不做兼容解码、响亮拒绝；其余五类型格式未变，flags=0 即隐式原始版（常量注释立文）。构造器打出 nibble,`decode(payload, flags)` 双分派（v0 拒 / v1 解 / 未知拒）;waldump 两臂传 `record.flags` 并打印 meta_page_id
3. **P2(apply.rs 三条）**:append_bounds 补 `pd_special ∈ [pd_upper, PAGE_SIZE]` 钳制（伪造 special 指幻影空闲区，与 read_lp 元组区钳制同口径）;dir_append 的 HWM 改 `checked_add`（溢出响亮 Corrupted，与 ordinal 的 checked_mul 同风格）;dir_append 幂等分支补**后像比对**——既有 10B 条目与记录 (target_page, target_slot) 不符即响亮 Corrupted（幂等重放必须字节同源，仅位置在位不算数）
4. **测试同步**:record.rs 全部调用点换签名 + 新增 `hnsw_state_records_enforce_the_version_nibble`(v1 解 / v0 拒 / 未知半字节拒 / 其余五类型 flags==0 钉）+ 往返断言 meta_page_id + golden bytes 钉 124/127 五字段位置 + INVALID meta_page_id 负例；apply.rs 新增 `dir_append_round5_guards`(pd_special 坏值拒绝 / ordinal 溢出拒绝 / 后像相符通过 + 不符拒绝）;analysis.rs 与 tests/waldump.rs 调用点同步；pg-am-hnsw lib 115 → 116、pg-storage lib 205 → 206
5. **文档同步**:tech-selection v1.18(§4.2 表 124/127、:189 旧三字段表述、自包含规则段、§10.1 冻结清单、§11.3 f 条）;coding-plan v1.17(Stage A 原语签名表、:239 审计断言 a–e→a–f 遗留修正）

### 六轮回流（2026-09-15，用户终审 1 P1 + 1 P2 + 1 P3，全部属实并修复）

1. **P1(dim == meta.dim 上移 redo 前置门——四/五轮的审计降级口径作废）**：把该一致性核对降级到 §11.3 open 审计在实质上不成立——redo 先于审计运行，payload 里的错误 dim 会在审计介入前就把状态位写进错误偏移（改坏条目），且审计拿不到历史 payload、事后无法归因。五轮的 meta_page_id 恰好使该项 redo 可求值（meta 初始化记录 LSN 序先于一切节点记录、dim 不可变），故口径反转：validate.rs 新增单点 `validate_state_dim`（正常路径与 Stage C handler 共用；handler 经 payload meta_page_id 读 meta、核对通过后才调原语）;§10.1 冻结清单 124/127 项、§11.3 审计枚举（f 条撤销，回 a–e)、可求值性约束降级集合（五项→四项）三处同步；两条 payload 的 rustdoc 改写（"open-time audit item"→"redo pre-apply gate")
2. **P2(DPT 未门控 124/127 版本 flags)**:analysis.rs touched-page 臂原 `decode_prefix::<PageId>` 直接读首字段——对版本化 payload 等于按未知布局静默读 PageId（今天 v0/v1 首字段恰好都是 page_id，未来版本即静默错页）;124/127 两臂拆分并改走记录自身的版本化 decode（flags=0 预版本化格式与未知半字节均响亮拒绝），新增 `dpt_state_records_reject_unversioned_or_unknown_flags` 负例测试
3. **P3（文档漂移一批）**:tech-selection §4.2 表 124/127 payload 顺序误按构造器参数序（meta_page_id 在前）→ 改实际 wire 序（page, slot, node_id, dim, meta_page_id——两轮追加均在末尾）;"HNSW 全部新记录从 v0 起步"→ 补 124/127 已 v1 化；"三项降级项"→ 四项；coding-plan 文首基线 v1.13→v1.19、Stage A 原语行 wire 序与前置门口径、Stage C 清单与可求值性五项→四项、Stage D 审计枚举与速查 a–f→a–e
4. **测试与计数**：新增 2 枚（validate.rs `state_dim_gate_accepts_and_rejects`、analysis.rs 版本门负例）;pg-am-hnsw lib 116→117（全套件 167→169)、pg-storage lib 206→207

### 七轮回流（2026-09-15，用户终审 P3×5 文档漂移，纯文档轮代码零改动）

1. tech-selection 文首状态行仍写 v1.13 → v1.20（六轮闭合口径 + 非计数表述）
2. tech-selection §4.2 LIVE 承载段仍称 meta_page_id "供审计自定位" → v1.19 redo 前置门口径（应用前核对 dim == meta.dim，非审计项）
3. coding-plan Stage A 原语签名行仍是 v1.7 版（append_node 带 meta_page_id/slot 参、set_neighbors 带 node_id/count、缺 select_slot/apply_node_at)→ 按落地签名重写：geo: NodeGeometry 值对象、dir_append 返回条目位置 + 幂等三态、无自环校验归 funnel
4. coding-plan "每原语 N=3 页字节全等"对分配型 append_node 不适用（每次调用占新槽）→ 注明 N=3 适用 redo 形态与后像型原语；append_node 的重放幂等由 apply_node_at（同 slot INITIALIZING 覆写字节全等）+ handler pd_lsn 守卫承担
5. 交付内容 2 的 apply 测试计数 21 → 22（五轮 `dir_append_round5_guards` 未计入；grep `#\[test\]` 实测 22)

### 与 pgvector·hnswlib 的 trade-off

| 维度 | pgvector / hnswlib | 本实现 | 取舍 |
|---|---|---|---|
| 写路径形态 | PG AM 的"页内直接改写 + 记录即副作用" | 应用原语与校验 funnel 分层（原语零校验） | redo/正常路径共享同一应用层，校验单点——预防"两侧两份实现"漂移（M4 Stage B 教训的制度化） |
| 节点页内分配 | heap slotted page 通用 tuple 语义 | 自研最小 line-pointer 读写 + 定长分档条目 | 禁依赖 pg-am-heap（选型 §2）的代价 = 再导出 4B LP 布局；换得层级满载预留 → 条目永不扩搬（M6 稳定槽位前提） |

### 已知残留与后续归队

- **redo handler ×7 本体与正常写入路径**:Stage C 交付——届时 apply/validate 的 dead_code allow 应随真实调用点落地而移除（登记为 Stage C 开工检查项）
- **meta 页完整字段布局**:Stage B 交付物；本阶段只冻结 entry_point/max_level 两位（:32/:36),Stage B 扩展时不得移动（格式常量纪律）
- **MetaView → 页化 meta 的同型替换**:Stage B 的 meta.rs 落地时 funnel 换实现，负例矩阵原样保留
- **目录满页 → DirLink 的调用方编排**(813 边界后的换页时机）归 Stage C 写入路径；原语只保证边界响亮
- **slot 复用/压缩**:定长分档下无变长碎裂来源（§7.3 已论证），回收槽策略归 M6

## Stage B(M5):页布局 + 目录链 + meta page + 创建协议

**状态**:✅ 完成（slice 1(node.rs/dir.rs/LP 上移)+ slice 2(meta.rs)+ slice 3a(index.rs 创建/open 协议)+ slice 3b(pg-engine first_page 登记）落码 + 五轮审查闭合（agent-23 一轮、主线×2、用户终审三轮+四轮）+ **用户终审五轮 P3×1（守卫边界错误）** + **用户终审六轮 1 P1 + 1 P3 + 1 nano(open-repair WAL 写序 / max_level 语义上界 / read_meta 注释）**——全部修复/登记）;pg-am-hnsw lib **133 绿**、全套件 **187 绿**、m5_create_open **2 绿**、pg-engine m5_hnsw_create_open **3 绿**、pg-catalog **31 绿**、pg-storage lib **208 绿**无回归；clippy -D warnings / fmt / doc / check --workspace 全绿；未 commit——等用户确认，message 前缀 `PHASE2-M5-StageB`)

**用户终审六轮回流（2026-09-17,1 P1 + 1 P3 + 1 nano，逐条代码实证属实并修复）**:**P1(open-repair 的 WAL 写序反了——Stage B 测不出、Stage C 会炸）**：修复路径原为 append MetaUpdate → pin_mut，与全库标准协议（btree `write_meta_record`:pin_mut → append → apply → stamp）相反；pin_mut 在满足 needs_fpi && checkpoint_lsn valid && page_lsn < checkpoint_lsn 时追加 pre-image FPI(ensure_fpi 契约明文"必须先于本修改的 WAL 记录")，反序使 FPI 的 LSN 高于已先 append 的 MetaUpdate——redo 按 LSN 序先放 MetaUpdate(entry_point=0）再放 FPI 的修复前映像（entry_point=INVALID)，修复被冲掉、靠下一次 open 再修，"WAL-recorded = 可持久"契约破坏；同时 stamp 的 pd_lsn 滞后于 FPI LSN，违反 pd_lsn 权威契约。修复 = 重排（pin_mut 挪到 append 前）+ 写序注释 + fn-level rustdoc 同步；**回归测试** `open_repair_emits_fpi_before_meta_update`:checkpoint 前置制造 FPI 到期（重开后 meta 页 pd_lsn < checkpoint_lsn)，数值断言每条 post-checkpoint FPI 的 lsn < MetaUpdate 的 lsn 且 meta 页 pd_lsn == MetaUpdate.lsn(record.lsn 是 pub，无需解 FPI payload——pg-am-hnsw 依赖冻结无 bincode)。**P3(max_level 只校验 6-bit 格式上界，未校验语义上界 l_max(m))**:max_level = 入口点 top_level，由 next_level(m) 抽取，硬上界 l_max(m)(M=16 → 13、M=2 → 53);(l_max(m), 63] 定义性腐坏却过 open，失败推迟到 Stage C/D 搜索。修复：read_meta(m 已校验 ≥2 在手）与 open-repair 发布前（params.m 在手）各补 `max_level > l_max(m)` → Corrupted;HnswMetaUpdate 构造器拿不到 m，保持 ≤63 格式检查。负例：append_node 伪造 top_level=14(≤63 合法过 write_entry)→ open 响亮拒（含 "l_max");read_meta 缺陷矩阵补 14 拒 / 13 边界过双侧钉。**nano**:read_meta 文档注释自三轮加结构检查后过时（仍写 "NOT structurally checked")——更正为枚举现行检查面（≤63 格式界 + l_max(m) 语义界 + INVALID⇒max_level=0)。教训登记：**写 WAL 的代码路径必须把 append 与 pin_mut 的相对先后当协议的一部分思考**——btree 先例在侧仍写反，说明写序必须在协议段落立文（§10.3 已补）而非靠读者自悟

**用户终审五轮回流（2026-09-17,P3×1，核实属实并修复）**:**P3-1（四轮 P3-2 的守卫是死守卫，边界差一位）**——逻辑链逐环坐实：① 生产路径 rel_oid 恒 ≤ i64::MAX(read_relpages 经 int8_col(i64)→ oid_of 的 u64::try_from，负数早拒，正数上限即 i64::MAX);② 四轮的守卫拒 > i64::MAX → 生产路径永不触发，死代码；③ 最坏可达毒值恰好是 i64::MAX 本身且被放行（四轮测试还把它钉为 Ok):max_in_use=i64::MAX → start=2^63 → 首 alloc 得 Oid(2^63) → `as i64`=i64::MIN → 下次重启 oid_of 拒解 → catalog 不可开（有用户 DDL 拒开；无则 force_rebootstrap 抹库）。修复：界改 `MAX_SANE_OID = 1 << 48`(OID 自 16384 起每次分配消耗一个，连 u32::MAX 都不可达，2^48 ≈ 2.8e14 之外即定义性垃圾；近 i64::MAX 的近邻值同样只有垃圾一种来源，sane ceiling 一步到位），测试钉反转：i64::MAX 必须 Err、MAX_SANE_OID 过、+1 拒、合法行不可掩护腐坏行；read_validated 调用点注释与四轮归档口径同步更正。教训登记：**守卫的边界值要用"最坏可达毒值"反向推导并钉进测试**——"超编码界即腐坏"的方向对了，但界选在生产路径不可达处等于没守

**用户终审四轮回流（2026-09-17,P3×2 + nano×1，逐条核实属实并修复；无 P1/P2)**:**P3-1(open-repair 目标页缺页型检查）**：修复路径（dir_entry → pin → entry_top_level）是唯一不查页型标签的读取入口（check_dir_chain 查 PAGE_TYPE_DIR、read_meta 查 PAGE_TYPE_META,apply 的 entry_at 只查 LP 边界）——目录条目 0 腐坏指向另一结构合法的 slotted 页（heap 页同布局）时，杂讯状态字节经 0x3F 掩码必然 ≤63、构造器域照单全收，垃圾 top_level 经合法 WAL 记录静默发布为入口点。修复：修复路径补 PAGE_TYPE_NODE 检查（一行）+ 负例（节点页建好条目后仅翻转 pd_flags=7,LP 合法、页型错 → open 响亮拒）。**P3-2(P1 修复的副作用——relpages 未校验 OID 进入 max_in_use,next_oid 毒化面扩大）**:relpages 完全绕过 validate_content 且 oid_of 只拒负数——腐坏行解出巨大正 rel_oid 会经三轮 P1 的链条把分配器起点推高、下个 checkpoint 永久毒化（加重因素：OidCounter::alloc 的 fetch_add 在 u64::MAX 静默回绕、`Oid.0 as i64` 超 i64::MAX 变负使下次重启 catalog 不可开）。修复：`check_relpages_oid_bounds`（初版界 i64::MAX——五轮证实为死守卫并改界 MAX_SANE_OID，见五轮段）。诚实边界登记：pg_class 用户行上的同类暴露先已存在（extra rows 无 OID 上界）,P1 修复未造新类——本修复只收 relpages 侧，pg_class 侧登记不收。**nano（登记不补码）**:create_hnsw_index 无 ensure_index_catalog_room 式预检——HNSW 创建只花 2 页，预检"省 1s/20MB WAL"的理由不成立，失败响亮、孤儿已记账。**本轮探查为净登记**（下轮勿重复）:read_lp 钳制完备（pd_lower 对齐/范围、pd_upper/pd_special、slot 限 LP 数组、条目限元组区；无 LP 页经 pd_lower 守卫响亮非静默）、log_page_init 落 pd_lsn 戳齐全、HnswParams 无旁路构造（私有字段 + 单一校验构造器 + Default 走 new)、三轮 entry_point<HWM 检查（INVALID 豁免/u64 无溢出/位于修复分支前序正确）、OidCounter 单调性

**用户终审三轮回流（2026-09-17,1 P1（实测复现）+ 2 P3 + 2 nano，逐条核实属实并修复）**:**P1（跨重启 OID 碰撞——最小登记的 next_oid 回滚窗）**:HNSW 最小登记是全库第一条"OID 落 catalog 页但不在 pg_class"的路径，而 Catalog::open 的 next_oid 回滚窗防御只链 pg_class/pg_type/pg_am(catalog.rs:196-202),relpages 已读入却未入 max_in_use——引擎从不自动 checkpoint（干净 drop 也回滚）,create → drop → 重开 → 再 create 重发同一 OID（用户实测：两 session 均得 Oid(16384),hnsw_index_first_page 解析到第一个索引，第二个按 OID 永不可达；同参数时 open 落在错误的图上静默错数据）。修复：max_in_use 链补 `.chain(relpages.iter().map(|r| r.rel_oid.raw()))`(pg-catalog/src/catalog.rs，一行）+ 回归测试转正（create → 无 checkpoint drop → 重开 → 再 create → OID 不同且各自解析到各自 meta,m5_hnsw_create_open.rs 第 3 枚）;btree/heap 有 pg_class 行伴随不受影响。**P3-1(open 不校验已发布 entry_point < hwm)**:腐坏 meta(entry_point=100,hwm=2）曾过 open、失败推迟到 Stage C 首次搜索——open 是天然校验边界且 hwm 已由链遍历算出，一行比较补齐（open 侧实例；redo 路径按可求值性约束保持豁免）+ index.rs 单元测试 1 枚。**P3-2(snapshot_format_version 字面量漂移风险)**:meta.rs 写字面量 1/查 !=1 而同 crate `encoding::FORMAT_VERSION` 是 pub 常量——快照格式升版时 meta 声明会静默滞留；改引常量单一真值。**nano×2（登记）**:check_dir_chain 的 `visited.contains()` O(n²)(1M 节点 ≈1230 页无感，与链尾定位优化登记相邻，开工期实测点顺带）;hnsw_index_first_page 重复 rel_oid 取首匹配（P1 修复后重复不再可能，防御性响亮非必需——不补码，登记）

**用户终审三轮回流（2026-09-17,1 P1（实测复现）+ 2 P3 + 2 nano，逐条核实属实并修复）**:**P1（跨重启 OID 碰撞——最小登记的 next_oid 回滚窗）**:HNSW 最小登记是全库第一条"OID 落 catalog 页但不在 pg_class"的路径，而 Catalog::open 的 next_oid 回滚窗防御只链 pg_class/pg_type/pg_am(catalog.rs:196-202),relpages 已读入却未入 max_in_use——引擎从不自动 checkpoint（干净 drop 也回滚）,create → drop → 重开 → 再 create 重发同一 OID（用户实测：两 session 均得 Oid(16384),hnsw_index_first_page 解析到第一个索引，第二个按 OID 永不可达；同参数时 open 落在错误的图上静默错数据）。修复：max_in_use 链补 `.chain(relpages.iter().map(|r| r.rel_oid.raw()))`(pg-catalog/src/catalog.rs，一行）+ 回归测试转正（create → 无 checkpoint drop → 重开 → 再 create → OID 不同且各自解析到各自 meta,m5_hnsw_create_open.rs 第 3 枚）;btree/heap 有 pg_class 行伴随不受影响。**P3-1(open 不校验已发布 entry_point < hwm)**:腐坏 meta(entry_point=100,hwm=2）曾过 open、失败推迟到 Stage C 首次搜索——open 是天然校验边界且 hwm 已由链遍历算出，一行比较补齐（open 侧实例；redo 路径按可求值性约束保持豁免）+ index.rs 单元测试 1 枚。**P3-2(snapshot_format_version 字面量漂移风险)**:meta.rs 写字面量 1/查 !=1 而同 crate `encoding::FORMAT_VERSION` 是 pub 常量——快照格式升版时 meta 声明会静默滞留；改引常量单一真值。**nano×2（登记）**:check_dir_chain 的 `visited.contains()` O(n²)(1M 节点 ≈1230 页无感，与链尾定位优化登记相邻，开工期实测点顺带）;hnsw_index_first_page 重复 rel_oid 取首匹配（P1 修复后重复不再可能，防御性响亮非必需——不补码，登记）

**主线复核二轮回流（2026-09-16,1 P2 + 1 P3 + 1 nano，逐条坐实）**:**P2-1（重开悬崖）**——攻击链逐环核实：redo.rs 空骨架（:17-19)→ RedoRegistry::apply 无 handler 即 `UnknownRecord` 硬错误（recovery.rs:305-313)→ 恢复路径硬错误传播（engine.rs:662)→ open 修复是 Stage B 唯一写 121–127 的路径 → **修复触发后、无 checkpoint 的重开必硬失败**(checkpoint 后记录移出重放窗口、Stage C handler 落地后正常重放，两条路自愈；fail-loud 非数据损坏）。处置：登记升级为已知残留首条"重开限制"（原"Stage C 测试依赖"低估了操作性后果）+ redo.rs 注释前提更正（"no M5 data exists yet"已被 Stage B 自己打破）；代码修复 = Stage C 第一个任务，不抢跑半个 handler(pd_lsn 守卫 + funnel 是 Stage C 的设计工作）。**P3-1(NodeId 空间护栏）**：链算术可导出 hwm > u32::MAX 而 NodeId 是 u32(§3),Stage C 的 `hwm as u32` 截断 = 双 NodeId 静默撞车——`check_hwm_node_id_space` 一行护栏立于 open/审计边界（合成链不可达（需 ~5.3M 页）故因子化直测：u32::MAX 过、+1 拒）。**nano**:hnsw_index_first_page 的 `Snapshot::everything()` 对并发 create 可见未提交行（M5 单线程 utility 良性，Phase 4 消解）。**重点推演成立**：修复触发态 hwm ≤ 1 的不可能性证明（第二次 insert 必在第一次步骤 7 之后，单线程写入序）→ repair 硬编码 entry_point=0 与"首个已发布节点"语义等价；INITIALIZING 残态节点被发布为入口点无害（单节点图搜索恒返回节点 0，后续 insert 的 SetNeighbors 会回填其 level-0 列表；两态搜索语义一致 v1.6)

**主线复核回流（2026-09-16,verdict PASS 附条件 → 条件项修复）**:**P3-1(read_meta 缺三条同班结构校验）**——meta page 无 checksum、页内容皆不可信的纪律下三条例行项漏检：① max_level 无域校验（写侧构造器拒 >63，读侧不查，腐坏页 200 可过 open);② `entry_point == INVALID && max_level != 0` 矛盾态不查（写侧 record.rs:1396-1400 规则：INVALID 仅空图且 max_level=0);③ `ef_search_default < m` 不查（efC 有同型校验,ef_search_default 只有 WARN 级调用方比对，腐坏值 1 会被静默采纳）——三条一行级补齐（写侧规则读侧镜像）+ 负例三枚入既有缺陷矩阵;**nano 1**:`check_creation_geometry` 的 m ≥ 2 前提未立文（与 l_max"不为非法调用者设防"同纪律）——rustdoc 补前提与两个上游执行点（HnswParams::new / read_meta 先行拒绝）。**重点复核成立**（独立推演，与 agent-23 不重复）:check_dir_chain 四断言对崩溃窗口安全——"满页 + next=INVALID"(DirAppend 满后 DirLink 前）与"DirLink 已链 + 新页 count=0"(DirLink 后首个 DirAppend 前）两个合法瞬态均不被误杀；测试断言全部卡精确边界（1791/1792、1873/1874、warnings 恰 1、引擎重开两跳）。nano 观察项（不阻塞，登记）:decode_line_pointer 只返 is_normal(heap 迁移时 API 或需扩）、HnswIndex 不持有 pool/wal(Stage C 定型）、hnsw_index_first_page 全扫 relpages(Phase 4 消解）、relpages 行第三列照抄 btree 行型

**审查回流（2026-09-16,agent-23 verdict PASS 附条件 → 条件项全部闭合）**:**P3-1** stage_spec slice-2 交付项 4 声称的 `From<&MetaParams> for MetaView` 在代码中不存在（归档先于代码）——validate.rs 补 impl(dim/m/m_max0/metric 四字段，Stage C handler 页化 meta 进 funnel 的真实消费点）;**P3-2** `dir_entry` 对页内容 count 无上界钳制（count 腐坏 >813 且 idx ≥814 时 slice 越界 panic，与 Stage A round-2 页内容钳制纪律同类）——补 count > DIR_ENTRIES_PER_PAGE 响亮 Corrupted + 测试 1 枚（腐 count 拒/idx 越界拒/合法读通）;**P3-3** open-repair 测试的 WAL payload 断言硬编码一字节 varint(meta_page_id ≥251 或 bincode 配置变更即破）——改 `HnswMetaUpdateRecord::decode` 逐字段断言；**nano×2**:create rustdoc 补耐久边界立文（返回 ≠ 耐久，调用方负责 flush_to/commit 边界，§8.1 成功边界①)、engine.rs "孤行被跳过"措辞改精确机制（registry 重建迭代 pg_class/pg_index 联出 relpages，不遭遇孤行）。**攻击未遂登记**（下轮勿重复）:open 修复触发态单线程下 hwm ≤ 1、修复 pin_mut FPI 与 HnswMetaUpdate 重放组合正确、skip-ahead 对孤儿抽取的吸收与 v1.5 P1-4 一致、create_hnsw_index auto_commit flush_to 同边界耐久、check_dir_chain fetch 失败 `?` 传播响亮。核实成立：格式常量逐字节一致（meta 32..74 连续无重叠/813/10B 条目/0x40·0x80/1791 精确边界）、LP 上移单一真源 + golden 钉、四断言与七类畸形测试、open 修复三性、skip-ahead 参照流逐值一致、slice 3b 最小登记与初版缓存教训如实登记

### slice 3b 交付内容(pg-engine first_page 登记,选型 §10.3 步骤 3)

1. **`create_hnsw_index`**(engine.rs:1318-1366):ddl_lock → `pg_am_hnsw::index::create` → oid 分配 → **只写 `pg_rust_relpages` 一行** `(oid, meta_page, meta_page, 1)`——btree 同款 `insert_catalog_row`/`auto_commit` 路径(WAL 耐久、redo 可恢复),**最小登记口径**:无 pg_class/pg_attribute/pg_index(M5 无 SQL 面;孤行被 registry 重建跳过策略兼容,engine.rs:940 先例;SQL/DDL 用户面归 Phase 4)。崩溃窗口立文：登记前崩溃 = 孤儿页记账(utility 失败即重建),登记后崩溃 = 完整登记
2. **`hnsw_index_first_page`**(engine.rs:1368-1402):**heap AM 扫描 pg_rust_relpages** 按 oid 找 first_page,Ok(None) 未找到。**初版教训(如实登记)**:第一版用 `Catalog::relpages_of` 内存缓存，create 后立即查询返回 None——Catalog 只在 engine open 时加载一次,不观察其后写入;改 heap 扫描恒新鲜(build_index_registry 的读路径先例)
3. **`open_hnsw_index`**(engine.rs:1404-1423):薄封装 pg-am-hnsw 的 open 协议(read_meta/check_expected/check_dir_chain/open 修复/skip-ahead),warnings 经 OpenOutcome 原样透出。错误映射:`EngineError::Hnsw(#[from] pg_am_hnsw::HnswError)`(error.rs,与 BTree 变体同风格);pg-am-hnsw lib.rs 补 `pub use graph::NeighborSelection` 再导出
4. **测试 2 枚**(`pg-engine/tests/m5_hnsw_create_open.rs`,tempfile 模式):create→(oid, meta)→first_page 立即命中 + 未知 oid → None + **引擎重开耐久**(Engine::open 重开,pg_rust_relpages 行 WAL 耐久,first_page 仍命中)→ open 全字段保持/hwm=0/entry_point=INVALID;open 的 dim 错配硬失败(EngineError::Hnsw)+ ef_search_default 错配 → warnings 恰 1 条透出

**slice 3a 验收**:`cargo test -p pg-am-hnsw --lib` **127 绿**(126+1 新增：open 修复 + skip-ahead 合并用例)、`cargo test -p pg-am-hnsw --test m5_create_open` **2 绿**(create→open 往返 + open 参数错配矩阵)、clippy -D warnings / fmt / doc 三档绿(限 pg-am-hnsw);主线逐行复核 index.rs 通过(创建序、修复三性、skip-ahead 口径与 §10.3/§5 (c) 一致)

### slice 3a 交付内容(index.rs,§10.3 创建/open 协议实体)

1. **`HnswIndex::create`**(pub,pg-engine 消费面):§7.2 创建几何硬校验(`node::check_creation_geometry` 单一规则)→ dir 首页(new_page → init_dir_page(ordinal=0) → log_page_init)→ meta 页(new_page → init_meta_page → write_meta 全参数(entry_point=INVALID/max_level=0/dir_head=前者)→ log_page_init);崩溃窗口记账(孤儿目录页/索引不可见,utility 失败即重建,§10.3);引擎侧 first_page 登记归 slice 3b
2. **`HnswIndex::open` → OpenOutcome{index, warnings}**:read_meta 结构校验 → check_expected(六硬错配失败,ef_search_default 入 warnings)→ `check_dir_chain`(buffer_pool 只读 pin fetch,四断言 + HWM 导出单实现)→ **open 时 meta 修复**(hwm>0 且 entry_point=INVALID:读目录条目 0 的目标节点 top_level → 正常 `HnswMetaUpdate` WAL 记录 + apply_meta + pd_lsn——幂等/确定性/WAL 记录三性 rustdoc 立文,"meta 先于连边 = 入口点死胡同"备选否决同 §10.3)→ **rng skip-ahead**(种子重播 hwm 次 next_level,重放不消费 rng,§5 (c) 案)
3. **句柄形态**:meta_page_id/dir_head/params/hwm/entry_point/max_level 访问器 + `next_level()` 受控 rng 代理(无可变别名外泄);`set_hwm`/`set_entry_point` 以 #[expect(dead_code)] 预置 Stage C 消费点
4. **dir.rs 补 `dir_entry(page, idx)`**(10B 条目读取,idx ≥ count 响亮)——open 修复定位目录条目 0
5. **测试 3 枚**:集成 2(m5_create_open.rs:create→open 往返含引擎重开耐久与 rng 起点钉;open 参数错配——六硬各一 + ef_search_default → warnings 恰 1)+ index.rs 单元 1(open_repairs_entry_point_and_skips_ahead:手工构造 §8.2 步骤 6–7 残态(节点 top_level=3 + 目录条目 0,无 MetaUpdate;FPI 镜像形式落成——逻辑记录重放需 Stage C handler,注释立文)→ open 修复 entry_point=0/max_level=3;二次 open 幂等(meta 页字节不变);修复记录 WAL 流内实证(HnswMetaUpdate payload varint 断言);skip-ahead 与参照流逐值一致)
6. **登记(Stage C 测试依赖)**:121–127 逻辑记录的引擎重开重放验证是 Stage C redo handler 落地后的测试项——本 slice 的残态构造与修复耐久声明以 FPI 镜像 + WAL 记录存在性为 Stage B 级证据(测试注释立文)

**slice 2 验收**:`cargo test -p pg-am-hnsw --lib` **126 绿**(123+3 新增)、clippy -D warnings / fmt / doc 三档绿(限 pg-am-hnsw)

### slice 2 交付内容(meta.rs,meta page 完整布局属主,选型 §6)

1. **冻结布局**(格式常量,offset 自 32 起;entry_point@32 / max_level@36 为 Stage A 冻结值未移动):entry_point u32 | max_level u8 | meta_format_version=1 | metric u8 | selection u8 | dim/m/m_max0 u16 | ef_construction u32 | ef_search_default u32 | reserved=0 | rng_seed u64 | dir_head PageId | snapshot_format_version=1。`MetaParams` 全字段结构 + `write_meta`/`read_meta`(结构校验 11 项逐条响亮 Corrupted:页类型/版本/枚举判别值/dim>0/m≥2/m_max0≥m/efC≥m/check_creation_geometry 单一规则/reserved/dir_head/snapshot_version;entry_point/max_level 不校验——INVALID+0 合法空图)
2. **枚举判别值首次持久化**(graph.rs):`Metric::discriminant/from_discriminant`(0=L2/1=Cosine/2=InnerProduct)与 `NeighborSelection::discriminant/from_discriminant`(0=Heuristic/1=Simple),未知值响亮 Corrupted——rustdoc 注明 M4 快照刻意不带(§3 几何 only),页驻图必须自描述否则 selection 错配静默按 Heuristic 续插(选型 §6 残留消解)
3. **check_expected**:六个硬错配(dim/m/m_max0/efC/metric/selection,"错配静默毁图"集,InvalidArgument 带字段名与两侧值);**ef_search_default 错配不失败**——warnings Vec<String> 返回(性能旋钮,v1.4 nano "WARN 而非硬失败"落地;**不加 tracing 依赖**,crate 依赖冻结 {thiserror, crc32fast, pg-storage})
4. **接线**:apply.rs 的 META_OFF_ENTRY_POINT/MAX_LEVEL 单一属主迁入 meta.rs;validate.rs 新增 `From<&MetaParams> for MetaView`(Stage C handler 的页化 meta 经此进 funnel，内存结构不换形，负例矩阵不受影响);lib.rs 以 #[allow(dead_code)] 挂出(消费方 index.rs 在 slice 3)
5. **测试 3 枚**:往返全字段(含 rng_seed/dir_head、冻结偏移 32/36 钉、空图合法)、结构负例 11 条(页类型/version=2/metric=9/selection=9/dim=0/m=1/m_max0<m/efC<m/几何超限 1792/dir_head=INVALID/snapshot_version=0)、check_expected(六硬错配各一 + ef_search_default 错配 → Ok 且 warnings 恰 1 条含字段名)

**slice 1 验收**:`cargo test -p pg-am-hnsw --lib` **123 绿**(117+6 新增;既有 22 枚 apply 测试纯移动零改动全绿)、`cargo test -p pg-storage --lib` **208 绿**(207+1)、clippy -D warnings / fmt / doc 两 crate 三档绿

### slice 1 交付内容

1. **LP 布局上移 pg-storage(Stage A 裁断②的 Stage B 评估结论：做)**:`pg-storage/src/page.rs` 新增 `LINE_POINTER_SIZE`/`LP_NORMAL`/`encode_line_pointer`/`decode_line_pointer`(pub，布局单一真源;rustdoc 注明历史属主 pg-am-heap/src/line_pointer.rs:16、其统一迁移登记为未来重构——本 stage 不动 heap，最小变更);golden 字面量钉 0x00C0_9F40(encode(8000,96) 的 LE 字节，与 pg-am-hnsw apply.rs 现有钉同值——跨 crate 不漂移)。`apply.rs` 删除本地 LINE_POINTER_SIZE/LP_NORMAL 与再导出说明，read_lp/write_lp 及三处消费点改走 pg-storage helper；模块头注释改写为"已上移,golden pin 继续冻结字节格局"
2. **node.rs 新建**(pub(crate),§7.2 节点条目格式属主):STATE_LIVE_BIT(0x40)/STATE_TOMBSTONE_BIT(0x80) 常量钉、NodeGeometry、entry_size/level_region_size/level_offset/level_base_offset/level_region_pos/state_offset 自 apply.rs 单一真源迁入;新增 `NODE_PAGE_USABLE`(PAGE_SIZE 参数化不硬编码,8KB 下 8156)与 `check_creation_geometry`(dim/m/m_max0 乘积联动创建时硬校验——entry_size(dim, m, m_max0, l_max(m)) > NODE_PAGE_USABLE 即响亮 InvalidArgument,消息带公式与各参数值;**默认参数下即 dim ≤ 1791 的精确来源**:8156−1−130−13×66=7167,⌊7167/4⌋=1791)。格式钉测试 3 枚（位常量 0x40/0x80;分档 dim=128/m=16/m_max0=32 的 L=0 → 643、L=13 → 1501;容量边界 entry_size(1791,16,32,13)==8153 ≤ 8156 与 1792 拒;check_creation_geometry 的 1791 过/1792 拒/dim=0 拒/m=2 L_max=53 联动 1873 过 1874 拒/m_max0=64 拒）
3. **dir.rs 新建**(pub(crate),§7.1 目录链属主):`DIR_ENTRIES_PER_PAGE` 公式化迁入（(PAGE_SIZE−32−24)/10=813);`DirChainInfo{page_count,hwm}` + `check_dir_chain<F: FnMut(PageId) -> Result<[u8; PAGE_SIZE]>>`(fetch 注入纯函数不做 I/O)——§11.3 链结构四断言：① ordinal 连续自 0;② 中间页恰满(813);③ next 唯一成链（非尾为真实页且 ≠ 自身;Vec<PageId> 查环，禁 HashMap——M4 护栏；环即响亮 Corrupted);④ 末页 count ∈ [0,813]（任何页 count > 813 响亮）+ 页类型 == PAGE_TYPE_DIR 校验 + sanity 上限 2^32 页死循环护栏;hwm = tail.ordinal.checked_mul(813).and_then(checked_add(count))（溢出响亮，round-5 同风格）。**§11.3 审计（Stage D）与 open 时 HWM 导出同函数单实现**。测试 2 枚（合法两页链 hwm=818/page_count=2、单空 head hwm=0；七类畸形：ordinal 断号/中间页不满/双环/自环/count=814/页类型错/dangling next/INVALID head 全响亮）
4. **纯移动重构零扰动**:apply.rs 既有 22 枚测试零改动全绿；lib.rs 以 #[allow(dead_code)] 挂出 node/dir（消费方 index.rs 在 slice 3，同 apply 的挂出纪律）

### slice 1 已知残留与后续归队

- **pg-am-heap 的 line_pointer.rs 统一迁移**:登记为未来重构（单一真源已立,heap 侧属主角色未动——本 stage 最小变更纪律）
- **check_dir_chain 的 fetch 接入点**:open 时 HWM 导出与 §11.3 审计的 buffer-pool pin 适配归 slice 3(index.rs);sanity 上限 2^32 为任意值护栏，真实库远低于此
- **meta.rs / index.rs / 创建协议实体**:slice 2-3 交付物
- **check_creation_geometry 的调用点**:创建路径（index.rs 创建协议）接入归 slice 3；本 slice 只立公式与校验函数

**slice 3b 验收**:`cargo test -p pg-engine --test m5_hnsw_create_open` **2 绿**(create→first_page→引擎重开耐久→open 全字段;dim 错硬失败 + ef_search_default WARN 透出)、`cargo test -p pg-am-hnsw --lib` 127 无回归、clippy -D warnings / fmt / doc(pg-engine + pg-am-hnsw)绿

### 与 pgvector·hnswlib 的 trade-off

- **slotted 多节点 + 目录链(v1.5 定长分档)**:pgvector 节点变长、内存图为主、WAL 逻辑化;hnswlib 纯内存无定久化。我们付定长预留的空间代价(1M×128d ≈ 0.95–1.0GB,+5–10%),买回条目零搬移、slot 稳定寻址(M6 承诺)与 redo 幂等原位覆写——pgvector 的变长条目在"生理 WAL + 单页守卫"路线下无法成立(v1.4 变长案被否的根因)
- **meta page 自描述 vs pgvector reloptions**:pgvector 的参数进 reloptions/catalog;我们等不起 Phase 4 catalog 贯通,meta page 自包含使 pg-am-hnsw 单测无需 engine——代价是一套自建布局与校验(11 项结构校验 + 六硬错配 + 一 WARN),收益是 metric/selection/rng_seed 的"错配静默毁图"三类在页驻图上被硬失败堵死(M4 快照格式刻意不带这三样的残留就此消解)
- **open 修复(§10.3)**:pgvector/hnswlib 无此概念(无 WAL 生理记录、无 6–7 窗口);我们以一条正常 HnswMetaUpdate 闭合首节点窗口——代价是 open 多一次目录条目 0 读取与偶发一条记录,收益是 §8.2 窗口表唯一"搜索不可行"残态被确定性修复
- **rng skip-ahead(§5 (c) 案)**:hnswlib 不持久化 seed(每次构建图不同);我们持久化 seed + 按 HWM 精确重播,换来恢复后续插 level 流跨崩溃逐值一致——1M 节点 ≈ 毫秒级一次性重播,崩溃语义比对(§11.1 轮次测试)因此位级可行(同平台口径)

### 已知残留

- **重开限制（二轮 P2-1,Stage C 第一个任务闭合）**:open 修复触发（写入 HnswMetaUpdate 123)后、Stage C handler 落地前，**无 checkpoint 的引擎重开以 `UnknownRecord` 硬失败**(redo.rs 空骨架 + RedoRegistry 无 handler 硬错误）——fail-loud 非数据损坏：checkpoint 后记录移出重放窗口、Stage C handler 落地后同一记录正常重放，两条路都自愈。我们自己的测试均不踩此窗（repair 测试刻意不重开、引擎级测试图空不触发修复）;redo.rs 注释前提已从"no M5 data exists yet"更正为本条口径。**已闭合（2026-09-18,Stage C slice 1)**:七 handler 落地，`redo::tests::reopen_replays_hnsw_records` 引擎重开重放 121–127 转正（五记录 insert 序列、无 checkpoint crash-重开、三页语义状态逐字段断言）。**层口径（2026-09-18 四轮 nano 3 精度修订）**：该测试为 **StorageEngine 层**(pg-storage crate)——其 handler 集与 Engine::open 注册链同为 `hnsw_redo_handlers()`，闭合成立；**pg-engine 层**经公共 API 的 reopen-with-HNSW-records 测试归 slice 3 顺手补（Stage C 四轮回流段登记）
- **121–127 逻辑记录的引擎重开重放验证**:**已闭合（2026-09-18,Stage C slice 1)**——`reopen_replays_hnsw_records` + `replay_prefix_is_deterministic` 转正；Stage B 残态测试的 FPI 镜像构造法保留（与 handler 接线解耦，index.rs 测试注释同步）
- **pg-am-heap 的 line_pointer.rs 统一迁移**:单一真源已立(pg-storage::page),heap 侧属主角色未动——登记为未来重构,非本阶段范围
- **`set_hwm`/`set_entry_point` 的 #[expect(dead_code)]**:Stage C 写入路径接入时移除
- **check_dir_chain 的 sanity 上限 2^32 页**:任意值护栏,真实库远低于此;更大规模的链尾定位优化(checkpoint 后从页分配器高水位反推)登记为开工期实测点(§7.1 v1.2,不硬编);**hwm > u32::MAX 的 NodeId 空间护栏已立**(二轮 P3-1,check_hwm_node_id_space)
- **lib.rs 的 node/dir/meta 的 #[allow(dead_code)] 挂出**:随 Stage C 真实调用点逐个移除(apply/validate 同纪律)
- **open 修复路径的 dir_head 二次 fetch**(index.rs:261 区域,check_dir_chain 已取过一次):buffer pool 命中成本可忽略——Stage C 顺手消除,无需单独动作(二轮 nano,用户终审确认)


## Stage C(M5):WAL 记录 + redo handler ×7 + 正常写入路径 + 页驻查询

**状态**:✅ 完成（2026-09-21 收口）——slice 1（redo handler ×7）commit(0341d66)、slice 2（算法核心泛型化）commit(d068a5d)、slice 3（insert 写入路径）commit(eb31d22)、slice 4（页驻 search）commit(f24c17b)；终态：pg-am-hnsw lib **148 绿**、全套件 **202 绿**、pg-engine m5_hnsw_create_open **5/5**、workspace check / clippy -D warnings / fmt / doc 全绿

### slice 1 交付内容（redo handler ×7,2026-09-18)

1. **七 handler 本体**(redo.rs,Stage 0 空骨架填入）:三段式——bounded decode(124/127 走 flags 版本半字节）→ pin_mut + 页型检查 + pd_lsn 守卫（已应用即跳过不重验，FPI 前提立文）→ funnel 校验 → 原语应用 → stamp `max(current, record.lsn)`。无状态化（仅 RedoContext.buffer_pool + page_allocator,None 硬失败为纵深防御，Stage I 阶段序前提）;Engine::open 注册链 Stage 0 已接线（engine.rs:693),handler 本体落地即自动生效
2. **重开限制闭合**(Stage B 已知残留首条）:`reopen_replays_hnsw_records`——五记录 insert 序列（NodeInit/DirAppend/SetNeighbors/MetaUpdate/PublishLive)WAL-only 落盘、无 checkpoint crash-重开，目录/节点/meta 三页语义状态逐字段断言；此前同场景以 UnknownRecord 硬失败
3. **幂等与确定性**:`handlers_replay_idempotently_n3`（七类型各 N=3 应用，页字节逐轮全等）、`replay_prefix_is_deterministic`(3/5 记录前缀两独立目录字节全等，§4.2 前缀确定性）
4. **handler 级负例矩阵** `handlers_reject_bad_records_without_mutating`（主线验收补，7 枚）：每 handler 一条构造器可达的坏记录（121 dim 错配 / 122 count 33 超 m_max0=32 容量 / 123 max_level 14 > l_max(16)=13 / 124 dim 前置门 / 125 目标空槽 / 126 重复链接 / 127 dim 前置门）,**页面字节不变**钉死"拒绝先于变更"；构造器已拒类（乱序/重复/自环/越 63 层/INVALID id）由 pg-storage 记录测试承接不重复
5. **可求值性界线注释钉死**(redo.rs 模块级）：链导出 HWM / entry_point < HWM / PublishLive 目录一致性 / SetNeighbors owner 目录一致性四项不进 redo 路径，归 Stage D §11.3 审计——改线 = 协议修订

### slice 1 主线验收回流（2026-09-18，三项补码 + 一项口径明确）

- **MetaUpdate redo 侧补 l_max(m) 语义界**：六轮 P3 只修了 read_meta 与 open-repair 两个写入方，redo 是第三写入方——坏 WAL 的 MetaUpdate(max_level ∈ (l_max, 63]，构造器合法）会经 handler 写坏 meta 页。m 冻结在记录自指的 meta 页上，检查可求值（handler 内 read_meta 复跑结构校验 + l_max 比较）；选型 §10.1 MetaUpdate 项同步：max_level == 入口点 top_level(v1.8 弱化口径）明确**归审计**（目录解析依赖，v1.10 约束）,l_max(m) 界 redo 强制——v1.32
- **DirLink ordinal+1 改 checked_add**:dir_ordinal 是 u64,bit-rot 头携 u64::MAX 时 `+1` 在 debug panic（违反损坏输入不 panic 纪律）——改 checked_add 响亮 MetadataCorrupted
- **slot_is_occupied 文档精度**(apply.rs)：占用证明实际覆盖 tombstoned 条目（LP_NORMAL 不含状态位）——注释更正为"{INITIALIZING, LIVE} 集合断言的最强可求值形态，合法流 LSN 序使 DirAppend 不会晚于同条目 Tombstone 重放，两口径等价"
- **agent-21 第六次超时处置**：代码+测试完整且全绿，文档缺口（本节与两份 changelog）由主线补齐——教训沿用：派活已写防超时纪律，超时仍发生在文档阶段，主线验收必须包含文档面复核

### slice 1 对抗审查一轮回流（2026-09-18,agent-23 verdict **PASS 附条件** → 条件项修复清零）

- **P2-1(DirAppend/DirLink 同页双 pin 死锁，实证）**:handler 持 pin_mut 写守卫时再 pin 目标页，腐坏记录 `target_page == dir_tail_page`（或 `next_page == old_tail_page`）使非重入 RwLock 同线程读-pin 永不返回（探针 5s 挂起确认）——恢复路径"挂起且零诊断"的最坏失败形态，负例矩阵抓不到（测试进程会挂死）。且 redo 读原始字节、构造器校验不覆盖该路径。修复：两 handler 在第二次 pin 前各加一行不等判断（→ MetadataCorrupted;DirAppend 的同页等式定义性腐坏——一页不可能同为 DIR 与 NODE)，负例矩阵补两枚（DirLink 自链因构造器已拒，测试用合法记录换 payload 字节构造，两枚单字节 varint 前提注释立文、漂移则 fragment 断言响亮失败）。**commit 前条件就此闭合**
- **P3-1(DirAppend node_id ↔（页 ordinal, count）一致性）**:**核实为已覆盖**——apply::dir_append 五轮起即有 node_id 键控机制：page_base = ordinal × 813(checked_mul)、hwm = page_base + count(checked_add)、id < page_base 响亮 / id < hwm 幂等逐字节比对 / id > hwm 间隙响亮（apply.rs:443-489)。清单条目"追加位置精确"的真实语义由原语承载，无需 handler 重复（层次明文：校验不双写）
- **P3-2(MetaUpdate 缺同记录自洽 INVALID ⟺ max_level==0)**：构造器拒（record.rs:1453）但 redo 走 decode 原始字节——修复落在 **decode 侧**(`HnswMetaUpdateRecord::decode` 补同记录域规则，codec 对称纪律：decode 必须拒绝构造器拒绝的，M4 快照 codec 同型）,pg-storage 测试双钉（构造非法 payload 经 bincode 编码 → decode 拒；合法空图对仍过）。handler 零改动继承防护
- **外溢登记（非本 stage 范围）**:pg-am-btree SplitCopy(redo.rs:218/224,left/right 双 pin_mut 同持）有同型潜在死锁面（腐坏记录 left==right)——建议归 Phase 7a 加固清单或另立小修，本 stage 不动
- **探查为净登记（下轮勿重复）**:FPI 交错收敛正确（镜像含先序内容 + pd_lsn max 戳，recovery.rs:385-388);冻结清单逐类型在码且无越线（grep 级无链遍历）；异页 pin 顺序无锁序问题；apply_node_at 的 FPI/NodeInit 交错幂等收敛正确；负例矩阵均为承重断言；文档（stage_spec/coding-plan v1.31/lib.rs/engine.rs 注释）与代码逐条相符

### slice 1 主线复核二轮回流（2026-09-18,1 P2 属实修复；以 agent-23 P2-1 为模板外推同类面）

- **P2(meta_view 同页死锁——P2-1 的同类面，四个 handler)**:agent-23 修掉了 DirAppend/DirLink 的第二 pin，但**四个读 meta 的 handler(121/122/124/127）有同型面**:pin_mut（目标页）持写守卫 → `meta_view` 对 meta_page_id 读-pin——腐坏记录令 meta_page_id == page_id（构造器只拒 INVALID，不管相等）即同形态死锁。修复：新增 `require_distinct_meta` 守卫立于四 handler 的 meta_view 调用前（meta 页永不为节点页，相等即定义性腐坏）；负例矩阵补 4 枚（构造器合法路径直达，fragment "both meta and node" 钉死走新守卫）。教训登记：**死锁类修复必须外推全部二次 pin 点**（grep `pool.pin(` 全清单核对）——点修会漏同型面；本轮同时确认六个 pin 点全部有守卫或不构成二次 pin(MetaUpdate 复用已持页、无二次 pin)
- **探查为净（本轮新增，下轮勿重复）**:require_type 逆方向（记录指向异类页）在首个 pin_mut 后即响亮；pin/pin_mut(PageId::INVALID) 由 buffer_pool 拒；未分配页 pin 读零页、页型 0 响亮；124/127 flags 版本门在 decode 先于一切；already_applied 跳过语义对腐坏记录一致（pd_lsn 更高的页状态蕴含后序记录存在）
- 验证：pg-am-hnsw lib **137 绿**（矩阵内 13 case)、pg-storage lib 209 绿、clippy/fmt/doc 绿；coding-plan v1.33、tech-selection v1.34 同步

### slice 1 用户终审三轮回流（2026-09-18,2 P3 + 1 连带，逐条核实属实并修复）

- **P3-1(validate_set_neighbors 缺 u32::MAX 邻居拒绝）**：构造器拒（record.rs:1396）但 funnel 未镜像——redo 读原始字节不经构造器，脏记录会把 INVALID 端点原样写进邻接表。修复：funnel 自环检查旁补一行拒绝；测试补 `[1, u32::MAX]` 负例（其余维度全合法，仅该项可触发，fragment "u32::MAX" 钉死）。选型 §10.1 SetNeighbors 项同步登记（v1.35)
- **P3-2(DirLinkRedo 缺"旧尾页已满"检查）**：脏的"未满尾页链接"会被 redo 应用，造出过不了 check_dir_chain 断言 2（中间页恰满）的非法链。同页可求值（count 在已钉住的页上），修复立于 redo(handler 内自链检查后、pin 新页前）;**§10.1 DirLink 冻结清单第四项新增——协议修订登记（v1.35)**；负例矩阵补第 14 枚（未满尾页链接，fragment "tail is full")
- **连带测试重构（方案 b，用户裁定）**：两条在未满尾页上构造 DirLink 的测试（idempotency 的 dir_head count=1、负例矩阵的 count=0）改手工钉满页头（`DIR_OFF_COUNT = 813`，头部字段脚手架，被测逻辑不触）;idempotency 测试的填充点立于 DirAppend 记录应用之后、DirLink 之前（顺序敏感，注释立文）
- 验证：pg-am-hnsw lib **137 绿**（负例矩阵 14 case、validate +1 断言）、fmt/clippy/doc 绿

### slice 1 用户终审四轮回流（2026-09-18,nano ×3,无 P1/P2/P3——逐条核实属实并处置）

- **nano 1（负例矩阵两条分支无独立覆盖，已补钉）**:124 的 LIVE 要求与 127 的存在性证明此前被 dim 前置门掩码——矩阵中 124/127 仅各一枚 dim 错配负例，正确 dim 下两条分支永不触发。补两枚"正确 dim"负例：124 对 INITIALIZING 条目（slot 0,good NodeInit 在本测试中从未发布）→ fragment "not LIVE";127 对空 slot 7(125 负例被拒后保持空）→ fragment "not a live entry"(entry_top_level 的响亮读）。两枚均钉死"拒绝先于变更"（页面字节不变）。矩阵 14 → 16 case，测试数不变（同一测试函数内子例）
- **nano 2(Tombstone→LIVE 协议冻结的 M6 含义，M6 规划登记一行）**：选型 §10.1 冻结清单要求 HnswNodeTombstone 目标条目**存在且 LIVE**——redo 层拒绝对 INITIALIZING 条目盖墓碑。**交接登记（M6 开工前裁决）**：若 M6 需回收崩溃遗留的 INITIALIZING 孤条目（insert 崩在 NodeInit 与 PublishLive 之间的残态），现行协议下 redo 会拒绝该 Tombstone——届时须走**协议修订**（冻结清单改线，changelog 登记）或**新记录类型**，勿撞线后补票。**同条并案登记（2026-09-20 五轮 nano)**:PublishLive 的存在性证明（redo.rs `entry_top_level`，物理占用）同样接受 tombstoned 条目，`publish_live` 为纯位 OR 无状态前置——严格读冻结清单"state ∈ {INITIALIZING, LIVE}"（选型 §10.1)则 tombstoned 不在集合内；但合法 WAL 流不可达（Tombstone redo 前置要求 LIVE、写路径 127 于 §8.1 步骤 8 一次性发出且先于任何 124)、`apply_tombstone` 只 OR bit 7 不清 bit 6(LIVE+tombstoned 条目 `entry_is_live` 恒真，"已 LIVE"幂等判定本就覆盖）、M5 明文"只重放不生效语义"（选型 §10.1 Tombstone 项）——**不改代码**（加检查 = 新增冻结清单项 = 协议修订，越过冻结边界）,M6 收紧 Tombstone/PublishLive 口径时并案裁决
- **nano 3("引擎重开"措辞精度 + slice 3 测试登记）**:v1.31 闭合的 `reopen_replays_hnsw_records` 是 **StorageEngine 层**(pg-storage crate)——测试用 handler 集与 Engine::open 注册链同为 `hnsw_redo_handlers()`，闭合成立（Stage B 残留条已加层口径注）。**pg-engine 层**（公共 API create/insert → 重开）的 reopen-with-HNSW-records 测试须等 slice 3 的 insert 写入路径落地才能经公共 API 构造——**slice 3 顺手补一枚，此条即登记**
- 验证：pg-am-hnsw lib **137 绿**（负例矩阵 16 case)、fmt/clippy/doc 绿；coding-plan v1.35 同步

### slice 2 交付内容（算法核心泛型化，§10.2 任务 3,2026-09-20)

1. **`GraphAccess` trait**(graph.rs,pub(crate))：算法核心所需的四个读漏斗——node_count / dist_to_query / dist_between / for_each_neighbor(impl FnMut(NodeId))。两个形态决策：距离走 trait 方法而非闭包参数（页驻实现需以图自带 metric 内部解码页内向量）；邻居遍历回调化（页驻实现遍历页字节给不出借用切片；`impl FnMut` 不需对象安全，泛型核完全内联）
2. **泛型自由函数 ×2**:`search_layer<G: GraphAccess>`(Algorithm 2 beam search）与 `select_neighbors<G: GraphAccess>`(§4.3 单一启发式）——函数体自 Hnsw 方法**逐字节搬运**(doc 与评审历史注释逐字随迁；`self.`→`g.`、邻居遍历闭包化、selection 改参数化——页驻图供自建图钉死模式）;`Cand` 升 pub(crate)（字段同，slice 4 页驻 search 读返回值）
3. **Hnsw 两方法改一行薄封装**（签名不变）+ `impl GraphAccess for Hnsw` 委派既有 funnel；零公共 API 变更（全 pub(crate),lib.rs 再导出面不动）
4. **§10.2 任务 1（访问器收口）核实现状：Stage A 已闭合**——graph.rs 直接字段索引只剩五个 funnel 本体（level/vector/neighbors/node_adjacency/neighbors_mut),insert 的 arena 增长（vectors/levels/adjacency push）是结构性分配，归 slice 3 写入路径
5. **零行为变更验收**：既有 **191 枚测试一枚未改全绿**(137 lib + 3 对拍 + 5 属性 + 2+1+3+40 集成，主线亲跑）,clippy -D warnings / fmt / doc 绿；agent-21 落码、主线 diff 逐行验收（唯一语义等价改写：邻居循环的 `continue` → 闭包内 `return`)。未 commit——等用户终审确认

**slice 2 对抗审查回流（2026-09-20,agent-23 verdict PASS,1 nano 当轮已修）**:nano——`for_each_neighbor` 的 trait doc"按 NodeId 升序"被当轮判为"强于算法所需"而弱化为"枚举序非契约；内存实现恰好升序";**该判断同日被终审二轮证伪推翻**(search_layer 的 admit-then-evict 使被逐出者留在候选堆继续扩展，扩展集对枚举序敏感——见下段），结论以终审二轮为准。**探查为净登记（下轮勿重复）**：闭包化等价（原循环无 break,return ≡ continue)、inherent 方法优先无虚递归、泛型界恰为四方法、Cand/trait/自由函数全 pub(crate) 零 API 变更、遗留直接字段索引仅剩五 funnel 本体、191 枚行为钉充分（逐步 trace 钉 select_neighbors、flood==brute-force 钉 search_layer、快照 golden 钉跨形态）。**顺带闭合**:agent-23 Stage B 轮 P3-1(`From<&MetaParams> for MetaView` 虚报）核实现已落地（validate.rs:87)

**slice 2 终审二轮回流（2026-09-20,1 修正 + 2 nano，逐条核实属实）**:**修正（推翻同日对抗审查 nano 与主线修法）**——"两核 order-agnostic"断言为假：`search_layer` 的 admission 把候选同时推进 candidates 堆、eviction 只出 results 堆，被逐出者仍会被扩展——**扩展集乃至结果对枚举序敏感**;`for_each_neighbor` 契约改回"枚举序是契约的一部分：NodeId 升序（两形态存储的规范邻接序——in-memory 邻接恒排序、页驻邻接经 SetNeighbors funnel 校验升序写入），零成本满足、跨形态结果恒等可证";coding-plan v1.38 与本节上段的假断言登记已同步更正（留存轮次事实，结论以本段为准）。**nano-1**:trait 距离方法补有限性前置条件（`Cand::cmp` 对 NaN panic；查询经 §5 入口校验、存储向量有限性由写路径/redo funnel/§11.3 审计保证——slice 4 页驻实现以 trait 契约为准）。**nano-2（二次标记）**:tech-selection 版本表 v1.31 错位行已移回 v1.30/v1.32 之间。验证：lib 137 绿、fmt/doc 绿；coding-plan v1.39、tech-selection v1.37 同步

### slice 3 交付内容（insert 写入路径，§8.1 八步序，2026-09-20)

1. **`PagedGraph`**(paged.rs 新建，pub(crate))：页驻只读视图 impl `GraphAccess`——resolve = `dir_pages[id / 813]` + `dir_entry`（解析缓存，不走链）；短共享 pin 死锁纪律（读 guard 不跨 pin/pin_mut);trait 有限性前提落地（expect 消息写明"open 已校验的链 + §5 入口校验"前提）
2. **`HnswIndex::insert`**(§8.1 八步序全落）：校验（§5 漏斗 + NodeId 空间）→ 抽层（rng 流位置 = hwm)→ 节点页容量（select_slot / alloc_node_page 初始化链）→ 目录扩容（alloc_dir_page + DirLink)→ NodeInit(pin_mut → append → apply_node_at → stamp)→ DirAppend(→ set_hwm)→ 搜索连边（PagedGraph 跑泛型核；每邻居 collect → pin_mut → **一条** SetNeighbors 原位覆写，含同启发式 shrink)→ 自身各层列表（§8.1 字面序，空列表 = NodeInit 零内容不写记录）→ MetaUpdate(was_empty || level > max_level)→ PublishLive → **flush_to（末条 LSN）成功边界**。**每页触碰 = pin_mut（可能触发 FPI)→ append → apply → stamp**（六轮 P1 定序贯穿全程）
3. **DirChainInfo 增 `pages: Vec<PageId>`**（尾页入列，去 Copy)——insert/search 的 NodeId 解析缓存
4. **open 收口三顺手项**:head_cache 消除 open-repair 的 dir_head 二次 pin;open 时解析末条目定 `current_node_page`;`set_hwm`/`set_entry_point` 的 #[expect(dead_code)] 摘除（insert 即消费）
5. **pg-engine `hnsw_insert` 薄封装**(utility/auto-commit 形态，flush_to 已在 crate 内）
6. **测试 +6**：跨形态拓扑对拍（N=200 dim=4 M=4 + N=900 dim=1 M=2 节点页目录页双溢出，与内存孪生**逐字节等价**——承重钉）、首发 WAL 序（NodeInit→DirAppend→MetaUpdate→PublishLive 四记录 LSN 严格升序）、崩溃续插 level 流与未崩溃参照逐值一致（编码计划 Stage C 行 4 转正）、坏向量负例状态零变更、**pg-engine 层 reopen 经公共 API**(slice 1 四轮 nano-3 登记兑现：create→insert×5→forget 崩溃→Engine::open 重开→first_page→open→hwm=5→续插得 NodeId 5/6;entry_point 用参照 level 流计算非硬编码）

### slice 3 对抗审查回流（2026-09-20,agent-23 verdict **PASS**,2 P3 口径 + 2 nano)

- **P3-1（正常路径不走记录级 funnel，口径缺口非缺陷）**:insert 只做 §5 入口校验 + 构造器值域检查，validate.rs funnel 是 redo 专用防线——自产记录对其恒真（level 来自 rng、列表来自 select_neighbors)，重跑无收益。口径立文入 §10.2（三层承担：入口校验/构造器/八步序不变量；改线 = 协议修订）,tech-selection v1.38
- **P3-2（形态分化口径漂移）**：正常路径实际用 `apply_node_at` 而非 `append_node`——WAL-first 要求 slot 先进 payload(v1.17 select_slot 条的字面推论）,append_node 保留为组合便利形态与测试件。§10.2 落地实录补登
- **nano×2**:first_insert WAL 序测试补注释（FPI 过滤有意、四记录基数是有意硬钉——未来合法变更碰红是特性）;"恰好四记录"硬钉登记
- **探查为净登记（下轮勿重复）**：八步序逐字对应 §8.1;WAL-first 定序每页成立；跨形态一致性逐项推演（下降区间/ep 携带/select limit=m/shrink limit=m_max(l)/shrink 参照=owner 向量）;PagedGraph resolve 边界（813 翻页/末条目/越界响亮）;dist expect 前提在所有调用点成立（DirAppend 先于搜索、shrink 候选的新节点向量已落页）;current_node_page 在孤儿残态下正确
- **登记（slice 4 评估项，2026-09-21 终审锐化）**:`dist_to_query`/`dist_between` 每调用经 `entry_vector` 分配 Vec——正确性无影响；评估点 = **slice 4**（页驻搜索热路径真正成形处），候选方向：vector_iter + 迭代式 distance（保持安全 Rust）或受控切片重解释（unsafe，需单独论证）;Stage E benchmark 期兜底裁决

**slice 3 主线二审（2026-09-21，与 agent-23 攻击面不重复）**:**多 seed × 多度量对拍探针**（临时 in-crate 测试，跑完即删）——4 seed × {L2 dim=4、Cosine dim=6、InnerProduct dim=5、极端参数 m=2} × N=300（每形态 4800 次 insert)，页驻与内存**全拓扑逐字节等价，零分歧**（钉住的两枚固定 seed 之外无侥幸）。**新登记 nano**:open 不重跑 `check_creation_geometry`——腐坏但貌似合法的 meta（如 dim 超页容量）能过 open，在首次 insert 的 select_slot 处**响亮 Err**(fail-loud，非静默非 panic)；列为 Stage D 审计期的 open 边界检查候选，不阻塞。**教训登记**：探针回滚对含未提交变更的文件禁用 git checkout（误抹了 lib.rs 的 slice-3 mod 行，已当场复原并复核 diff 逐字节一致）——探针行用 Edit 摘除。

**slice 3 终审回流（2026-09-21,2 P3 观察项，逐条核实属实并处置）**:**P3-A（搜索路径目录损坏 panic)——接受并三处收口**:PagedGraph 的 GraphAccess 实现对解析失败 .expect(slice 2 trait 裸值设计），而 open 只校验链结构与 DIR/META 页类型、不校验目录条目目标页类型——前提陈述过宽。处置：① paged.rs 模块头改为精确口径（open 校验什么/不校验什么、fail-stop ≠ 错答案、M5 utility 范围接受）;② 缺口在正确边界闭合——**§11.3 审计新增 f 条**（每个目录条目目标页 = PAGE_TYPE_NODE 且槽位在界内，与 a 条同趟遍历）,Stage D 落地（tech-selection v1.39);③ GraphAccess→Result 的服务化改造（slice 2 设计回退，动两算法核与内存参照）登记为 **Phase 4 加固选项**,M5 不做。**P3-B（热路径每距离分配）**：维持不改码，登记锐化——评估点 = slice 4（页驻搜索热路径成形处），候选 vector_iter+迭代式 distance（安全）或受控切片重解释（unsafe 需论证）,Stage E benchmark 兜底。验证：fmt/doc 绿、lib 142 无回归

### slice 4 交付内容（页驻查询 search,§10.2 任务 3 消费面 / §11.4"可查询"承载，2026-09-21)

1. **`HnswIndex::search`**(index.rs,pub):镜像 graph.rs Hnsw::search 的语义与**错误优先级**——dim 检查 → §5 入口校验（metric 自距离漏斗：有限性 + cosine 零向量）→ ef ≥ k → 空图早退 → k=0 早退 → PagedGraph 上跑泛型核（greedy 下降 ef=1 + level-0 beam)→ take(k) 输出 (NodeId, f64) 升序。ef=None 用 meta 钉死的 ef_search_default;rustdoc 立文 INITIALIZING 语义（§8.1③:state 位不进搜索路径）、单线程前提、目录损坏 fail-stop 前提（paged.rs 模块头口径）
2. **P3-B 闭合（零分配搜索热路径，slice 3 终审登记的评估点，结论 = 做）**:distance.rs 三度量迭代器变体（pub(crate);位级一致契约 = 同分量序 0..dim / 同 f32→f64 精确提升 / 同累加器序列，`to_bits()` 钉死；校验收窄为形状（长度相等 + dim≠0 + cosine 零向量）,**有限性不重复**——hot path 前提与 GraphAccess trait 契约呼应）;graph.rs `Metric::distance_iter` 单点分发（与 `Metric::distance` 同位，分发不双写）;PagedGraph::dist_to_query **零分配**(vector_iter 在 pin 守卫存活期内流式完成计算）,dist_between 2→**1** 分配（死锁纪律禁同时双 pin:a 物化丢 guard 后 b 流式）;**unsafe 切片重解释方案否决**（安全纪律 > 零拷贝，Stage E benchmark 若证分配为瓶颈再议）
3. **pg-engine `hnsw_search` 薄封装**(engine.rs：只读、无 WAL、无 flush 义务，rustdoc 对齐 hnsw_insert 形状）
4. **测试 +6**(pg-am-hnsw lib 142→148):`paged_search_matches_in_memory_bitwise`（承重钉——L2/Cosine/InnerProduct × {dim=4/N=200/m=4} + {dim=1/N=900/m=2 节点页目录页双溢出}，查询网格 4 查询 × k{1,3,10} × ef{None,k,k+1,500},**Outcome 对拍**：结果逐 (NodeId, to_bits) 全等**或**错误变体相同）+ `paged_search_error_parity`(dim 错/NaN/±inf/ef<k 同变体，cosine 零查询同 ZeroVector——错误优先级是契约的一部分）+ `search_recalls_initializing_nodes`(§8.1③ 残态钉：node0 LIVE 连边 → node1 INITIALIZING,FPI 残态 + mem::forget 崩溃 + 重开，search 召回 node1 为最邻近（L2 自距离 0)——state 位不进搜索路径是**有意语义**钉死，非遗漏）+ `search_early_exits`（空图任意 ef 答 []、k=0 答 [])+ distance.rs 迭代器位级钉 ×2（三度量 × 含 960-dim 五组向量 to_bits 全等；形状错配拒绝）;pg-engine m5_hnsw_create_open +1(`hnsw_search_is_bitwise_stable_across_a_crash`:12 向量各自自召回距离 0,mem::forget 崩溃重开后每查询结果逐位相同——slice 1 redo 重建的页与搜索路径正交）

**slice 4 验收**:agent-21 落码、主线 diff 逐行验收；`cargo test -p pg-am-hnsw` **202 绿**(148 lib + 3 对拍 + 5 属性 + 2+1+3+40 集成，基线 196 +6)、`cargo test -p pg-engine --test m5_hnsw_create_open` **5/5**(4→5)、clippy 双 crate -D warnings / fmt --check / doc 双 crate 零警告 / check --workspace 全绿（全部主线亲跑）。**Stage C 四个 slice 自此齐**(redo handler ×7 → 算法核泛型化 → insert → search);未 commit——等用户终审确认，message 前缀 `PHASE2-M5-StageC`

**slice 4 对抗审查回流（2026-09-21,agent-23 verdict **PASS**,1 P3 + 1 nano 当轮闭合）**:**P3-1（错误优先级序只被单故障弱钉）**——Outcome 对拍的 (Err,Err) 只比 discriminant，复合故障输入下两侧若校验顺序分叉会产出同变体不同消息，测试照绿；补三枚复合故障用例（dim+ef<k / NaN+ef<k / NaN+dim)，断言同变体 + 消息含首失败检查 fragment("components"/"non-finite"——"dim → §5 → ef≥k"序自此测试钉死，非仅直读承载）。**nano**：跨引擎句柄混用无防线（engine_B.hnsw_search(&index_from_A) 的页 id 在 B 的池上读错页，大概率响亮 Corrupted)——hnsw_insert/hnsw_search rustdoc 补"句柄不跨引擎"前提（BTreeIndex 同惯例）,M5 范围不做防线。**agent-23 自我更正登记**:slice 2 终审的"枚举序非契约"建议已被 v1.37/v1.39 终审正确推翻（admit-then-evict 使扩展集对枚举序敏感），本轮由 agent-23 自行登记，留存轮次事实。**探查为净（下轮勿重复）**：位级一致是结构性论证（同分量序/同 f64 提升/同累加器链，与 dim 无关无分叉面）非仅实证；镜像保真逐行一致（校验序、ef_search_default 取 meta 钉死值与 WARN 错配口径一致、search_layer(...)[0] 非空前提、take(k) 输出形态）;vector_iter 的 dim 守卫 + ExactSizeIterator 精确 size_hint;dist_between 双 pin 纪律守住（a 的 guard 即弃再 pin b);INITIALIZING 残态形状与 §8.2"5 中/5 后 6 前"窗口一致；自距离 ==0.0 断言稳定（同值 f32 自差恰为 0);stage_spec/coding-plan/tech-selection 数字与实测逐字吻合。验证：lib 148 绿、pg-engine 5/5、clippy/fmt/doc 绿（主线亲跑）

**slice 4 主线终审（2026-09-21，与 agent-23 攻击面不重复）**:**多 seed × 多度量 × 重开后对拍探针**（临时集成测试，公共 API only,16 配置 = 4 seed × {L2 dim=4、Cosine dim=6、InnerProduct dim=5} + 4 组极端 m=2,N=300–400；每配置 54 查询点 = 6 查询 × k{1,5,20} × ef{None,k,2k+3}，双断言 = 崩溃前页驻 vs 内存逐位 + mem::forget 崩溃重开后 vs 崩溃前逐位）:**864 对比较零分歧**，跑完即删——固定 seed 钉之外无侥幸，slice 1 redo 重建页 × slice 4 搜索的正交面经公共 API 闭合。**探查为净（下轮勿重复）**：腐坏邻居 id ≥ hwm 时 search_layer 的 visited 位图索引 panic = 与 P3-A 同类的 fail-stop（合法流不可达：写路径选值恒 < hwm、redo funnel 校验被引 id < HWM);6–7 窗口隐藏高层节点（max_level 滞后）下降区间以 meta 为准，与 §8.3① 弱化不变量一致；孤儿条目（3–4 窗）无映射不可达、幽灵映射（4–5 窗）无入边不可达，不污染答案（§8.3③);cosine 存储侧零向量合法流不可达（插入入口 + NodeInit redo funnel 双闸）,cosine_iter 的 ZeroVector 只可能在腐败页上触发（fail-stop 既定前提）;hwm as usize 的 64 位前提与内存形态同，非新面

**slice 4 终审二轮回流（2026-09-21，组合态攻击面，与一审不重复）**：三枚新探针钉（临时集成测试，公共 API only，跑完即删）全绿：① **崩溃→重开→续插→搜索跨形态 parity**——150 insert → mem::forget 崩溃 → 重开续插 150（NodeId 150.. 逐值断言）→ 混合"重放页 + 新写页"图与从未崩溃的内存孪生 45 查询点（5 查询 × k{1,5,20} × ef{None,k,2k+3}）逐位对拍零分歧——slice 3 skip-ahead × slice 4 搜索的交集面闭合（committed 测试未覆盖此组合）;② **search WAL 静默钉**——搜索前后 WAL 记录数不变（只读契约：无记录、无页变更、无 flush 义务）;③ **空图错误优先级**——ef<k 先于空图早退，两形态同变体同消息（"ef = 2 < k = 3")。**首轮红如实登记**：探针自身 bug(ef=None 默认 8 < k=20 的合法网格点误用 unwrap，两形态同错本应走 Outcome 对拍），修正后全绿；非被测代码缺陷。验证：lib 148 绿（主线亲跑）

**slice 4 终审三轮（2026-09-21，用户终审 P3-nano,slice 3 遗留第三次标记，核实属实顺手闭合）**:**同句柄 insert-Err 复用使 rng 流位超前 hwm 一格**——步骤 0 入口校验失败不抽层（零状态变更，既有负例钉住）；步骤 1 抽层之后的失败（页分配/WAL append/apply/flush_to）消费一格 rng 而 hwm 不动，同句柄重试抽下一档——层分配合法但偏离"从未失败"参照流（内存孪生校验后无失败点，不产生此分叉）；重开经 skip-ahead（恰 hwm 次抽取）重新同步参照流。处置：insert rustdoc 补 **Err-after-draw** 段立文（纯文档闭合，零代码变更）;lib 148 无回归、doc 绿

## Stage D(M5)：崩溃测试 harness + §11.3 审计

**状态**:🚧 进行中——slice 1(audit.rs + redo txn_id 前置门)✅ 已 commit(0675328);slice 2(mem::forget 窗口矩阵 + flush_to 末边界 P1)✅ 已 commit(caf8f22);slice 3(SIGKILL 崩溃轮次 + 四轮终审:活引擎锁钉/v1.55 恢复/rounds≥1 响亮/warnings 钉)✅ 已 commit(12154e1);slice 4(§11.3 ② 恢复后召回门)✅ 落码 + 主线验收 + agent-23 对抗审查 PASS(1 P3 当轮修复)(2026-09-23):**post-recovery recall@10 = 0.9990,与 M4 内存门逐位同值**、release 两测 88.9s 全绿、ci.yml recall-gate job 注册落地;未 commit——等用户终审确认,message 前缀 `PHASE2-M5-StageD`

### slice 1 交付内容（§11.3 审计 + ④ 补漏，2026-09-21)

1. **audit.rs（新建，pub)**:§11.3 恢复后审计——不信句柄缓存（meta 重读、链重走 `check_dir_chain`、条目逐条重读；冷路径逐节点重 pin，不物化全图邻接）。断言覆盖：**a**（前向：目录条目 → 占用槽且在界内；端点：被引 id < 链导出 hwm)、**b**(level-L 边目标 top_level ≥ L)、**c**（空图 ⟺ entry_point=INVALID ∧ max_level=0;entry_point < hwm;top_level(entry_point) == max_level——v1.8/§8.3① 弱化口径，隐藏高层节点计 `hidden_high_level_count` 不拒绝）、**d/e**（可求值性归约：post-hoc payload 同一性不可求值——§7.2 条目不存 node_id；残余 = **映射唯一性**（无两条目同指 (page,slot))+ 占用性，payload 级同一性由 redo 期 LSN 序承载）、**f**（目录条目目标页 = PAGE_TYPE_NODE——slice 3 终审 P3-A 登记的缺口闭合）;**度数 cap** 经 `neighbor_iter` 的 checked_count 顺带承载（count > 预留容量即 Corrupted)。**§8.3⑤ 统计不阻断**:INITIALIZING 幽灵（4–5 窗）、孤儿条目（3–4 窗，引用页全槽遍历 − 映射集）、tombstoned(M5 无生产者，M6 语义，只计数）
2. **apply.rs `slot_count`**:pd_lower 钳制与 read_lp 同纪律的槽位计数读器（孤儿扫描的遍历界）
3. **redo.rs ④ txn_id 前置门（补漏）**:`require_utility_txn` 单点，七 handler 顶部各一调用（拒绝先于 decode 与任何页触碰）——coding-plan 曾虚报"④ 已在 Stage C"，实未落地；本 slice 闭合**实现缺口**(§11.3 ④ 为既定规范，非协议修订）
4. **`HnswIndex::audit` 薄方法**（委派 audit_index(meta_page_id)，审计不信句柄缓存）+ lib.rs 导出（`pub mod audit` + `pub use audit::AuditReport`)
5. **测试 +5**(lib 148→153):`audit_clean_graph`(200 节点真插入路径，报告逐字段精确断言）、`audit_empty_graph`（空图报告:entry_point=INVALID、计数全零）、`audit_counts_initializing_and_orphans`（孤儿与映射幽灵分别计数不重叠）、`audit_negative_matrix` 九连负例（f / a 前向 / a 端点 / b / c / 弱化不变量 / d-e 重映射 / 未排序 / 自环，fragment 全钉死，直调 audit_index 绕开 open 防线）、redo `handlers_reject_transactional_records`（七种记录 txn_id=7 → Err 含 fragment 且目标页字节不变——拒绝先于变更）

**slice 1 验收**:agent-21 落码、主线 diff 逐行验收 + 全量亲跑（207 绿 / 147 绿 / clippy / fmt / doc)。**agent-21 偏离裁决两桩（主线认可）**：映射唯一性用 BTreeSet 而非 HashSet(crate no-HashMap 纪律，仅成员判定无迭代序暴露，语义等价）；孤儿不重复计入 initializing_count（字段语义无重叠——孤儿未映射，initializing 只计映射幽灵）

**slice 1 对抗审查回流（2026-09-21,agent-23 verdict **PASS**,2 P3 当轮闭合，均为一行级口径立文）**:**P3-1**——audit_index 对 open-repair 前态（§8.2 6–7 窗：hwm>0 ∧ entry_point=INVALID）会被 c 条拒绝，而该残态**合法**(open-repair 存在的全部理由）；层序 redo → open（修复）→ audit 下无害，但 pub API 未立文时"恢复了没 open 过"的调用会被误拒——模块头新增 Consumption premise 段 + audit_index rustdoc 前置行闭合。**P3-2**——孤儿扫描只覆盖目录引用页：3–4 窗孤儿若独占新分配页（该页无任何映射条目）则漏计（低估方向，§12 泄漏量化喂 M6 vacuum);orphan_entry_count 字段 rustdoc 补 referenced-pages-only 口径，全页分配器扫描评估后登记不做（审计走索引不走存储文件）。**探查为净（下轮勿重复）**：负例九连各自只触发目标分支（neg-b 的 c 条先行通过不掩码）;pass2 的 top_levels[nb] 索引有 a 端点检查先行无 OOB 通路；txn 门 7 调用点齐、在 pd_lsn 守卫前不影响合法流幂等（合法流恒 INVALID);slot_count 钳制与 read_lp 同纪律（含空页 → 0)；干净图 hidden_high_level==0 推理成立（max_level 只升不滞后）;d/e 归约论证成立。验证：lib 153 绿、clippy/fmt/doc 绿（主线亲跑）

**slice 1 主线终审回流（2026-09-21，与 agent-23 攻击面不重复——攻跨模块契约引用）**:**1 P2 属实修复**：graph.rs 的 GraphAccess trait 契约（slice 2 终审 nano-1）明文引用"§11.3 open 后审计"为存储向量有限性的保证方之一，而 audit 实现只读 state 字节与邻接、**从不校验向量内容**——引用为虚；页无 checksum,bit-rot 的 NaN/±inf 分量会直达搜索路径 Cand::cmp 的 panic。修复：audit pass 1 补存储向量校验（全分量有限 + cosine 零向量拒绝，§5 入口规则的存储侧镜像；页已 pin，边际成本 = 内存带宽扫描），引用自此为真。**测试 +4**(lib 153→157)：存储向量 NaN 注入拒绝（bit-rot 注入经 pg-storage 的 LP 布局属主 `decode_line_pointer`，不重推导布局）、cosine 零存储向量拒绝、**弱化不变量的接受侧钉**（合法 §8.2 6–7 窗残态：node1 全连通但 top_level=1 > max_level=0 → audit 通过 + hidden_high_level_count=1——此前只钉了拒绝侧）、**孤儿扫描口径行为钉**（未引用页上的孤儿计 0——对抗审查 P3-2 登记口径的钉死）。验证：全套件 **211 绿**(157 lib + 3+5+2+1+3+40)、clippy/fmt/doc 绿（主线亲跑）

**slice 1 主线终审二轮回流（2026-09-21，攻击面：状态机合法性 + 一轮新代码的判别力）**:**1 P3 属实修复**——一轮登记的"tombstoned 只计数不拒绝"口径过宽：`tombstoned ∧ ¬LIVE` 在任何合法记录流下不可达（Tombstone funnel 前置要求 LIVE、PublishLive 只置 LIVE 位、INITIALIZING 不可被 tombstone——M6 语义下同样成立），纯页腐败才产得出；audit 补状态机合法性拒绝（Corrupted,fragment "tombstoned but not LIVE")，模块头口径同步收窄（tombstoned ∧ LIVE 仍只计数）。**测试 +1**(lib 157→158):`audit_rejects_tombstoned_but_not_live`（经纯应用原语注入——funnel 的 LIVE 前置不入 apply 层，位可落，正为腐败替身）。**探查为净（下轮勿重复）**:hwm 的 `id as u32` 截断面不可达（链导出 hwm 受真实页数约束，check_dir_chain 的 ordinal 连续断言逼腐败者真供 40GB 目录页）；邻居重复 id 被严格升序检查覆盖；u32::MAX 邻居被 a 条覆盖（nb ≥ hwm)；孤儿条目不校验向量（不可达即无关，口径一致）；链型互指腐败被 check_dir_chain 页型断言覆盖；④ 门与 FPI 记录无交集（FPI 非 HNSW handler 类）。验证：全套件 **212 绿**(158 lib + 3+5+2+1+3+40)、clippy/fmt/doc 绿（主线亲跑）

### slice 2 交付内容(mem::forget 窗口矩阵,2026-09-22)

1. **设计裁决**:§11.1/coding-plan 的 InsertState stepper 为条件句("多步协议若需暴露内部步骤")——HNSW insert 刻意单体(§8.4 不立 CLR/tracker 等价物),改采**故障注入栅栏**:窗口残态由真实生产 insert 产出,对手工构造零漂移
2. **index.rs 探针(test-only)**:ProbeMark 九变体(doc hidden;NodePageInit/DirPageInit/DirLink/NodeInit/DirAppend/NeighborEdge{level,shrank}/OwnList{level}/MetaUpdate/PublishLive)+ ProbeState(RefCell;marks/crash_after/logging)+ probe_marks/probe_clear_marks/probe_set_crash_after/probe_set_logging 访问器 + barrier——到界先 flush_to(lsn) 再 Err "crash probe"(崩溃可见性=持久前缀;LsnClock::current()=下一未分配 LSN=末记录末尾偏移,flush_to 取等合法);insert 的 9 类追加边界、10 个插桩点(NodePageInit 两个分支各一),记录序列与语义零改动(alloc_* 签名不动)
3. **矩阵抓到的真 bug(已修)**:open() 的 current_node_page 解析用"链尾页+(hwm-1)%813"——空链尾残态(§8.2"2 后 3 前"窗口,DirLink 后崩溃)下 dir_entry 越界、open 响亮失败;修为 `pages[(hwm-1)/813]` + `(hwm-1)%813`(与 PagedGraph::resolve 同公式,index.rs 注释立文)。`window_empty_linked_tail` 对该修复承重(旧代码下 recover 必红)
4. **tests/m5_insert_crash.rs(新建,876 行)**:13 枚 = §8.2 表 10 行(1–2 行拆节点页/目录页孤儿两枚、6–7 行拆隐藏高层/首节点修复两枚)+ probe_log_shape 确定性钉(seed 0xC0FFEE 前两抽 [0,0] 的精确 mark 序列)。模式:目录 A 探针发现(全程 marks 日志)→ 目录 B 同序重放(逐 insert marks 相等 sanity 钉决定论前提)→ crash_after 触发 → mem::forget(engine+index)模拟 kill -9 → open_with_redo_handlers + open + §11.3 audit → 行断言(孤儿/幽灵/hidden 计数、未发布 NodeId 复用、search 逐位稳定或合法性零容差距离重算)→ 二次 forget 重开证重放幂等(两次报告相等)

**slice 2 验收**:agent-21 落码(2h 超时一次,resume 续跑完成)、主线 diff 逐行验收 + 全量亲跑(225 绿 = 158 lib + 13 新 + 其余不变;clippy -D warnings / fmt / doc 绿)。813 填充两测(orphan_dir_page/empty_linked_tail)以 dim=4 + m=2/m_max0=4 压时,全矩阵 13 枚 ~22s

**slice 2 对抗审查回流(2026-09-22,agent-23 verdict **PASS**,1 P3 当轮修复 + 2 nano)**:**P3-1(生产路径 marks 无界增长)**——barrier 在 crash_after=None 时仍 borrow_mut+push,长寿命句柄 1M insert ≈ 16–24MB 常驻,与"生产零行为变化"声称不符;修复:ProbeState 加 logging 门(默认关),barrier 在"未布防 ∧ 未开日志"时纯 no-op 分支,声称由虚转真。**nano①**——RefCell 使 HnswIndex 变 !Sync:struct rustdoc 点名(Send 保持,与 §8.4 单线程前提一致);**nano②**——OpenOutcome 无显式修复信号(可见状态即信号)登记为设计选择。**探查为净(下轮勿重复)**:open() 修复公式在 check_dir_chain 不变量(ordinal 连续、count∈[0,813])下索引恒在界内(空尾/hwm=0/腐败链均有兜底);barrier borrow_mut 作用域先于 flush 释放,无 RefCell 重入;13 枚与 §8.2 表逐行对应、victim_pick 非平凡(幽灵行要求同 insert 有边、shrink 行要求被 shrink 边非末条);recover_twice 报告相等为确定性断言(append 同步 write,fsync 仅 OS 崩溃语义——同进程二次重放必见首轮修复记录;v1.53 终审修正);DataDirLock reclaim 分支放行同进程 stale lock,13 枚同进程互不干扰;probe_log_shape 的 seed 声称经探针实测属实。验证:lib 158 + m5_insert_crash 13 绿、clippy/fmt/doc 绿、全套件 225 复跑绿(主线亲跑)

**slice 2 主线终审(2026-09-22,攻击面与 agent-23 不重复:harness 级 WAL 并发面 + 窗口覆盖完备性)**:① **mem::forget 泄漏 engine 的 WAL worker 与二次重开的同文件并发面——探查为净**:`WalWriter::append` 在状态锁内同步 `write_record_to_segment`(wal/writer.rs:266,字节即时落文件),worker 的定时/批量路径只 **fsync**(writer.rs:564-600, dup 句柄、fsync 作用于 inode 不写字节);被 forget 的 engine 不再收到新 append,其泄漏 worker 至多对同 inode 多做幂等 fsync,与二次重开的 writer 无写字节交错——harness 无 WAL 竞争,同结论适用于 btree_split_crash 同型 harness。② **窗口覆盖完备性**:"8 后 flush 前"(PublishLive 已 append、成功边界 flush_to 未执行)非窗口表缺行——崩溃可见性 = 持久前缀(§8.1②),PublishLive 未持久 ⟺ 7–8 行残态,被 `window_meta_before_publish` 吸收;持久则等同成功(合法可见)。③ **措辞修正一处**:slice 2 对抗审查段的"recover_twice 修复记录已/未 flush 两路径"不精确(①的同步 write 事实下同进程重放必见修复记录,断言系确定性),已改并回改 coding-plan v1.52 同行。零代码变更。

**slice 2 主线二审 + agent-23 二轮回流(2026-09-22,均 verdict PASS,2 P3 + 2 nano 当轮闭合)**:**主线二审**——① P3:discover 的目录 A 泄漏(`let _ = crash(lab)` 丢弃路径,12 枚窗口测试各漏一个完整数据目录);修复:Discovery 携带 dir 字段、run_window 采收后即清。② nano:recover() 静默丢弃 open warnings,补断言。**探查为净**:崩溃受害者抽层不落盘、重开 skip-ahead 恰 hwm 次、续插重抽同层(与"未发布=未分配"一致);barrier 仅触发时 flush;m=2 无溢页面。**agent-23 二轮**——① **P3-1(续插后无二次审计)**:四枚 NodeId 复用行续插后图状态未钉;补续插后 audit(node_count/live==victim+1、initializing==0、hidden==0;orphan_entry 行 orphan==**1**——孤儿条目续插后仍存留被计,§8.3⑤ 记账钉死)。② **P3-2(edge_count 零断言)**:run_window 采受害者前 pre_report 基线 + edge_delta 辅助(反向边 +1、shrank 净 0),ghost_mapping(Δ=0)/partial_backward_edges(前缀恰 1 边)/shrink_interleave(前缀 #边−#shrink)/own_lists_empty(全部反向边)四行钉精确 edge_count——四行实测全绿,反向验证了 audit 边遍历通路与 insert 记录语义的边际计数一致;含自身层写入的两行(mark 不带列表长度)登记不钉精确值。**nano×2**:fresh_dir 同名残目录理论面(登记);probe_log_shape 反向判别力 = 协议形状钉(既定口径)。**探查为净(下轮勿重复)**:barrier Err 传播的资源态(9 点均在 apply+stamp 后,guard 正常 Drop,句柄必被遗忘);"crash probe" fragment 在 pg-am-hnsw 之外零命中(pg-engine 消费点 engine.rs:1449-1458 为透传);DirLink barrier 触发后的句柄残态与真实崩溃一致;fresh_dir 并发唯一性成立。验证:m5_insert_crash 13 绿、clippy/fmt/doc 绿(主线亲跑)

**slice 2 终审三轮(2026-09-22,用户审查回流:1 P1 系统性预存 + 2 nano,当轮闭合)**:**P1(flush_to 边界语义 doc/impl 偏一,预存系统性)**——flush_to 文档承诺"LSN ≤ lsn 的记录已 fsync",但 synced_lsn 只落记录末边界、append 返回起始 LSN,波次/重开后第一条记录的 flush_to(起始) 恰好早退,记录自身未 fsync;真 OS 崩溃才可观测(同进程/子进程 harness 页缓存恒可见),commit 路径后果 = 崩溃窗内恢复判 aborted 而客户端已见 committed。修复 = 全库统一末边界:flush_to rustdoc 前缀语义立文 + 钉测试(pg-storage)、CheckpointEnd flush 改末边界(checkpoint.rs)、逐出守卫条件 < 改 <= 且目标改 current_lsn()(buffer_pool.rs)、commit/abort 改 flush_to(start+record_size)(manager.rs,CommitWal trait 不动,commit_hard_order 断言改钉末边界)、insert 成功边界与 probe barrier 统一 current_lsn()(index.rs,barrier 去 lsn 形参——"同函数两种形态"线索消除)。**nano×2**:测试行数 756→876;"9 个 WAL 追加点"修正为 9 类边界/10 插桩点(NodePageInit 两分支)。验证:wal::writer 17 绿(含新钉)、commit_hard_order 4 绿、pg-am-hnsw lib 158 + 窗口矩阵 13 绿、全 workspace 回归、clippy/fmt/doc(主线亲跑)

### slice 3 交付内容（SIGKILL 崩溃轮次，2026-09-23)

1. **crates/pg-engine/tests/m5_hnsw_crash_rounds.rs（新建，四轮终审后 520 行）**:m2b_crash_rounds 模式的引擎级真 SIGKILL 轮次——父进程 spawn 测试二进制自身为子（`M5_CRASH_CHILD=1` 门控），子进程经引擎公共 API(create_hnsw_index → open_hnsw_index → hnsw_insert ×120+below(60)，每 47 次一 checkpoint,NodeId 稠密钉）跑确定性 insert 流，每次 insert Ok 后原子重写 expectation.txt(MODE/OPS/OID,tmp+sync_all+rename)；偶数轮 kill 于 ready-to-die 后（full)，奇数轮杀在 OPS ≥ 30+(round%60) 进度点（mid)。`M5_CRASH_ROUNDS` 默认 25(CI，随 pg-engine 既有 test matrix 跑，无专用 job——v1.1 事实口径）、1000 验收手动。
2. **父进程验证集**:stale lock 删除（m2b 先例）→ Engine::open(redo 重放）→ OID 目录解析 → open(warnings 空钉）→ **§11.3 audit 每轮必过**;full 模式 = 计数全等（node_count/live==n、三类残态与 tombstone 全 0)+ **内存 Hnsw 孪生位级比对**(vector_at 序无关纯函数父子逐字节一致，4 查询 × k{1,5,15} 的 (NodeId,dist.to_bits()) 序列逐位等，§11.1 同平台口径）;mid 模式 = 前缀耐久（live/hwm ∈ {n,n+1}、hwm−live ≤ 1)+ 残态上界（initializing/orphan/hidden 各 ≤1、tombstoned==0)+ 可达残态一致性钉（ghost⟹hwm=n+1、orphan⟹hwm=n、hidden⟹ghost——单在飞 insert 的全部可达残态形）；零残态仍做孪生比对（m=live，含"insert 已耐久、expectation 未写"的 n+1 形），有残态只做功能 sanity（幽灵半边连边合法偏离任何干净重放，模块头立文）。selection 按种子奇偶交替覆盖 Heuristic/Simple 双路径。
3. **主线实测**:25 轮 74.7s 全绿（~3s/轮）;13 奇数轮残态分布 = **10 幽灵**（杀在 DirAppend 后 PublishLive 前的在飞窗）+ 1 零残态 live=n+1(expectation 竞态形）+ 2 干净；**orphan/hidden 未命中**（窗口窄：孤儿 = NodeInit→DirAppend 微窗，hidden 需 level>max 的在飞 insert——slice 2 窗口矩阵已确定性覆盖这两类，如实登记非缺口）。

**slice 3 验收**:agent-21 落码（两次 2h 超时——原因为 25 轮全量跑的等待，非卡死；主线接管计时实测后排除了性能疑点）、主线 diff 逐行验收 + 全量亲跑（25 轮 74.7s 绿、fmt 后 4 轮复跑绿、**release 档 4 轮 8.3s 冒烟绿**（验收命令的真实形态，~2s/轮，1000 轮 ≈ 33min 与 m2b 估算同量级）、clippy -D warnings / fmt 绿）。**主线独立二轮（用户请求，攻击面与前两轮不重复）**:checkpoint 邻域命中观察（round 17 target=47 恰等于 checkpoint 点 i=47,kill 落在 checkpoint ±1 操作邻域；**无 checkpoint 内 marker，前/中/后不可判定——如实登记为"邻域命中"而非 Begin/End 之间的实证**；奇数轮 target ∈ [30,89] 跨 i=47,checkpoint 前/后两 kill 区域均有轮次覆盖）、轮次间状态隔离（engine 先于 TempDir drop，无 slice 2 同型泄漏）、catalog 行耐久先于 kill 点、kill 不可能落在 create/open 期间、mid sanity 下界论证（entry point 恒为旧入口、已完成前缀图连通）、full 模式 kill 点为静止态——其余全净。

**slice 3 对抗审查回流（2026-09-23,agent-23 verdict **PASS**,1 P3 当轮闭合 + 2 nano)**:**P3-1({n,n+1} 上界的时序论证环境相关）**——模块头原称"every child op costs several fsyncs"，实为恰 2 次（§8.1① WAL flush + expectation sync_all)；上界成立的真正前提 = 单次 insert+expectation 周期 > 2ms 轮询窗，真实磁盘恒成立（实测 ~ms 级），亚毫秒 fsync 环境（tmpfs/极快 NVMe）单窗可容多次 insert → 界可破。处置：模块头改精确口径立文（含放宽界/慢轮询两个旋钮；m2b 同前提，接受不修码）。**nano①**:sync_all→rename 之间被杀遗留 expectation.tmp，父只读 .txt，无害（注释立文）;**nano②**：子进程 stdout/stderr 置 null,panic 只能靠父 120s 超时定位（m2b 同形，登记不改）。**探查为净（下轮勿重复）**：零残态⟹完整前缀（八步序任何中点必留三类残态之一，twin(live) 比对对象正确）;full 模式 hidden==0 恒成立（was_empty 首节点无条件 MetaUpdate + checkpoint 截断两形态）；期望文件读竞态干净（rename 原子、缺目录 fsync 仅 OS 崩溃语义相关）;checkpoint 不动 rng 流（open 按链导出 hwm skip-ahead 重推）;NodeId 稠密钉无误杀面；target ≤ 89 < 最小 op_count 120;mid sanity hits.len()==5 由 live ≥ 30 保证。

**slice 3 用户终审三轮（2026-09-23，用户请求复核，2 nano 当轮闭合 + 1 nano 登记）**:**nano①(hwm 双源未交叉钉）**——mid 模式的一致性钉用句柄 `index.hwm()`(open 时 DirChainInfo 导出），而 audit 内部不变量用 audit 自己重走链导出的 node_count，两个独立链遍历各信各的、漂移不红；verify 在模式分叉前补一行交叉钉（`report.node_count == index.hwm()`,open 与 audit 之间零变更，任何分歧即 bug)。**nano②**:`spawn_child` 的 `--nocapture` 是死参数（子进程 stdout/stderr 已 Stdio::null)，摘除。**登记不改（m2b 先例）**:`M5_CRASH_ROUNDS` 非法值静默回退 25（测试 env var,m2b 同型；M4"响亮失败"纪律适用于产品面）。**探查为净（下轮勿重复）**:open-repair 首节点修复窗在本 harness 不可达（target ≥ 30 ⟹ 首 insert 早已完成，slice 2 已确定性覆盖该窗）;entry_point/max_level 由 audit c 组 + 孪生位级比对行为性覆盖；edge_count 不另钉（位级比对是更强断言）;checkpoint i=94 仅 even 轮经过（target ≤ 89)，属覆盖性质观察非缺口；`M5_CRASH_CHILD=1` 误设时 child entry 缺 DIR 响亮 panic。验证：fmt 绿、6 轮 17s 复跑绿（主线亲跑）;stage_spec 本段同步。

**slice 3 用户终审四轮（2026-09-23，外部 review verdict FAIL,**1 P1 + 2 P2 + 2 P3 全部属实**，当轮闭合）**:**P1（偶数 full 轮并未 SIGKILL 活引擎）**——`run_child` 返回后才写 ready-to-die,Engine/HnswIndex 随作用域结束析构，`DataDirLock::drop`(data_dir_lock.rs:99-105）删锁；外部探针实证"marker 在、子进程活、lock 已无"——12 个偶数轮杀的是引擎已拆除的进程，文档声称的活引擎 SIGKILL 为虚。修复：marker + 无限等待移入 `run_child`（改 `-> !` 契约，注释立文"引擎必须在作用域内直到 kill")，并补**锁存在性钉**(kill 后 lock 必须在——SIGKILL 无 Drop，锁在 = 活引擎被杀；该断言把 P1 形态焊死不可回归）。**P2-a(coding-plan v1.55 被覆盖）**:v1.56 落码时 Edit 误替换而非追加，v1.55(flush_to P1 修复史）丢失；从 git 恢复 v1.55 原行并重新追加 v1.56，零信息损失。**P2-b(checkpoint 实证声称不成立）**:round 17 target=47 恰等于 checkpoint 点，但无 checkpoint 内 marker,kill 在前/中/后不可判定——二轮回流段的"实证覆盖 Begin/End 之间"改为"邻域命中"如实口径；不加 checkpoint 内故障注入（窗口矩阵归 slice 2 职责）。**P2-c(M5_CRASH_ROUNDS=0 静默绿）**：实测 0 轮 0.00s 全绿 vacuous pass；改响亮失败（非法值 panic、rounds ≥ 1 断言）——与 m2b 静默回退先例分岔，登记理由（vacuous green 比响亮失败更糟）。**P3-1**:verify_round 的 warnings 空钉此前是虚声称（`.index` 丢弃 warnings)——补显式断言 + 漂移理由注释。**P3-2**：行数引用 488→520（四轮修复后实测）。验证：全量 25 轮复跑绿（含锁钉生效）、fmt 绿（主线亲跑）;coding-plan v1.57 同步。

### slice 4 交付内容（§11.3 ② 恢复后召回率门，2026-09-23)

1. **crates/pg-am-hnsw/tests/m5_recall_after_recovery.rs（新建）**：三阶段崩溃形态——建半段（5000)→ mem::forget 崩溃（无 checkpoint)→ redo 重开 → 续插至 10000(NodeId 稠密钉，skip-ahead 重同步在位）→ audit 精确钉 → 采崩溃前查询答案 → 再崩溃 → 重开 → audit 精确钉（node_count/live=10000、三类残态与 tombstone 全 0)→ 100 查询逐查询 `(NodeId, dist.to_bits())` **位级相等**（恢复对检索行为零改变）+ recall@10 ≥ 0.98(§11.3 ② 硬门，冻结 M4 参数 M=16/m_max0=32/efC=200/ef=64/seed=42/L2，与内存门同参可比）。
2. **常驻伴随 synthetic**(800×8d MixtureGen，本地 brute-force 真值）：同三阶段形态，松阈值 0.90——无数据集矩阵 job 不做纯 skip 占位（recall_siftsmall 同纪律）;**强钉是位级前后相等，非 recall 数**。
3. **CI 注册落地（coding-plan 清单 #11)**:ci.yml recall-gate job 新增 `Post-recovery recall hard gate (M5)` 步（`M4_REQUIRE_DATASET=1` 步骤级 env，与 recall_siftsmall 同 job 同触发，YAML 校验通过）——§11.3 ② 自此在 CI 有覆盖，不重演 M4"绿但没跑"。

**slice 4 验收**:release 两测全绿 88.9s（主线亲跑 ×2);**post-recovery siftsmall recall@10 = 0.9990，与 M4 内存门（0.9990）逐位同值**——恢复对检索质量零损耗的实测证据；synthetic 0.9700 ≥ 0.90。fmt/clippy 绿。

**slice 4 对抗审查回流（2026-09-23,agent-23 verdict **PASS**,1 P3 当轮修复 + 1 P3 登记 + 2 nano)**:**P3-1（临时目录从不清理）**——每次运行在 /tmp 累计 ~40MB（页 + WAL)，注释自称与 m5_insert_crash 同模式却未兑现清理半边；修复：phase 3 末 shutdown + remove_dir_all（实测零残留）。**P3-2（证明结构非对称，登记不改码）**:pre_crash 答案采于第一次恢复后的索引，位级相等严格证"第二次恢复幂等"，第一次恢复正确性由 audit（结构）+ recall 阈值背书——≤1.9pp 松弛内的稳定劣化理论在覆盖外；实测 0.9990 逐位锚定实际风险近零，收紧阈值会引入 flaky，否决。**nano①**:M4_REQUIRE_DATASET 非 "1" 值静默 skip——与 recall_siftsmall 既有口径逐字一致（NotUnicode 已比旧文件更严，响亮 panic)，登记不改。**nano②（盲区登记，不加）**:"恢复过程自身被杀"(kill-during-redo、修复幂等性的再崩溃形态）本文件未覆盖——后续候选。**探查为净（下轮勿重复）**：本地 l2_squared 与 Metric::L2 同累加序同 f64 提升、(dist,id) 排序与 ivecs 原序口径自洽；三文件同时存在性门、长度钉、recall_at_k 自带完整性校验；recover() 两调用点均为已完成建图、精确钉无合法误杀形态；fresh_dir pid+counter+tag 并发唯一；mem::forget 同进程 stale lock 由 DataDirLock reclaim 分支刻意放行；ci.yml 步骤级 env 不外泄、位于 fetch/cache 之后、--release 口径与测试头注一致。

**slice 4 主线终审（2026-09-23，用户请求 review，攻击面与 agent-23 不重复）**:**P3-2 实质闭环**（对抗审查登记项）——原证明结构里 pre_crash 答案采于第一次恢复后的索引，位级钉严格只证"第二次恢复幂等"；补**未崩溃孪生位级钉**(phase 3 末：内存 Hnsw 同参数（16/32/200/64/seed 42）同向量流重放，全部 100 查询 + synthetic 20 查询与恢复后答案逐位等），两次恢复自此都锚在从未崩溃的参照上——并在 **10k 真实数据规模**首次实测跨形态（页驻 ↔ 内存）位级 parity（此前最大 950/150 节点），零分歧，recall 仍 0.9990。**debug 档计时实测**（新数据点）：两测 349.9s(twin 钉约再 +1 分钟）——本地带数据集跑 debug 全套件的成本；CI 矩阵无数据集必 skip、recall-gate 走 release，不受影响；登记不改码（m2b crash rounds 25 轮 debug 同量级先例）。**nano**:phase 2 续插后的 audit 只钉 node_count 未钉全套字段（残态由 phase 3 recover 的全钉兜底，登记）。验证：release 两测 114.4s 全绿（含孪生钉）、debug 两测 349.9s 全绿、clippy -D warnings / fmt 绿（主线亲跑）;coding-plan v1.59 同步。

**slice 4 终审四轮（2026-09-23，用户请求再 review，主线独立审 + agent-23 第四轮对抗审查，双 verdict **PASS**，零 P1/P2/P3,3 nano 登记不改码）**:**nano①（口径登记）**——位级钉比较查询输出 `(NodeId, dist.to_bits())` 而非全图拓扑；理论可存活的边级劣化（过 audit、不改查询答案、recall 达标）由审计（结构）+ recall（质量）+ Stage C slice 3/4 拓扑对拍（N=200/900 位级）组合兜底；本文件定位 = §11.3 ② 召回门，接受；10k 全拓扑对拍列为可选增强。**nano②（有意行为）**——phase 3 清理（shutdown + remove_dir_all）仅成功路径执行，断言失败时 panic 残留 ~40MB 现场——失败调试所需，登记不改。**nano③（CI 登记）**——recall-gate 无 timeout-minutes（默认 360min ≫ 需要，沿用既有形状）;M4 门第一步失败时 M5 第二步被 `if: success()` 默认跳过（job 已红无假绿，仅失诊断信号）——可选 `if: always()`，非必须。**第四轮亲验为净（下轮勿重复）**：假绿面无退化相等路径/阈值方向正确/无早退，"四次恰同值"是确定性预期；孪生钉同参同种子由共享 Cfg 值对象代码级保证、ef 两侧显式 Some(64);mem::forget 可见性模型与进程崩溃一致；两测试 tag/COUNTER/pid 隔离；CI 步骤级 env 合并不遮蔽；文档与 371 行实现、ci.yml、实测数字（0.9990/0.9700、release 88.9~114.4s、debug 349.9s）逐字一致零漂移。零代码变更，无需复跑；coding-plan v1.60 同步。

**slice 4 终审五轮（2026-09-23，用户终审 1 P3，核实属实当轮闭合）**:**P3-1(synthetic 真值重复实现）**——本地 `l2_squared` 的"crate-private 故重写"理由只对 enum 方法成立，`distance::l2_squared` 是 pub 自由函数（`Metric::L2` 即委派它）；两份实现今日位级同，但 crate 累加纪律变动时真值与索引度量静默分叉、仅靠 0.90 松阈值兜底。修复：删本地 fn，导入 `pg_am_hnsw::distance::l2_squared` + `.unwrap()`（白得 validate_pair 形状/有限性校验），注释立文"真值永不与索引度量分叉"。验证：fmt / clippy -D warnings 绿、release 两测复跑（主线亲跑）;coding-plan v1.61 同步。

## Stage E(M5)：M5 收口（30s 恢复实测 / benchmarks / 覆盖率 / 归档 / 出口 tag）

**状态**:🚧 待 CI tarpaulin 终判(push 后出报告)+ ⑧ 出口 tag(待用户确认)——① 恢复 <30s 实测 **PASS**(首测 27.99s 2026-09-23;终审修复后复跑 **27.66s/30s** 2026-09-30,重放窗口记录数实测 2,215,451)（含 flush 批量修复 + 两轮审查）;② benchmarks.md 落盘并回填完毕(复跑实测 2026-09-30)；③ 1000 轮验收 **1000/1000 绿**;④ 对抗审查逐轮执行（①两轮双 PASS + 2026-09-29 终审轮，见下各条）;⑤ 覆盖率**本地预检达标**(TOTAL 行 97.12% ≥ 90%)+ CI 门槛加固（--fail-under 90),**终判待 CI tarpaulin 报告，判项未闭合**;⑥ 全量回归六段全绿；⑦ 归档闭合（见末节逐项对账）。

### ①恢复 <30s 实测（选型 §11.4/§13.2)——harness 与 flush 修复（2026-09-23)

**交付内容**:

1. **crates/pg-engine/tests/m5_recovery_time.rs（新建）**:crash-rounds 同型父子进程 harness——子进程建 BASE 条向量（默认 1M,dim=128,HnswParams::default()+Heuristic，固定种子 42)→ **立即 checkpoint**(§9.2 硬要求的验收落实点：bulk load 完成点显式触发，注释立文"无此调用则 <30s 保证不成立")→ 注入 INCR 增量（默认 100k)→ 原子 expectation(tmp+fsync+rename，携带 BASE/INCR/OID/CHECKPOINT_LSN/FINAL_LSN)→ ready-to-die 后活引擎等 SIGKILL（锁存在性钉同 crash-rounds 纪律）。父进程计时三段：Engine::open(redo 重放在此）→ catalog 解析 + open_hnsw_index → 首个 hnsw_search 返回 k 命中（= §11.4"可查询"终点），总和对预算（默认 30s,M5_RECOVERY_BUDGET_SECS 可覆盖实验用）；计时后 sanity（不计入预算）:audit 精确钉（node_count/live = BASE+INCR、三类残态与 tombstone 全 0、hwm 十字钉）。门控：M5_RECOVERY_BENCH=1 手动/nightly(CI 清单 #7),set-but-not-"1" 响亮 panic（防"绿但没跑");knobs:M5_RECOVERY_BASE / M5_RECOVERY_INCREMENT / M5_RECOVERY_POOL_MB（默认 4096——默认 128MB 池会把 1M 建库变成驱逐基准，非 §13.2 测量对象）。
2. **BufferPool::flush_all_dirty(pg-storage)——探针定位的 P1 性能缺口修复**：两点边际探针（5k/20k 增量）实测 redo 边际 ~0.63ms/insert,100k 窗口外推 ~63s,**§13.2 预算将被 2× 击穿**；临时插桩（replay_wal，测完即还原）定位：426k 记录 read 544ms + apply 174ms,**收尾 flush 9.94s = 80%**——redo 脏页逐页 flush() 每页 write+sync_all(group-fsync 合并只对并发 flush 者生效，顺序循环 = 每页一 fsync ~5.6ms/页）。修复：抽写半段 `flush_frame_write`(claim 脏 epoch → WAL-before-data → write → needs_fpi；不 fsync、不清 flushing）返回 `PendingFlush`（持久化决定义务凭证）;`flush_frame` 保持单页语义（写半段 + 原 group-fsync 块，行为零变更）;`flush_all_dirty` = 批量 write + **单次 sync_all**,flushing 只在批量 fsync 后清（Stage Q H1 不变量保持），失败路径逐 claim 恢复 dirty+rec_lsn anchor+释放 flushing（与 flush_frame 错误路径同型）;loom 双变体同步（状态转移镜像、无 IO)。replay_wal 切换至批量 API;**checkpoint 路径不动**（背景路径，同款 per-page fsync 使 1M 建库后 checkpoint 达分钟级——登记为后续候选，不扩大爆炸半径）。

**验收（全部主线亲跑）**:smoke(2k+500)端到端绿；pg-storage lib **211 绿**(+1 新测试 `flush_all_dirty_persists_every_page`：批量持久化 + 零 dirty 残留 + 干净池 no-op + 重开逐页对内容）;loom feature check 绿；clippy -D warnings / fmt 绿；20k 探针复跑 **12.44s → 2.39s**（重放窗口字节逐位相同 72124080、LSN 区间一致——建库/写路径零变更）,100k 窗口外推 ~12s（预算余量 2.5×)。1M+100k 全量验收跑（含建库 ~小时级）进行中，hero 数字落盘 docs/phase2-m5-benchmarks.md 后本节收口。coding-plan v1.62 同步。

**①首轮审查回流（2026-09-23，主线独立审 + agent-23 对抗审查，双 verdict **PASS**，零 P1/P2/P3,4 nano 当轮闭合）**:**nano-a/b（主线）**——M5_RECOVERY_BENCH=NotUnicode 补 panic 分支（与 slice 4 严格触发一致）；首查 hits.len() 断言改 min(n,10)（极小 smoke 不误伤，300+50 烟测复跑绿）。**nano-c/d(agent-23)**——replay_window_bytes 略小于真实窗口（差 CheckpointBegin/End 两记录，纯打印指标非断言，登记）;flush_all_dirty rustdoc 补"快照时刻脏集"契约段（扫描后新脏页归下一批，并发调用者需自供排他）。**亲验为净（下轮勿重复）**：单次 sync_all 覆盖性、gen 协议不绕过、错误路径 claim/clear 全配对、H1 批量保持、my_gen 移位无后果、eviction 无死锁环、stale frame_id 良性（偏移取 meta.page_id 现值）、loom 镜像、门控/计时/lock/env 传递、文档数字逐字一致。验证：fmt / clippy / pg-storage lib 211 / loom check / 300+50 烟测全绿（主线亲跑）;coding-plan v1.63 同步。

**①二轮审查回流（2026-09-23，主线深查 + agent-23 第二轮对抗审查，双 verdict **PASS**,1 P3 + 3 nano 当轮闭合）**:**P3（主线）**——子进程夭折无检测（stdio 全吞 + 无 try_wait，中途 panic 浪费 12h)；修复：等待循环补 try_wait 快速失败（带最后进度）。**nano-1**——checkpoint 期间 progress 陈旧：checkpoint() 前补进度行。**nano-2（裁决登记）**——4GB 池初始化计入 measured window = 真实 open 成本，benchmarks.md 落盘时分解 pool init / redo replay / batch flush 三段份额。**nano-3（登记）**——undo 尾循环逐页 flush（正确性独立保证，一致性差异不改）。**亲验为净（下轮勿重复）**：批量×单页 flush 双向 H1;"归下一批"真空（recover_inner 启动序，replay 期间唯一脏源 = replay 单线程）;undo 脏页独立覆盖；后台 checkpoint 遮蔽面不存在（生产路径从不启动后台 checkpoint);try_wait 无竞态；文档逐字一致。验证：fmt / clippy / 300+50 烟测绿（主线亲跑）;coding-plan v1.64 同步。

**①全量验收实测收口（2026-09-23 实测，2026-09-29 落盘）**:1M 建库 + 立即 checkpoint + 100k 增量 + 活引擎 SIGKILL → **open-to-queryable 27.99s < 30s,PASS**（余量 2.0s ≈ 6.7%)。分解：Engine::open 27.99s（固定成本 ≈0.46s——4GB 池 524,288 帧初始化，独立探针实测 455.6ms;redo 重放 ≈27.5s，窗口 1,149,520,824 B = LSN 4,450,247,936→5,599,768,760)+ catalog+open_hnsw_index 2.99ms(**含 1.1M 步 skip-ahead 重推**——顺带成为 skip-ahead 实测耗时数据点）+ 首查 1.35ms；预算外 §11.3 全量审计 1.1M 节点仅 659ms（精确钉全过：node/live=1,100,000、三类残态与 tombstone 全 0、hwm 十字钉）。**敏感性如实登记**：余量薄，窗口比 §4.2 估算大 ~4×(checkpoint 后首触 FPI 放大 ~7KB/insert，占窗口 ~70%)；口径只对 checkpoint 后增量窗口成立（§9.2)，断电（页缓存丢失）形态不在承诺内。**写放大实测偏差登记**：建库段 4.45KB/insert ≈ 8.7×（零 checkpoint 零 FPI 的纯逻辑记录），比 §4.2 估算 2.9KB/5.6× 高 1.53×（估算未随规模参数化邻接表更新面）——§4.2 用于否决方案 (b) 的相对比较结论不受影响，绝对值以实测为准。**②docs/phase2-m5-benchmarks.md 已落盘**（机器规格/hero 数字/分解/写放大/敏感性/复现命令；1000 轮与 M4 门复跑标注待回填）。验证：全量验收跑 exit 0（主线亲跑输出）;coding-plan v1.65 同步。

**③1000 轮验收首轮红根因闭合（2026-09-29，如实登记）**：首跑 FAIL（详情被 tail -5 截断，教训登记：长跑验收全量落日志）；复跑 FAIL 于 round 521:k=5 查询仅 1 命中（live=71)。**确定性窗口探针实证根因**:§8.1 步骤 5（他人邻表，占 insert 追加边界的 18/23）内崩溃 → 幽灵有入边、空出边 → 查询下降走入即被困（beam={ghost})。合法残态非腐坏（幽灵有真向量、§8.1③ 合法答案、审计通过；slice 2 矩阵早已用 assert_hits_legal 钉过这些窗口，crash-rounds 的 exact-k 断言才是异常）。**处置（零生产代码变更）**:mid 模式 sanity 改"非空 + 命中 < hwm";crash-rounds 模块头立文陷阱形态；新增常驻回归 m5_ghost_trap.rs（两枚：无入边幽灵不可达 hits=[5,5] / 首个 NeighborEdge 后陷阱 hits[0]<5 而 hits[1]=5);M6 候选登记：步骤 5↔6 对调（own lists 先行可消除陷阱，归 M6 幽灵回收协议评估，M5 冻结不动）。验证：新测试绿、25 轮复跑绿 54.6s、fmt/clippy 绿（主线亲跑）;1000 轮第三跑进行中；coding-plan v1.66、benchmarks.md §4 同步。

**③收口（2026-09-29)**:1000 轮崩溃验收第三跑 **1000/1000 全绿**(2274.5s,exit 0,主线亲跑）——ROADMAP 2b"随机 kill -9 × 1000 次，图结构语义一致"验收达成；benchmarks.md §4 已回填（三跑耗时与首红登记全量在案）;coding-plan v1.67 同步。

**⑤覆盖率本地预检(2026-09-29;终判待 CI tarpaulin 报告,判项未闭合)**:本地 llvm-cov 预检（判定以 CI tarpaulin(Linux）报告为准——ci.yml:143 立文 ptrace 限制）。首测 TOTAL 行 96.93% 达标；paged.rs 84.68% 偏弱，逐行核查为 resolve/with_node 腐坏响亮失败臂（§8.1③ 契约无直测）——按 M4"构造触达"政策补 3 枚 cfg(test) 直测（出链 id / 非目录页 / 目录条目指向 META 页）:**paged.rs 行 84.68%→97.08%、regions→94.53%,TOTAL 行 96.93%→97.12%、functions 91.19%,lib 158→161 绿**。**登记**:concurrent_save_same_target_with_concurrent_load 在插桩下前提不成立必红（非插桩恒绿）,llvm-cov 以 --skip 排除（零测试改动）;CI tarpaulin 下同型仪器化环境行为待 push 后复核。coding-plan v1.68 同步。

**⑥全量回归收口（2026-09-29，主线亲跑）**：六段连跑全绿——fmt --check / clippy --workspace --all-targets -D warnings / doc -D warnings / recall 双门（M4_REQUIRE_DATASET=1:recall_siftsmall **0.9990** ≥ 0.98 逐位同值、m5_recall_after_recovery 门 PASS)/ workspace debug 全套件 0 失败 / workspace release 全套件 0 失败。**criterion smoke 复跑发现 bench-nightly 命令形式实质破损（P2，新发现）**：合同命令 `cargo bench --workspace -- --quick` 把 `--quick` 传给全部隐式 bench target——各 lib 与三个 bin(pg-diag/pg-waldump/pg-server）的 bench-profile 单测二进制均为 libtest，拒绝未知选项即败（"Unrecognized option: 'quick'";`--benches` 同样包含隐式 lib bench，不能绕过）:nightly 自 M4 Stage E 注册起必红、形同虚设（Linux CI 同语义）。修复：8 crate [lib] + 3 bin 显式 `bench = false`（只禁隐式 bench target,18 个 [[bench]] criterion target 与 cargo test 路径不受影响）,CI 命令形式不变；复跑 **EXIT=0,98 条 Benchmarking 全跑通**(9 regressed / 4 improved 为对陈旧本地基线的信息性对比——nightly 合同只判可运行不崩溃，无 baseline 硬门）。**CI tarpaulin 判定待 push**(ci.yml:143 立文；本地预检见 ⑤)。coding-plan v1.69 同步。

**终审轮修复（2026-09-29，用户终审 1 P1 + 2 P2 + 1 P3，逐项核实属实、当轮闭合）**:**P1(flush/驱逐竞态，真实并发 bug,① flush 批量修复引入）**——flush claim 后帧为 dirty=false/flushing=true（原 buffer_pool.rs:1001-1002)，而 evict_frame 只查 pin_count/evicting 未查 flushing：驱逐可删映射、重置 meta、复用帧；旧 PendingFlush 的按 frame_id 完结（flush_all_dirty 成功路径清 flushing / 错误路径恢复 dirty + rec_lsn anchor;flush_frame 尾同型）随即落到新租户头上——成功路径提前清 flushing 破 Stage Q H1 耐久握手（split_copy 右页 flush 契约），错误路径把旧页 rec_lsn anchor 毒化到新租户。修复：evict_frame 跳过 flushing 帧（与 pin_count/evicting 同待遇；fsync 完成即恢复可驱逐，flush_all_dirty 唯一生产调用方 = 单线程恢复重放，无饿杀面）;FrameMeta.flushing 字段 doc 与 flush_all_dirty rustdoc 立文该不变量。新增确定性回归 eviction_skips_frame_with_flush_in_flight（线程内驱动竞态交错：真实 flush_frame_write claim = 写已发/fsync 未竟 → 强制驱逐（另一帧钉住）→ 断言 BufferPoolFull + 映射/meta 未动 → 完结后驱逐恢复、数据落盘复读）。**P2-1(crash-rounds 断言弱化过度）**——round-521 修复把 mid 残态 sanity 收窄为"非空 + id<hwm"，丢掉 slice-2 assert_hits_legal 的距离逐位重算语义；恢复：每命中距离必须逐位等于 vector_at(round,id) 重算值（节点 i 向量 = vector_at(round,i) 构造保证，幽灵向量经 NodeInit 落页同样可重算），模块头与注释同步；25 轮 release 复跑绿（70.4s，收紧断言在真实残态上通过）。**P2-2（出口未闭合）**——⑥/CI tarpaulin/criterion smoke/残留归档本轮落档（本条与前后条）;criterion smoke 复跑顺带发现 bench-nightly 命令形式破损（见 ⑥ 条）。**P3（文档漂移）**——本节状态行与 benchmarks.md 头部"1000 轮跑批中"改终态，§6"待⑥回填"回填。验证：pg-storage lib 212 绿（+1)、loom 模型测试 2 绿（368.0s)、crash-rounds 25 轮绿、recall 双门复跑绿（siftsmall 0.9990 逐位同值）、fmt/clippy 绿（主线亲跑）。

**⑦归档：已知残留与选型 §12 逐项对账（2026-09-29)**:
- **tombstone 只格式不生效**(§10.1 冻结口径）:M5 只重放不生效，语义归 M6;Tombstone-LIVE 收紧（PublishLive 存在性证明接受 tombstoned 条目，合法 WAL 流不可达）同归 M6。
- **INITIALIZING 孤儿/幽灵回收**：幽灵陷阱形态（有入边空出边，查询下降走入可被困）1000 轮实证为合法残态；步骤 5↔6 对调（own lists 先行可消除陷阱）归 M6 幽灵回收协议评估，M5 冻结不动。
- **泄漏量化（§12 判项）**:1000 轮逐轮残态钉 initializing/orphan/hidden ≤ 1（单在途 insert 上界）,≤ 1 节点/崩溃事件，远低于 §12 的 1% 阈值——M6 vacuum 优先级无须上调。
- **隐藏高层节点弱化口径**:mid 残态 hidden ≤ 1 且 ⟹ 幽灵同现，逐轮钉。
- **16k 页未验证**:8KB 编译期常量口径，16k feature 未覆盖（传承）。
- **min(rec_lsn) 未启用**(§12):redo 起点恒 checkpoint 点，§9.2 以 checkpoint 频率对冲——①实测 27.99s/30s 达标，口径只对 checkpoint 后增量窗口成立。
- **O1(1791,2000] 维区间**：维持 (ii) 公式化硬限制，创建响亮 InvalidArgument;sift/gist 验收域 ≤ 960 维无需求。
- **O2 f16/bf16**：维持缓议。
- **写放大实测偏差**:4.45KB/insert ≈ 8.7× vs §4.2 估算 5.6×(1.53×，估算未随规模参数化邻接表更新面）;§4.2 否决方案 (b) 的相对结论不受影响，绝对值以 benchmarks.md §3 实测为准。
- **30s 余量 6.7% 偏薄**：窗口比估算大 ~4×(checkpoint 后 FPI 放大占 ~70%)，慢盘机器同等窗口可能不过（敏感性已登记）。
- **checkpoint 路径 per-page fsync**：批量候选登记（①故意不动，爆炸半径控制）。
- **插桩竞态测试**:concurrent_save_same_target_with_concurrent_load 插桩下前提不成立必红，llvm-cov --skip 排除；CI tarpaulin 同型环境待 push 复核。
- **CI tarpaulin 判定待 push**:⑤本地预检 TOTAL 行 97.12% ≥ 90% 口径，终判以 CI 报告为准（ci.yml:143 立文）。
- **同句柄 insert-Err 复用 rng 流位超前 hwm 一格**:v1.46 已立文闭合（合法但非参照层分配，重开 skip-ahead 重同步）。

**覆盖率出口加固（2026-09-29，用户复核 P2，核实属实当轮闭合）**:**P2（覆盖率出口未闭合，两环）**——① 规范要求 ≥90% 判定以 Linux CI 报告为准（coding-plan:264)，但 CI 未跑文档却标"收口":stage_spec 状态行/⑤条目标题/coding-plan 出口状态全部改为"本地预检达标（TOTAL 行 97.12%)**终判待 CI tarpaulin 报告，判项未闭合**",⑧ tag 的待办补上"+ CI coverage 绿"依赖；② **tarpaulin job 无 --fail-under，门槛名存实亡**(ci.yml 原 :160——任何覆盖率都绿）。修复：coverage job 命令补 `--fail-under 90`；并预注册 `--skip concurrent_save_same_target_with_concurrent_load`（插桩下线程时序前提不成立必红，本地 llvm-cov 实证、v1.68 已登记同型处置；tarpaulin 为 ptrace 仪器化同型环境，行为以 CI 首报复核）。验证：ci.yml YAML 解析通过（python yaml 亲验）;coding-plan v1.70 同步。

**终审二轮修复(2026-09-29,用户复核 1 P2 + 2 P3,逐项核实属实、当轮闭合)**:**P2(状态行自相矛盾)**——上轮把状态行改成"✅ 收口(两项未闭合:…)",✅ 与未闭合并立即矛盾;改"🚧 待 CI tarpaulin 终判(push 后出报告)+ ⑧ 出口 tag(待用户确认)",收口二字不再出现。**P3-1(flush_all_dirty 空脏集仍 sync_all)**——干净池路径照付一次 fsync,与 rustdoc/test 的 clean-pool no-op 契约不符;改为 pending 为空即跳过 sync_all 直接 Ok(0)(真 no-op:零写零 fsync),rustdoc 与测试注释立文。**P3-2(paged.rs 三个覆盖测试遗留临时目录)**——test_engine 的 fresh_dir 无人清理;三测试按 audit.rs 惯例收尾 `let _ = std::fs::remove_dir_all(&dir)`。验证:pg-am-hnsw lib paged 6 绿、pg-storage flush_all_dirty 绿、fmt 绿(主线亲跑);coding-plan v1.71 同步。

**终审三轮修复(2026-09-29,用户复核 2 P2 + 3 P3,逐项核实属实、当轮闭合)**:**P2-1(benchmarks 状态矛盾)**——benchmarks.md:6 仍写"状态:收口",与 coding-plan:269/stage_spec:1499 的 CI 未闭合口径矛盾;改"待 CI tarpaulin 终判 + ⑧ 出口 tag"。**P2-2(零 fsync 不可验证)**——旧实现在旧断言下同样通过;新增 cfg(test) 故障注入 `fail_batch_sync`(loom 构建不含,全限定路径零扰动):注入臂下干净池 flush_all_dirty 必须 Ok(0)——任何 sync_all 尝试都会 Err,旧实现必红。**P2-3(批量失败恢复路径无故障测试)**——同一注入钩:新测试 flush_all_dirty_sync_failure_restores_claims(2 脏页 claim 后注入 sync 失败 → Err 上抛;逐帧钉 dirty 恢复、first_dirty_lsn anchor 恢复、flushing 释放(H1 不泄漏);注入一次性消费,重试 Ok(2) 且重开逐页可读)。**P3-1(paged.rs 引擎存活时删目录且吞错)**——改内层作用域收束借用(PagedGraph 无 Drop,drop(g) 触发 clippy::drop_non_drop)→ drop(engine) → remove_dir_all(...).expect(响亮),注释立文。**P3-2(hero 重放窗口记录数缺失)**——harness 新增精确 WAL 计数器(WalReader 自 checkpoint_lsn 扫描,十字钉必须恰落 final_lsn;模块头立文合同口径);smoke(2k+500)实测 **10,655 记录 = 21.31 records/insert**,与 20k 探针 21.3 互证;benchmarks.md §2 补行(hero ≈2.13M 标外推、两实测锚点、计数器复跑报精确值)。**P3-3(三测试各默认 128MiB 池,并行 ~384MiB 浪费)**——test_engine 改 16 帧(128KiB)。验证:pg-storage lib **214 绿**(+2)、pg-am-hnsw paged 6 绿、recovery smoke 绿(255ms,计数器落地钉通过)、fmt/clippy 绿(主线亲跑);coding-plan v1.72 同步。

**终审四轮修复(2026-09-29/30,用户复核 3 P2 + 1 P3,逐项核实属实、当轮闭合)**:**P2-1(刷盘测试仍不完整)**——write 注入从一次性布尔改**倒计时** `fail_write_after`(0=首笔即败无 pending;1=第二笔败=中途失败,失败即自动复位),新增 `flush_all_dirty_write_failure_mid_batch_restores_both`(钉 1 write/0 fsync、pending 帧批错误尾恢复 + 失败帧自恢复、重试 3 write/1 fsync);Condvar 等待者测试**重写为真实批失败路径**——新增 test-only rendezvous 门 `batch_pre_sync`(批在 claim 与 fsync 间驻停)+ `flush_waiters` 探针(证明等待者已在 H1 wait 内,不靠 sleep 猜),唤醒只可能来自生产 `notify_all`(删除即 10s recv_timeout 红);手工复刻错误尾的旧版删除。**P2-2(ChildGuard take 顺序)**——kill_and_reap 在 fallible kill/wait 前 take(),失败 panic 后 Drop 无法补救;改 as_mut() 借用、reap 成功才置 None 解除武装(两文件同形)。**P2-3(benchmarks:35 外推 vs stage_spec 回填完毕冲突)**——hero 复跑实测收口。**P3(测试计数入生产热路径)**——data_writes/data_syncs 降为 cfg(test)(生产构建零原子 RMW,loom 同除),pub 访问器删除改字段直读。**hero 复跑实测(2026-09-30,带精确计数器)**:1M 建库 3h45m + 立即 checkpoint + 100k 增量 + SIGKILL → **open-to-queryable 27.66s < 30s PASS(余量 2.3s ≈ 7.8%)**(Engine::open 27.65s、catalog+open 2.59ms、首查 1.56ms、审计 708ms);**重放窗口记录数 2,215,451 实测**(精确 WAL 扫描 2.99s,预算外;比率 22.2 records/insert 含 FPI,与 20k 探针 426k、smoke 10,657 两锚点互证);窗口 1,149,520,976 B(自 CheckpointBegin 计,+152 B 标记记录,与 redo 扫描窗口一致,v1.63 nano-c 口径顺带闭合)。复跑在 evict_frame flushing 跳过等终审修复后的代码上进行——§13.2 证据自此落在当前代码。验证:pg-storage lib **217 绿**(+3:中途失败/等待者重写/既有升级)、fmt / clippy -D warnings / crash 25 轮 / recovery smoke 全绿(主线亲跑);benchmarks.md §2/§3 回填、状态行与出口执行状态同步;coding-plan v1.73 同步。

**终审五轮修复(2026-09-30,用户复核 1 P2 + 3 P3,逐项核实属实、当轮闭合)**:**P2(中途写失败测试不足)**——原两页形态缺"后续 untouched"页,且 first_dirty_lsn 为 INVALID 未验证有效 anchor 恢复;重写为三页 + FPI 真 anchor(pin_mut 重脏化,first_dirty_lsn=fpi_lsn 有效):页0 write 落盘(pending 批错误尾恢复)、页1 write 失败(自恢复)、页2 从未被 claim(由 data_writes==1 钉死"write 未尝试"——claim/恢复在状态上不可区分,计数即证明),三帧逐个钉 dirty/有效 anchor/flushing 释放;重试后 7 write/2 fsync、重开三页双字节校验。**P3-1(自旋无超时)**——等待者测试两处自旋(claim 可见/探针入 wait)补 10s deadline,批或等待者早夭即响亮失败不再永久挂测。**P3-2(benchmarks 措辞/数字漂移)**——§2 留档段"前移到 Begin 后"改"前移到 Begin 起点(Begin 记录起始处)";§5 skip-ahead 2.99ms 与复跑表 2.59ms 矛盾,改复跑值并留档首测值。**P3-3(m5_ghost_trap 硬编码 OID)**——create_hnsw_index 返回的 OID 原被丢弃、重开时硬编码 16384;改全程使用返回的 oid。验证:pg-storage lib 217 绿(中途失败测试重写后同数)、m5_ghost_trap 2 绿、fmt/clippy 绿(主线亲跑);coding-plan v1.74 同步。

## Stage 0(M6):ColumnType::Vector/Datum + 可达性审计先导 + probe 落锤

**状态**:✅ 完成(2026-10-08 落码,一轮对抗审查闭环(agent-23 verdict PASS,3 P3 + 2 nano 当轮闭合,回流段见下);pg-am-heap lib **31** 绿(+5 vector 测试)、pg-am-hnsw lib **176** 绿(+15 可达性测试 = 7 功能 + 1 成本采样 + 7 负例钉,audit 模块 9→24)、pg-wire wire_protocol 套件绿(两处既有测试扩展断言)、pg-catalog/pg-engine 编译与既有测试全绿(消费侧核对)、workspace debug 全套件 exit 0 全绿、clippy/fmt/doc 三档绿;未 commit——等用户确认,message 前缀 `PHASE2-M6-Stage0`)
**工期**:预估 2–3 天
**验收**:`cargo test -p pg-am-heap` / `cargo test -p pg-am-hnsw` / `cargo test -p pg-engine` / `cargo test --workspace` 全绿(coding-plan Stage 0 验收命令)

### 交付内容

1. **VECTOR 列类型进 heap(选型 §11,coding-plan Stage 0 任务行 1)**:`pg-am-heap/src/tuple.rs`——`ColumnType::Vector(u32)`(dim 入类型身份:不同 dim 即不同类型,encode 的 datum/列匹配天然拒绝维度错配,无需独立检查)、`Datum::Vector(Vec<f32>)`、`MAX_VECTOR_DIM = 2000`(选型 §11 硬限;dim 2000 单值 tuple = 64 + 8000 = 8064 B ≤ 8KB 页 MAX_TUPLE_BYTES 8140 B,上限与页尺寸自洽;超维归 M5 O1 既定窗口不动)、`ColumnType::vector(dim)` 校验构造器(1..=2000,超限 InvalidArgument——Stage C 的 `VECTOR(n)` 解析承接此前门)。编码 = 定宽内联 dim×4 字节,逐分量 f32 小端,位级保真。**双侧校验**:encode 侧对 schema 的 Vector dim 重验(枚举公开、目录读回绕过构造器;InvalidArgument),decode 侧同检(Corrupted——schema 在产线来自磁盘目录)。`fixed_width` 返回 `Some(dim*4)`(内联语义同步)。**引擎 `Value = Option<Datum>`(engine.rs:273)链路**:类型别名,Datum 加变体即接通;encode/decode 往返经 Datum 层走全程由 tuple 测试层钉(values: &[Option<Datum>] 即 Value 元素类型)。测试 5 枚(tuple.rs 单测):混合 schema 往返(含 NULL vector 列的位图交互)、边界 dim(1/2000 往返 + 0/2001 构造器拒绝)、双向维度错配拒绝、构造器绕过后的编解码双侧校验(InvalidArgument/Corrupted 分侧)、vector 载荷截断响亮
2. **pg-wire 三臂(穷尽匹配消费侧,无选型面)**:`types.rs` 的 `wire_type`(Vector → oid 25/len -1,text 报告与 Uuid 同纪律——真 vector wire 类型归 Phase 4a/4b)、`column_type_of`(Vector(v) → Vector(v.len()))、`encode_text`(pgvector 文本形 `[v0,v1,…]`,Rust f32 Display 最短往返表示);模块文档表补 Vector 行("last two rows"→"last three rows"措辞同步)。测试:wire_protocol 既有 `encode_text` 测试补 `[1,2.5,-3]`/`[]` 两断言、`wire_type_mapping_matches_encoding` 补 wire_type/column_type_of 两臂
3. **审计可达性扫描(选型 §8.3 先导,coding-plan 任务行 2)**:`pg-am-hnsw/src/audit.rs` 新增 `audit_reachability(buffer_pool, meta_page_id) -> Result<ReachabilityReport>`——自入口点逐层 BFS(max_level → 0),**搜索路径的层级纪律**(level-l 边只能走到 top_level ≥ l 的节点,节点内下降免费);**状态位不作遍历谓词**(INITIALIZING/tombstoned 节点照常路由,与搜索路径一致),只用于划分不可达集:报告 `unreachable_live: Vec<u32>`(LIVE ∧ ¬tombstoned 且不可达——§14.1 悬挂节点判项的输入)+ 不可达 INITIALIZING/tombstoned 两计数。**只报告不拒绝**(不可达 = 合法残态形状,判项归调用方);结构腐坏仍响亮(页类型错 = f 镜像、邻居 ≥ hwm = a 镜像、层级违规 = b 镜像、tombstoned∧¬LIVE = audit 既有响亮组合、entry_point ≥ hwm 无 BFS 起点)。消费前提立文:quiesce(§12.5)+ open 之后(与 audit_index 同)。测试 7 枚:空图(全零报告)/单节点/多层下降正例、人为断边负例(unreachable_live = [2])、不可达残态计数(INITIALIZING/tombstoned 计数不入集 + tombstoned 节点作路由中间节点)、层级违规响亮、entry_point 越界响亮。**成本实测(喂 Stage F 24h 计时预算)**:500 节点 dim=128 真实 insert 路径建图 → 扫描 **1.61ms(3.23µs/节点,debug)**;1000 节点点测 3.13µs/节点互证线性;1M 节点 debug 外推 ~3.2s(release 更低),对 24h 验收的 quiesce 后审计预算可忽略。测试常驻但不断言时间(免 flake),N=500 立文为成本采样非规模门
4. **probe 处置落锤(选型 §4.1 登记项,coding-plan 任务行 3)**:侦察结论复核属实——index.rs:115 `probe: RefCell<ProbeState>` 无 cfg 门、全构建存在,生产路径为 no-op 分支(index.rs:71-88 ProbeState 注释自述:生产句柄从不 arm 从不开 logging,barrier 一次 no-op 分支返回)。**关键论据**:RefCell 使 HnswIndex `!Sync`(index.rs:94 自述),与 Stage B 的 `&self` 共享句柄直接冲突,处置非可选。**落锤:cfg(test) 剥离**(生产构建零字段零分支;Mutex 化被否——为纯测试插桩付生产锁成本无理由),施工归 Stage B(句柄 &self 化同批动 index.rs 结构,窗口矩阵测试经 cfg(test) 继续可用);本 stage 零代码变更,仅立文
5. **M6 零新增 WAL 记录类(v1.4)承接**:本 stage 无 pg-storage WAL/判别值面,判别值段 121–127 + 预留 100 不动,128 保持空闲(唯一 pg-storage 触碰 = buffer_pool.rs 一行 doc 去链接,见末节登记)

**审查回流(2026-10-08,agent-23 首轮,verdict PASS——零 P1/P2,3 P3 当轮闭合,2 nano 尽修)**:P3-1 空图早退未镜像 audit_index 的 c 断言(链空但 entry_point=5/max_level=3 的腐坏 meta 在 audit_index 被拒、在 reachability 静默通过;消费前提(open 先拒)内不可达故定 P3)——空图分支补 entry_point==INVALID ∧ max_level==0 镜像检查;P3-2 四条响亮臂无负例钉——补 5 枚(meta 页型/f 臂目录指 META 页/a 臂邻居 ≥hwm/tombstoned∧¬LIVE/新空图 c 镜像),M5"每校验项一枚负例"纪律对齐;P3-3 本节计数自相矛盾(161+7=168≠169 分解错)——状态行数字重写。nano×2:encode_text 注释补"有限值"限定(NaN/±inf 文本不可数值回读,M6 无 wire 回读路径,纯观瞻);交付 5"无 pg-storage 面"→"无 WAL/判别值面"(末节登记的 buffer_pool doc 一行属 pg-storage 触碰)。亲验为净(下轮勿重复):tuple 编解码全攻击面(dim 边界/截断/分配钳制/类型身份/TOAST 互斥/HASVARWIDTH 语义)、BFS 正确性推演(seed 重建/即时 push/索引序)、pg-wire 三臂、probe 落锤论据、成本数字互证(亲跑 1.77ms/3.54µs vs 登记 1.61ms/3.23µs,环境差正常)、顺手修复处置正确。验证:pg-am-hnsw lib **174** 绿(+5 负例)、fmt/clippy/doc 三档绿(主线亲跑;二轮后计数漂移为 175,见下段)

**审查回流(2026-10-08,二轮:主线独立审 + agent-23 二轮,双 verdict PASS)**:主线自查发现**P3 残留(一轮 P3-1 修了一半)**——非空分支缺 assertion c 的 `top_level(entry_point) == max_level` 镜像(腐坏 meta 下 BFS 静默从 entry 实际顶层起步,给出与 audit_index 判定不一致的可达集);修复 = pass 3 后 ep_top != max_level → Corrupted("reachability c",位置被 top_levels 物化依赖钉死,与 audit_index 的 c 检查同序)+ 负例 `reachability_rejects_entry_point_level_mismatch`(唯一触发路径钉);另立文 BFS"不向上重访"纪律(搜索路径只降不升,节点在 level 0 首达后只贡献 level-0 边——agent-23 二轮推演双侧一致,隐藏高层合法残态无反例形状)。**agent-23 二轮主攻面全部查实无新 P1/P2/P3**:腐坏 max_level 全形状两入口判定一致(双重腐坏形状被 neighbor_iter checked_count + nb≥hwm 双闸接住)、None×非法列拒绝语义正确(合法路径造不出非法 dim)、集成面零调用方(audit_reachability 仅 lib 测试触达)、一轮为净面维持。nano×3 闭合:① 本节计数 174→**175**(+14,audit 9→23)同步;② 本段补登;③ encode 侧腐坏 schema 报 InvalidArgument 而 decode 侧报 Corrupted(同源不同名)——响亮性等价、引擎同路传播,tuple.rs 注释已自述知情,登记不改码。验证:pg-am-hnsw lib **175** 绿、fmt/clippy/doc 三档绿(主线亲跑)

**审查回流(2026-10-08,三轮:主线独立审 + agent-23 三轮,双 verdict PASS)**:主线自查发现 **P3 残留**——reachability 漏镜 audit_index 的 **l_max 硬上界**(audit.rs 的 audit_index 臂:top > l_max(m) 即腐坏,"no level draw can produce it"):top_level=60(6-bit 掩码内合法写入)的腐坏节点被 reachability 静默接受、BFS 白走几十层;按"同形状两处判定一致"原则补 pass 3 逐节点 `top > l_max → Corrupted`(单一实现来源 `rng::l_max`,与 hidden-high-level 软残态明文区分——top > max_level 但 ≤ l_max 仍合法只计数),负例 `reachability_rejects_top_level_above_l_max`(m=16/l_max=13,top=20,唯一触发臂钉)。顺带核验预存面:create_index 对不支持 key 类型有前置拒绝(engine.rs:1229 is_supported_key_type,Uuid/Vector 同路径),净。**agent-23 三轮主攻面全部查实无新 P1/P2/P3**:l_max 镜像四要点(同源/软硬界区分/两入口检查序一致/负例唯一触发)、build_live·build_residue 合成残态对纯读审计的证据力(审计从不读 pd_lsn/WAL,合成页与 WAL 产页在审计输入域内不可区分)、ReachabilityReport Vec 全物化契约(§14.1 是空性判项,上界 hwm×4B,诊断面优于计数+采样)、u32 截断面(hwm > 2^32 需 ≥5.28M 真实目录页 ≈43GB,check_dir_chain 逐页 pin 假页响亮;M5 stage_spec:1448 同型裁断适用)、tuple 校验序(计数错先于 dim 错报,同 InvalidArgument 无语义后果)。nano×1(本节计数 175→**176**、+15、audit 9→24)本段同步闭合。验证:pg-am-hnsw lib **176** 绿、fmt/clippy/doc 三档绿(主线亲跑)

### 与 pgvector·hnswlib 的 trade-off

| 维度 | pgvector / hnswlib | 本实现 | 取舍 |
|---|---|---|---|
| 向量列存储 | pgvector:varlena + 自描述头(16-bit dim + unused),最大 16000 维 | 定宽内联 dim×4,dim 入 ColumnType 类型身份,上限 2000 | 定宽免 varlena 头/对齐填充,dim 错配在 encode 边界类型级拒绝(pgvector 要在函数入口查);代价 = 超 2000 维必须走 O1 外行窗口(未交付),pgvector 单格式通吃 |
| 悬挂节点检测 | pgvector 无此概念(崩溃一致性靠 PG WAL+页 LSN,不做图级审计) | 入口点 BFS 可达性扫描,报告 LIVE 不可达集 | M6 并发改图的残态判项需要此输入;pgvector 的等价物是 amcheck 外的无——我们把图级不变量当一等审计对象 |
| 测试插桩驻留 | hnswlib 无崩溃插桩;PG 扩展惯例是全构建驻留 | probe 落锤 cfg(test) 剥离 | 生产构建零字段零分支;代价 = Stage B 施工时窗口矩阵插桩点随句柄改造重接线(测试代码变动,生产语义不动) |

### 已知残留与后续归队

- **`VECTOR(n)` DDL 与 Literal::Vector**:Stage C 任务行(sql.rs tokenizer/parser);本 stage 的类型系统已就绪,create_table 的 `type_oid_of`(engine.rs:3216)对 Vector 列仍响亮报"no builtin type"——Stage C 需定 vector 的 TypeOid 策略(动态 dim 进不了 BUILTIN_TYPES const 表,预期专用 OID + pg_attribute 行 len 携带 dim)
- **行内 NodeId 载体**(选型 §7):Stage C 首任务冻结(隐藏系统列 vs tuple 伴随字段),冻结前过用户终审;本 stage 的 Datum::Vector 不涉
- **probe cfg(test) 剥离施工**:归 Stage B(落锤结论见交付内容 ④);Stage B 句柄改造时窗口矩阵测试(m5_insert_crash.rs 的 ProbeMark 九变体)需随 cfg(test) 重接线
- **ORDER BY / `<=>` 对向量的语义**:Phase 4b;`Datum::PartialOrd` 对 Vector 返回 None(既有序比较通配臂),M6 无向量排序面
- **超 2000 维**:M5 O1 既定窗口(外行存储),不在 M6
- **可达性扫描不进 redo/搜索热路径**:只读 + quiesce 前提;24h 验收的调用点归 Stage F

**本 stage 顺手修复的 HEAD 预存项(出口 doc 门禁所迫,登记)**:buffer_pool.rs `flush_all_dirty` rustdoc 对私有 `PendingFlush` 的 `[...]` 链接(M5 Stage E 终审 P1 修复补段时引入,此后未跑 doc 档)——`cargo doc -D warnings` 在 HEAD 必红;去链接括号(私项不链,一行)

## Stage A(M6):insert 5↔6 对调(单写者形态)——幽灵陷阱消除

**状态**:✅ 完成(2026-10-09 落码,一轮对抗审查闭环:主线自查 + agent-23 verdict **PASS**,零 P1/P2/P3,3 nano 当轮闭合,回流段见末节):pg-am-hnsw lib **176** 绿(debug+release)、m5_insert_crash **14** 绿(+1 新孤儿行)、m5_ghost_trap **3** 绿(反转实证)、25 轮 crash rounds 复跑绿(**76.13s**;agent-23 release 复证 123.68s)、recall 双门绿(siftsmall recall@10 = **0.9990** 与 M5 冻结基线逐位同值;m5_recall_after_recovery 双测 PASS,release 109.89s)、pg-am-hnsw release 全套件绿、**workspace debug 全套件 100 target exit 0**、fmt/clippy -D warnings/doc -D warnings 三档绿;未 commit——等用户确认,message 前缀 `PHASE2-M6-StageA`
**归属**:幽灵陷阱消除(选型 §8.2 裁决落地;coding-plan 阶段 A,前置 = tech-selection v1.4 终审)
**验收**:`cargo test -p pg-am-hnsw`(+ `--release`)/ `cargo test -p pg-am-hnsw --test m5_insert_crash` / `cargo test -p pg-engine --test m5_hnsw_crash_rounds --test m5_ghost_trap` / `M4_REQUIRE_DATASET=1 cargo test -p pg-am-hnsw --release --test recall_siftsmall --test m5_recall_after_recovery` / `cargo test --workspace` 全绿

### 交付内容

1. **写入序对调(选型 §8.2,pg-am-hnsw `index.rs` insert)**:旧序"逐层:搜索→选择→立即连该层反向边(他人邻表),全部层完成后才写自身各层邻表"重排为三段——**2a 纯搜索选择**(逐层 search_layer→select_neighbors→暂存,零页写,每层选择观察同一 pre-insert 图)→ **步骤 5 = 自身各层邻表全部落 WAL+应用** → **步骤 6 = 反向边**(层序保持 rev、层内邻居序不变,与旧序逐位同序)。**位级一致性论证(注释立文)**:旧序中层 l 搜索时高层反向边已写,但 level-l 搜索只走 level-l 边、从不读高层列表,且每个邻居的每层列表在一次 insert 中被读-改-写恰好一次(读到即 pre-insert 内容;同一邻居跨多层被选时逐层各一次,层序不变),自身邻表只写新节点自己的页——故两序下每层选择、每次 shrink 输入、最终图位级一致;实证 = lib 位级对拍(`paged_insert_matches_in_memory_topology`/`paged_search_matches_in_memory_bitwise`)零改动直接绿。**不变量落成注释**:M6 §4.2"可达 ⟹ 出边完整"——节点的首个入边只能由其自身 insert 的步骤 6 产生,而步骤 6 严格排在其步骤 5 之后;M5 幽灵形态(有入边、空出边,round 521 被困实证)自此不可构造。
2. **窗口矩阵重编号 + 审计断言挂钩(m5_insert_crash.rs,13 → 14 枚)**:十行窗口按新序重编号(对账表见下);`edge_delta` 重写为新序双参钉法——**前缀含全部 OwnList ⟹ own 边数 = 全量 NeighborEdge 计数**(每个被选邻居恰好收一条反向边,shrink 与否不改此恒等式),反向边前缀仍 +1/条(shrank 净 0);调用行钉"前缀含全量 OwnList" sanity。审计断言挂钩 = Stage 0 的 `audit_reachability` 进窗口行:幽灵映射/两个孤儿行钉 `unreachable_initializing_count == 1`(不可达),hidden-high-level/meta-before-publish/首节点修复行钉 `== 0`(可达)。**审计负例结论(同批复核)**:audit.rs 负例矩阵为手工合成残态(build_residue/build_live),不经 insert 路径、与写入序无关;新序残态形态(部分/完整出边零入边孤儿)已被 `reachability_counts_unreachable_residue` 等覆盖——零代码变更。
3. **m5_ghost_trap 语义反转(3 枚)**:模块头改写为"M5 陷阱钉 → M6 反转实证";`ghost_without_inbound_edges_is_unreachable_and_harmless`(crash_after=2,DirAppend 后零边窗)不变保留;新增两枚反转钉,均在 **round 521 原 geometry**(同种子同向量流)上实证——`orphan_after_own_lists_never_traps_a_query`(崩在最后一个 OwnList 后:纯孤儿,hits == [5,5])与 `first_backward_edge_no_longer_traps_a_query`(崩在第一个 NeighborEdge 后 = M5 陷阱的精确对应窗口:M5 同窗口实测 hits=[1,5],新序 **hits == [5,5]**——陷阱形态不可构造的实证)。发现辅助 `discover_victim_marks` 钉死 insert #72 的新序 mark 形状(NodeInit→DirAppend→OwnList×n→NeighborEdge×m→PublishLive,无 MetaUpdate)。顺带修复:OID 经 build_prefix 返回值传递,不再硬编码。
4. **位级对拍孪生重跑 + recall 门**:内存孪生(Hnsw)无写入序概念、最终图位级一致(交付 1 论证),对拍测试零改动全绿;**recall@10 = 0.9990(≥0.98 门),与 M5 冻结基线逐位同值**——选型 §8.2"理论近似中性"预测的实测钉;`m5_recall_after_recovery` 双测 PASS。
5. **crash rounds 残态期望表更新(m5_hnsw_crash_rounds.rs)**:数值断言无需变更(残态上界 ≤1 各计数对新旧形态同成立);模块头与 verify_round 注释立文新序残态语义——mid 残态 = 不可达孤儿(零入边,不进搜索路径)或可达但出边完整的部分入边节点,M5 被困幽灵形态不再产生(指向 m5_ghost_trap 的反转钉);25 轮复跑结果见状态行回填。

### 窗口矩阵对账表(M5 旧序 → M6 新序)

| M5 行(旧序) | M6 行(新序) | 测试 | 变化 |
|---|---|---|---|
| before 1 | before 1 | window_before_step1 | 不变 |
| 1–2 NodePageInit 后 | 同 | window_orphan_node_page | 不变 |
| 1–2 DirPageInit 后 | 同 | window_orphan_dir_page | 不变 |
| 2–3 DirLink 后 | 同 | window_empty_linked_tail | 不变 |
| 3–4 NodeInit 后(孤儿条目) | 同 | window_orphan_entry | 不变 |
| 4–5 DirAppend 后(幽灵映射:零出边零入边) | 同 | window_ghost_mapping | 语义不变 + reachability 钉 |
| —(旧序无此窗:own lists 在最后) | 5 中:部分出边、零入边孤儿 | **window_partial_own_lists(新)** | 新增 |
| 5 后 6 前:**有入边空出边幽灵(危险,round 521 被困形态)** | 5–6:**完整出边零入边孤儿(无害)** | **window_own_lists_complete_no_inbound(反转)** | 语义反转:搜索从 assert_hits_legal 宽松钉升为位级 == baseline(不可达) |
| 5 中交错(部分入边空出边) | 6 中:部分入边 + 完整出边 | window_partial_backward_edges | 钉法换 edge_delta 双参 + OwnList 全量 sanity |
| 5 中 shrink | 6 中 shrink | window_shrink_interleave | 同上 |
| 6–7 MetaUpdate 前(hidden) | 同(位置不变;前缀内容 = 全部 own + 全部反向边) | window_hidden_high_level | 注释 + reachability 钉(==0) |
| 6–7 首节点(entry repair) | 同 | window_first_node_entry_repair | + reachability 钉(==0) |
| 7–8 MetaUpdate 后 | 同 | window_meta_before_publish | + reachability 钉(==0) |

### 已知残留与后续归队

- **存量幽灵**(M5 时代崩溃遗留的有入边空出边节点):新序不再新产生;存量清理归 vacuum 通道(选型 §8.3 立文),审计对 INITIALIZING 各形态保持容忍(只计数不拒绝)。
- **probe cfg(test) 剥离施工**仍归 Stage B(Stage 0 落锤不变):本 stage 窗口矩阵继续依赖 ProbeMark 插桩,Stage B 句柄 &self 化时同批重接线。
- **own lists 边数恒等式**(= 全量 NeighborEdge 计数)成立前提:每层选择非空列表才写 OwnList(空列表 = NodeInit 零内容,无记录);该前提由 probe_log_shape 与各行 sanity 钉住。
- **既有 flaky 登记(非本 stage 引入)**:snapshot_roundtrip 的 `concurrent_save_same_target_with_concurrent_load` 在多测试二进制并发、CPU 饱和时偶红("reader never overlapped a save in 10_000 attempts"——并发交错探测撞不上窗口);单跑 40/40 绿(debug+release)。该文件零 insert 路径依赖,与 5↔6 换序无因果关系;工作树相对 HEAD 仅 index.rs/两个测试文件/stage_spec 改动,未碰快照编码路径。
- **m5_recall_after_recovery 具体 recall 值未单独打印**:门 PASS(≥0.98 断言),M5 基线 0.9990;siftsmall 门已独立钉 0.9990 逐位同值,恢复路径的 recall 由双测试位级钉(100 查询逐位等)承载,数值打印非必须。

**对抗审查回流(2026-10-09,主线自查 + agent-23 一轮,verdict **PASS**——零 P1/P2/P3,3 nano 当轮闭合)**:主线自查攻击面(选择位级一致性/层间读隔离/shrink 输入不变/edge_delta 恒等式/残态上界/pick 确定性)全部查实无问题;agent-23 逐项裁定六大主攻面(换序正确性深层、edge_delta 边界、窗口完备性、ghost_trap 反转严密性、对账表一致性、跨 crate 影响面)全净,并亲跑复证(14+3 绿、25 轮 release 123.68s 绿、recall 双门绿、位级对拍绿)。**nano×3 闭合**:①edge_delta rustdoc "the rows assert it" 过述(实际只有 partial_backward_edges 一行显式 sanity)——措辞改"one row asserts it; the phase separation makes it structural"并给 shrink_interleave 补同款 OwnList 全量 sanity;②stage_spec 交付 1 "每个邻居页恰一次"措辞不精确(同邻居跨多层时页级多次)——改"每邻居每层列表恰一次";③"shrank 净 0"隐含假设(victim 不被自己的反向 shrink 驱逐,若发生则 edge 钉转红=响亮方向)在 edge_delta rustdoc 立文。复跑:m5_insert_crash 14 绿、fmt/clippy 绿。workspace debug 全套件(100 target exit 0)跑于 nano 修复前快照,nano 改动为注释 + 一处测试 sanity 断言(lib 零触碰),已单独复跑覆盖。

**二轮对抗审查回流(2026-10-09,主线逐行终审 + agent-23 二轮,双 verdict **PASS**——零新 P1/P2/P3,3 nano 当轮闭合)**:二轮主攻一轮未系统覆盖的面——①redo × 新序(SetNeighborsRedo 前提"NodeInit 先于 SetNeighbors"在 own/反向边两序下均可求值,handler 零序假设,recover_twice 全形状实证);②自环/多写结构性证明(victim 零入边 ⟹ 不可达 ⟹ 不进 beam;visited bitset + 构造器/validate 双重拒绝兜底);③PagedGraph 零页内容缓存(字段级实证,Step 5 写入不可能使 g 过期);④reachability 挂载(replay post-image + pd_lsn 跳过 ⟹ 两次 recover 字节级一致,单次挂载充分);⑤全部 § 交叉引用逐字核对(:435/:622/:645/:916/:1162/:1190);⑥barrier flush-then-Err 时序与 mem::forget 模型等价性。**nano×3 闭合**:①recover_twice 幂等钉补 reachability 双算双等(原只比 AuditReport);②run_window 的 pre_report 基线补显式干净钉(initializing/orphan/hidden 三计数 == 0,原靠"全部 insert unwrap 成功"的结构前提);③index.rs:622/:645 的 "(§8.1 step 7/8)" 补 "M5" 限定与 M6 §4.2 交叉引用(同文件 :435 已有 M5 前缀,标记对齐)。复跑:m5_insert_crash 14 绿、fmt/clippy 绿。

## Stage B(M6):并发协议本体——共享句柄 + latch 纪律 + loom 验证

**状态**:✅ 完成(2026-10-12/13 落码,三轮对抗审查闭环:一轮 agent-23 FAIL 抓获 2 P1(visited 越界 + meta 撕裂),二轮 PASS;三轮外部独立 review FAIL 抓获 2 P1(ep↔hwm 撕裂 + CI --all-features 路由)+ 2 P2 + 7 P3,全部闭合):pg-am-hnsw lib **181** 绿、m5_insert_crash **14** 绿(单写者位级钉不破:probe_log_shape + 位级对拍零改动)、m6_concurrent_insert **4** 绿、m5_ghost_trap 3 绿、loom 三模型 release bound-2 绿(**731–883s**,机器相关;debug bound-2 650s)、recall@10 = **0.9990** 逐位同值、25 轮 crash rounds 绿(94.4s)、workspace debug 全套件零失败、fmt/clippy -D warnings/doc -D warnings 三档绿;未 commit——等用户确认,message 前缀 `PHASE2-M6-StageB`
**归属**:M6 第一决策(选型 §3/§4)的工艺主体;coding-plan 阶段 B(前置 = Stage A 新序基线)
**验收**:`cargo test -p pg-am-hnsw`(+`--release`)/ `LOOM_MAX_PREEMPTIONS=2 cargo test -p pg-am-hnsw --features loom --release --test hnsw_loom` / `cargo test --workspace` 全绿

### 交付内容

1. **句柄共享化(选型 §4.1,slice 1)**:`HnswIndex` 从 `&mut self` 单写者改为 `&self` 共享句柄。运行时状态收编:`hwm`/`entry_point`/`max_level` 进 Atomic(读者无锁读);分配临界区状态(rng 流、current_node_page)进 `alloc` Mutex(§4.2 步骤 0–4);`dir_pages` 进 RwLock(读者快照 clone,DirLink push 为唯一写者)。锁序立文(代码注释):alloc → dir_pages → 节点 latch → 帧 pin → WAL writer。**probe 落锤施工(Stage 0 登记项)**:cfg 剥离实现为 `test-harness` feature(生产构建零字段、barrier 编译期 no-op;集成测试经 dev-dependency 自引用启用);落锤措辞一处修订——test 构建内 probe 从 RefCell 改 Mutex 以保住句柄 Sync(并发 smoke 测试共享 `&HnswIndex` 的编译前提;生产零成本承诺不变)。**施工中抓获并修复的真 bug**:insert 连接段的入口点读取从 params 快照切到 Atomic 时,Phase 1 下降循环的 `ep` 初始化漏改(仍读创建时快照)——第二个 insert 起从 INVALID 入口搜索即越界 panic;lib 176 当场全红抓获,修复后全绿。
2. **临界区化写入路径 + latch 表(选型 §4.1/§4.2,slice 2)**:固定 **4096 片** `Vec<RwLock<()>>` 节点 latch 表(NodeId 取模,编译期常量——分片数随 hwm 变即互斥破,注释立文);步骤 5(自身邻表)/6(邻居逐个)/9(PublishLive)节点 latch 单持(同一时刻最多一把;邻居按选择序逐个 latch——单持即无环,序无关);**meta 临界区(复用 alloc latch)**:重读再决策——并发首插输家回补连接段(loop 结构:临界区内 INVALID ⟹ 赢家 MetaUpdate;已有入口点且未连接 ⟹ 出锁回补再重查;`level > cur_max` 只升不降)。单写者位级钉不破:窗口矩阵 `probe_log_shape` 与 lib 位级对拍零改动全绿(WAL 流与 Stage A 逐位一致)。
3. **P1:同帧读嵌套死锁——并发 smoke 测试当场抓获(slice 2c)**:`racing_first_inserts` 挂死,打点定位为 ABBA——`search_layer` 的 `for_each_neighbor` 闭包内调 `dist_to_query`(graph.rs:790/797):持节点页读锁时再 pin 同帧;此时若有写者 `pin_mut` 在排队,**写者优先的 RwLock 让嵌套读排在写者后,而写者等持读锁者**——环成。M5 单写者下结构上不存在(搜索与写不并发)。修复:邻居先收集到 Vec(读锁释放),再逐个算距(graph.rs `search_layer`);邻接访问序不变 ⟹ 位级语义不变(recall@10 = 0.9990 逐位同值复钉、对拍绿)。排查面全核:引擎其余嵌套点(select_neighbors/shrink 的 dist_between)均为物化后计算,无同型。
4. **读者目录快照自愈(选型 §4.1,slice 3)**:`PagedGraph` 改持"快照 + live 源"——resolve 命中快照越界时经 `dir_source`(句柄的 live dir_pages)刷新重试一次,仍越界才 Corrupted("after refresh" 文案);无源视图(审计/测试)保持纯快照语义。并发触发场景:写者 DirLink 扩链后,读者旧快照解析他人新反向边里的 NodeId。测试:自愈成功/无源响亮/刷新后仍越界响亮三形态(paged.rs lib 测试,177→178)。
5. **loom 并发模型(选型 §12.1,slice 4b)**:`hnsw_loom`(btree_loom 同型脚手架:pg-storage/loom 换锁层,本 crate 锁原语统一走 `pg_storage::sync` 别名——lock 无 poison 形态切换含在该项内)。三场景穷举交错:**两写者非空插入**(hwm 临界区全段交错 + 连边 latch 纪律)、**空图首插竞争**(回补路径,断言恰一赢家 + 双节点可达 + 自召回)、**读者 × 写者**(PublishLive × beam 遍历交错,搜索永不 panic、命中 <hwm)。debug preemption-2 三模型全绿(650s);release preemption-3 口径见状态行。
6. **delete 并发原语(选型 §8.1,slice 4c)**:`HnswIndex::delete(node_id)`——节点 latch 下 WAL `HnswNodeTombstone`(M5 冻结格式 124)+ 原位状态位翻转 + 成功边界 flush;**幂等可重入**(已 tombstoned → no-op Ok,§6.2 post-commit 清理的重试前提);INITIALIZING 节点响亮拒绝(崩溃残留归 vacuum 通道,不归 delete);NodeId ≥ hwm 响亮。状态位不作搜索谓词口径不变(tombstoned 节点仍可被召回——可见性过滤归 Stage C/D 回表层)。测试:lib +2(状态机/幂等/拒绝两形态——INITIALIZING 残态用 probe 崩在 DirAppend 后构造,重开后 hwm 重导再删)、并发 smoke +1(delete×insert×重复 delete 竞争,quiesce 后 audit 精确钉 tombstoned_count)。

### 已知残留与后续归队

- **hwm 临界区 = insert 全局串行点**(选型 §13 已登记):本 stage 先正确,吞吐缓释(批量预分配等)归 Stage F 实测后调优。
- **probe Mutex 化措辞修订**:Stage 0 落锤原文是"cfg(test) 剥离";实施为 test-harness feature + 测试构建内 Mutex(并发 smoke 的 Sync 前提)。生产构建零字段零分支的承诺不变。
- **loom 读者模型的状态位覆盖**:PublishLive×读者交错已覆盖;Tombstone×读者交错同型(同为原位状态位写、读者不查状态位)——不单独建模型,登记。
- **搜索读到他人半连接节点**:合法形态(§4.2 不变量只承诺出边完整;部分入边节点的距离真实、答案合法),由 loom 读者模型与 25 轮 crash rounds 的 sanity 钉覆盖。
- **loom 验收口径 = bound 2**:bound-3 对 HNSW 模型状态空间不现实(搜索逐邻居 pin 都是调度点;release 76 分钟未竟,停),bound 2 全绿(debug 650s / release 731.5s);btree 的 linearizable 模型自钳 bound-2 同先例。手动深挖:`LOOM_MAX_PREEMPTIONS=3` 自升。
- **CI 注册**:hnsw_loom 已注册进 ci.yml 的 loom job(btree_loom 之后,`LOOM_MAX_PREEMPTIONS=2 --release`,runner 预算 ~12 min);pg-am-hnsw 侧的 sync-alias guard(禁直接 std/parking_lot 锁进 src)登记为候选(当前 index.rs/paged.rs 已全走 pg_storage::sync,未加 grep 闸)。

**对抗审查回流(2026-10-13,一轮:agent-23 verdict **FAIL** → 2 P1 修复 + 2 P3/nano 处置)**:审查在"读路径快照假设"面抓到两枚真实 P1(并发化引入,M5 单写者不存在——loom 模型 3 节点规模与 smoke 的 quiesce 后搜索结构性错失)。**P1-1(visited 位图越界 panic)**:`search_layer` 的 visited 按 hwm 快照定容,并发写者的反向边可把快照外的新 NodeId 写进既有列表,邻居展开处无界索引即 panic——与 search 文档"快照外节点不可见"的承诺自相矛盾。修复:邻居循环加快照外跳过(`e.index() >= n → continue`,单写者永不触发,位级不破);回归测试 `search_concurrent_with_insert_burst_never_panics`(70 节点基线跨位图字边界 + 并发突发 × 持续搜索)。**P1-2(entry_point/max_level 撕裂读)**:双 Atomic 独立 Relaxed load/store,读者可见(旧 ep, 新 max)→ 下降越层 → expect panic。修复:打包进单个 AtomicU64(高 32 位 ep + 低 8 位 max_level),所有一致对读取(search 下降/connect Phase 1/meta 临界区重查/params() 合成)改单次 `meta_pair()` load;回归测试 `meta_pair_never_reads_torn`(写者 2000 次单调写 × 读者并发读,撕裂即断言)。**P3-1(锁序立文漏一条反向边)**:步骤 6 的 resolve 自愈在节点 latch 内读 dir_pages——无环(dir_pages 唯一写者 = alloc 段,从不取节点 latch),锁序注释补该例外。**P3-2(结构体注释中间稿残留)**:probe 的 RefCell/!Sync 旧口径改 Mutex/Sync 现状对齐。**nano**:meta 临界区 barrier 的锁内 flush(测试构建限定)、params() 合成快照顺带一致化、stage_spec 引用核实属实。复跑:lib **180** 绿(+1)、m6_concurrent_insert **4** 绿(+1)、窗口矩阵 14 绿、fmt/clippy/doc 三档绿;recall/25 轮/loom release 复跑见状态行终态。

**二轮对抗审查回流(2026-10-13,agent-23 二轮 verdict **PASS**——两枚 P1 修复正确、回归测试有真判别力、无新引入问题)**:P1-1(skip 臂)复审——跳过语义 = 一致快照读(快照外节点不标记不入堆),insert 连接段共享 search_layer 的跳过合法(快照外节点不被选为邻居,"首入边只来自自身步骤 6"不变量不受影响),位级惰性实证(单写者永不触发);回归测试判别力推演为真(删 skip 臂则突发下读者越界必红)。P1-2(打包原子对)复审——编解码无溢出无截断、全部一致对读取点覆盖(search 判空+下降同一次 load、connect 同源、meta 临界区单次、params() 单次)、写序正确(页应用先于原子 store)、单字段访问器调用点审计干净(唯一生产消费 = :587 的"是否先跑 connect"初判,meta 循环锁内重查兜底)。**Stage F 排程建议(登记)**:把 search×insert-burst 混合负载形态纳入 100 并发 24h stress 配方(quiesce-后才搜索是一轮三枚 smoke 错失 P1-1 的根因,该形态已证明有捕获力)。

**三轮对抗审查回流(2026-10-13/14,外部独立 review verdict **FAIL** → 2 P1 + 2 P2 + 7 P3 全部闭合)**:该轮在门禁全绿之外抓到两个更深的面。**P1-1(ep↔hwm 撕裂读,与一轮 P1-2 同族)**:写者发布序 set_hwm → 连接段 → set_entry_point,全 Relaxed 下读者可见(新 ep, 旧 hwm)——ep ≥ hwm 时 search_layer 的入口点 visited 标记越界 panic(邻居侧的 skip 臂在一轮已修,入口点没有对等防护);loom 三模型无"提升型 insert × 并发 search"交错、smoke 的提升概率太低——结构性探测不到。修复:meta_rt 的读改 Acquire、写改 Release(消息传递语义:读到任一 ep ⟹ 其后 hwm 读 ≥ ep+1;每次 store 都是 Release,读到任何一次都给出承诺),hwm 自身保持 Relaxed;回归测试 `entry_point_never_ahead_of_hwm`(写者按真实发布序写,读者断言 ep < hwm)。**P1-2(CI 必红)**:test-matrix 的 --all-features 分支把 pg-am-hnsw 卷进 loom feature(loom 原语在非模型上下文必 panic)——ci.yml 条件补排除 + 注释更新;clippy --all-features 编译 hnsw_loom 撞未用 import——删 + 本地 clippy 口径补 --all-features 复跑。**P2-1(DirLink loom 零覆盖)**:选型 §12.1 明文要求"hwm 临界区全段含 DirLink"——实证不可行(预填 812 条目超出 loom 内部路径计数上限,execution.rs overflow;max_branches 调大后仍 SIGABRT):登记偏离——DirLink 全段在 alloc 临界区(锁内串行)无跨线程交错面,覆盖改走非-loom 压力形态(m6_concurrent_insert 新增跨目录页界并发测试,DirLink 真实触发 + 读者自愈);tech-selection §12.1 立文该偏离。**P2-2(loom 头注失实)**:dev-dep 自引用使 test-harness 在 loom 构建同样开启(probe Mutex 在模型内、barrier 取锁是额外调度点)——头注改如实声明(probe 从不 arm,编排面不变;AtomicBool 快速路径优化登记 Stage C 顺带项)。**P3×7 尽修**:陈旧 rustdoc ×4(insert 旧单线程段/search premises/paged 头/engine hnsw_search)、loom 头注 bound 口径与自钳失实、stage_spec 数字区间化 + 验收命令 bound-2、"升序单持"→"单持"(邻居按选择序逐个,单持即无环)、m6 fresh_dir 计数器每次新建恒 0 改 static、search-burst 测试补事后断言(hwm==150/audit 干净/recall 抽样)、delete 测试注释精确化、loom 模型 2 补单调性说明、模型 3 读者断言改实际 hwm 快照、coding-plan 的 tombstone×读者行回改登记。复跑:lib **181** 绿、m6_concurrent_insert **5** 绿、窗口矩阵 14 绿、ghost_trap 3 绿、fmt/clippy(默认 + --all-features 双口径)/doc 三档绿;loom/recall/workspace 终跑见状态行。

**三轮复审回流(2026-10-14,agent-23 三轮 verdict **PASS**,1 P3 + 3 nano 当轮闭合)**:P1-1 的 Acquire/Release 修复经逐内存模型推演核验(读到任一 ep ⟹ 该 Release 前的 hwm 揭示对其可见 ⟹ ep<hwm 恒成立;旧 ep 分支更松;hwm 保持 Relaxed 无害);P1-2 CI 修复亲验(clippy 双 crate × --all-features 双绿);P2-2 与 P3 群处置逐项属实。**残留 P3(当轮闭合)**:跨页界测试名实不符——预填 815 使跨页发生在单线程段,并发段零 DirLink、读者自愈永不触发;修复 = 预填改 810,DirLink(id 813)落进并发突发段,读者旧快照 × 并发 DirLink 的自愈竞赛真实发生。**nano×3**:①loom 模型 2 的死断言(quiesce 后双读恒等)删除,单调性的结构论据留注释;②dir_pages_len 死 API(随第四模型删除失去消费方)删除;③两枚哨兵测试补"x86 恒绿、判别力在弱序平台"注释(防高估本地捕获力)。复跑:lib 181 绿、m6_concurrent_insert 5 绿、fmt/clippy 双口径绿。**Stage F 排程登记(agent-23 建议)**:search×insert-burst 混合负载形态进 100 并发 24h stress 配方;"发布序"面(先发布 A、读者经 B 观察)在 Stage C/D 的 DML hook 落地时按同清单预检,一律 Acquire/Release 配对。

**三轮后续追加(2026-10-14,外部 review 追加 1 P3,当轮闭合)**:`next_level()` 公开 API 脚枪——共享句柄上的 pub 方法,锁内推进共享 rng 流,活句柄上调用即破坏"流位置 = hwm"不变量(§11.1 跨崩溃可复现性依赖;reopen 经 skip-ahead 愈合,但窗口期流位错)。全仓零生产调用者(仅两枚 rng 世系验证测试:m5_create_open.rs、lib index.rs)。修复:`#[cfg(any(test, feature = "test-harness"))] + #[doc(hidden)]`(与 probe 方法群同门),rustdoc 前提行立文脚枪性质;生产构建零该方法(check 绿实证无生产调用)。验证:lib 181 绿、m5_create_open 2 绿、生产 check 绿。

## Stage C(M6):事务集成 Tier 1

**状态**:✅ 落码完成(2026-10-14/15;一轮对抗审查(agent-23)进行中):pg-am-heap lib 33 绿、pg-am-hnsw lib 181 绿、pg-catalog 绿、pg-engine 全套件绿(m6_hnsw_map 3 + m6_dml_hook 8 + m6_sql_vector 4 + m6_txn_crash 3 + 既有全部)、workspace 全套件——唯一失败 = snapshot_roundtrip 的既有负载敏感 flaky(Stage A 已登记同型;单跑 40/40 绿,与 Stage C 无因果);fmt/clippy(默认 + --all-features 双口径)/doc 三档绿;未 commit——等用户确认,message 前缀 `PHASE2-M6-StageC`
**验收**:`cargo test -p pg-engine` / `cargo test -p pg-am-hnsw` / `cargo test --workspace`(debug+release)全绿

### 首任务裁决(用户终审 2026-10-14):行内 NodeId 载体 = 尾置系统列 + 仅索引表携带

选型 §7 冻结的语义(heap 行是 NodeId 权威载体)的物理形态裁决:**尾置系统列**——NodeId 4 字节 LE 尾置于所有用户列之后,`t_infomask2` 加 `HEAP_HAS_NODEID = 0x0800` 信号位(infomask2 的既有空位;natts 掩码 0x07FF 与 KEYS_UPDATED/HOT/ONLY 位均不撞);**仅建有 HNSW 索引的表携带**(无索引表零字节开销)。被否方案:头部扩展 64→72B(所有 offset 后移,侵入更深,且无索引表也白付);全表统一携带(无向量索引表白付空间)。tuple 层交付:`encode_tuple_with_node_id`/`tuple_node_id` 访问器/decode_tuple 尾部严格校验(位与载荷由编码驱动,调用方手设位被清)/4 枚测试(往返、信号位防御、截断与缺尾响亮、伪造位拒绝)。**本裁决冻结后不可改**(M2 tuple 格式首处语义扩展)。

### Stage C 交付明细(2026-10-14/15)

1. **行内 NodeId 载体(C-1,用户终审 2026-10-14)**:尾置系统列——NodeId 4 字节 LE 尾置于所有用户列之后,`t_infomask2` 加 `HEAP_HAS_NODEID = 0x0800` 信号位;仅建有 HNSW 索引的表携带。tuple 层:`encode_tuple_with_node_id` / `tuple_node_id` 访问器 / decode_tuple 尾部严格校验(位与载荷由编码参数驱动,调用方手设位被清)/ 测试 ×2。pg-am-heap lib 33 绿。
2. **VECTOR type_oid 策略(C-3a)**:专用 `VECTOR_OID = 9877`(系统 OID);dim 经 pg_attribute.len 携带(= dim × 4);`column_type_of_attr(type_oid, len)` 单点解析(builtin_types.rs);pg_type 加 vector 行(typlen −1)、pg_am 加 hnsw 行(HNSW_AM_OID = 9878);catalog 打开校验同步;引擎 `type_oid_of` 的 Vector 臂 + 表列/索引读回走 helper。
3. **挂表索引创建(C-3a)**:`create_hnsw_index_on(table, column, params, dim, metric, selection, seed)`——校验列 = VECTOR(dim) 且 dim 匹配、重名拒;建图 + 建映射 btree + catalog 四行(pg_class/pg_attribute/pg_index/relpages,last_page = 映射 meta)+ registry IndexEntry(key_type = Vector(dim) 标记 hnsw)+ 句柄缓存填充。原 `create_hnsw_index`(utility 无表)保持。
4. **旁路映射(C-2)**:每索引一个映射 btree(key = encode_key(Int8(node_id)),值 = ctid);登记 = relpages 行 last_page(M5 形态 last==first ⇒ 无映射,向后兼容);`hnsw_map_put/get/remove` + `hnsw_index_map_page`;映射 btree 的 rel_oid 复用 index_oid(WAL 标识语义)。m6_hnsw_map.rs 3 绿。
5. **DML hook(C-3b/c/d)**:insert = 图 insert(先)→ 行尾置 NodeId → heap insert → 映射 put(事务内,btree undo 对偶);update 两分——非向量列(图零动作,新行携带同 NodeId,映射换 ctid:新条目事务内 + 旧条目删除推迟)/向量列(delete+insert 组合,旧节点 tombstone 推迟);delete = statement 期 heap xmax only(图零动作),commit 持久化后 post-commit 清理(tombstone + 映射删除,pending_hnsw 按 xid 记账,abort/Drop 丢弃)。HOT 路径图零动作(映射仍指 chain root)。NULL 向量列:不进图、不带 NodeId、无映射。
6. **IndexUndo 扩展(C-5)**:`IndexUndoOp::HnswInserted`——insert abort → 图节点 tombstone(NodeId 在 key 的 4 LE 字节);**无 HnswDeleted 臂**(delete 自始不碰图,无需逆操作)。apply_index_undo 加 hnsw_handles 参数,全部 6 个调用点同步。
7. **flush 边界迁移(C-6)**:pg-am-hnsw 的 insert/delete 拆 flush 参数——`insert_unflushed`/`delete_unflushed`(事务内,commit flush 覆盖,WAL 前缀性质);utility 形态(M5 边界①)保持。引擎 hook 用 unflushed;post-commit 清理用 flush 版(善后自带持久化)。测试形态:commit 后 kill(无 checkpoint)→ 重开行可见 + 图节点在(m6_txn_crash)。
8. **崩溃零动作钉(C-7)**:m6_txn_crash.rs 三枚——**P1 回归钉**(in-flight delete × checkpoint × SIGKILL → 恢复后行可见 ∧ 节点 LIVE × 映射在,零图 tombstone)、**commit flush 覆盖钉**(commit 后 kill → 全恢复)、**in-flight insert 钉**(行不可见 + 图残态审计容忍)。"图 WAL 零 undo 记录"由设计承载:M6 零新增记录类(128 保持空闲)+ redo 只重放 121–127(waldump 逐字段断言既有)。
9. **SQL 最小集(C-4)**:tokenizer 加 `[`/`]`/Float;`VECTOR(n)` 类型(dim 1..=2000 硬校验;裸 VECTOR 仍是合法标识符);parse_literal 的向量字面量;literal_to_value 的 Vector 臂(dim 精确匹配);WHERE 的向量比较响亮拒绝(排序面归 Phase 4b)。m6_sql_vector.rs 4 绿。
10. **施工中抓获**:redo 的 loser 索引补偿对 Vector 列直接 encode_key 崩溃——loser 补偿循环跳过 hnsw 索引(它的 loser 语义由图+行过滤承载,不走 btree 补偿)。

**对抗审查回流(2026-10-15,一轮:agent-23 verdict **FAIL** → 1 P1 + 2 P2 + 2 P3 + 4 nano 全部闭合)**:外部 review 在"验证声明真实性"面抓获——**P1(门禁红)**:pg-catalog 集成测试 tests/bootstrap.rs 的 types/am 计数期望未随 bootstrap 新增行同步(6→7、2→3),确定性红而非 flaky;主线"workspace 唯一失败 = flaky"的声明失实——教训登记:grep 计数口径要逐条看内容,不能只看计数。**P2-1(存量行不回填)**:create_hnsw_index_on 不扫表回填——修复 = 非空表响亮拒绝(M6 范围现实口径;回填归后续),测试钉。**P2-2(同表第二 hnsw 索引不拒)**:重名检查按(表,列)对放行同表异列——修复 = 创建时拒"表已有 vector-keyed 索引"(行内单 NodeId 载体 ⟹ 每表至多一个),测试钉。**P3-1(open() rustdoc 腰斩)**:expected_params_of 插在 open 文档中间——挪位到 open 之后,文档接回。**P3-2(覆盖缺口)**:补 MapRemove 臂测试(非 HOT 跨页非向量更新——map 换新 tid、零 tombstone、零新节点)+ delete/update_vector 的图侧 tombstoned_count 直钉。**nano×4 登记**:①裸 Float 字面量解析为单元素向量(非向量列被 literal_to_value 响亮拒,无静默面);②hnsw_map_* 每次 relpages 堆扫描 + 重开 btree——Stage D 过滤管线需批量/缓存形态(登记);③hnsw 表行上限被 NodeId 顶破 4B(响亮 TupleTooLarge)口径变化登记;④f64→f32 窄化溢出向量可进无索引表(heap 不验有限性,图 funnel 会拒——边界一致,登记)。复跑:pg-catalog 18 绿、m6_dml_hook **13** 绿(+5)、fmt/clippy(双口径)/doc 绿、lib 181 绿不变。另:验证声明口径教训已吸收——状态行数字逐条对应实跑命令。

**二轮对抗审查回流(2026-10-15/16,agent-23 复审 verdict **PASS** 带残留,全部闭合)**:①**P2 残留(非空表拒绝的并发洞)**——scan 用 SI 快照不持表锁,in-flight 行不可见致漏拒;修复 = 非空检查包进持表级 Exclusive 锁 + 重取快照的事务(照 btree create_index :1447 先例注释形态),两方向正确(committed 行必见→拒,aborted 行消失→放)。②**P3(second_hnsw 测试打错臂)**——原测试同列建第二索引,走老的 IndexExists 臂,新表级拒绝臂零覆盖;修复 = 双向量列 schema + 异列建第二索引 + 断言 "already has an HNSW index" fragment 钉死臂位。**nano×2 登记**:map 双条目残留的 lookup 决胜序未钉(方向安全,严格化 = 扫同键条目数);非空判定的全表扫代价登记(可加 exists 短路)。pg-txn `test_shared_victim_double_ring` flaky 与 Stage C 无因果(diff --stat 实证 pg-txn 零 diff),登记。复跑:pg-catalog 31 绿、pg-engine 全套件 0 FAILED、clippy 双口径绿、fmt/doc 绿。**review 总账闭合:两轮(主线施工期抓获 + agent-23 一轮 FAIL + 二轮 PASS-带残留)全部闭合。**

**三轮对抗审查回流(2026-10-19,外部独立 review verdict **FAIL** → 1 P1 + 1 P2 + 2 P3 + 4 nano 全部闭合)**:**P1(update 向量变更的 abort 不 tombstone 新图节点)**——update_inner 的向量变更分支漏记 IndexUndoOp::HnswInserted(对照 insert 路径有);探针实证 abort 后新节点 LIVE 无 tombstone,泄漏随 abort 线性累积。修复:补 undo push(与 insert 路径同构)+ 回归测试 `update_vector_abort_tombstones_new_node`(node_count==2/tombstoned==1/映射撤销/行复活)。**P2(创建路径锁外窗口)**:非空检查持锁了,但建图/建映射/catalog/registry push 全在锁外——窗口内并发 insert 的行无 NodeId 永久不可见。修复:全部并入同一持 Exclusive 的 auto_commit(btree create_index 的"全程持锁"先例),registry push 在锁释放后(crash 后从 catalog 重建,安全)。**P3-1(commit 锁序)**:release_all 先于 post-commit 清理——交换(清理先于放锁;run_pending_hnsw 不取 lock_manager,无死锁),TxnHandle::commit 与 auto_commit 两处同型。**P3-2(delete_unflushed 死 API)**:v1.4 后无消费者(post-commit 清理用 flush 版)——删除,delete_impl 保持。**nano×4 处置**:①`VECTOR (3)` 带空格不识——tokenizer 加 skip_whitespace,修复;②tuple_node_id 全解码开销登记(Stage D 高频路径前建议 tail-only);③hnsw_map_* 扫描+重开开销已登记 Stage D;④utility create_hnsw_index 建映射无消费者登记。复跑:pg-engine 全套件 0 FAILED(m6_dml_hook 14)、pg-am-hnsw lib 181 绿(delete_unflushed 删除后)、clippy 双口径绿、fmt/doc 绿。

**四轮对抗审查回流(2026-10-19,外部独立深审 → 1 P3 必修 + 1 P3 登记 + 1 P3 收口 + 1 nano,全部闭合)**:**P3-A(insert_inner 下标 panic 回归,必修)**——hnsw 分支的 `values[*col_index]` 在 encode_row 长度检查前执行,短 values 时公开 API 直通 panic(探针实证 index out of bounds;无 hnsw 索引的表是响亮 InvalidArgument)。修复:改 `values.get(*col_index)`(镜像 update_inner 既有形态),短值落回 encode_row 的响亮检查。**P3-C(注册表发布滞后残留窗,收口)**——Round-3 P2 修复后,registry push 仍在锁释放后(直线段窗口:并发 insert 此时无索引维护 → 行无 NodeId 永久不可见;btree create_index M2b 同形先例)。修复:两条 create 路径(btree create_index + hnsw create_hnsw_index_on)的 registry push(与 hnsw 句柄缓存)挪进持 Exclusive 锁的 auto_commit 闭包内——窗口归零(内存注册表,非 lock-manager 锁,与 run_pending_hnsw 同论证)。**P3-B(DROP TABLE 不清理索引,登记)**:drop_table_inner 只释放堆链;索引侧四类 catalog 行(pg_class 'i'/pg_attribute/pg_index/relpages)与全部索引页(btree 叶页、HNSW 图页 + map 页)永久泄漏,运行中会话的 indexes/hnsw_handles 也不清理——btree 自 M2b 即同形(系统性残留),Stage B/C 把泄漏面扩到图+map 页;探针实证无响亮失败、无错误结果(OID 单调不复用 + indexes_of 按存活表过滤 → 陈旧 IndexEntry 休眠不可达)。处置:按 M2a "leak, never corruption" 同款口径登记,与将来 DROP INDEX stage 合并收口(本文登记)。**nano**:VECTOR 空格已修(三轮)。复跑:engine_create_index 7 绿、m6_dml_hook 14 绿、m6_hnsw_map 3 绿、clippy/fmt 绿。**累计审查轨迹:Stage C 合计四轮(一轮 FAIL → 二轮 PASS-带残留 → 三轮 FAIL → 四轮 1P3+2P3 修复),全部闭合。**

**五轮对抗审查回流(2026-10-20,外部独立深审 → 1 P1,当轮闭合)**:**P1(vacuum Phase 4 未跳过 HNSW 索引,确定性 hard-fail)**——vacuum 的索引清理循环(engine.rs:2747)对每个条目 open_btree,HNSW 索引的 meta 页被当 btree meta 打开,root_from_meta 报假 corruption("holds no root record");三步复现(建索引 → insert → delete → vacuum)。与施工中已抓获的 #10(loser 补偿 Vector encode_key)同族——Vector guard 在真空路径漏掉(insert/update/delete/loser 补偿四处都有,vacuum 没有)。修复:循环首行加 Vector guard(图/旁路映射的回收归 Stage E vacuum 通道,不归此循环)。回归测试 `vacuum_on_hnsw_table_skips_the_graph_index`(vacuum 成功 + 图不动 + tombstone 完整)。复跑:pg-engine 全套件 0 FAILED、clippy/fmt 绿。**教训登记(本轮同族第二例):Stage C 引入非 btree 索引进 registry 后,所有"按 registry 遍历索引"的消费点都必须有 Vector guard——本轮 vacuum 是最后一个未加的点;下轮 review 前先 grep `indexes_of(` 全量核对。**

## Stage D(M6):可见性过滤管线 + tombstone 读侧生效

**状态**:✅ 完成(2026-10-19/20 落码,八轮对抗审查闭环:一轮 agent-23 PASS 带 1 P3 + 5 nano 当轮闭合;二轮 PASS 带 1 P2(post-commit 映射删除无快照水位线——按用户终审 stage 内闭合:水位门推迟 + auto_commit/TxnHandle 双调用点快照作用域修复);六轮外部深审 1 P3(TxnHandle::commit 孪生快照污染水位);七轮外部深审 1 P1(map.lookup 单条 → lookup_all 逐条可见性裁决);八轮外部深审 1 P1(推迟残留 map 条目 × vacuum 整页释放 × freelist 跨表转手 → 跨表数据泄漏;修复 = vacuum Phase 4 死行通道删映射,§4.1 相位序对 map 与 btree 同等成立)+ 1 nano(双重 decode),全部闭合):m6_search_visibility **16** 绿、pg-engine 全套件 0 FAILED、workspace debug 全套件 **EXIT=0 零失败**(siftsmall 在场,recall 门真实执行非跳过)、recall@10 = **0.9990** 逐位同值、fmt/clippy(默认 + --all-features 双口径)/doc -D warnings 三档绿、护栏 pg-am-hnsw 零 pg_txn 依赖(Cargo.toml + src 双向 grep)通过;已 commit——`20eb732`(主体)+ `d381b1a`(二轮 P2)+ `44c9b57`(六轮 P3)+ `5d7c7d6`(七轮 P1)+ `0e56034`(八轮 P1)
**验收**:`cargo test -p pg-engine` / `cargo test --workspace` 全绿;护栏:pg-am-hnsw 零 pg_txn 依赖(源码 + Cargo.toml 双向核对)

### 交付内容

1. **过滤管线(选型 §7 五步,engine.rs `hnsw_search_visible`)**:表关联 hnsw 索引查找 → 句柄缓存取共享句柄 → 五步管线——①2k 候选起步(ef 取 max(ef_base, want));②批量映射正查(一次 open btree,逐候选 lookup;无命中 = tombstone 主通道,弃);③回表可见性(`heap_tuple_visible`,HOT 链跟随,只读不取行锁);④行内 NodeId 复核(`tuple_node_id` == 候选,错配即弃——槽位复用张冠李戴永不产生错结果);⑤不足 k 条 → ef 倍增重搜,**≤3 轮封顶**,终止返回可见子集(允许少于 k)。返回 `(tid, distance)` 升序。k==0 早退。**原 `hnsw_search`(utility 薄包装)保持不动**(M5 口径;事务可见性过滤走新 API)。
2. **tombstone 读侧生效**:删除节点的三道防线——映射已删(主通道,正查无命中)/行已死(回表 MVCC)/复核(行内 NodeId);tombstoned 节点可路由不进结果集;图内跳过优化不做(登记为 vacuum 前性能观察项)。
3. **ground truth 与 recall 口径**:ground truth = **可见行集合上的暴力 top-k**(`brute_force_visible` 测试内实现);小语料(ef ≥ n 近似精确)下过滤搜索必须**逐位等于** ground truth(id + 距离);病态放大钉:无可见行时放大封顶返回空(不挂不溢出)。
4. **并发 × 过滤集成测试**:并发 insert/delete × 并发 `hnsw_search_visible`——每 hit 无重复 + 指向真实存在的行(槽位占用钉);quiesce 后审计全绿。测试的 TOCTOU 教训登记:验证"搜索时刻可见"不能用事后 scan 再验(deleter 的 auto-commit 在窗口内合法删行)——可见性正确性由 D-1 单测钉,并发测试钉"无重复 + 无幻影行 + 不崩"。
5. **m6_search_visibility.rs 10 枚**:committed 可见/in-flight 隐藏/aborted 隐藏/deleted 隐藏(tombstone)/错配弃(手工 forge 唯一错配条目)/ef 重搜填补 k/ground truth 定义钉/小语料逐位等/无可见行封顶空/并发集成。

**对抗审查回流(2026-10-20,一轮:agent-23 verdict **PASS** 带 1 P3 + 5 nano,当轮闭合)**:①**P3(ef_retry 测试覆盖假象)**——原测试删远留近,round 0 即填满 k,重搜路径零执行;修复 = 删近留远(round 0 候选全为已删行 0 幸存,round 1 才捞回 3 行——填补路径真执行)。②**nano 处置**:`want = k << (round+1)` 溢出改 saturating(病态 k 钳制不回绕);管线注释"each retry doubles ef"措辞修正(ef_round = max(ef_base, want),ef_base 大时 ef 不增但候选池仍扩);brute_force 决胜序与管线 (dist, NodeId) 的巧合面登记(换数据遇等距即假红——严格化 = 决胜键经映射取 NodeId,登记);并发测试 deleter 吞错改计数进 violations;k==0 早退在索引查找后(无索引表 + k==0 → IndexNotFound 而非空集,与 raw search 语义差异,登记可接受)。**亲验为净(下轮勿重复)**:五步顺序与短路逐行核、候选重复语义(单轮 visited 互异 + 跨轮重算不累积)、并发交错三方时点全弃置方向、复核完备性(HOT 链尾版本复核 + 全版本同 NodeId 不变量成立)、recall 口径真实(ef≥n 时 flood 精确)。复跑:m6_search_visibility **10** 绿、fmt/clippy 绿。

**二轮对抗审查回流(2026-10-20,agent-23 二轮 verdict **PASS** 带 1 P2 + 2 nano,全部登记)**:本轮主攻一轮未覆盖的"post-commit 清理 × 快照水位"面。**P2(post-commit 映射删除无快照水位线——repeatable-read 在 ANN 路径上破,真实语义缺口)**:post-commit 清理在 commit 落盘后立即删映射条目,不查 vacuum 水位线——交错:T_read 持旧快照 S、T_del DELETE 并 commit → 清理删映射 → T_read 以 S 再搜:候选在(tombstone 不影响路由)但映射 miss → 弃;而 S 下行经 MVCC 明明可见(行本体在 horizon 保护下未被回收)——同快照两次 ANN 结果不同,ANN 独有的不一致(堆 scan 路径不受影响)。**收窄**:tombstone 无需推迟(状态位不是谓词,早打无害);只需把 **map remove 推迟到水位线之后**(oldest_snapshot_xmin 现成):旧条目保留期间,旧快照命中旧 tid → 行可见 → 复核过 → 返回 ✓;新快照命中旧 tid → 行死 → 弃 ✓ 两方向都正确。**处置:归 Stage E(vacuum 通道本来就有水位线)——映射删除推迟到水位线之后,随死行驱动补刀同通道承载**;Stage D 收口不阻塞(M6 验收口径未承诺 RR 下 ANN 一致性;堆读路径正确)。**测试缺口登记**:现 10 枚全用 Snapshot::everything(xmin=0 不进 horizon registry)——"旧快照跨 delete-commit 重读"形态零覆盖,Stage E 落地时补。**nano×2**:①hnsw_handle/pending lazy open 的双开 benign 竞争(双 open 幂等无害,覆盖写,代价 = 双份 O(hwm) skip-ahead 冷路径,登记);②Snapshot::everything 不进 horizon registry 的口径登记(测试面;生产调用方传 everything 类快照时 P2 面更宽——随 P2 归 E)。**亲验为净(下轮勿重复)**:管线×清理竞争其余面全净(abort 后清理不可构造、update MapRemove×新映射竞争双方向正确)、lazy open 双开无害、映射 btree 并发 M2c 帧锁串行、everything 的 aborted 判定、数值边界、多轮重搜无双计、HOT 链复核、与其他读路径无共享冲突。

**二轮 P2 修复闭合(2026-10-21,用户终审要求 stage 内闭合)**:post-commit 清理的映射删除按水位线推迟——`run_pending_hnsw`/`pending_hnsw_one` 加 `oldest_xmin` 参数(两个 commit 调用点传 `txn.oldest_snapshot_xmin()`),Tombstone/MapRemove 两臂的 map remove 只在 `oldest_xmin > xid`(无活快照比该删除老)时执行;否则推迟,残留归 Stage E 死行通道。**施工中抓获的真 bug(打点定位)**:auto_commit 的 `_snap_guard` 活得比清理久——本事务自己的快照注册在 registry 里,水位线把它算进去(打点实证 oldest==xid,永不删);修复 = snap+guard 作用域收窄到 op 调用(op_result 块),commit 后清理时本事务快照已释放。**新增 TxnHandle::snapshot() 访问器**(M6 Stage D,ANN 路径供调用方取事务快照)。回归测试 `old_snapshot_keeps_seeing_deleted_row_until_watermark`:旧快照跨 delete-commit 重读仍返回该行(推迟期映射保留 ✓)+ 新快照不见 ✓ + 读者结束后水位清 → 后续删除正常删 ✓。复跑:m6_search_visibility **11** 绿(+1)、pg-engine 全套件 0 FAILED。**教训登记(本轮真坑)**:"快照注册的生命周期"类 bug——guard 的作用域就是注册的生命周期,清理/水位读取点的活快照集必须显式推演;同类面(任何"提交后读水位"的路径)已核:vacuum 的 horizon 读取在独立事务内(不受本事务快照污染)✓。

**六轮对抗审查回流(2026-10-21,外部深审 → 1 P3 + 2 nano,全部闭合)**:**P3(TxnHandle::commit 读水位时自己的快照仍注册——显式事务删除的 map remove 100% 被推迟,探针实证)**——d381b1a 在 auto_commit 里修掉的形状(_snap_guard 收窄)在孪生调用点 TxnHandle::commit 没同步:_snapshot_guard 是 self 字段,活到函数末尾才析构 ⟹ oldest_snapshot_xmin() ≤ xid ⟹ map_removable 恒 false。修复:_snapshot_guard 改 Option<SnapshotGuard>(Drop 类型不能部分 move),commit 里 run_pending_hnsw 前 take+drop——显式事务删除的映射删除自此真实落地。回归测试 `explicit_txn_delete_removes_map_entry`(begin_txn → exec DELETE → commit → 断言映射已删)。**nano×2**:①hnsw_search 的 doc 注释整体出现两遍(Edit 锚到旧尾部)——合并为一份;②hnsw_search_visible 的 .expect("carries a sidecar map") 改响亮 Err(catalog 损坏的 M5 形态/腐坏行不再 panic)。**文档口径修正**:stage_spec 五轮闭合段"两个 commit 调用点传 txn.oldest_snapshot_xmin()"的"已核同类面"声称当时不实(TxnHandle::commit 恰未核)——本轮实证后收口。复跑:m6_search_visibility **12** 绿(+1)、pg-engine 全套件 0 FAILED、clippy/fmt 绿。

**七轮对抗审查回流(2026-10-21,外部深审 → 1 P1,当轮闭合)**:**P1(map.lookup 单条 → lookup_all——水位窗口内新快照确定性漏行,探针实证)**:非向量非 HOT 更新 + 旧快照存活时,旁路 btree 同节点双条目(旧 tid 等水位 + 新 tid);单条 lookup 返回小序旧 tid(死)→ 新快照弃 → 行 100% 漏(ef 三轮无法自救——每轮图返回同节点、lookup 返回同死 tid)。这是 P2 水位门的读侧镜像:水位门保护旧读者,单条 lookup 让新读者同窗漏读——只有 lookup_all + 逐 tid 可见性裁决才能同时服务两类读者。修复:管线第 2 步改 lookup_all + 逐 ctid 可见性+复核,取第一个可见者(每快照下同一节点至多一个版本可见,不重复)。**回归测试** `update_with_old_snapshot_both_readers_see_the_row`(建 id 二级索引强制非 HOT;update 持旧快照;新快照找到新版本 + 旧快照仍找到旧版本 + 两版本 tid 不同)。**已核实通过部分(登记)**:水位门逻辑、快照守卫作用域(auto_commit op_result 收窄 + TxnHandle Option take)正确;12 枚测试全绿的两方向覆盖。**测试缺口闭合**:DELETE + 水位两钉之外补 UPDATE 方向钉。复跑:m6_search_visibility **13** 绿(+1)、pg-engine 全套件 0 FAILED、clippy/fmt 绿。

**八轮对抗审查回流(2026-10-21,外部深审 → 1 P1 + 1 nano,当轮闭合)**:**P1(推迟残留的 map 条目 × vacuum 整页释放 × freelist 跨表转手 → ANN 搜索返回另一张表的行,探针实证)**:水位门(二轮 P2)让 map 删除推迟到快照水位之后,而 vacuum Phase 4 的 Vector guard 只 `continue`——残留条目跨 vacuum 存活;全死非链头页被 unlink+free 后,**全局 LIFO freelist** 把页转手给任意关系;新表同 schema 行落同页同槽且 node_id 撞车(各索引独立小整数顺序编号,撞车是常态而非巧合)→ 外表行通过可见性判定与行内 NodeId 复核,被当作本表搜索结果返回(审查方探针:a 的 ANN 搜索返回 b 的行 id=999;本轮主线以确定性布局独立复现同型泄漏)。根因 = §4.1 相位序不变量("死槽复用前,指向它的所有索引条目已在本趟 WAL-durable 删除")此前只对 btree 成立、对 map 不成立;NodeId 复核的隐含前提"tid 解析到本表行"被页转手打破。此前 d381b1a 把推迟残留登记为"空间问题归 Stage E"——探针证明页复用下是**正确性/数据暴露问题**,不能等 Stage E。**修复**:vacuum Phase 4 的 Vector 分支不再跳过——逐死链根重读行内 NodeId(新增 `read_node_id_by_tid`;死行在 phase 5 前仍物理可读),从旁路 map 删除 (node_id → root_tid) 条目,`EntryNotFound` 按 §4.3 同例容忍(计数入 `index_entries_removed/already_gone`,字段文档已同步);**刻意不 tombstone 图节点**——committed-delete 的 tombstone 已在 post-commit 落地,且非 HOT 非向量 UPDATE 复用同一 NodeId 给活的新版本(盲 tombstone 会翻活行的节点;孤儿节点的 tombstone 决策归 Stage E 审计驱动通道)——删映射即正确性充分(管线第 2 步 miss 即弃)。次级形态(跨 schema 撞车 → 解码失败 → 搜索响亮失败)同链条一并关死。**回归测试 ×3**:`vacuum_removes_watermark_deferred_map_entries`(单表直钉:推迟条目不过 vacuum)+ `vacuum_closes_deferred_entries_before_cross_table_page_reuse`(跨表全链确定性重构——同 schema 同宽行 ⟹ 两表 rows-per-page 相同 ⟹ b 的 spill 页(a 的第二页,首个被释放、最后被复用)上 node 编号与 a 的残留 key 逐槽撞车;修复前 a 的搜索返回 b 的行(红),修复后候选经 map-miss 被弃(绿))+ `vacuum_keeps_live_entry_of_reused_node_id`(UPDATE 方向鉴别钉:非 HOT 更新复用 NodeId,vacuum 只删死版本条目、活版本条目原样保留,行仍可搜)。**nano 闭合**:`read_row_by_tid_with_node_id` 双重 decode(`tuple_node_id` 内部已 `decode_tuple`)——改一次 decode + 尾部 4 字节直读(搜索热路径;`decode_tuple` 已校验尾长,直读安全)。**亲验为净(审查方登记,下轮勿重复)**:空槽优雅、同表槽/页复用受复核保护、compact 保槽位号、无 map 读 TOCTOU、TxnHandle::snapshot() curcid 语义、每表单 HNSW 护栏、七轮 lookup_all 修复本身正确(SI 互斥论证成立)。复跑:m6_search_visibility **16** 绿(+3,两枚新钉红→绿验证成立)、pg-engine 全套件 0 FAILED、fmt/clippy(双口径)/doc 绿。**Stage E 开工注记**:本轮把"死行驱动补刀"的删映射半边提前到了 vacuum Phase 4(正确性必需);"补 tombstone"半边与孤儿节点/INITIALIZING 残留处置仍在 Stage E——落地时须沿用"活行可能复用同一 NodeId"的鉴别纪律,不得盲 tombstone。

## Stage E(M6):vacuum 扩展——泄漏账监控 + 局部重建

**状态**:✅ 完成(2026-10-22/23 落码,**三轮对抗审查闭环**:一轮 agent-23 PASS(2 nano 闭合),二轮深审 PASS(1 nano 收敛判据立文 + 2 语义立文;三探针实证:崩溃重放收敛/delete×redirect 竞赛无害/E-2 多版本一趟收敛),三轮独立复核 PASS(P3×1 = 上界断言登记缺口,已登记延期至 Stage F plan:299 并发 crash rounds;nano×1 = leak_ratio 棘轮语义,登记 Stage F 监控拆两档)——逐面亲验为净):pg-am-hnsw lib **185** 绿 + 全套件 EXIT=0、loom 四模型 release bound-2 全绿(**1149s**;审查方复跑同绿 2233s/777s)、pg-engine 全套件 EXIT=0(m6_leak_report 4 + m6_hnsw_vacuum 5 + m6_search_visibility 16 + 既有全部)、workspace 全套件 debug EXIT=0 零失败(siftsmall 在场,recall 门真实执行)、fmt/clippy(默认 + --all-features)/doc 三档绿;未 commit——等用户确认,message 前缀 `PHASE2-M6-StageE`
**归属**:选型 §8.3/§9;**物理回收不做**(§9 收缩口径:只标记、重定向、泄漏记账)
**验收**:`cargo test -p pg-am-hnsw && cargo test -p pg-engine` / `cargo test --workspace` 全绿

### 交付内容

1. **E-1 泄漏账监控(选型 §8.3/§9 监控)**:engine 级 `hnsw_leak_report(table, threshold)`(engine.rs,`HnswLeakReport` 出库)——三项合计泄漏账 = tombstoned + 崩溃残留(initializing + orphan_entry,`audit_index` 既有计数)+ **孤儿映射条目**(新增:旁路 map 全量 range_scan + 逐条目回堆探活,horizon-free 死性规则 = 槽空 / xmin aborted / xmax committed,**在飞行(in-progress)不算孤儿**——否则普通并发流量误报);另附可达性诊断三项(unreachable_live/initializing/tombstoned,§12.5 quiesce 前提立文)。比例 = 三项合计 / node_count;阈值可配(默认 `DEFAULT_HNSW_LEAK_THRESHOLD = 0.10`,有限性 + [0,1] 校验),超阈 = `rebuild_recommended`(建议只,不自动触发)。测试 `m6_leak_report.rs` 4 枚:净零基线/删除计数 + 阈值翻转(含自定义阈值)/推迟条目计入孤儿且 vacuum 后清零(Stage D 八轮通道的账面对账)/阈值与无索引响亮拒。
2. **E-2 死行补刀 tombstone 半边(选型 §9,正确性部件)**:vacuum Phase 4 Vector 分支在八轮删映射旁补**鉴别 tombstone**——死链根 NodeId N,`map.lookup_all` 逐条目 `tuple_dead_at_horizon`(scan_dead_tuples 同规则:aborted 插入者 / 已提交删除者老于水位,LOCK_ONLY 掩码,**在飞行读作不死**);无任何活版本条目才 `handle.delete`(幂等);INITIALIZING 残留 = InvalidOperation **容忍跳过**(§8.3 孤儿记账拥有,不响亮);顺序镜像 post-commit(先 tombstone 后删映射,崩溃收敛 = 下趟幂等重试)。**鉴别纪律(Stage D 八轮注记落地)**:非 HOT 非向量 UPDATE 复用同一 NodeId 给活的新版本,盲 tombstone 会翻活行节点——`vacuum_never_tombstones_a_node_id_reused_by_a_live_version` 钉死。测试 `m6_hnsw_vacuum.rs` 3 枚:崩溃 loser 残留(mem::forget 杀 + reopen:行不可见 + 残留节点非 plain-LIVE + 孤儿条目清零)/鉴别钉/普通删除幂等 no-op(二次 pass 报告逐等)。
3. **E-3 局部重建(选型 §9,风险中心)**:`HnswIndex::redirect_tombstoned_in_edges`(pg-am-hnsw,`RedirectStats` 出库)——单次全扫(冷路径每节点一 pin,audit 惯例)建状态 + 邻接视图;逐 LIVE holder 的 X→T 边:**替换**为 T 的最近 LIVE 层-l 邻居(≠X,"次近邻"语义,total_cmp + id 决胜确定性)/**已在表中则删边**(边对连通冗余;保序去重)/T 无活邻居则**保留**(连通性永不降,tombstoned 节点仍是合法路标)。覆写走 insert step 6 同型(holder 节点 latch 覆盖整个读改写 → 122 SetNeighbors 原位覆写 → pd_lsn),**零新记录类**;入口点/meta 不动;tombstoned/INITIALIZING holder 的出边不动(登记);幂等渐进(崩溃留下已覆写前缀,下趟续做);pass 成功边界一次 flush。**语义修正(施工中抓获)**:初版替换候选先过滤"不在 X 表中",导致全连接图(12 节点 × m_max0=32)全部落空成 kept——修正为"最近 live 邻居,不看表成员;在表中 = 冗余删边",这是 §9"重定向到次近邻"语义在稠密图上的正确读法。engine 驱动 `Engine::hnsw_vacuum(table)`(`HnswVacuumStats` 出库):AccessExclusive 表锁 = §9 独占执行机制(DML 排队;**无锁搜索照跑**——读者只见旧/新邻表其一,皆合法图);与 heap vacuum 各管各的(同锁仅串行,互不阻塞内部);返回重定向计数 + 事后泄漏账。测试:lib 单测 2 枚(**swap 自算预言机**:首 holder 的替换目标独立重算逐等 + kept 条件独立重推(残留 tombstoned 边 ⟺ T 无活邻居)+ meta 不动 + LIVE 可达性不降 + 幂等;**keep 确定性钉**:两节点图,唯一邻居即 holder 本身 → 无替代 → 保留)+ engine `m6_hnsw_vacuum.rs` 2 枚(end-to-end:泄漏账建议 → 重建 → tombstoned 节点仍在图(零物理回收)+ 搜索只回活行 + 幂等;无索引响亮拒)。
4. **E-4 loom 第四模型 + 不对称率口径(选型 §12.1/§12.3)**:`loom_redirect_insert_interleave`(hnsw_loom.rs,bound-2 验收口径)——3 节点 + 1 tombstoned 种子图(driver 段 hoist),写者 insert × 重定向 pass 竞争;事后 `audit_index` 绿 + `audit_reachability` 的 unreachable_live 为空(丢反向边必然搁浅新节点)+ 每活节点自召回——holder latch 的读改写纪律(两侧同型)被证明是机制不是断言。**`audit_symmetry`(pg-am-hnsw,`SymmetryReport` 出库)**:页驻版不对称率,**LIVE–LIVE 口径**——M4 基线 15.35% 量自无 tombstone 图,其边天然全 live-live;含 tombstone 边是 §8.3/§9 泄漏账的管辖,不是图质量信号(实测全物理口径下 drop 的反配对 `T→X` 残留会淹没量测:2% tombstone 比率即 +2.1pp)。**口径确立依据(实测登记)**:生产参数(m=16/m_max0=32)500 节点 10 tombstone,全物理口径 +2.10pp ⟹ 改 LIVE–LIVE 后增量 = swap 引入的 LIVE–LIVE 单边(预算约束的真对象)。测试 2 枚:空图/两节点零单边基线 + **200 节点增量 <1pp 门 + 有向边精确簿记**(victim-incident 边离口径、swap 各增一条 LIVE–LIVE 边,逐等)。

### 关键约束落地与登记

- **槽位复用/页进 freelist/EBR 一律不做**(§5/§9 页格式冻结):重定向只改写边,tombstoned 节点保持 mapped(leak_after.tombstoned_count 不因重建减少——这是收缩口径的如实结果,非缺陷);编码期"顺手回收"未发生。
- **内存形态登记(Stage F 规模评估项)**:重定向 pass 与 `audit_symmetry` 均物化全图邻接(`Vec<Vec<Vec<u32>>>`,hwm 规模)——与 audit 模块"不物化邻居"的冷路径纪律不同,1M 节点规模约 200MB 量级;24h stress 规模实测前评估是否改流式两遍扫(状态位一遍、边处理二遍,O(hwm) 内存)。
- **heap vacuum × hnsw vacuum**:各管各的;同取 AccessExclusive 仅互相串行,互不阻塞内部(§9)。
- **存量幽灵清理口径收窄(对选型 §8.3 的如实登记)**:重定向目标 = tombstoned 节点**only**,INITIALIZING 不入目标集——loom 面下一个 mid-insert 新人节点(< 扫描时 hwm)在 PublishLive 前即被 step 6 连入他人邻表,若把 INITIALIZING 当目标,重定向会摘掉新人唯一的入边、搁浅它(reachability 断言必然抓获)。§8.3"存量幽灵清理归同一通道"在 M6 形态下本就不可触达(幽灵仅存于无表 utility 索引,M6 的 hnsw_vacuum 走表关联通道),且对调后零新增——登记为收窄,非缺陷。
- **loom 新人防御(第四模型首轮实证抓获)**:重定向扫描的物化视图可能含扫描启动后并发 insert 连入的新人节点 id(≥ 扫描时 hwm)——targets/候选两过滤与 `audit_symmetry` 反向查表一律按 id ≥ len 防御(新人永非重定向目标、永非替代者、边归下趟),原始形态是 `states` 越界 panic。生产面该竞争本被 engine AccessExclusive 排除,但"独占执行由模型证明(机制不是断言)"要求原语自身在该交错下不崩——修复后四模型 bound-2 全绿。
- **对抗审查回流(2026-10-23,agent-23 verdict PASS,P1/P2/P3 零,2 nano 闭合)**:逐面亲验为净——redirect 三臂正确性/保序/latch 纪律(与 insert step 6 同型,latch 先于新鲜读)/幂等渐进/WAL-before-data/新人防御完备性;E-2 死性规则与 scan_dead_tuples 逐条一致(多一条"空槽=死",鉴别用途正确)、HOT 面(仅全死链根进 keys)、TOCTOU 归零(post-commit 在 RowExclusive 释放前,vacuum 持 AccessExclusive,互斥串行);E-1 死性规则与 CLOG 边界一致;loom 第四模型断言有判别力(丢反向边必搁浅新人)、max_branches 语义属实(限单执行长度,交错集由 preemption bound 治理);LIVE–LIVE 口径与 M4 基线可比性论证成立、簿记恒等式独立复核为真、<1pp 门有判别力;engine.hnsw_vacuum 锁形态与 §9"各管各的"相符。**nano ①**:`edges_kept` 折叠"边已不在"臂(与"无替代保留"不同类)——闭合:`RedirectStats::edges_kept` 文档 + 代码注释声明折叠口径,恒等式不受影响。**nano ②**:E-2 逐死行一次 flush(online 形态复用)vs 重定向 pass 末一次 flush——粒度不一致登记;冷路径正确性无差,若大规模删除负载下可闻再议批量 flush(unflushed 形态 + pass 末统一,Stage F 评估)。
- **三轮独立复核回流(2026-10-23,外部深审 verdict PASS,P1/P2 零;P3×1 + nano×1 闭合)**:**P3-1(登记缺口)**:coding-plan:275"残留上界 ≤ 崩溃窗口 × 并发度(§8.3)进审计断言"既未实现也未登记延期——属实,本轮闭合:并发度=1 退化形态已由 E-2 崩溃钉覆盖(`vacuum_tombstones_crash_residue_node_and_reclaims_orphan_entry` 的 node_count ≤ 1 断言);**并发形态的上界断言延期至 Stage F**——其天然落点在 plan 行 299 的"并发 × SIGKILL 叠加"轮次("in-flight 残留 ≤ 崩溃窗口 × 并发度钉"本就在该行承诺内),Stage E 不重复建设。**nano-1(leak_ratio 棘轮语义,登记给 Stage F)**:分子四项中三项(tombstoned/initializing/orphan_entry)在格式冻结下无削减通道,唯一可削项是 orphan_map_entries(vacuum Phase 4)——阈值一旦触发 rebuild_recommended 永久为真,hnsw_vacuum 不改变比例;方法级文档与登记均已如实声明,不阻塞。**Stage F 监控设计注记**:比例拆两档——"可削减残留(orphan_map,vacuum 动作)" vs "mapped-dead 存量(格式升级窗口的动作)"——让 10% 阈值对操作者含义稳定。正面确认十项(E-2 鉴别纪律、多版本两通道闭环、redirect 三臂与 latch 同型、新人防御完备性、E-1 口径、对称率簿记恒等式、收窄自洽、loom 判别力、约束合规、前两轮 nano 闭合属实)全部独立验证为净,勿重复。
- **loom 模型边界沿用 Stage B 登记**:DirLink 分支不进 loom(路径计数上限),并发覆盖归 m6_concurrent_insert 非-loom 压力形态;probe Mutex 在一切测试构建存在(build-shape disclosure 照旧)。
- **Stage F 引用点**:24h stress 的"quiesce 后一次局部重建 + 复审审计 + recall"介入口径已由 `hnsw_vacuum` + `audit_symmetry` + `audit_reachability` 三件套就位;30s 恢复门不受影响(零新记录类)。

### 验证终态(回填中)

- pg-am-hnsw lib **185** 绿(181 + E-3×2 + E-4×2);全套件(EXIT=0,含 recall 门/crash rounds/snapshot_roundtrip 40)绿;**loom 四模型 release bound-2 全绿(1149s)**——首轮实证抓获真缺陷:重定向扫描读到扫描启动后并发 insert 连入的新人节点 id(≥ 扫描时 hwm)致 `states` 越界 panic;修复 = 新人防御(targets 过滤:新人永非重定向目标;候选过滤:新人可能仍 INITIALIZING,永非替代者;`audit_symmetry` 反向查表同款防御),正是"独占执行由模型证明(机制不是断言)"的落点。loom 注记:第四模型单执行调度点密度超 loom 默认 1000 分支预算(秒级溢出),`run_model_with_branches` 把该模型预算提到 10k(不扩大交错集,只放行单执行长度)
- pg-engine:m6_leak_report **4** 绿、m6_hnsw_vacuum **5** 绿、m6_search_visibility **16** 绿;全套件 **EXIT=0 零失败**;**workspace 全套件 debug EXIT=0 零失败**(siftsmall 在场,recall 门真实执行)
- fmt / clippy(默认 + --all-features 双口径)/ doc -D warnings 三档绿

**二轮对抗深审回流(2026-10-23,agent-23 verdict PASS,P1/P2/P3 零;1 nano + 2 语义立文闭合)**:换攻击角度,三枚临时探针实证(用完即删,树净)——①**崩溃 × redirect**(24 节点 + 2 tombstone + pass → mem::forget 杀 → 重开):audit 绿、tombstone 计数重放一致、第二趟 `in_edges_found == 0` 完全收敛;②**delete × redirect 竞赛**(loom 未覆盖面,200 节点 × 80 连续 tombstone × 3 趟 pass 并发):零 panic、audit 绿、零搁浅 LIVE——三交错(holder 写前被 tombstone/候选算距后被 tombstone/目标扫描后被 tombstone)全部无害实证;③**E-2 多版本一趟收敛**(update×2 复用同一 NodeId + delete,全程水位推迟):tombstone 恰好一次、推迟条目全清、第二趟报告逐等。**推演闭合面**(勿重复):同 holder 双 tombstone 邻居的 T1'==T2' 撞车(新鲜重读下第二目标走 drop 臂)、victim 互指 T1→T2 三处口径一致、上层边/入口点 tombstoned、E-1 槽复用面证伪(相位序使条目先于复用被删)、hnsw_vacuum 的 auto_commit 形态与 vacuum 同型、对称率新人跳过偏差有界、"在飞不判死"臂结构不可达(AccessExclusive 排他,纵深防御)。**nano(收敛判据立文)**:keep 臂稳定不动点每趟被"发现"但零写入——`in_edges_found == 0` 不是收敛判据(重度 tombstone 图永循环),判据 = 零写入(`edges_redirected + edges_dropped == 0`),已立文于 `RedirectStats::in_edges_found` rustdoc。**语义立文 ×2**:①redirect 收敛后 tombstoned 节点可能**完全不可达**——设计终态(入边全部换/删后的残留形态,物理回收归格式升级窗口),`audit_reachability` 的 `unreachable_tombstoned_count` 即其发现手段;②keep 不动点语义同上。**探针断言修正记录**:审查方两枚初版断言红(`unreachable_tombstoned == 0`、`followup.in_edges_found == 0`)查实均为断言错误而非代码缺陷——两点的语义立文即由此而来。

## Stage F(M6):验收 + 对标 + 收口

**状态**:🚧 进行中(2026-10-26 开工;coding-plan 阶段 F,前置 = Stage E 已收口)
**归属**:M6 出口(选型 §12/§14):§14 五项验收全绿;对标落盘;归档;出口 tag(经用户确认)

### 交付进度

1. **F-1 `m6_concurrent_stress`(100 并发 INSERT+DELETE+search)**:`crates/pg-engine/tests/m6_concurrent_stress.rs`,m2c_stress 形态(disjoint id ranges + supervisor/watchdog + 后台 checkpoint)。双模式:`M6_STRESS_ROUNDS`(CI 默认 4,**硬下界 ≥1 零值响亮失败**)/ `M6_STRESS_HOURS=24`(手动验收,wall-clock)。每迭代 5 insert + search + 每 4 迭代 1 delete + 1 abort(把 tombstone 比率压到 ~10% 设计工作点——§12.3 预算的标定点)。quiesce 门:扫描逐等合并簿记(count + content)、`initializing/orphan_entry/orphan_map` 三项零(quiesce heap vacuum 死行通道先收推迟残留)、audit 绿 + unreachable_live 空、recall@10 ≥ 0.95(ef=128,实测 1.0000)、**B − M4 baseline(15.35%) < 1pp**(并发腿;corpus 增长固有漂移不算增量)与 **C − B < 1pp**(修复腿,同 corpus)双门;quiesce 后一次 `hnsw_vacuum` 再全量复审(全程 vacuum 不介入)。**施工中抓获两处 harness 缺陷 + 一处生产语义缺陷(见下)**。
2. **F-2 `m6_crash_rounds`(并发 × SIGKILL 叠加)**:M5 crash-rounds 形态(子进程 + 原子 expectation + RAII reaper)。轮型:full(完工后杀,精确集合)/ mid(进度点杀,**单连接单未记录 op 上界**:|recorded-live \ scan| ≤ conns 与 |scan \ recorded-live| ≤ conns——每连接每次提交后即重写 expectation,未记录至多 1 op;recorded-deleted ∩ scan = ∅)/ **v1.4 P1 特殊轮(r%8==3:in-flight DELETE × checkpoint × SIGKILL → 行可见 + 节点 LIVE + 映射在)**。§14.2 钉:残留上界 `initializing/orphan_entry/hidden_high_level` 各 ≤ 并发度(崩溃窗口 × 并发度,Stage E 三轮延期项在此闭合);恢复 <30s(实测亚秒);heap vacuum 后 orphan_map_entries == 0(committed delete × 清理跳过由死行通道收口);recall@10 ≥ 0.95(恢复后与一次重建后各一遍,实测 1.0000);不对称率上界 30%(下界非缺陷信号,round 8 实测 4.9753% 合法)。CI 默认 25 轮(82s 全绿);`M6_CRASH_ROUNDS=1000` 为手动验收形态。
3. **F-3 pgvector 对标**:`scripts/m6_pgvector_benchmark.py`(brew postgresql + pgvector 配套,全部在 target/ 隔离;`CREATE EXTENSION vector` 即装即用)。同数据集 siftsmall(10k×128d,100 查询)测 recall@10 / 延迟 / 吞吐,与我方 `m6_benchmark.rs` 同口径。环境坎坷登记:本机 /usr/local/pgsql 19devel 与 pgvector 源码 API 漂移过大(LWLock/table_beginscan/read_stream/mul_size 一串不兼容),v0.8.0 与 master 均不可直接构建;改走 brew 配套安装(用户授权)。
4. **F-4 覆盖率复核 + 全量回归**:ci.yml 的 coverage job 已带 `--fail-under 90`(M5 Stage E 修复项)与 flaky skip,**判定以 CI(Linux)报告为准**——M6 提交前 push 时取回;全量回归 debug + release 双跑 + bench smoke(criterion `m2c_100_conn` 冒烟)。
5. **F-5 对抗审查 ×2 + 归档 + 出口 tag**:Stage 0–F 各节三小节;`phase2-m6` tag 经用户确认后打(分支 + PR,tag 打在 main 的 merge commit 上)。

### F-1 施工抓获记录(验收驱动的真实修复)

- **生产语义修复(§12.3 预算反噬)**:初版 redirect 的"最近 live 邻居"替换选择在实测中破预算——50% tombstone 比率下 +4.66pp、~9% 下 +2.36pp(swap 基本只加单边)。修复 = **双向优先替换**:候选中 reverse 边 `c → X` 已存在者优先(rank 0),其次才是最近邻——swap 由"加单边"变"成对",实测修复腿 C − B 转负(增量 -0.2pp)。lib `redirect_swaps_to_next_nearest_under_full_oracle` 预言机同步镜像(rank, dist, id);200 节点对称率预算测试同绿。**这是 Stage F 验收工作反推回 Stage E 原语的一次实质改进**。
- **harness 缺陷两枚**:①合并簿记漏 seed 行(scanned=500 vs live=300,自摆乌龙,补 seed 初始化);②mid 崩溃轮的 recorded-live 断言误把"committed-but-unrecorded delete"当丢失(改为单连接单未记录 op 上界,严格可证)。
- **recall 口径加固**:ef 64→128 边 beam(初版贴底 0.9500 无余量);向量从 id%N 周期分量改 splitmix64 伪随机(周期重复曾把 recall 结构性压到贴底)。改后 recall 稳定 1.0000。

### 验证数字(持续回填)

- F-1 CI 缩短版:100 conns × 400 iterations ≈ 4.7s,recall B/C=1.0000,asymmetry B≈6.6% C≈6.4%(修复腿为负),loom/audit 门全绿;**24h 验收跑后台进行中**(M6_STRESS_HOURS=24,日志 /tmp/m6_stress_24h.log)。
- F-2 CI 25 轮:**82s 全绿**(full/mid/P1 三轮型),恢复亚秒,recall 1.0000/1.0000。
- F-3 我方 `m6_benchmark`(release):bulk 10000 行 14.40s = **694 rows/s**(单事务);auto-commit 1000 行 19.24s = **52 rows/s**(组提交,§13 hwm 串行点回执——per-transaction 提交延迟主导);recall@10 = **0.9990**;查询延迟 pre mean 0.222ms / p50 0.213ms / p95 0.410ms / max 0.462ms,post mean 0.217ms / p95 0.332ms(ef=64);**pgvector v0.8.7 实测**:bulk 3744 rows/s、index build 2.17s、auto-commit 872 rows/s、recall@10 0.9940、延迟 mean 2.871ms / p50 2.988ms / p95 3.561ms / max 9.045ms。**对照读数**:recall 我方 +0.5pp 略优;插入吞吐 pgvector 明显更快(bulk 约 5.4×、auto-commit 约 17×,提交与增量建图成本是主因,归后续调优项);查询延迟我方便宜一个数量级**但口径不同**(进程内 API vs psql 全 SQL 路径,仅作方向性参考)。环境坎坷登记:本机 19devel 与 pgvector 源码 API 漂移大(v0.8.0/master 均不可直接构建),brew 公式依赖 @17+@18 双版本且 @18 未装,最终用已装的 @17 直接编译 v0.8.7 装入其目录(用户授权)。
- 全量回归:workspace debug 全套件 EXIT=0 零失败(126 min,受并发负载影响);**release 全套件 EXIT=0 零失败**;criterion m2c_100_conn 冒烟通过(50 conns × 10 ops,~2.25 Kelem/s);coverage 以 CI 报告为准。**24h 验收跑首轮在 deadline+120s watchdog 处失败(86522s)——某 worker 超时未归,根因未明(引擎活性 vs 环境停顿)**:不盲目加大超时,新增 `M6_STRESS_LOG_PROGRESS` 进度日志(worker start/progress/return)并启动 30min 中跑排查;harness 的不对称率带下界(5%)同步修为仅上界(30%,与 crash rounds 同口径——删除后 LIVE–LIVE 子图可合法低于 5%)。**24h 复跑待根因明确后回填**。

**F-5 二轮对抗复核回流(2026-10-26,agent-23 verdict PASS,P1/P2/P3 零;2 nano 闭合)**:一轮 3 nano 修复全部核验正确;新攻击面全闭合——quiesce 介入顺序(checkpoint 线程先停后 vacuum,无死等面)、恢复计时口径(open 含 WAL replay + catalog/registry 重建,<30s 余量大)、双向优先替换二阶效应(候选恒为 T 的活邻居,recall 三处独立实证无退化,loom 断言与排序正交)、benchmark 映射与计分(pre/post 恒等是机制非巧合)、pgvector harness 解析(裸 SELECT,正则不误吞)、24h 运行时形态(watchdog 不误触)、stage_spec 逐句互洽。**nano ①**:mid 轮 expectation 文件存在性竞态(慢首写 panic)——修复 = 文件缺失按空集处理(与"单连接单未记录 op"上界兼容;缺失 = 未提交或首写未落盘,均被 mid 上界覆盖)。**nano ②**:clippy/doc 补票由主线闭合(双口径 + doc 全绿)。

**F-5 三轮外部复核回流(2026-10-27,外部 review:P3×2 + nano×2 闭合)**:**P3-1(pgvector ef_search=64 未作用于查询会话)**:GUC 不跨 psql 会话,初版在独立进程 SET 后另起会话查询,实际跑默认 ef=40——修复:每个查询文件内 `LOAD 'vector' + SET hnsw.ef_search = 64`,另加 SHOW 一次性实证;复测 recall@10 仍 0.9940(我方略优未被推翻),延迟/吞吐全部重跑回填(bulk 3414 rows/s、index build 2.37s、auto-commit 527 rows/s、延迟 mean 2.503ms / p50 1.165ms / p95 1.856ms / max 128.664ms(单查询离群))。**P3-2(修复腿 .abs() 误杀 >1pp 改善)**:m6_concurrent_stress.rs 与 index.rs 对称率预算测试的 `(C-B).abs()` 改为**有向** `C-B < 0.01`——预算是单侧增量上限,>1pp 的改善不再被判红(与 crash"下界非缺陷信号"同口径)。**nano-1(候选侧越界 panic)**:redirect 候选节点的 `adjs[c][l]` 改 `.get()` + 结构化 `HnswError::Corrupted`(与目标侧同型),for 循环替代迭代链避免闭包返回类型推断问题。**nano-2(文档漂移)**:benchmarks.md 的 release 待回填行同步为 debug+release 均 EXIT=0。复跑:lib redirect/symmetry/stress 全绿,fmt/clippy --all-features 绿。

## Phase 4a Stage B：向量 SQL 语义与审查边界登记

- **ANN 近似检索的结果数口径**：可见非 NULL 行数 ≥ k 时，ANN 仍可能因近似召回或可见性过滤返回不足 k 行；若表内没有 NULL 向量行，最终 LIMIT 结果也可少于 k。**不为此补非 NULL 行**——这是近似检索的固有边界，不是结果完整性缺陷。仅当命中不足 k 时，才在同一 snapshot 下用 heap 扫描补足可见 NULL 向量行，以满足 ASC NULLS LAST 与 FOR UPDATE 行锁语义；不得以“补足 k 行”为由另起精确召回路径。
- **FLOAT8 文本编码归 Stage C 类型映射验收**：Simple Query 当前以 Rust `f64::to_string` 输出距离，其科学计数法阈值和尾零形态与 PostgreSQL `float8_out` 可能有细微差异（如 `1e30`、`1.0`）。Stage C 必须把 PG 兼容文本格式及 golden bytes 纳入验收，不能只覆盖 `5.0 → "5"`；二进制 f64 继续按 network byte order。
- **性能备忘（非缺陷）**：`execute` 入口的向量预检与 `execute_hnsw` / `sort_by_distance` 内的 `prepare_distance` 会重复解码一次 query 向量。当前点查与 siftsmall 验收无性能压力，后续热路径优化时可把验证后的 `DistanceEvaluator` 直接下传，避免重复解析。
- **规划器与错误语义正面登记**：`btree_matches` 对 distance `Expr` ORDER BY 显式让路给 HNSW handler，ExtraWhere 回退责任归属清晰；`IndexExists` 使用 `index {name} already exists`，兼容自定义索引名与 `(table,column)` 重复，避免旧文案误读。
- **配套 CI 修复**：已提交的 M6 `snapshot_roundtrip` 并发测试存在 3 处 `needless_borrow`（两处 `snapshot::save`、一处 `assert_identical`），已做最小修复并复跑 `pg-am-hnsw` 全 feature Clippy 与并发 snapshot 测试；不改变测试语义。

### P3 边界登记（非 Stage B 引入，不阻塞）

- **P3-1 WHERE 比较算子缺口**：当前仅支持 `=`、`<`、`>`；`>=`、`<=`、`<>` 尚不支持，且 `>=` 会被拆成 `>`、`=` 后报出偏晦涩的 `expected literal, got Eq`。补齐比较算子及对应错误诊断归 Phase 6 SQL 完整性工作，不纳入 Phase 4a 当前最小语法承诺。
- **P3-2 标识符大小写语义不统一**：表/索引名及 `relation_name_exists` 使用精确匹配，查询侧列名使用 `eq_ignore_ascii_case`，DDL 的列名查找又是精确匹配，因此 `CREATE INDEX … (V …)` 与 `ORDER BY V <-> …` 的行为可能不同。当前无错误结果，但存在易用性不一致；PostgreSQL 的标识符折叠规则及 typed API/SQL 的统一归 Phase 6，不在 Stage B 扩大改动面。
- **P3-3 wire 距离查询全链路覆盖（已闭合）**：`empty_distance_result_still_reports_float8` 覆盖空结果 OID 701；`distance_row_carries_float8_oid_and_text_value` 进一步联合验证非空行的 RowDescription OID 701 与 DataRow 文本 `5`。Stage C 驱动矩阵继续保留两种形态的回归，不再将该项描述为仅缺空结果覆盖。
- **P3-4 正面确认**：`USING btree (v)` 作用于 VECTOR 列会响亮报 `not an indexable M2b key type`，符合 Stage 0 规格，无需修改。`ensure_float8_storage_supported` 位于 `create_table_inner` 顶部、`create_heap` 之前，不存在该路径的孤儿页；当前改动无 TODO/FIXME 残留或新增不可达 `unwrap`。

### 第二轮功能修复与验收证据

- **超大 LIMIT 与 ScanSpec**：候选数/ef 受图 HWM 约束，结果容量 `min(k,hwm)`，空图早退；`HnswScanSpec` 的 column/candidates/max_retry_rounds 直接驱动内部 policy，M6 默认 2k/3 wrapper 行为不变。
- **名称与事务回滚**：索引仅在自身及父表均 live 时占用名称，drop 后 HNSW/B+Tree 均可复名（含 reopen）；commit 失败回滚 registry/handle，op Err 清理 pending_hnsw。回退先排除 ExtraWhere、缺 LIMIT、DESC 和其他列，再 lazy-open 目标索引。
- **排序与旧目录**：普通 VECTOR ORDER BY 响亮拒绝；FLOAT8 按 PG 规则处理 NaN 和 ±0。真实旧目录通过物理删除 OID 701 + checkpoint + reopen 构造，验证打开兼容与建表拒绝；当前版本目录若同样缺行，无法与合法旧目录区分，作为兼容边界登记。
- **验收证据与 scratch**：siftsmall 每次查询同时断言 `ExecutionPath::IndexLookup`，避免精确 SeqScan 以 recall=1.0 冒充 ANN；非空 wire 距离行联合验证 OID 701 与文本值。`zz_review_probes.rs` 已排除，不将“ANN 必须始终等于精确 SeqScan”的近似语义错误 oracle 纳入交付。

### DROP 事务、回滚并发与 NaN 等值

- **DROP 顺序**：事务 op 只写 drop marker，物理页面释放、heap/table/index registry 和 HNSW handle 清理一律推迟到 commit 成功的 `on_success` 钩子；commit 失败不释放页面、不删除内存项，原表可读且可重试 DROP。`build_registry` 使用 fresh MVCC scan 过滤 aborted marker，`build_index_registry` 只登记父表仍 live 的索引，成功 DROP 后及 reopen 均无孤儿索引。清理时先删除所有 live 入口，再释放页面，post-commit free 失败也只泄漏页面而不会复活 live table；HNSW handle 按 `index_oid` 集合清除，而非误用父表 OID。
- **回滚并发窗口**：`auto_commit_with_hooks` 在锁释放前执行失败回滚，B+Tree/HNSW 的 registry/handle 清理不再落到锁释放之后。确定性回归在创建线程持 Exclusive 后启动等待写者，commit 失败时写者继续，最终 registry/handle 为空。
- **FLOAT8 等值与排序**：`Datum` 手写 `PartialEq`，NaN 与 NaN 相等、±0 相等，和 `PartialOrd` 规则一致；typed `Predicate::Eq` 覆盖 NaN、±0、±Infinity，ORDER BY 继续采用 NaN 大于非 NaN 的规则。

### 相邻并发边界与 post-commit 错误契约

- **lazy-open × DROP**：`hnsw_handle` 在首次 liveness 检查、图 open、publish 前复查及 handle 插入期间持续持有 table registry 与 index registry 的读锁；DROP 清理对应写锁，因此不能在注册表清空后又被 lazy-open 插回旧 handle。open 前后任一检查失败均返回 `IndexNotFound`。确定性交错测试 `lazy_open_cannot_reinsert_a_handle_after_drop` 先把 ANN 停在 publish 前，等 DROP 提交并进入 post-commit cleanup；放行前直接断言两个 registry 的 `try_write` 均被 ANN 的读锁排除（无同步实现与此线程时序无关地失败），随后才放行 ANN 并验证最终 registry/handle 均为空。
- **post-commit cleanup 错误契约**：drop marker 已 durable 且 live 入口删除后，`walk_chain` / `free_page` 失败只通过 `tracing::warn!` 报告并保留未释放页面，DROP 返回成功；调用方不会把“已提交但清理不完整”误当成“未提交、可直接重试”。重试已提交的 DROP 得到 `TableNotFound`，泄漏优先于复活或损坏。`drop_cleanup_error_never_resurrects_a_live_table` 覆盖 double-free，`drop_page_walk_error_after_commit_is_only_a_warning` 以自环链覆盖 walk 失败，两者均验证当前进程与 reopen 后表和索引入口保持删除。
- **无锁 reader × DROP 非目标**：typed `Engine::scan`、普通 auto-commit SELECT 及相应无锁 ANN 路径不取 `AccessShare`，仍可能已解析旧 `TableEntry` 后与 DROP 的 post-commit 页面释放/复用交错。本轮的 post-commit free 与 lazy-open 同步不消除该既有 DDL-vs-DML 窗口，不得宣称此边界已闭合；读取锁、关系生命周期 lease 或按读者/快照 horizon 延迟释放留待后续专门设计。
- **本轮验证（2026-11-09）**：`pg-engine` 全套件与 workspace debug 全量回归均 EXIT=0；`pg-am-heap`/`pg-catalog`/`pg-engine`/`pg-wire` release 全套件 EXIT=0；八个 crate 的 Clippy `--all-targets --all-features -D warnings`、相关 crate rustdoc `-D warnings`、fmt 与 `git diff --check` 全绿。siftsmall SQL ANN release 基准通过：recall@10 = **0.9990**，bulk 10000 行 **13.91s**，查询 mean/p50/p95/max = **0.305/0.297/0.412/0.645ms**，每次查询均断言 `ExecutionPath::IndexLookup`。最终独立只读复核提出的交错测试与 walk-error 覆盖缺口均已修复并复审闭合，无遗留 P1/P2/P3。

## Phase 4a Stage C：Extended Query 与参数化类型协议

- **协议状态机**：`pg-wire` 覆盖 Parse/Bind/Describe/Execute/Close/Flush/Sync；prepared statement 与 portal 分离管理，unnamed 可替换、named 重复响亮拒绝。Describe Statement 返回 ParameterDescription + 文本 RowDescription/NoData，Describe Portal 使用 Bind 选定的结果格式；Execute 不重复发送 RowDescription，支持 max_rows、PortalSuspended 和续传。错误后忽略至 Sync，Flush 不代替 Sync，事务结束清理 portal 而保留 prepared statement。
- **参数化执行**：SQL tokenizer 接受 `$1..$n`，engine 通过 `Literal::Param` 在 AST 内完成类型化绑定，不做 SQL 字符串替换。`Engine::parameter_types` 按 schema 推断 INSERT/UPDATE/DELETE/SELECT/EXPLAIN 与两种距离表达式位置的参数类型；`Engine::exec_with_params` 复用原执行路径与 query stats。缺失/多余参数、跨行或重复参数类型冲突均响亮拒绝。
- **类型与 golden bytes**：Bind parameter/result format codes 均按 0/1/N 展开。Int4/Int8/Float8 二进制使用 network byte order；FLOAT8 文本按 PG16 默认 shortest-roundtrip 记数法覆盖固定/科学计数法阈值、指数符号与补零、NaN/±Infinity/−0。VECTOR 使用 catalog OID 9877，文本为 pgvector 数组，二进制为 `dim:u16 + unused:u16(0) + dim 个 BE f32`，文本/二进制共用维度与 finite 校验。
- **范围与错误分类**：FLOAT8 文本溢出/下溢返回 22003；非法文本值、二进制长度/表示、非法 format code 分别返回 22P02、22P03、22023，不再统一归类为 08P01。engine 公共参数和 SQL literal 写入口径同步拒绝 NaN/±Inf VECTOR 分量，避免 wire 读写契约不对称。
- **驱动验收发现的语法缺口**：`FLOAT8` 已注册为 DDL 类型名；普通小数 literal 改为 `Literal::Float`，不再误当单元素 VECTOR。psycopg2 的公开 cursor API 默认客户端插值，验收不将其谎报为服务端 Bind；其原始向量字面量使用 `AsIs`，Extended Query 服务端 Bind 由 psql、node-postgres 与 rust-postgres 实证。
- **已验证**：pg-wire 全套件 **79/79**（35 协议/类型 + 23 Extended 状态/golden + 11 rust-postgres 实 socket + 10 复审探针）；engine 参数专项 **10/10** 与 pg-engine 全套件通过。psql `\parse`/`\bind_named`、node-postgres 服务端参数、psycopg2 CRUD/事务/ANN 均通过。真实 rust-postgres typed CRUD（含 UPDATE/DELETE）、ANN、EXPLAIN、NULL、错误恢复与 malformed Bind/Sync 恢复均经 TCP 实证。`scripts/phase4a_stagec_psql.sh` 以 golden 文件逐行 diff 输出，不再只依赖 ON_ERROR_STOP。第三方驱动仅安装于 `target/tmp` 隔离环境。
- **解码失败与 failed 状态**：malformed Sync 先置 extended_error 再执行恢复，隐式事务回滚；其他消息体解码错误同步触发显式事务 abort/failed 状态，Unsupported 与 FunctionCall 同样进入 failed。failed 状态下 Parse、Bind、Simple DDL 均返回 25P02，但 COMMIT/ROLLBACK 的 Parse/Bind/Execute 仍被允许并按 ROLLBACK 清理，且 failed COMMIT/ROLLBACK 也发送 25P01 WARNING。
- **事务退出与 portal 生命周期**：`ended_transaction` 仅由语句是否为 COMMIT/ROLLBACK 决定，不再依赖 `txn.is_some()`；failed 状态下执行 COMMIT 后当前 portal 不会被重新插回，重复 Execute 返回 34000。重复 BEGIN 与空闲 COMMIT/ROLLBACK 使用 NoticeResponse/WARNING，不触发 abort/failed。
- **事务与失败语义**：显式事务出错立即 abort 并进入 failed 状态，ReadyForQuery 为 `E`；后续普通语句返回 25P02，ROLLBACK 清理，COMMIT 按 ROLLBACK 返回。Simple Query 先完整解析，DML 使用统一隐式事务，错误后回滚。extended 隐式事务中的 DDL 一律响亮拒绝，避免 auto-commit DDL 穿透 Sync 回滚；**DDL 在 Simple Query 中仍是 auto-commit 的已知非目标，多语句原子性承诺仅覆盖非 DDL 语句**。`Execute(max_rows)` 的消息语义正确，但当前先物化全部结果再截取，不是执行或内存边界，登记为已知限制。
- **独立复核回流**：参数索引以 `u16::MAX` 为硬上限，杜绝短 Parse 触发超大推断分配；extended 隐式事务在 Sync 按成功/失败提交或回滚；EXPLAIN 有 TEXT `plan` 描述，空 Parse 合法，缺失关系在 Parse 报错；失败 Parse 与 Simple Query 正确失效 unnamed 对象；FunctionCall 返回 ErrorResponse + ReadyForQuery，消息体错误可在 Sync 恢复；Close 幂等，恰好整页 Execute 先 PortalSuspended；前端 count 按 u16 解码。TEXT OID 到 inferred VECTOR 的输入转换保留 pgvector 文本语义，Binary format 的 TEXT 载荷也按文本解析，不引入 catalog 探针依赖。
- **最终验收（2026-11-10）**：workspace debug 全量回归 EXIT=0；`pg-am-heap`/`pg-catalog`/`pg-engine`/`pg-wire` release 全套件 EXIT=0；八 crate Clippy、相关 crate rustdoc、fmt 与 `git diff --check` 全绿。最终独立复核确认全部审查项闭合，无剩余 P1/P2/P3。

## Phase 4a Stage D：heap TOAST chunk I/O

**状态**：✅ 完成（2026-11-11；VECTOR 边界、建表注册原子性及零长度缺块修复、专项回归与全量门禁均通过；commit `99aa23e`）。

### 交付内容

1. **隐藏 chunk heap 与目录**：每个含 TOASTable 列的用户表在 DDL 时获得一个隐藏 heap，OID 仅由 catalog `oid_allocator` 分配。主表既有 `pg_class.reltoastrelid` 记录 OID，`pg_rust_relpages.last_page` 记录隐藏链头；普通表 tail 原本只是 advisory 字段，隐藏关系自身不新增任何系统目录行。pre-Stage-D 目录在 open 时通过事务补建并更新两条既有目录行，失败不发布内存状态；二次 reopen 仍正确。chunk 行是 `(valueid Int8, chunk_seq Int4, payload Bytea)` 的标准 heap tuple，payload ≤2000B，seq 从 0 连续递增。
2. **写入与装页**：`encode_row_with_toast` 先外置所有超过 2048B 的值，再按最大 inline 值循环外置并重编主行，直至满足 `MAX_TUPLE_BYTES`；无法继续外置时仍由 HeapAM 返回 `TupleTooLarge`。TEXT/BYTEA/VECTOR 共用 20B 指针和 chunk 编解码；VECTOR 的 `MAX_VECTOR_DIM=2000` 类型上限不变。chunk 使用普通 `HeapInsert`，与主行同 XID、同 curcid，并严格先于主行 WAL；没有新增 WAL 记录类型。
3. **快照读取**：HeapAM scan、B+Tree/HNSW 回表和 SQL/wire 都在主行版本及其查询快照下 detoast，一次主行至多一次可见性 chunk 扫描。拼接前检查缺块、重块、seq 连续性和 rawsize/extsize；尺寸先按实际 chunk 合计核对，再 `try_reserve`，不让 corrupted size 直接触发巨额分配。物理 detoast 仅用于 crash-loser 索引补偿和 vacuum，不作为用户查询路径，也未引入 `Snapshot::everything()` detoast。
4. **UPDATE 共享与 valueid**：修改值创建新 group；未修改值经当前快照下的字节比较后继续共享旧 group。valueid 在主表关系内单调分配，open 时扫描包括 aborted/loser 在内的全部物理 chunk 恢复高水位，重复注册不倒退。catalog 的 OID 启动校正同时纳入 `reltoastrelid`，避免 checkpointless restart 重发隐藏 OID。
5. **回收与 DROP**：vacuum 先按既有 horizon 回收主行，再回收不再被任何物理主行版本引用的 chunk group；旧快照和部分死亡 HOT 链通过保留的物理指针自然钉住 group，aborted 和无主行 loser group 也能回收。`VacuumStats.toast_chunks_reclaimed` 直接报告本轮回收量，第二次 pass 应归零。DROP 在 commit 成功后同时释放主堆和隐藏 TOAST 链，并清理注册信息。
6. **目录版本兼容**：TOAST 迁移与 DROP 均按当前快照寻找 live `pg_class` 版本，relpages 同样按快照定位迁移目标；`Catalog::relpages_of` 取最新物理版本，避免把首次 slot 的旧版本用于更新或 reopen。

### 审查回流

- **VECTOR 误识别与修复**：初版“首 u32 精确等于 external tag + 20B”仍与合法 f32 位模式冲突，最小探针 `f32::from_bits(0x4000_0014)` 实证 inline 行被截断误读。现以 `HEAP_VECTOR_EXTERNAL(0x1000)` 统一标记全部非 NULL VECTOR attribute 外置，engine 在外置任一 VECTOR 时归一化同元组其他 VECTOR，codec 拒绝混合形态，不再根据 payload 猜指针；新增精确位模式、混合 TEXT sibling、混合 VECTOR 拒绝及全 VECTOR reopen 回归。
- **建表注册原子性**：初版在 commit 后才注册隐藏 TOAST，注册失败会形成“表已提交但 API 报错且无完整 registry”的幽灵状态。现注册移到提交前，commit 成功后才发布 table registry；op/commit 失败均在锁释放前清理。新增冲突注册失败与 commit 失败后的重试/reopen 回归。
- **零长度缺块**：初版 `va_extsize == 0` 时即使没有可见 chunk 也会拼出空值，违反“缺块必须 Corrupted”。现零可见 chunk 一律报错；合法空值仍保留一个 seq=0 空 chunk，TEXT/BYTEA 均覆盖删除唯一空 chunk 的负例。
- **恢复与目录**：OID 校正原先只看主关系 OID，已补隐藏 OID；迁移初版 raw first-slot 会更新已死亡目录版本，已统一改为当前快照下的 live 版本。
- **既有页布局探针**：HNSW 跨表复用测试原先硬编码页号与三行布局，在隐藏 TOAST 页加入后失效；现直接构造携带目标 NodeId 的堆行，保留精确 TID + NodeId 碰撞及“不得返回他表行”的断言，不改变生产可见性逻辑。
- **已知边界**：detoast 以简单、正确为先，当前一个主行至多一次完整可见 chunk 扫描，未声明大 TOAST 关系的性能指标；压缩仍归 Phase 7b，超 dim VECTOR 声明仍响亮拒绝。当前类型系统没有 `Jsonb`/`JSONB` Datum 或 DDL 类型，本 Stage 不伪造 JSONB 映射；以 BYTEA 覆盖二进制 varlena 路径，未来接入 JSONB 类型时必须补其 TOAST 回归。

### 专项验证

- `phase4a_toast` **17/17**：大 TEXT/BYTEA、多列合计超页、外部 VECTOR、reopen、旧快照 UPDATE/DELETE、共享引用、aborted INSERT/UPDATE、缺/重 chunk（含零长度唯一空 chunk）、旧目录迁移、精确 f32 位模式与全 VECTOR 归一化、注册失败/commit 失败重试，以及 chunk-only 和主行未提交两类 crash。
- heap lib **39/39**，wire protocol **36/36**（含 9000B Simple Query DataRow）。
- 八 crate Clippy `--all-targets --all-features -D warnings`、八 crate rustdoc `-D warnings`、fmt 与 `git diff --check` 全绿。
- 最新 TOAST 专项 release 亦 **17/17**；`pg-am-heap`/`pg-catalog`/`pg-engine`/`pg-wire` release 全量 EXIT=0。`cargo test --workspace --no-fail-fast` 全量 EXIT=0、零失败；`cargo check --workspace --all-features` 同步通过。

## Phase 4a Stage E：DataFusion 集成与 TP 适配检查点

**状态**：✅ 完成（2026-11-12；DataFusion 集成、AccessShare 修复、专项回归与全量门禁均通过；commit `bfb4164`）。

### 交付内容

1. **可选 DataFusion 路径**：选用 DataFusion 50.3.0（MSRV 1.86，实际解析版本），`datafusion` feature 引入，默认 TP/ANN 不启用。`Engine::exec_datafusion` 是显式 AP API；默认 `exec` 的路由、TP 与 ANN 行为完全不变。feature 关闭时 AP 响亮返回 `Unsupported`，不静默改语义。
2. **只读 TableProvider**：`datafusion_provider.rs` 将 heap schema 转为 Arrow schema，保留 projection、filter 与 limit。scan 复用自研执行器完成 B+Tree/普通 filter、可见性回表和 TOAST detoast，支持多过滤条件的 AND 语义；不支持或复杂表达式由 DataFusion 处理。ANN、FOR UPDATE/SHARE 和非 SELECT 语句不进入该路径。
3. **SnapshotGuard 与表锁生命周期**：provider 与 execution plan 持有 Guard 至 execution stream 和派生读取任务结束，SessionContext 在 collect 后释放；LIMIT 提前结束和执行错误同样释放。显式事务使用 TxnHandle 的快照并推进 curcid，auto-commit 使用 `(Snapshot, SnapshotGuard)`，不使用 `Snapshot::everything()`。显式 AP 事务与自研 SELECT 一样先取 AccessShare，DROP 必须等待读者结束，并有确定性回归。同步 API 在无 runtime 与 multi-thread Tokio 中可用；current-thread 内同步调用返回结构化错误，`exec_datafusion_async` 直接支持 async 调用方，不跨线程移动 TxnHandle。
4. **Arrow 类型转换**：Int4/Int8/Float8/Text/Bytea/Timestamptz/Uuid/Vector 按原 ColumnType 转换；UUID 使用 `FixedSizeBinary(16)` 与 TEXT 区分，NULL vector 以 List null 保留。结果 schema 在 collect 前从 DataFrame 获取，零 batch 保留列名，零列 batch 通过 `RecordBatchOptions` 保留行数；JOIN、别名和计算列按 Arrow DataType 解码，不按首表或字段名猜类型。默认类型协调前对 Filter/TableScan 中的 UUID 字符串 Eq/NotEq literal 做窄重写，支持正反向比较、嵌套表达式与 JOIN 后 WHERE，非法 UUID 响亮报错，TEXT/BYTEA 与 NULL 语义不变。

### 审查回流

- **复杂 AP 限制**：初版 `execute_datafusion` 强制先过 Mini SQL，导致 AND、COUNT 等无法进入 DataFusion；现 Mini SQL 仅拦截 ANN、行锁和非 SELECT，复杂语法交给 DataFusion，并注册全部 live 表支持 JOIN。
- **计算列转换**：初版要求结果字段必须存在于原表 schema，别名、聚合和计算列会被误报 Corrupted；现优先匹配原 ColumnType，匹配不到时回退 Arrow DataType，覆盖别名、COUNT(id)、计算列与 JOIN。
- **P3 回流**：5ms 延迟门改为 `#[ignore]` 手动 release 验收，默认专项不再受并行负载影响；CI 新增独立 `engine-default`（Ubuntu/macOS）并保留 pg-engine all-features matrix，feature-off 回归进入常设覆盖。Arrow 八类 Datum mismatch 均由 panic 改为结构化 `DataFusionError::Execution`，有效值与 NULL 语义不变，provider 私有单测覆盖全部类型。

### 专项验证

- `phase4a_datafusion` 默认 **13/13 + 1 ignored**：projection/order/limit、B+Tree Eq/Lt/Gt、空结果与零 batch schema、常量 projection/COUNT(*)、in-flight/aborted、旧快照 UPDATE+vacuum、collect/LIMIT/执行错误的 Guard 释放、显式 AP 事务 AccessShare 与 DROP 等待、Arrow 全类型及 NULL vector、UUID 别名/JOIN/TEXT 冲突、UUID 字符串正反向/嵌套/JOIN 后 WHERE 与非法输入，以及 current/multi-thread Tokio 同步与异步调用；延迟项改为手动验收。
- 点查性能：手动 release filtered 执行 1 项，20 次 `SELECT id FROM t WHERE id = 2` 平均 **0.645ms**，低于 5ms 门槛；默认自研 TP 路径不切换。
- feature 关闭回归：`exec_datafusion` 明确返回 `Unsupported`。
- 八 crate Clippy `--all-targets --all-features -D warnings`、八 crate rustdoc `-D warnings`、全 feature 编译、fmt 与 `git diff --check` 全绿。
- `pg-am-heap`/`pg-catalog`/`pg-engine`/`pg-wire` release 全量 EXIT=0；DataFusion 专项 release 默认 **13/13 + 1 ignored**，手动性能验收 **1/1**。`cargo test --workspace --no-fail-fast` 全量 EXIT=0、零失败；`cargo check --workspace --all-features` 同步通过。

## Phase 4a Stage F：Sequence / SERIAL

**状态**：✅ 完成（2026-11-13；WAL-first 序列、sessionful SQL、SERIAL 与 SIGKILL 验收通过；commit `aefd8b8`）。

### 交付内容

1. **WAL-first 序列**：新增永久固定 `SequenceAdvance(128)`，包含 payload、构造器、完整解码、waldump 和 discriminant 测试。nextval 在单 Engine 全局 sequence mutex 内独立 auto-commit，先 flush 记录 END，再更新 committed 高水位堆行；独立 commit 成功后才记录 currval 并返回，允许崩溃空洞但禁止回退复用。序列高水位属于非事务元数据，按实际新行大小与 1024B 的较大值触发内部 `AccessExclusive` + `HeapCleanup`，避免固定阈值在长名称下失效，也不让每次发号都全量清理。
2. **动态内部目录**：`pg_rust_sequences(oid,name,high_water)` 与 `pg_rust_attrdefaults(rel_oid,attnum,sequence_oid)` 使用固定内部 OID 和动态 first_page，不占固定系统页。每个 sequence 同时写 `pg_class.relkind='s'` 行，CREATE 与 default 元数据同事务发布，重名、半状态、悬空引用响亮失败。内部关系发现与校验统一使用 fresh MVCC scan，deleted/aborted 目录版本不会被误判为有效状态。
3. **恢复协议**：redo 按 OID 做高水位 max 合并；open 先创建或校验内部目录，再以 committed 堆行为基线，把 redo-only 较大值通过独立 auto-commit 修复回堆。恢复后立即 checkpoint 也不回退，因此无需 checkpoint hook。
4. **SQL/session**：新增 `exec_in_session` 与参数化版本，旧 exec 使用临时 session；`CREATE SEQUENCE`、无 FROM 的 `SequenceQuery(nextval/currval)` 返回单行 INT8。pg-wire 每连接一个 SqlSession，Simple/Extended/参数化执行共用，事务结束、Sync、错误和 portal 不清 currval。
5. **SERIAL**：table、sequence 和 default 行在同一 DDL 事务创建。省略默认列与显式 DEFAULT 每次调用同一 session 的 nextval；显式值和 NULL 不消耗序列，多行 INSERT 连续递增，多个 SERIAL 列各自独立，重启后默认值恢复。生成序列名冲突检查位于 `ddl_lock` 内，避免并发 DDL 通过 TOCTOU 创建同名序列。

### 专项验证

- `phase4a_sequence` **20/20 debug / 20/20 release**：并发唯一且连续、跨 session currval、无 INSERT crash/reopen、redo-only 修复后立即 checkpoint、rollback、CREATE/commit failure 重试、函数查询、SERIAL DEFAULT/省略列/显式值/NULL、多 SERIAL 列、真正 SIGKILL 后恢复、WAL flush/compaction/内部目录写入失败后的重试，以及故障注入 hook 的跨线程隔离。
- `wire_sequence` **4/4 debug / 4/4 release**：Simple/Extended currval、Sync/rollback 保留、连接隔离、SERIAL 和 INT8 Describe。
- `wal_record_type_discriminant` 与 `waldump`：SequenceAdvance 固定值、payload 和字段输出通过。
- 八 crate Clippy/rustdoc、workspace all-features、fmt 与 `git diff --check` 全绿；Wire/DataFusion 既有回归全绿。

## Phase 4a Stage G：全量验收与两轮对抗审查

**状态**：✅ 完成（2026-11-17；两轮审查与本地全量验收闭合；CI 待提交后执行；未 commit——等用户确认）。

### 第一轮审查与修复

1. **scratch 清理与正式回归**：三个未跟踪的 Stage E/F 临时探针已移出测试树并保留于 `target/tmp/stageg-scratch/`。有效场景并入正式套件：DataFusion 增加 timestamp/反向比较、旧快照 B+Tree 回退、LIMIT 0/空表 COUNT、跨 Engine 事务拒绝、OR/JOIN 重名列五组测试；Sequence 增加参数化 nextval 响亮拒绝和并发 DDL/nextval 两组测试。无断言的 DROP 竞态观察探针不作为验收证据。
2. **SERIAL 所有权生命周期**：修复 `DROP TABLE` 后旧 SERIAL 序列仍存在并阻止同名重建的问题。现在序列 `pg_class` 与父表在同一事务标记 dropped，对应 `pg_rust_sequences` / `pg_rust_attrdefaults` 行同事务删除，committed 状态在锁释放前从内存移除；standalone sequence 不受影响。失败 DROP 保留原序列，成功 DROP 可立即或重启后复名。旧版遗留的孤立 default/sequence 元数据通过 fresh MVCC 父表检查忽略，不阻止升级后的复名。
3. **锁顺序**：DROP 先取父表 AccessExclusive，再取 sequence mutex，与 SERIAL INSERT 的 RowExclusive → nextval 顺序一致；mutex 覆盖 commit 和锁释放前的内存清理，避免 DROP × SERIAL INSERT 的锁顺序反转，同时禁止 nextval 与序列删除并发。
4. **MSRV 传递依赖**：DataFusion 保持 50.3.0，统一将 ICU 系列回退到 2.2.0，并将 `psm` 回退到 0.1.28（对应 `ar_archive_writer` 0.2.0 / `object` 0.32.2），避免 Rust 1.88 的 let-chain 与 ICU 1.88 门槛。未改业务依赖声明。

### 第二轮复核

- 对照 PostgreSQL `OWNED BY` 语义、SERIAL INSERT 锁顺序和 `auto_commit_with_hooks` 的锁释放点复核通过；成功 DROP、commit-failure、立即/重启复名及旧版孤立元数据升级路径均有正式回归。
- AP residual filter × LIMIT、aborted CREATE reopen、Wire DDL/session 边界无新增问题；无遗留 `zz_*` 临时探针、TODO/FIXME 或调试输出。第二轮未发现新增 P1/P2/P3。

### 最终验收证据

- DataFusion 专项 **18/18 + 1 ignored**，Sequence 专项 **23/23**，均覆盖 debug/release；新增旧版孤立 SERIAL 元数据升级回归通过。
- `cargo test --workspace` 与 `cargo test --workspace --release` 均 EXIT=0、零失败；`cargo test -p pg-engine --features datafusion` 的 debug/release 亦均 EXIT=0、零失败。
- `cargo +1.86.0 check --workspace --all-features`、当前工具链全 feature 编译、八 crate Clippy/rustdoc、fmt 与 `git diff --check` 均通过。
- DataFusion 点查 20 次均值 **0.598ms**（最终依赖版本，<5ms）；自研 B+Tree 点查 **10.693µs**。siftsmall SQL ANN **recall@10 = 0.9990**，均值 **0.298ms**、p95 **0.413ms**，每次查询仍断言 `ExecutionPath::IndexLookup`。
- 覆盖率口径不变：既有 coverage job 仅覆盖 pg-am-hnsw 的 `--fail-under 90`，未将其宣称为 pg-engine/pg-wire/pg-am-heap 的 Phase 4a 覆盖率；本机不伪造该 CI 报告。

## Phase 3 Stage 0：倒排格式、语义与 CI 冻结

- **交付**：新建 `pg-am-inverted` crate 并注册 workspace/CI matrix；冻结 Analyzer 身份、posting、segment metadata、manifest、CRC frame、WAL/Tier 2 接口及二进制 golden。Engine 增加 `@@`、`Bm25Score`、TEXT 参数推断与 `ExtraWhere` 精确回退；pg-wire 的 BM25 描述固定 FLOAT8/OID 701。
- **关键约束**：未知 analyzer/hash、非法版本、坏长度、坏 CRC、非规范计数或位置顺序均响亮拒绝，不允许 `@@` 静默退化为字符串相等。格式与统计口径先在 Stage 0 固化，后续实现不得绕开。
- **验证**：格式 golden、非法输入、AST/参数化、简单与 Extended Describe、旧目录兼容及 MSRV 全 feature 编译均通过；`INVERTED_AM_OID=9879` 与 CI 分支注册完成。

## Phase 3 Stage A：Analyzer、BM25 与 DAAT

- **交付**：英文 Snowball/stop-word、中文 jieba、混合 Analyzer 与 vendored 词典；严格位置与 posting 校验、溢出原子拒绝、文档长度/统计、布尔 AND/OR、精确 BM25 与 DAAT top-k。全查询 term 去重，TID 用于同分决胜。
- **审查回流**：统一 `posting_count=(term,doc)` 条目数并修正 golden 自洽；OR 全局去重保证幂等；修复 Storage 错误分类、超长文档/频率溢出后的污染状态及词典资产未跟踪问题。后续将配置 hash、精确内置 Analyzer 和 Jieba 字典分别缓存，非内置配置不会污染共享身份。
- **验证**：Tantivy BM25 已知答案对拍、单 term/AND/OR/重复/空结果/同分/LIMIT 边界、中文与真实连续 CJK OOV 单字回退均通过；无断言探针未计入验收。

## Phase 3 Stage B：segment 持久化、backfill 与查询

- **交付**：`SegmentStore` 持久化初始 manifest、postings、doc-length 和 analyzer；`AccessExclusive` backfill 在锁内完成堆扫描/detoast、catalog 写入及 registry/handle 发布，commit 失败在锁释放前回滚。查询固定 manifest read set，支持精确 BM25、EXPLAIN 和无索引/旧快照 SeqScan 回退。
- **关键约束**：初始水位来自真实 WAL frontier，空 backfill 也保留可重放起点；segment 文件与 manifest 使用临时文件、fsync、原子 rename 和目录 fsync。老目录无 inverted 元数据仍可打开。
- **验证**：commit-failure × 等待写者、DROP 后重建、TOAST backfill、空/多文档、参数化查询、Extended/Simple 类型描述及 reopen 均通过；commit `753d2bc`。

## Phase 3 Stage C：Tier 2 consumer、TOAST 与 watermark

- **交付**：只读已 flush WAL 的跨段 tail；per-XID 有界 pending、Commit 应用/Abort 丢弃、动作数/字节数/XID 数限制；UPDATE 先删旧 posting 再插新版本。区分 `consumed_lsn` 与 `durable_applied_lsn`，默认 `require_fresh`，显式 `allow_stale` 才允许旧 generation。
- **TOAST 与恢复**：chunk 变更按 valueid 触发可见组验证；commit 快照等待 XID 离开活跃集，缺块响亮 `Corrupted` 并停水位；已被取代版本跳过 detoast，由后续记录收敛。WAL 起点被回收时响亮要求重建，checkpoint 回收下界同时受 inverted durable 水位约束。
- **审查回流**：修复 commit 快照竞态、历史版本 vacuum 楔死、静默跳段、空提交无谓快照和 HOT/TOAST 分支；补容量降级、TOAST 缺块、DROP 重建及跨段 checkpoint/reopen 回归。commit `c3fc4b2`。

## Phase 3 Stage D：增量 seal、k-way merge 与原子 manifest

- **交付**：pending upsert/tombstone 形成增量段，active IDs 严格按旧到新；merge 第一遍确定每 TID 最新版本，第二遍按 term 流式 k-way 输出，物理清除 tombstone。target durable 后原子替换 manifest，SegmentId 防复用，redo 仅校验 110/111 marker 而不重复发布。
- **审查回流**：统一 reopen/merge 的统计、tombstone、重复项与水位覆盖校验；merge 要求 `max(inputs.applied_lsn)==manifest.applied_lsn`。seal/merge 容量错误分别降级并以 5 秒冷却重试，未持久化变更禁止 merge；marker WAL 失败后 generation 仍清晰为已发布，不留下 `dirty=true + pending=空` 的陈旧组合。
- **验证**：seal/manifest 崩溃窗口、UPDATE/DELETE/TOAST、空 token upsert、reader×merge×DML、退休段/orphan、marker 失败后重复 seal/merge/reopen 及容量恢复均通过；commit `f167f38`。

## Phase 3 Stage E：WAND、crash matrix 与检索基准

- **交付**：有界 OR 查询使用精确 BM25 上界 WAND，AND 与无 LIMIT 保留 DAAT；上界等于阈值仍评估并执行 TID tie-break。MVCC 过滤导致 top-k 短页时以全量 DAAT 重建，不以首批可见行遮蔽同侪。
- **正确性与恢复**：单 term/AND/OR/重复/空/自然及构造同分、LIMIT 0/1/k/超大/None 与生成语料逐项对拍；覆盖 seal/manifest crash、DROP 重建、TOAST 旧快照 vacuum、checkpoint 回收门控及 reader×merge×DML。
- **验证数字**：SciFact 300 queries 的 NDCG@10 平均绝对差 **0.00171049**（阈值 0.005）；该门槛表示质量可比而非评分器等价，本方停用词不计 `doc_len`，Tantivy `en_stem` 将其保留在 `fieldnorm`。WAND/Tantivy mean/p95 延迟比 **1.242/1.532**（预算 3×）。Tier 2 merge on/off 的 6000 commits 均约 60.005s、99.99 commits/s，commit→visible p95 **496.013ms/270.778ms**，均通过 1s 目标。早期 26.5s/23.0s 数字已被词典 hash/解析开销污染，由本轮干净复测取代。
- **性能收尾**：AnalyzerConfig hash、精确内置 Analyzer 与共享 Jieba 字典分层缓存，消除 WHERE/seal 重复开销；同步 consumer 保留，异步后台 consumer 仅登记为未来高并发备选。commit `2f9c939` 与审查修复 `8903384`。

## Phase 3 Stage F：全量门禁、两轮对抗审查与归档

**状态**：✅ 完成（2026-11-23；两轮审查与本地全量验收闭合；CI 待提交后执行；未 commit——等用户确认）。

### 第一轮审查与修复

1. **inverted post-scan 快照竞态（P1）**：候选扫描只在执行前检查 XID；若删除事务在检查后提交并由另一查询 refresh，旧快照可能永久失去本应可见的候选。现与 B+Tree 一样在扫描后复核 `current_xid==snapshot.xmax`，变化时丢弃索引结果并走 MVCC 完整堆回退。确定性探针先删除并直接 refresh，修复前返回 InvertedScan 空结果，修复后 SeqScan/SnapshotFallback 返回旧行。
2. **reopen 掩盖重复 posting（P2）**：直接反序列化为 `BTreeMap` 会在语义校验前覆盖重复 term/TID。现 reopen 统一使用严格 streaming posting reader，保留重复、乱序、频率与位置校验后再构建内存视图；重复 term 与重复 TID 两个负例均先红后绿，既有 golden 字节不变。

### 第二轮复核与基准缺口

- **BM25 独立评分同型竞态（P1）**：`bm25_scores` 另行读取倒排候选，主扫描复核无法覆盖它。现评分后再次检查 XID，变化时丢弃分数并从当前快照的堆文档重算，避免旧行得到缺失/零分；新增直接评分探针，修复后旧 TID 仍获得正分。主扫描与评分两条路径均已收口。
- **中文/混合质量基准补齐**：新增 12 篇冻结文档与 6 个 AND/OR/空结果查询。Tantivy 以 `whitespace` 消费本方 `mixed` Analyzer 的精确 token stream，保证 doc length/fieldnorm 同口径；NDCG@10 平均绝对差 **0.00000000**，通过 0.005 门槛。
- **复核范围**：backfill、pending、TOAST、watermark、manifest、旧快照、WAND upper-bound 与 crash 路径未发现其他新增 P1/P2/P3；既有开放限制仍按本计划风险表登记，不冒充已解决。

### 最终验收证据

- `cargo test --workspace` 与 `cargo test --workspace --release` 均 EXIT=0、零失败；`cargo test -p pg-am-inverted` debug/release、`cargo test -p pg-engine --features datafusion` debug/release 也均 EXIT=0、零失败。相关新增回归累计：`pg-am-inverted` lib **68/68**，Engine lib **121/121**。
- `cargo check --workspace --all-features`、九 crate 全 feature Clippy `-D warnings` 与 rustdoc `-D warnings`、MSRV 1.86 实编译、fmt、`git diff --check` 全部通过。静态门禁发现 pg-txn redo 测试直接使用 `parking_lot::Mutex` 与全 feature sync alias 不兼容，已改为 `pg_storage::sync::Mutex`；该测试默认/全 feature 各 **1/1** 通过。
- 最终质量 **2/2**：SciFact NDCG@10 平均差 **0.00171049**，中文/混合 **0.00000000**。最终 WAND 性能 **1/1**：Tantivy mean/p95 = 29.805µs/54.541µs，DAAT = 27.478µs/80.583µs，WAND = 33.503µs/59.542µs；WAND/Tantivy mean/p95 比 **1.124/1.092**，通过 3× 预算。Tier 2 的 Stage E 干净复测数字继续有效，未重复冒充新测量。
- **覆盖率口径**：未新增 pg-am-inverted coverage job，既有 pg-am-hnsw `--fail-under 90` 结果不被借用为 Phase 3 覆盖率证明；本机不伪造 CI 报告。

### 追加深审与二次修复（2026-11-23）

1. **重复 `term_df` 元数据（P2）**：`SegmentMeta` 直接解码为 `BTreeMap` 会在校验前覆盖重复键，探针实测 `[(contract,999),(contract,1)]` 曾被接受。现以 `SegmentMetaWire` 保留原始 pair 序列并逐键拒绝重复，bincode 布局与 golden 完全不变；decode、open、merge 三类回归均通过。
2. **倒排文件生命周期（P2）**：DROP 与失败 CREATE 原先永久遗留 `inverted/<oid>`。现 DROP 按 OID 顺序等待 in-flight consumer 后清理目录；失败 CREATE 先检查目录对应的 catalog 是否真实不存在，避免 success-hook 在 commit 后报错时误删有效索引；open 在 live registry 完整恢复后回收无目录条目。补 DROP 后立即消失、失败 CREATE、人工孤儿及 reopen 回收回归。
3. **安静索引 durable 水位（P2）**：无本表 DML 时 consumed 推进但 durable 不推进，checkpoint 的回收下界因此永久停滞。新增空 coverage segment：无 pending XID、未密封文档变化或失败 seal 状态时，checkpoint 原子发布空段并推进 durable，保留 active coverage 校验，不直接把 consumed 冒充 durable。覆盖安静索引多轮 checkpoint、pending 跳过、reopen/merge 与 target/manifest 崩溃窗口。

### 追加深审最终验证

- `pg-am-inverted` lib **73/73**、Engine lib **123/123**；coverage 专项、DROP/失败 CREATE、安静索引和 pending 均通过。
- `cargo test --workspace` 与 `cargo test --workspace --release` 均 EXIT=0、零失败；`cargo test -p pg-am-inverted` debug/release 与 `cargo test -p pg-engine --features datafusion` debug/release 均 EXIT=0、零失败。
- `cargo check --workspace --all-features`、九 crate 全 feature Clippy/rustdoc `-D warnings`、MSRV 1.86 实编译、fmt、`git diff --check` 全部通过。
- 全量回归首次发现 HNSW `meta_pair_never_reads_torn` 失败，定位为既有测试未排除空图 `NodeId::INVALID` sentinel，非产品撕裂读；测试增加空图 max_level=0 分支后连续 **10/10** 复跑通过，生产代码未改。

### P3 已知边界登记

- **checkpoint × CREATE INDEX 的 recycle floor 窄竞态**：floor 在 `trigger_checkpoint` 前读取；CREATE INDEX 若在 floor 读取后、checkpoint begin 前完成，其 backfill base 可能低于 begin_lsn 而未计入 floor，所需 WAL 段可能被回收，随后倒排刷新以 `rebuild required` 响亮报错。该失败不静默且可通过重建索引自愈，安全网行为符合预期，当前仅登记不扩大锁协议。候选根治是 storage checkpoint 锁内回调计算 floor，或 CREATE 与 checkpoint 锁同步。
- **SnapshotFallback 的 candidate_count 口径**：`executor.rs` 在回退前记录的 candidate_count 会随 `plan.spec` 覆盖而丢失，EXPLAIN 无法看到被弃用 inverted 尝试的候选规模；这与 B+Tree 回退路径的设计取舍一致，只影响诊断，不影响结果。若未来需要该观测，应新增 attempted-candidates 字段并单独测试。

## Phase 5b-1 Stage 0：Graph 契约、格式与恢复基线

**状态**：✅ 完成（GraphItem/GraphKeyCodec/side file/AM 契约冻结；与后续 Stage A/B 基线 `0a50795` 对齐）。

### 交付内容与关键约束

- 新建 `pg-am-graph`，冻结节点/边 `GraphItem`、定宽身份字段与 JSONB 属性、identity/out/in 三套顺序保持键、图 side file 与 `GRAPH_AM_OID`。相等数值的节点 ID 与 edge ID 由 `record_type` 严格区分，邻接 key 必须包含完整前缀，损坏 key 不得静默当作删除捷径。
- side file 使用有界 metadata frame、版本与 CRC 校验；Graph registry 必须同时核对 side file、heap relation、派生索引和 edge sequence。JSONB 在 DML 入口验证，在读取属性时再解析，遍历只解定宽身份字段与 varlena 信封。
- `PageFreeV2` 以 `(relation_oid,base_generation,page_id)` 为幂等键，记录 sibling、base/post-unlink generation，禁止把旧 operation 重放到新租户页上。

### 验证

- `pg-am-graph` debug/release 均 **9/9**：GraphItem/GraphKeyCodec golden、非法 JSON、嵌套长度上限、side file 重开、坏 magic/version/CRC、重复创建不覆盖和显式不支持的 AM 操作。
- `graph_item_ids_from_tuple` 与完整 `decode_tuple` 的等价回归覆盖 inline JSONB、TOAST 指针、NodeId 尾随字段及三种截断输入。

## Phase 5b-1 Stage A：Graph DDL/DML 与派生索引

**状态**：✅ 完成（与 Stage B 同基线 `0a50795`）。

### 交付内容与关键约束

- 实现 `CREATE/DROP GRAPH`、节点/边 DML、identity/out/in 派生 B+Tree、GraphItem heap/WAL、TOAST、edge sequence、事务回滚和 reopen。图内部关系名、索引名和 sequence 名均由单调 OID 派生，禁止复用旧关系状态。
- `ADD NODE` 查重、`ADD EDGE` 两端存在性、`DELETE NODE` 级联删除在关系锁内完成；heap + WAL 是唯一事实源，派生索引与 heap 同事务、同 WAL，不允许第二份图事实源。
- 非 HOT 更新保留旧索引项供旧快照读取，HOT 更新复用链根；edge ID 允许事务回滚/崩溃空洞，禁止回退或复用。

### 审查回流与验证

- 修复 Graph registry 缺 side file/索引/first_page 不一致的 fail-stop、并发重名、非 HOT 更新索引可见性、显式事务锁后快照 curcid、邻接 key 非 20 字节时的误级联删除等问题。
- 覆盖事务、回滚、并发完整性、无向图、自环、TOAST、旧快照、loser 恢复和 sequence 重开；Graph DML 的读写锁升级限制明确登记，不支持多会话显式事务“先遍历后写入”。

## Phase 5b-1 Stage B：确定性遍历、协议与时间范围

**状态**：✅ 完成（commit `0a50795`）。

### 交付内容与关键约束

- BFS/DFS、OUT/IN/BOTH、无向图方向归一化、邻居去重与确定性排序；结果数、visited、响应字节硬预算，超限响亮返回 `Capacity`，不静默截断。
- Graph registry 贯穿执行/EXPLAIN/Wire；Simple/Extended Query 的 JSONB 结果形状一致。补充 `BETWEEN` 边界归一化与 `Timestamptz` 参数绑定，额外 `AND` 不被误吞。
- 遍历只读快照与 Guard 生命周期绑定；不可见邻居跳过，物理缺节点仍报 `Corrupted`。后续热路径合并 heap pin、HOT 链与定宽读取，跳过逐边 JSONB 解析，同时保持确定性输出。

### 审查回流与验证

- 覆盖空图、自环、重复边、TOAST 属性、旧快照、显式事务、MAX_DEPTH 0、预算、无向遍历、Simple/Extended 结果与 reopen 的确定性。
- `phase5b1_graph_traversal` 默认/all-features 均 **10/10**，包括可见性、TOAST、pin 上界和定宽解码；`phase5b1_time_range` **2/2**。

## Phase 5b-1 Stage C：增量 multi-AM GC coordinator

**状态**：✅ 完成（commit `b768839`）。

### 交付内容与关键约束

- 单 worker + 手动 `gc_once` 共用执行互斥和增量 collect/reclaim；页/字节预算、续游标、horizon 重 collect、失败重试/关系隔离、Weak worker 与启停 join。heap/B+Tree/Graph/inverted/HNSW 全接入，不构造全关系 dead set。
- GC 批次在取得表锁后注册快照；pg-txn 提供 FIFO `acquire_timeout`，避免快照钉住水位和背靠背写者饿死。末批 TOAST/HNSW 收尾保留在临界区内，并如实登记其非严格有界成本。
- 多 AM 不做虚假跨引擎原子回滚：暂时错误重试，永久错误关系级隔离，worker unwind 清理 processing 并释放事务与锁。

### 审查回流与验证

- 修复干净页预算、末批游标、手动/后台互斥、快照 horizon、失败隔离复活、auto_commit panic 清理、普通 B+Tree 外部键无效 detoast，以及大键压缩后 FPI、freelist 页复用、重复键 downlink 与连续空叶左链搜索等历史不变量冲突。
- `phase5b1_gc` 默认/all-features 均 **32/32**，覆盖 reader×GC×DML、reader×merge×DML、长快照、TOAST 共享 group、空 token upsert、DROP、预算与 crash；普通/Graph/HNSW 乱序清理均有 buffer-hits 判别回归。

## Phase 5b-1 Stage D：空叶 merge、generation 与 DROP 生命周期

**状态**：✅ 完成（commit `7745e12`）。

### 交付内容与关键约束

- 空非根叶在精确左邻、有效父 downlink、非空父页和代际匹配时合并；`BTreePageCleanup` 先写父项/链修复，`PageFreeV2` 最终释放。FPI 先于 unlink，cleanup/free 成对登记并由 checkpoint 补写，代际保护页复用。
- relation/page generation 随 checkpoint 独立播种和校验；`BTreePageCleanup` redo 只在 `pd_lsn` 守卫内解析父页，旧记录不得在新租户页上释放或改链。
- DROP 页清单提交前落盘、提交后释放、失败丢弃，重开按 OID 是否存活裁决；表/Graph 的 B+Tree、Graph 派生索引、HNSW、sidecar map、TOAST 全部纳入清理，完成后清除对应 GC 状态。
- heap 出链与释放是同一注册操作，post-free generation 先于记录落盘，恢复只允许“页仍在链上”或“页已释放且代际正确”。

### 审查回流与验证

- 多轮审查修复 FPI 晚于 unlink、陈旧 prev 指向复用页、内部页被删空、代际快照丢失、DROP 提交后误报错、HNSW 页泄漏、DROP 提交到备忘录落盘的孤儿窗口、heap 出链单页泄漏及其代际顺序。
- 覆盖 split/bulk 树、宽键、600+ 空叶、cleanup/free/checkpoint 崩溃矩阵、页复用、DROP 后重建与重复 free；B+Tree 负例继续拒绝页内 trailer 逆序。
- 已登记边界：内部页不删除，排空的内部页保留一个空叶；GC `base_generation` 的复核在开放在线合并前另行设计。

## Phase 5b-1 Stage E：联合回收、性能与全 crash matrix

**状态**：✅ 完成（commit `e05846c`）。

### 交付内容与关键约束

- 完成 heap/B+Tree/Graph/inverted/HNSW 联合回收、长快照、部分 HOT、TOAST、并发 DML、页复用和 crash matrix。Graph edge sequence 每 64 个 ID 预留一次，普通 sequence 语义不变。
- 默认 64 页 GC 批次，每关系每批最多合并 16 个空叶；记录单叶合并、完整批次、关系窗口、队列深度及历史丢弃。普通/Graph/HNSW 死键按 `(编码键,TID)` 排序，`delete_with_hint` 在写锁下重算并越界检查槽位，WAL 与删除共用新槽位。
- Graph 百万边验收区分 768 节点有界分量与显式连通的完整图，记录数据/查询 SHA256、engine-cold/warm、并发和吞吐；不将有界分量冒称无条件连通图指标。

### 审查回流与验证数字

- 默认 4×50,000 行 GC：单叶合并/完整批次 p99 **5.894/18.017ms**；4×200,000 行为 **6.245/17.857ms**；乱序 200,000 行为 **4.874/19.049ms**，均无历史丢弃且队列最终为空。
- 768 节点有界分量有向/无向最大 **29.776/38.623ms**，通过 50ms。真正连通图的原始 50ms BFS 目标未达成，正式调整为 500ms；干净复测有向五轮/无向四轮全局最大 **353.415/358.328ms**。
- 500ms 不是负载保证：外部复核出现 519.6ms，本机并发负载出现 653.776ms，已登记；空叶段点查 GC 后仍约 6–58µs，普通点查约 4µs，作为独立优化课题保留。
- B+Tree functional **54/54**、GC 两种配置均 **32/32**、B+Tree loom **2/2**；Graph 相关 reader×GC×DML、reader×merge×DML、幸存者回读与多 AM 联合场景均通过。

## Phase 5b-1 Stage F：全量门禁、两轮对抗审查与归档

**状态**：✅ 完成（2026-12-14；两轮审查与本地验收闭合；Stage F 尚未单独提交，CI 待后续执行）。

### 第一轮审查与修复

- 复核 Graph 定宽解码、Graph 完整性、GC 排序与 hint、序列预留、DROP、generation、PageFreeV2 和恢复路径，未发现 P0–P2。
- 补上 P3 测试缺口：`graph_item_ids_from_tuple` 与完整 `decode_tuple` 的 inline/TOAST/NodeId 等价性及截断负例，engine lib 增至 **161/161**。

### 第二轮复核

- 复核空叶 merge、cleanup/free/checkpoint、heap 出链、DROP 备忘录、GraphKeyCodec 与 JSONB 契约，未发现新增 P1/P2/P3。既有开放限制继续按 tech-selection §14 登记，不冒充已解决。

### 提交前小复核（2026-12-15）

- GraphItem 等价回归补充 `id/src/dst` 分别为 5/11/22 的边及 inline、TOAST、NodeId 三种编码形态；临时交换 src/dst 读取偏移后回归失败，恢复后通过，定宽字段错位现可被测试捕获。
- ROADMAP 同步注明 Stage F 尚未提交、CI 尚未运行，并移除 Stage E 行末过期的“Stage F release/full closeout remains separate”。

### 最终验收证据

- `cargo test --workspace` 首次两小时超时后从 `m6_dml_hook` 与 pg-wire 分段续跑，所有已执行目标通过、无失败断言；`cargo test --workspace --release` 全量通过。
- `cargo test -p pg-engine --features datafusion` debug/release 均全量通过；`pg-am-graph` debug/release 均 **9/9**，engine lib debug/release 均 **161/161**。
- `cargo check --workspace --all-features`、MSRV 1.86、十 crate Clippy/rustdoc `-D warnings`、fmt、`git diff --check` 与 CI 同步/Snapshot 守卫均通过。
- B+Tree loom **2/2**：split 模型通过，linearizable 模型在外部 SIGTERM 后单独复跑通过（2248.28s）；HNSW loom **4/4**（510.28s）。这些是进程终止与调度证据，不把超时当成模型成功。
- 性能验收沿用上述 Stage E 最终复测，不冒充 Stage F 新测量；`docs/phase5b-1-benchmarks.md` 保存完整环境、命令、hash 和窗口数据。
- 未新增 `pg-am-graph` 专用 coverage job，未借用 pg-am-hnsw 的 90% 结果；本机不伪造 CI coverage 报告。
