# pg_rust Development Roadmap

## Design principles and discipline

1. **Build strictly in layers**: Layer 1 → Layer 2 → Layer 3. A shaky foundation guarantees the upper layers collapse.
2. **Deliverable at every phase**: by the end of each phase, the internal Agent team can connect and use it through psql/gRPC/MCP clients.
3. **AMs land in priority order**: HNSW → FT → TS → Graph → Columnar. Never attempt all six at once.
4. **Every new AM ships with Vacuum/GC**: no technical debt left to the end.
5. **Keep AM boundaries clean**: the kernel provides primitives (TTL/downsampling/delete); policy lives in the upper SDK. The LLM always stays external.
6. **Correctness > performance > features**: better to drop a feature than to ship a bug.
7. **No phase-skipping, no over-design**: enter the next phase only when every acceptance check of the current one passes. Interfaces may be extensible, but implementations never land early.
8. **One technical blog post per phase**: material for outward communication.
9. **EAM is the first real user, not a kernel deliverable**: EAM (the agent-memory system in `coding_agent/eam`) is the first production consumer of AMS and its standing acceptance workload, so the order of the remaining work is driven by what EAM needs to run on AMS. Its schemas, LLM workflows, distillation/consolidation/forgetting policies, trust models, and evaluation harnesses stay out of this repository, and every capability AMS builds for it lands as a generic database primitive — no EAM-specific names or policies in the kernel.

---

## Phase overview

The remaining implementation sequence is shown below. Existing phase IDs are retained for historical references; `5b-1` through `5b-3` are implementation stages, not new phase names. `Phase E` is the EAM-enablement workstream added on 2026-12-15. The standard this roadmap is held to is stated under “Completeness standard”: once everything below is done, AMS handles every EAM scenario and need natively, both as an embedded library and as a standalone service.

```
Phase 1: storage foundation + row store + transactions + B+Tree
         ├── M1: physical layer (Page/WAL/BufferPool/LSN)
         ├── M2: row store + MVCC + B+Tree + crash recovery
         │    ├── M2a: single-statement auto-commit
         │    ├── M2b: multi-statement transactions + MVCC
         │    └── M2c: full lock management + concurrency
         └── M3: Vacuum (offline) + observability + minimal PG Wire
              (online Vacuum is explicitly assigned to the multi-AM GC
              coordinator in Phase 5b; see the Phase 5b section)

Phase 2: HNSW vector index
         ├── 2a: in-memory HNSW
         ├── 2b: WAL + persistence + crash recovery
         └── 2c: concurrency control + Tier 1 synchronization

Phase 3: full-text inverted index
         ├── inverted AM + BM25
         ├── Tier 2 fully landed
         └── Segment merge + GC

Phase 4a: SQL layer + PG Wire Protocol (basics)

Phase 5b-1: Graph AM + multi-AM GC coordinator        ✅ complete (Stages 0–F)
         (Phase 4a and ≥2 AM are ready)
         ├── Graph AM (lightweight) + graph query syntax
         └── multi-AM GC coordinator + online Vacuum

Phase E: EAM enablement — AMS as a memory system's storage foundation   (🚧 in progress)
         (EAM is the first real user; added 2026-12-15, see the Phase E section)
         ├── E1: full-schema unlock — multi-page system catalog,
         │      transactional DDL, atomic stale-lock recovery,
         │      HNSW backfill on populated tables
         ├── E2: EAM as the standing acceptance workload (cross-repo CI)
         ├── E3: library API, time columns and types — transactional typed
         │      writes, key-paginated range reads, typed full-text,
         │      TIMESTAMPTZ / BOOLEAN / FLOAT4 / BIGSERIAL, multi-column
         │      named B+Tree, index scans with residual filters
         ├── E4: filtered vector search — an exact contract and an
         │      approximate one
         ├── E5: schema evolution — ALTER TABLE ADD COLUMN, DROP in SQL
         └── E6: integrity and write paths — constraints, ON CONFLICT,
                RETURNING   (Phase E done = EAM's "complete AMS" capability set)

Phase 4b: Multi-Path Fusion + cross-modal planner
         (after Phase E1–E3; HNSW, inverted, Graph and B+Tree are available —
          no longer gated on Phase 5a)

Phase 5b-3: Graph into Fusion + Phase 5b final acceptance
         (after Phase 4b; the time-series leg only if Phase 5a restarts)

Phase 6: standalone service — full PG protocol with authentication and TLS,
         RLS, quotas, MCP, COPY, JSONB query, native provenance
         (may run alongside Phase 4b and Phase 5b-3)

Phase 7: production hardening
         ├── 7a: for EAM first — catalog repair, physical snapshot and logical
         │       dump, PITR after the redaction policy, oldest-snapshot-age
         │       monitoring; then autovacuum and the rest of 7a
         ├── 7b: performance + compression
         ├── 7c: full CBO
         └── 7d: high availability + advanced features

Deferred (restart conditions are written in their sections; neither is an EAM
need — EAM's design document §7.1 lists both as not needed):
         Phase 5b-2 (kernel forgetting/layering SDK) and
         Phase 5a (TimeSeries AM, columnar prototype, distillation stub)
```

---

## Overall schedule estimate

| Phase | Optimistic | P50 (typical pace) | Long tail (P0 blockers) | Risk |
|---|---|---|---|---|
| Phase 1 (M1+M2+M3) | 6 months | 9–12 months | 15+ months | 🔴 High (transactions/recovery is the core) |
| Phase 2 (HNSW) | 9 months | 12–15 months | 24+ months | 🔴 High (long pole) |
| Phase 3 (Inverted) | 4 months | 6–8 months | 10 months | 🟡 Medium (new segment model) |
| Phase 5b (graph+GC+forgetting/layering+Fusion) | 2 months | 3–4 months | 6 months | 🟡 Medium (SDK/kernel boundary, many gates; 5b-1 is complete, 5b-2 is deferred) |
| Phase E (EAM enablement) | 4 months | 6 months | 10 months | 🟡 Medium (catalog recovery, transactional DDL, filtered search; rough — widened on 2026-12-15 when transactional DDL, the exact filtered-search contract and E6 were added, to be refined in the Phase E coding plan) |
| Phase 6 (protocol+isolation) | 6 months | 9–12 months | 18+ months | 🔴 High (full protocol) |
| Phase 5a (TS+columnar+distill stub) | 1.5 months | 2–3 months | 4 months | 🟡 Medium (deferred; restart conditions in the Phase 5a section) |
| Phase 4a+4b (SQL+PG → Fusion) | 4 months | 6–8 months | 12 months | 🟡 Medium (DataFusion integration) |
| Phase 7 (production) | ongoing | 12+ months | ongoing | 🟢 Low (continuous optimization) |

**Total P50: 55–75 months / about 5–6 years (1–2 senior Rust engineers)**

> Note: Phase 1 and Phase 2 carry the highest risk; actual duration may land at the upper end of the range. Phase E was added on 2026-12-15; the total above predates it.

---

## Current progress (2026-12-15)

| Phase | Status | Notes |
|---|---|---|
| Phase 1 (M1+M2+M3) | ✅ Complete | Page/WAL/BufferPool, MVCC transactions and locks, B+Tree, crash recovery, Vacuum, minimal PG Wire — all through multiple adversarial reviews and full regression |
| Phase 2a (In-memory HNSW) | ✅ Complete | Self-built HNSW (no third-party library), siftsmall recall@10 = 0.9990; L2/Cosine distance functions; snapshot loading |
| Phase 2b (WAL + persistence) | ✅ Complete | Page-resident graph + 8 WAL record types + crash recovery; 25/1000 SIGKILL crash rounds; post-recovery recall bit-identical to baseline |
| Phase 2c (concurrency + Tier 1) | 🚧 Closing | Concurrency protocol (shared handle + sharded latches + four loom models), Tier 1 transaction integration (in-row NodeId + sidecar map + IndexUndo), visibility-filtered search pipeline, vacuum extensions (leak accounting / local rebuild / dead-row backfill) — all delivered and reviewed; pgvector comparison landed (recall 0.9990 vs 0.9940, insert-throughput gap; see phase2-m6-benchmarks.md). **Still open**: first 24h stress run stalled at the watchdog (root cause under investigation), CI coverage report (needs a PR), the `phase2-m6` release tag (to be cut once CI is green, via branch + PR) |
| Phase 3 (full-text inverted) | ✅ Complete | Inverted AM + BM25/WAND, Tier 2 WAL catch-up + watermark, segment merge/GC, crash recovery, SciFact and Chinese/mixed NDCG, WAND and Tier 2 benchmarks, adversarial reviews and full regression — final commit `65cab77` |
| Phase 4a (SQL+PG Wire) | ✅ Complete | Mini SQL, B+Tree/HNSW/inverted single-path planning, PG Wire Simple/Extended Query, TOAST, DataFusion integration, Sequence/SERIAL, full regression |
| Phase 5b-1 (Graph AM + multi-AM GC) | ✅ Complete | Stage 0/A/B/C are implemented and validated: frozen Graph contracts, Graph DDL/DML and derived indexes, deterministic BFS/DFS and Wire, and incremental multi-AM GC (`0a50795` for A/B; `b768839` for C). Stage D is complete: empty-leaf merge, relation/page generations, BTreePageCleanup, PageFreeV2 crash recovery and Graph DROP lifecycle are implemented and validated; a follow-up review fixed stale `prev` hints that name a reused PageId (tech-selection v1.41). A deep review (tech-selection v1.43) fixed three further P1s: page-generation snapshots dropped by a crash between the checkpoint's snapshot files and its superblock, a post-commit DROP cleanup error surfacing as a failed DROP, and `DROP TABLE` leaking every HNSW index and sidecar-map page. A third review round (tech-selection v1.44) closed the DROP commit-to-memo window with a two-phase page list, moved the redo's parent parsing under the `pd_lsn` guard, and made a finished DROP clear its GC entries. Stage E is complete after its fourth review: every index's dead keys are sorted before hinted deletion, and hinted deletion recomputes its slot under the write latch. Shuffled 200,000-row GC passes with 19.049ms batch p99; clean connected-graph reruns pass 500ms with a 358.328ms multi-round maximum, while loaded overruns are explicitly registered rather than presented as a stable 500ms guarantee. Stage F is complete: both adversarial reviews are closed, full debug (segmented after a two-hour timeout) and release regression passed, DataFusion debug/release passed, and all static, MSRV, CI-guard and loom gates passed. Stage F is archived in `docs/stage_spec.md`. Phase 5b-1 was merged through PR #10 as `686d1f6` (the same tree as the reviewed branch head `5dab245`). |
| Phase E (EAM enablement) | 🚧 In progress | Stage 0 contracts, fixtures and probes are complete. Stage 1 delivers the multi-page MVCC catalog, bootstrap-XID separation and synchronous catalog compaction. Stage 2 delivers transactional DDL with OID-keyed overlays, durable per-XID allocation manifests, generation-checked crash recovery and the conservative orphan census. CREATE/DROP TABLE, CREATE/DROP INDEX, CREATE SEQUENCE, HNSW and inverted indexes work in explicit transactions, including same-name recreate and lock-after-wait build snapshots; SQL supports `DROP [IF EXISTS]` and `CREATE INDEX IF NOT EXISTS`. All 78 `ams_current.sql` statements commit and roll back as one transaction with page counts restored; the final measured single-transaction run is 0.70× auto-commit, inside the 1.2× budget. Stage 3 replaces same-pid stale-lock takeover with an OS-backed `File::try_lock`, retains `pid=<n>` only as diagnostics, rejects a second open of a live engine in the same process, and gives crash tests an explicit lock-release entry point; MSRV is now 1.89. Full pg-engine all-feature and workspace regression passed. A non-ignored SIGTERM/SIGKILL smoke covers reopen without lock-file cleanup, and legacy crash tests no longer delete the lock file. Stage 4 completes HNSW backfill on populated tables with fresh-tail row rewrites and the scoped HNSW creation-XID gate (by XID, and by command id for the creating transaction's own snapshots). The 100,000-row benchmark passes at 0.861× create-first, with 10,100 dead tuples reclaimed by full vacuum and heap pages 2,320→2,329. E1 is complete. Stage 5 adds an optional `eam-contract` job, the pinned `.github/eam-ref`, a local contract runner and pgvector-backed CI. The ref pins EAM `c3d9d09`, which adds the backfill discriminators and is currently local-only; it must be pushed before GitHub can check it out. A job-level `if` reports disabled runs as skipped and prevents the service from starting; an enabled run missing its token fails explicitly, and missing `ams_*` targets or tests emit a notice. The runner uses `cargo metadata` to select only `ams_*`, `equivalence`, `scale` and `ddl_snapshots`, so PG-only targets and their flakes cannot block AMS PRs. It verifies EAM HEAD and cleanliness by default, with an explicit development-only drift escape; CI also requires the pin to be reachable from a remote branch or tag. Enumeration and execution use release and `--locked`, with `--no-fail-fast` for execution. The token is scoped to credential/checkout steps, actions and the image are pinned, Postgres has a health check, and the DSN matches EAM's own CI. `--locked` intentionally requires an EAM lockfile and ref advance when AMS dependencies change. EAM's two backfill tests now require an indexed nearest-neighbour hit without exact-scan fallback: a zero-row backfill mutation failed both, and the restored code passed both. Eight `chunks_exact` sites were converted for Rust 1.100.1; all ten CI Clippy matrices and the MSRV 1.89 check pass, plus 485 affected-crate regression tests. The selected CI-shape suite with required external PostgreSQL also passed: 9 suites, 130 discovered, 127 passed, 0 failed, 3 pre-existing ignored and 0 filtered (7m52s including build). GitHub acceptance remains open: `c3d9d09` must be pushed, `CODING_AGENT_READ_TOKEN` and `EAM_CONTRACT_ENABLED=true` must be configured in a dedicated PR, and `main`'s green-baseline prerequisite is still unmet. Stage 7a is complete: ordinary DML and HNSW backfill leave old B+Tree entries for GC, abort only undoes the transaction's own inserts, recovery no longer compensates loser deletes, and GC physically detoasts external keys before reclaiming them. Read paths use B+Tree for every live snapshot, with the creation-XID/CID gate only excluding pre-creation snapshots. The new lifecycle suite passes 5 tests, an immediate-delete mutation is caught, pg-engine has 615 default-feature and 637 all-feature passes, B+Tree has 141 default passes and 2 loom models. Against the actual d205fc0 after-GC baseline, the median of three independent delete-heavy runs has p50 ratios of 0.863x at 100k and 0.821x at 1M, with no page growth after GC and entries-per-page density within 0.1% of the baseline. p99 is retained only as a reference because its run-to-run variance exceeds the 1.2x budget. Full static, MSRV, rustdoc and Criterion checks also pass. Stage 6 delivers ISO-8601 `TIMESTAMPTZ` literals and text binds, `BOOLEAN`, `FLOAT4`, sortable float keys, `BIGSERIAL`, constant column defaults, and named composite B+Tree indexes. The default catalog now stores typed payloads and `attmissingval` under superblock v4; `pg_index.indkey` preserves table attnums while index attributes retain key-position order. Composite keys use one encoding across bulk build, DML, undo, reopen and GC, retain NULL segments, and support first-column equality and range-prefix scans. Sixteen Stage 6 integration tests (seventeen with DataFusion) plus randomized composite-key order checks cover the EAM five-index set, default persistence, float edge cases and GC; uniqueness enforcement remains explicitly assigned to Stage 12a. The adversarial review also closed same-prefix index naming, FLOAT4 overflow/underflow, non-ISO time widths, and invalid BOOLEAN bytes, and clarified that `DEFAULT nextval(...)` is outside this stage. A later review moved `COLLATE` acceptance back to Stage 8, kept `indisunique` clear until Stage 12b instead of claiming unenforced uniqueness, restored all four probes as named non-ignored tests, and registered the existing OID-derived inverted-index fallback-name convention. Full pg-engine regression passes 633 default-feature and 656 all-feature tests; B+Tree has 147 passes and both loom models pass at `LOOM_MAX_PREEMPTIONS=3`, and fmt, Clippy, workspace check, rustdoc and MSRV 1.89 are also green. Stage 7b implements inverted-index deferred deletion: committed deletes carry XID and LSN, replay applies them before and after each refresh, and sealing, merging and coverage advancement stop while any deletion is still visible to a live snapshot. Older WAL versions are rebuilt from physical bytes so older snapshots do not lose documents; superseded TOAST groups do not block later replay. Read paths no longer fall back for older snapshots or other in-flight writers, while the writer's own transaction gets the explicit `OwnInvertedWrites` fallback. Ten lifecycle regressions cover old snapshots, durable coverage, slot reuse, own writes, shared write-view capacity and retry, zero-token documents, duplicate documents and tied BM25 scores; the full inverted crate's 73 tests and neighboring suites also pass. Final regression passes 644 default-feature and 667 all-feature tests, with fmt, Clippy, workspace check, rustdoc and MSRV 1.89 green. One all-feature sequence subprocess readiness timeout passed on an isolated 23/23 rerun; the timeout was not changed. A follow-up review distinguishes reclaimed TOAST groups from corruption, compares indexed BM25 IDs and values with an exact no-index scan, and gives pending document changes and deferred deletes a shared 1024-entry write-view budget: transient pressure seals in place, while deferred deletes that block coverage produce retryable `Unsupported` errors. Both release Tier 2 load tests pass, with commit-to-visible p95 of 686.562 ms (merge enabled) and 436.688 ms (merge disabled). Release readings at 100k and 1M rows are archived in `docs/phase-e-benchmarks.md`. The next main-line work is Stage 8 (SQL surface and planner); E2 follows E1. After that: E3 library API, time columns and types → E4 filtered vector search → E6 integrity and write paths; E5 schema evolution may run in parallel after E1. When Phase E is done EAM runs on the capability set it calls “complete AMS”. Gap baseline and acceptance are in the Phase E section |
| Phase 5b-2 (forgetting + layering) | ⏸ Deferred | The kernel primitives it needed are delivered (multi-AM GC in 5b-1). EAM runs its forgetting and retention policy in its own semantic layer, so the SDK has no consumer yet; restart conditions in the Phase 5b section |
| Phase 6 (full protocol+isolation) | ⏳ Not started | The whole phase is on the path to “complete for EAM”: it closes EAM's remaining needs (RLS, quotas, MCP, COPY, queryable JSONB, native provenance, system tables) and it is what makes AMS a standalone service (full PG protocol, authentication, TLS, connection management); may run alongside Phase 4b and Phase 5b-3. ALTER TABLE, HNSW backfill, the multi-page catalog and constraints moved to Phase E |
| Phase 5a (TS+columnar+distill stub) | ⏸ Deferred | EAM needs time columns on ordinary rows (Phase E3), not a TimeSeries AM; restart conditions in the Phase 5a section |
| Phase 4b (Fusion + Planner) | ⏳ Not started | After Phase E1–E3; no longer scheduled after Phase 5a. Adds filtered vector search, time filters on ordinary tables, and CombMNZ/weighted fusion, and reproduces EAM's fusion shapes in one statement |
| Phase 5b-3 (Fusion integration + final acceptance) | ⏳ Not started | Graph into Fusion (EAM's entity-graph channel) requires Phase 4b; Phase 5b final acceptance includes the delete-majority mixed long-run EAM asked for; the time-series leg requires Phase 5a, which is deferred |
| Phase 7 (production) | ⏳ Not started | After Phase 4b, Phase 5b-3 and Phase 6; the 7a subset EAM needs (catalog repair, snapshot, logical dump) is ordered first and may land earlier |

**CI on `main` at `686d1f6` (2026-12-15): red — 42 of 47 checks pass.** PR #10 was merged before its checks completed. The five red checks were `Test (ubuntu-latest / pg-storage)` (the FPI assertion read a WAL record before the writer flushed it), `Test (macos-latest / pg-engine)` (the GC FIFO assertion read the lock queue twice across a requeue), `Test (macos-latest / pg-txn)` (the deadlock detector could run before the test finished constructing both rings), `Recall gate (siftsmall)` (the official FTP archive failed the pinned SHA-256), and `Coverage (pg-am-hnsw)` (the brute-force tests exceeded tarpaulin's 60-second default response timeout). All but the pg-txn one were already red on PR #7 and PR #9.

**Working-tree CI repairs (2026-12-15): all five failures are addressed; the GitHub rerun is pending a new commit.** The fixes flush the WAL before the FPI read, wait for one consistent GC queue snapshot, restart the detector only after both rings exist, fetch siftsmall from the pinned Hugging Face HTTPS mirror, and set tarpaulin's timeout to 600 seconds while scoping coverage to `crates/pg-am-hnsw/src/*`. Local gates pass: pg-engine `phase5b1_gc` 32/32, pg-txn `deadlock_detection` 11/11, pg-storage `pd_lsn_authoritative` 1/1, HNSW brute-force 3/3, release recall 3/3 and post-recovery recall 2/2, Clippy for the three modified crates, and tarpaulin 0.38.1 with **95.09% (2811/2956)** under `--fail-under 90`. Phase E2's cross-repo job still has no trustworthy baseline until the new GitHub run is green.

**Remaining implementation order** (reordered 2026-12-15 around EAM as the first real user): Phase E (E1 → E2 → E3 → E4 → E6, with E5 in parallel after E1) → Phase 4b → Phase 5b-3 → Phase 6 (may run alongside Phase 4b and Phase 5b-3) → the Phase 7a subset EAM needs first → Phase 7b–7d. The roadmap is complete for EAM when every row of the completeness standard is closed; no EAM need stays on an application-level fallback. Phase 5b-2 and Phase 5a are deferred with written restart conditions (neither is an EAM need), and Phase 4b no longer waits for Phase 5a. M6's closing items (PR/CI report, 24h rerun, tag) proceed independently and do not block this sequence. EAM-specific schemas, prompts, distillation, consolidation, forgetting policies, trust, and evaluation work are explicitly excluded from AMS deliverables.

---

## Phase × Layer mapping

| Phase | Layer 1 (physical) | Layer 2 (transactions/visibility) | Layer 3 (Access Methods) | Cross-layer capabilities |
|---|---|---|---|---|
| Phase 1 M1 | ✓ Page/WAL/BufferPool/LSN/Checkpoint | — | — | (file management spread across components, not exposed separately) |
| Phase 1 M2 | (ext) Full Page Image | ✓ MVCC / Lock / Snapshot / Visibility | ✓ B+Tree (with AccessMethod trait) | ARIES crash recovery |
| Phase 1 M3 | — | (ext) Vacuum | — | Minimal PG Wire + observability |
| Phase 2 | (Tier 1 async IO) | (ext) Per-tx delta | ✓ HNSW (Epoch + node locks) | HNSW Vacuum |
| Phase 3 | (Tier 2 async IO) | (ext) Watermark | ✓ Inverted Index (BM25) | Segment merge |
| Phase 4a | — | — | (single-path selection) | DataFusion + PG Wire Extended + EXPLAIN |
| Phase 5b-1 | — | (ext) Multi-AM GC coordination | ✓ Graph (lightweight) | Graph AM + online Vacuum |
| Phase E | (ext) catalog page chains, data-dir lock | (ext) transactional DDL, crash-atomic ALTER, constraint enforcement | (ext) HNSW backfill + filtered search (exact and approximate) | Multi-page catalog, first-class time columns and types, schema evolution, integrity, upsert/returning |
| Phase 5b-2 | — | (ext) mark_for_gc | (stable) | Forgetting curve + memory layering — **deferred** |
| Phase 6 | — | (ext) RLS predicate | (stable) | MCP Server + full PG Wire |
| Phase 5a | — | — | ✓ TimeSeries | Columnar projection prototype — **deferred** |
| Phase 4b | — | (ext) Cost hooks | (multi-path fusion) | MultiIndexScan + Fusion + Planner |
| Phase 5b-3 | — | (ext) Multi-AM GC coordination | ✓ Graph (+ TimeSeries only if 5a restarts) | Fusion integration: graph (+ time series) |
| Phase 7a | — | — | — | Backup/restore + monitoring |
| Phase 7b | (performance) | — | ✓ Columnar Projection | SIMD / io_uring / huge pages |
| Phase 7c | — | ✓ Full CBO + statistics | (compression) SQ/PQ | Cross-modal cost model |
| Phase 7d | — | ✓ SSI | — | High availability + Jepsen |

---

## Phase dependencies

```
Completed main line:
Phase 1 ──→ Phase 2 ──→ Phase 3 ──→ Phase 4a ──→ Phase 5b-1
(foundation+row) (vector)   (full-text) (SQL+PG)       (graph + multi-AM GC)

Remaining implementation order (reordered 2026-12-15; EAM is the first real user):
Phase E (EAM enablement)
  → Phase 4b (MultiIndexScan + cross-modal planner)
  → Phase 5b-3 (Graph into Fusion + Phase 5b final acceptance)
  → Phase 6 (RLS, MCP, COPY + protocol completion)
  → Phase 7 (production hardening)

Inside Phase E: E1 → E2 → E3 → E4 → E6, with E5 in parallel after E1.
Parallel option: Phase 6 may run alongside Phase 4b and Phase 5b-3.
Deferred, with restart conditions written in their sections (neither is an EAM
need): Phase 5b-2 (forgetting curve + memory layering) and
  Phase 5a (TimeSeries + columnar projection + distillation stub).

Dependency rules:
- Phase E1 has no unmet prerequisite: the heap already grows along page
  chains; the catalog read path is what changes. Transactional DDL builds on
  the existing transaction machinery and the multi-page catalog.
- E2's smoke profile needs nothing from E1; its full-schema suite needs E1.
  E3 and E4 follow for focus, not because of a technical dependency. E5 and
  E6 need E1; E6 also needs E3's multi-column B+Tree and predicate language.
- Phase 4b needs HNSW, inverted and B+Tree (all available) and is scheduled
  after Phase E1–E3. It no longer waits for Phase 5a.
- Phase 5b-3 needs Phase 4b; its time-series leg needs Phase 5a, which is
  deferred, so only the graph leg is scheduled.
- Phase 6 needs Phase 4a's PG Wire foundation and SQL layer (both complete).
  The whole phase is on the path to "complete for EAM".
- Phase 7 starts after Phase 4b, Phase 5b-3 and Phase 6 are complete; the 7a
  subset EAM needs (catalog repair, snapshot, logical dump) may land earlier.
```

---

## Completeness standard: every EAM scenario and need maps to a milestone

**Standard (set 2026-12-15):** the roadmap is complete for EAM when every row of the coverage table below is closed by the named milestone. Nothing EAM needs stays on an application-level fallback, a registered downgrade or a version-1 workaround. The rows come from EAM's own documents: its design document §2.2 (mechanism → AMS landing), §5.5–§5.6 (consolidation and retrieval), §7.1–§7.2 (dependency matrix and requests) and §8 (evaluation); its probe list §10–§11 (A1–A15, U1–U7); its storage contract (`Storage`, 14 operations) and the capability set it calls complete AMS (`Capabilities::ams_complete`).

**Two deployment modes, one contract:**
- **Embedded library** — AMS runs inside the application process through `Engine`'s public methods and SQL; one process owns the data directory. This is how EAM's own adapter uses it.
- **Standalone service** — AMS runs as its own process and speaks the PG wire: many clients at once, authentication, TLS, per-agent isolation through RLS, connection limits. The storage contract behaves the same; rows that exist only for this mode are marked “service”.

### Coverage table

| # | EAM scenario or need (source) | Closes in |
|---|---|---|
| **Storage contract (L1)** — `Storage` trait, probe list §10–§11, `ams_complete` | | |
| 1 | Full schema in one database: 22 tables, 262 columns, 58 indexes — 25 `CREATE INDEX` plus the 33 that constraints imply (A1) | E1 |
| 2 | `apply_ddl` is all-or-nothing: DDL inside a transaction (contract; AMS rejects it today) | E1 |
| 3 | Indexes created after the data, HNSW included — import, rebuild, embedding-model change (A7) | E1 |
| 4 | Unattended restart after SIGKILL or SIGTERM (A15, U7) | E1 |
| 5 | Typed `insert`/`update`/`delete` inside a transaction (U1) | E3 |
| 6 | Key-paginated range reads under the caller's snapshot, or `scan` predicate pushdown (U4) | E3 |
| 7 | Typed full-text search with BM25 score and limit (U6) | E3 |
| 8 | TIMESTAMPTZ indexable, bindable, string literals — 43 time columns, 8 time indexes (A9) | E3 |
| 9 | Multi-column, named B+Tree (A6) | E3 |
| 10 | An index is used when extra predicates remain (A8); SQL ANN not padded with NULL-vector rows (A14) | E3, E4 |
| 11 | SQL surface: `count(*)`, multi-column `ORDER BY`, `LIMIT $n`, `OR`/`IN`/`IS NULL`/`<>`, `UPDATE SET c = c + n`, `OFFSET`, `INSERT … SELECT`, comments, FLOAT8 compared with integer literals (A10–A13) | E3 |
| 12 | Column types `BOOLEAN` and `FLOAT4` (A3) | E3 |
| 13 | 64-bit identity (`BIGSERIAL`) and column `DEFAULT` (A2, A4) | E3, E6 |
| 14 | Constraints: primary key with implicit index, `UNIQUE`, `NOT NULL`, `DEFAULT`, foreign keys, `CHECK` (A2, A4; `enforces_constraints`) | E6 |
| 15 | `INSERT … ON CONFLICT` and `RETURNING` (`upsert`, `returning`) | E6 |
| 16 | Schema evolution: `ALTER TABLE ADD COLUMN`, `DROP TABLE`/`DROP INDEX`, `CREATE INDEX IF NOT EXISTS` (A13; §7.2 item 3) | E5 |
| 17 | Queryable JSONB (§7.2 item 3) | Phase 6 |
| 18 | Single-transaction multi-table writes — supersede (new fact + history + audit), demote (clear vector + history + audit), skill version switch (§5.5, §2.2) | transactions ✅ + E3 |
| **Retrieval (L2)** — §5.6, §2.2 | | |
| 19 | BM25 on `verbatim` and HNSW on `embedding` of the same `exchanges` row, fused in one operator | Phase 4b |
| 20 | Intra-table BM25 + HNSW fusion for `tips` and `skills` | Phase 4b |
| 21 | Fusion strategies: CombMNZ, weighted-score interpolation, RRF for the multi-field mode | Phase 4b |
| 22 | Four-channel baseline — semantic, bm25, entity_graph, temporal — on one snapshot | Phase 4b + 5b-3 (entity_graph) + E3 (temporal as time columns) |
| 23 | Filtered vector search, exact semantics (contract `knn`, tests T26–T28) | E4 |
| 24 | Filtered vector search, approximate, with a recall gate (fusion's ranking path) | E4 |
| 25 | Full-text with a filter and score order: `WHERE col @@ $q AND scope = $1 ORDER BY bm25_score(col, $q) DESC, id LIMIT $k` | E3 |
| 26 | Entity-graph channel, ≤ 3 hops (Graph AM) | 5b-1 ✅ |
| 27 | Graph results fused with the vector, full-text and time paths | Phase 5b-3 |
| 28 | Time filters combined with the other paths (“last 7 days + …”) | Phase 4b |
| **Lifecycle and maintenance** — §5.5, §7.2 item 2, §8 | | |
| 29 | Updates and forgetting reclaimed physically: unified GC + online vacuum | 5b-1 ✅ |
| 30 | Long run: bloat stays bounded; recall holds and index size stays bounded under a delete-majority mixed load | Phase 5b-3 |
| 31 | A crash in the middle of consolidation is recoverable (SIGKILL injection) | recovery ✅, measured by E2 |
| 32 | Hot-layer capacity per scope: the number of rows whose embedding is not null | E3 |
| 33 | Retention purge by scope and time window (`purge_expired`, `purge_telemetry`) | E3 |
| 34 | `redact` is a physical delete, and no backup brings it back | 5b-1 ✅ + Phase 7a |
| 35 | Oldest-snapshot age is observable (GC discipline) | Phase 7a |
| 36 | Engine-independent logical export over whole tables | E3 (range reads); dump tooling Phase 7a |
| **Isolation, interfaces, deployment** — §7.1, §7.2 items 3–4 | | |
| 37 | Multi-agent isolation: RLS | Phase 6 |
| 38 | Native provenance in SQL (`t_agent_id`/`t_trace_id`), replacing application-level `scope` and origin columns (§7.2 item 4) | Phase 6 |
| 39 | MCP interface | Phase 6 |
| 40 | Bulk import: COPY | Phase 6 |
| 41 | **service** Full PG protocol for mainstream drivers, and a PG-wire latency baseline (§7.2 item 3) | Phase 6 |
| 42 | **service** Authentication, TLS, connection limits, graceful shutdown (today the wire layer answers `AuthenticationOk` at once and declines SSL) | Phase 6 |
| 43 | EAM as the standing acceptance workload in AMS CI, embedded and over the wire | E2 |
| **Backup** — §7.1 | | |
| 44 | Backup and PITR, with a logical dump that survives on-disk format changes | Phase 7a |

**Not EAM needs, stated by EAM itself (design §7.1):** the TimeSeries AM and columnar prototype (Phase 5a), the kernel forgetting/layering SDK (Phase 5b-2), a full CBO (Phase 7c) and high availability (Phase 7d). 7c and 7d stay scheduled as AMS-own work; 5a and 5b-2 are deferred with restart conditions.

**Open items carried from completed phases** — a roadmap is not complete while these are open:
- CI on `main` is red (see “Current progress”): fix it before E2's cross-repo job is trusted.
- Phase 2c: the first 24h stress run stalled at the watchdog (root cause under investigation), the CI coverage report and the `phase2-m6` tag.
- Phase 5b-1 Stage E: the genuinely connected graph's original <50ms BFS target was not met and is registered as an adjusted <500ms gate.

---

## Phase 1: Storage foundation + row store + transactions + B+Tree (✅ Complete)

**Goal: a minimal usable database so Agents can read and write structured metadata**

**Time estimate (1–2 senior Rust engineers):** optimistic 6 months / P50 9–12 months / long tail 15+ months
**Risk:** 🔴 High (transactions/recovery is the core and decides the project's success)

### Milestone 1: Physical layer

| Module | Notes |
|------|------|
| Page Allocator | Fixed-size page alloc/free (8KB/16KB configurable), freelist management, no assumptions about page contents |
| WAL Writer | Append-only log accepting (record_type, payload), fsync semantics, CRC32 checksums; full physical WAL (before/after images); logical WAL interface reserved (implemented when Phase 2 HNSW lands) |
| Buffer Pool | page_id → in-memory frame map, LRU/CLOCK replacement, pin/unpin protocol, WAL-before-data rule (related WAL must be durable before a page is flushed) |
| LSN Clock | Globally monotonically increasing, shared by all components |
| File management | Data-file/WAL/metadata operations live inside PageAllocator/WalWriter/Superblock, not exposed separately; O_DIRECT is a Phase 7b optimization |

**Acceptance:**
- **Correctness first (no hard performance targets)**:
  - WAL sequential-write correctness: every record fully recoverable after a crash
  - Buffer Pool correctness: no pin/unpin leaks, no lost pages on eviction
  - Unit-test coverage ≥ 90%
  - proptest validation of Page Allocator (no leaks, no overlaps)
- **Reference performance baseline (only enforced in Phase 7b)**:
  - WAL ≥ 200MB/s (sequential writes, 60% of local SSD physical ceiling)
  - Buffer Pool ≥ 50K ops/s (random 8KB page reads)
- **Crash testing**: random kill -9 × 1000 with no data loss

### Milestone 2: Row store + transactions + B+Tree + crash recovery

#### Internal M2 checkpoints

To avoid building full MVCC/deadlock detection/B+Tree in one shot before architecture problems surface, M2 splits into three internal checkpoints:

| Checkpoint | Goal | Verification |
|---|---|---|
| M2a | Single-statement auto-commit + heap table + non-concurrent B+Tree | `INSERT` / `SELECT` / `UPDATE` / `DELETE` correct single-threaded |
| M2b | Multi-statement transactions + MVCC snapshot + visibility judgment | No dirty reads under concurrent read/write; RC/SI snapshots correct |
| M2c | Full lock management + deadlock detection + concurrent B+Tree | 100 concurrent CRUD + random crash tests pass |

#### Deliverables

| Module | Notes |
|------|------|
| Heap Storage | Slotted-page row store with variable-length fields, TOAST overflow pages (large objects/vectors/JSONB stay out of the main row) |
| Tuple format | Fat header (xmin, xmax, agent_id, trace_id, flags) + fixed-width scalar columns + column pointers |
| Transaction Manager | begin/commit/abort, 64-bit transaction IDs (no wraparound) |
| Snapshot mechanism | **LSN-based snapshot** (consistent with the "single WAL + single LSN" root contract); snapshot = {xmin_lsn, xmax_lsn, active_xacts: ATT snapshot}; no XID wraparound. Default isolation: Snapshot Isolation (SI); RC (fresh snapshot per statement) optional; SSI deferred to Phase 7d |
| Visibility Oracle | is_visible(xmin, xmax, snapshot), one shared judgment used by every AM |
| Lock Manager | Row locks (tuple-header xmax field, S/X modes), table locks (4 standard modes), wait queue + deadlock detection (wait-for graph, 100ms cycle). IS/IX intention locks deferred to Phase 6 (VACUUM FULL support; Phase E5's `ALTER TABLE ADD COLUMN` uses the existing AccessExclusive table lock) |
| B+Tree Index | Latch-coupled reads, optimistic/pessimistic inserts, leaf splits, AccessMethod trait. **Page merge explicitly out of scope** (split only, never merge; deletes reclaim entries, not pages): merging needs a left-sibling latch plus parent downlink deletion, which breaks every concurrency-correctness argument of the Blink one-way lock order (DOWN/RIGHT). Residual shape: bounded space growth from delete-drain empty pages (churn measured ~0.18 pages/round, acceptance bound 0.25 pages/round). Owned by Phase 5b (multi-AM GC coordinator — safe page release needs horizon advancement + online incremental reclamation + background scheduling) |
| Crash recovery | Full ARIES variant: Analysis → Redo → Undo; CLR guarantees safety under nested crashes |
| Checkpoint | Fuzzy Checkpoint: collect ATT+DPT, flush dirty pages in the background, update the superblock |
| Full Page Image | Full page copy recorded on the first modification of a page within each checkpoint interval, preventing torn pages |

**Acceptance:**
- ACID correctness: concurrent read/write + random process kills, data always consistent after restart
- Simple Agent metadata read/write works (session records, user profiles, configuration)
- Concurrency: TPS ≥ 10K with 100 concurrent connections (simple CRUD, single table, SSD, no protocol overhead)

### Milestone 3: Basic Vacuum + observability + minimal PG Wire

| Module | Notes |
|------|------|
| Vacuum | Scan dead tuples (xmax committed and not referenced by any active snapshot), reclaim space, notify B+Tree to remove matching entries |
| Observability | Human-readable WAL dump, active-transaction listing, lock-wait inspection, Buffer Pool hit-rate stats, query statistics (pg_stat_statements equivalent: per-query latency, rows, scan path) |
| Minimal PG Wire Protocol | Simple Query + text result format only, enough for psql / standard PG drivers to run CREATE/INSERT/SELECT/UPDATE/DELETE |
| SegmentedStorage interface reservation | Phase 3 (Inverted) and Phase 5 (TimeSeries) are both segment-based; reserve: SegmentedStorage trait (create_segment/freeze/seal/merge), segment lifecycle, WAL protocol extension (SEGMENT_SEAL/SEGMENT_MERGE record types) |
| Tier 2 interface reservation | WAL tail reader interface, watermark registry interface, planner hook for index freshness |
| ~~Online/incremental Vacuum~~ | **Out of M3 scope**. Explicitly assigned to Phase 5b (multi-AM GC coordinator): M3 delivers only offline `Engine::vacuum(table)` (one `AccessExclusive` pass) plus every reusable foundation (snapshot-registry watermark, in-page compaction primitives, index notification path, WAL record family). If the write-stop window becomes a real problem after M3 acceptance, mitigate with "segmented offline" (batch locks per page range) rather than building a separate online middle state |

**Acceptance:**
- Space reusable after Vacuum, no unbounded growth
- psql connects and runs basic SQL (CREATE TABLE / INSERT / SELECT / UPDATE / DELETE)
- Mainstream PG drivers (psycopg2, node-postgres, rust-postgres) connect successfully
- Transaction and lock problems diagnosable from the command line

### Value of Phase 1 for the Agent team

- Replaces SQLite/PG as the store for structured Agent metadata
- Native session_id, agent_id, timestamp fields
- Row-level provenance (who wrote it, when)
- psql / Python / TypeScript clients work out of the box

---

## Phase 2: HNSW vector index (🚧 Closing; open items in "Current progress")

**Goal: vector storage and nearest-neighbor search so Agents can do semantic memory recall**

**Time estimate (1–2 senior Rust engineers):** optimistic 9 months / P50 12–15 months / long tail 24+ months
**Risk:** 🔴 High (long pole of the entire roadmap)

### Why split it

HNSW is the largest engineering effort of the six AMs:
- Concurrency control (HNSW undo is a known hard problem)
- WAL integration (logical WAL + consistency repair)
- Crash recovery (Epoch snapshot + incremental replay)
- Visibility filtering (2x candidates + top-K)

Any one of them can stall the whole phase. Split into 3 sub-phases, each with its own demo.

### Phase 2a: In-memory HNSW (3 months)

**Goal:** build and query the graph in memory; no persistence required

| Module | Notes |
|------|------|
| VECTOR(n) type | First-class data type, DDL-level declaration, f32/f16/bf16 support |
| In-memory HNSW | Hierarchical random graph, M/M_max, neighbor selection (simple / robust prune), greedy search |
| Distance functions | L2 / Cosine / Inner Product, correct basic implementations; SIMD optimization reserved for the end of 2a or Phase 7b |
| Load API | Load a prebuilt graph from disk (hnswlib-format compatible) |

**Acceptance:**
- 1M 768d vectors recall@10 ≥ 95% (sift-128-euclidean, gist-960-euclidean)
- 1M-vector load time < 5 minutes
- Search latency P99 < 20ms (ef_search=64)
- Unit tests ≥ 90%

### Phase 2b: HNSW WAL + persistence (4 months)

**Goal:** HNSW changes go into the single WAL and fully recover after a crash

| Module | Notes |
|------|------|
| Logical WAL records | add_node(v, neighbors), connect(a, b), remove_node(tombstone) |
| On-disk neighbor lists | Node pages written through the Buffer Pool, WAL-before-data enforced |
| Checkpoint HNSW snapshot | Entry point, max level, node count |
| Crash recovery | Replay from checkpoint + WAL, verify graph consistency |
| Idempotent redo | Replaying the same WAL record N times yields the same result |

**Acceptance:**
- 1M vectors, random kill -9 × 1000, graph semantics stay consistent
- Restart recovery time < 30 seconds (incremental replay after checkpoint)

### Phase 2c: HNSW concurrency control + Tier 1 synchronization (5–7 months)

**Goal:** HNSW stays correct under high concurrency

| Module | Notes |
|------|------|
| Epoch-based reclamation | Safe reclamation that prevents use-after-free |
| Node-level fine-grained locks | Not page-level, avoiding overly coarse granularity |
| Tier 1 synchronization | Accumulate deltas inside a transaction, merge into the HNSW graph in bulk at commit |
| Visibility adaptation | Fetch 2x candidates, filter through heap visibility before returning top-K |
| Concurrent undo | Mark tombstone on abort + background repair of neighbor connectivity |
| Vacuum extensions | Tombstone-ratio monitoring + local rebuild |

**Acceptance:**
- 100 concurrent INSERT + DELETE for 24 hours with consistent graph semantics:
  - Bidirectional-edge asymmetry increment over the single-threaded baseline < 1% (baseline = M4 Stage B measured aggregate 15.35%, per-cell 8.9%–17.1% — the inherent asymmetry of HNSW's one-sided shrink removals, same order as hnswlib/pgvector; the <1% bound constrains the **increment** introduced by concurrency/crashes/repair, not the absolute rate. 2026-08-31 M4 Stage B adversarial review P2-1 revision: the original absolute reading was falsified by measurement — even a correct implementation could never pass it)
  - recall@10 ≥ 95% of the pre-crash value
  - No dangling nodes (every node reachable from the entry point)
- recall@10 after concurrent aborts ≥ 95% of the single-threaded baseline
- Comparison: pgvector (HNSW) and Qdrant on recall/latency/throughput

### Phase 2 SQL examples

**TOAST decision (Phase 2 prerequisite, decided 2026-08-31, removing the "invisible prerequisite blocker"):**
- **HNSW vectors do not go through heap TOAST**: vectors live in `pg-am-hnsw`'s own node storage (M4 contiguous in-memory arena, M5 node-page layout) — distance computation sits on the graph-traversal hot path, so vectors must stay co-resident with the graph; fetching them from the heap is not viable. M2 selection §4's assumption that "Phase 2 HNSW storing 4KB vectors must use TOAST" is superseded by the M4 design (`pg-am-hnsw` has zero dependency on `pg-am-heap`).
- **VECTOR(n) heap column values stored inline**: dim ≤ 2000 as the upper bound (aligned with M5's single-page node-layout feasibility); larger dims fail loudly; M5 open issue O1 (node-page overflow plan for >2000 dims) remains assigned to M5.
- **Heap TOAST chunk I/O itself belongs to Phase 4a** (see the Phase 4a deliverables table): Phase 1's status quo is inline storage up to single-page capacity with a loud `TupleTooLarge` error beyond it — Phase 2 in its entirety (2a/2b/2c) does not depend on heap TOAST, so the blocker is gone with no functional reduction.

```sql
-- Invoked through PG Wire Protocol (the Phase 1 M3 minimal subset suffices)
INSERT INTO memories (id, content, embedding) VALUES ('m1', 'hello', '[0.1, 0.2, ...]');

-- Pure vector search
SELECT id, content FROM memories
ORDER BY embedding <=> $1
LIMIT 10;

-- Vector + structured filter combo (Phase 1 B+Tree + Phase 2 HNSW)
SELECT id, content FROM memories
WHERE agent_id = 'a1'
ORDER BY embedding <=> $1
LIMIT 10;
```

### Value of Phase 2 for the Agent team

- Embedding storage and semantic search for Agent conversations/documents
- Combined with structured filters (WHERE team='sales' filters through B+Tree first, then vector ordering)
- Semantic dedup of memories (approximate-vector detection)
- Single-transaction guarantee: inserting a memory and its vector either both succeed or both fail

---

## Phase 3: Full-text inverted index (✅ Complete)

**Goal: BM25 full-text search so Agents can do keyword memory recall**

**Time estimate (1–2 senior Rust engineers):** optimistic 4 months / P50 6–8 months / long tail 10 months
**Risk:** 🟡 Medium (new segment model, but Tantivy/Lucene references exist)

### Deliverables

| Module | Notes |
|------|------|
| Full-text index declaration | WITH (fulltext_index = 'bm25') DDL-level declaration |
| Inverted Index AM | AccessMethod trait implementation, segment-based architecture |
| Tokenizers | Chinese (jieba-rs) + English (stemming + stop words), pluggable |
| Posting List | Ordered TID list per term + term frequency + position info |
| BM25 scoring | Standard BM25 formula (k1=1.2, b=0.75), WAND acceleration |
| BM25 global statistics | doc_count, avgdl, term_df maintained with atomic increments; persisted to the metadata file at checkpoint |
| Segment architecture | Write buffer (in-memory) → flush to immutable segments → background merge |
| Tier 2 fully landed | Background worker consumes the WAL stream, maintains applied_lsn, planner is watermark-aware |
| Watermark mechanism | At query time the planner checks whether the inverted index's applied_lsn covers the query snapshot |
| Watermark monitoring | watermark_lag_seconds metric exported so the planner can decide on fallback; when lag exceeds a configurable threshold, the background worker's consumption rate is automatically increased |
| Fallback strategy | When the watermark lags: 1) query only flushed immutable segments, ignoring the unflushed write buffer; 2) if the query needs fresher data and segments don't cover it, fall back to seqscan; 3) on large tables the seqscan fallback MUST be bounded by timeout/sampling limits to avoid hanging queries |
| Segment Merge | Background merge of small segments, cleaning up deleted posting entries |
| Vacuum extensions | Physically clean deleted TIDs' postings during segment merge |
| Crash recovery | Discard the unflushed write buffer and resume catch-up from applied_lsn |

### Acceptance

- Retrieval quality: NDCG@10 on standard IR datasets at Tantivy level
- Tier 2 latency: written rows searchable in < 1 second (normal load)
- Crash recovery: after random kills, catch up correctly from applied_lsn with no loss or duplication
- Comparison: Tantivy / Elasticsearch on retrieval quality and latency

### Value of Phase 3 for the Agent team

- Keyword search over Agent memory ("the contract dispute we discussed last time")
- Complements vector search (vectors find semantic similarity, full-text finds exact keywords)
- No external ES to operate, less operational complexity

---

## Phase 4a: SQL layer + PG Wire Protocol (basics) (✅ Complete)

**Goal: make pg_rust fully accessible through standard SQL and PG drivers**

**Time estimate (1–2 senior Rust engineers):** optimistic 2 months / P50 3–4 months / long tail 6 months
**Risk:** 🟡 Medium (DataFusion integration carries TP adaptation risk)

### DataFusion TP adaptation checkpoint

The following must be verified at the START of Phase 4a:

1. DataFusion can serve simple point queries with latency < 5ms (single connection)
2. DataFusion can pass transaction context through to TableProvider correctly
3. If either check fails, the "bypass DataFusion for the TP path" fallback plan MUST be activated

Fallback plan outline:
- Simple point queries / small-range queries go through the custom executor
- Complex analytical queries go through DataFusion
- The SQL layer routes uniformly, transparently to upper layers

### Deliverables

| Module | Notes |
|------|------|
| DataFusion integration | SQL parsing, logical planning, physical planning; custom TableProvider wired to pg_rust storage |
| Single-path index scan | The optimizer can choose B+Tree / HNSW / inverted index for a single predicate |
| PG Wire Protocol (basic) | Simple Query + Extended Query (parameter binding), text/binary result formats |
| EXPLAIN | Single-path scan plan + cost estimation |
| heap TOAST chunk I/O | Phase 1 deferred item: overflow storage for >8KB text/JSONB/oversized vectors (chunk-table read/write + main-row 20B pointer resolution; WAL reuses `HeapInsert`/`HeapDelete`, pointer format frozen). Current status: inline up to single-page capacity with a loud error beyond it, no functional reduction. Links into TOAST compression (Phase 7b) |
| Sequence (SERIAL) | Phase 1 trimmed item (M2 §18 once listed it under M3, M3 O6 decided against): `nextval`/`currval` + catalog registration, landed once the DataFusion SQL layer is in place |

### Acceptance

- psql connects and runs CREATE/INSERT/SELECT/UPDATE/DELETE
- DataFusion correctly pushes filters down into pg_rust's TableProvider
- Mainstream PG drivers (psycopg2, node-postgres, rust-postgres) connect successfully
- Simple point-query latency < 5ms (or go through the fallback executor if the bypass is active)

### What Phase 4a does NOT do

- MultiIndexScan / Fusion (Phase 4b)
- Complete type mapping for Extended Query mode (Phase 6)
- Cross-modal Planner (Phase 4b)

---

## Phase 4b: Multi-Path Fusion + cross-modal Planner (⏳ Not started — after Phase E1–E3)

**Goal: a single SQL statement that walks multiple indexes and fuses their results — pg_rust's core differentiator**

**Time estimate (1–2 senior Rust engineers):** optimistic 2 months / P50 3–4 months / long tail 6 months
**Risk:** 🟡 Medium

**Position (2026-12-15):** no longer scheduled after Phase 5a. The vector, full-text and structured paths need only HNSW, inverted and B+Tree, which exist today; Phase E1–E3 come first because they remove the workarounds EAM's recall path runs on today. Time filters ride on B+Tree paths over ordinary tables, so the TimeSeries AM is not a prerequisite. The graph leg lands in Phase 5b-3.

### Deliverables

| Module | Notes |
|------|------|
| MultiIndexScan operator | Start several AM scans in parallel, merge TIDs per fusion strategy, unified visibility check, fetch rows from the heap |
| Fusion strategies | Filter-style (A∩B∩C), RRF ranking (Reciprocal Rank Fusion), hybrid (hard filter + soft ranking), CombMNZ and weighted-score interpolation (requested by EAM as first user) |
| Filtered vector search | Phase E4 delivers two contracts for the `WHERE scope = … ORDER BY embedding <=> … LIMIT k` shape (today an exact SeqScan): exact results for EAM's `knn` with a filter, and an approximate search with a recall gate that this phase uses as its soft-ranking path |
| Time filters on ordinary tables | `created_at` range predicates combined with other paths through B+Tree; does not depend on Phase 5a |
| Cross-modal Planner (v1) | Recognizes multi-modal predicates, splits them into per-AM scan paths, picks the fusion strategy |
| Basic Cost Model | Selectivity estimation per AM: B+Tree histograms, HNSW distance distributions, inverted term frequencies |
| EXPLAIN enhancements | Multi-path scan plan + per-path cost + fusion strategy |

### Example query

```sql
SELECT * FROM agent_memory
WHERE team = 'sales'                    -- B+Tree path
  AND content @@ 'contract'             -- Inverted path
ORDER BY embedding <=> $vec             -- HNSW path
LIMIT 10;
```

Execution plan:
```
MultiIndexScan (fusion=hybrid, hard_filter=[btree, inverted], soft_rank=[hnsw])
├── BTreeScan (team = 'sales') → TID set A
├── InvertedScan (content @@ 'contract') → TID set B
├── HnswScan (embedding <=> $vec, ef=128) → TID set C (ranked)
├── Filter: A ∩ B
├── Rank: filtered set by HNSW score from C
├── VisibilityCheck
└── HeapFetch → Top 10 rows
```

### Acceptance

- Correctness: fused results match "query separately then merge in the application layer" 100%
- Performance: parallel multi-path < 60% of the sum of serial per-path time
- Quality: RRF fusion's NDCG beats the best single path
- Quality of the other strategies: CombMNZ and weighted-score interpolation are each compared with the best single path on the same fixed regression set (EAM's requirement: the gate must not rest on RRF alone)
- Filtered vector search, exact contract: results equal an exact scan on the same snapshot, including the case where every match ranks outside the global top-k; cost follows the number of rows passing the filter
- Filtered vector search, approximate contract: recall against the exact contract meets the gate on EAM's scope-filter distributions at every selectivity measured; latency scales with search work, not with table size
- Time filter: a time-range predicate combined with a vector or full-text path returns the same rows as the application-level merge
- EAM's fusion shapes in one statement: `exchanges` (BM25 on `verbatim` + HNSW on `embedding`) with a scope filter, and the intra-table BM25 + HNSW fusion on `tips` and `skills`
- EAM's four-channel baseline (semantic, bm25, entity_graph, temporal) is reproduced in one statement — the entity-graph leg jointly with Phase 5b-3
- Comparison: end-to-end latency against "PG + pgvector + pg_search, queried separately and merged in the application"

### End of Phase 4b: open-source Alpha preparation

**Why this milestone:**
- Phase 4b delivers "one SQL statement for hybrid recall" — the best outward demo
- Early user feedback can correct direction before Phase 5/6 development begins

**Checklist:**
- README + CONTRIBUTING + LICENSE (Apache 2.0 or MIT)
- CI/CD working (GitHub Actions: rust check + cargo test + benchmark)
- API docs generated automatically (cargo doc + mdbook)
- Reproducible public performance benchmarks (standard datasets + scripts)
- Audience statement (explicit scope: single-node, Agent-memory scenarios first)

**Explicitly NOT promised (avoid overcommitting):**
- No cross-platform promise (initially macOS + Linux)
- No distributed promise
- No full-PostgreSQL-compatibility promise

### Value of Phase 4 for the Agent team

- **Core value:** one "recall" call for an Agent = one SQL statement using semantics + keywords + structure at once
- Application-layer code for memory recall gets dramatically simpler (no more calling three services and merging results manually)
- Transactional guarantee: hybrid retrieval results are snapshot-consistent
- **This is the strongest outward demo scenario**

---

## Phase 5a: Time series + column store + distillation stub (parallel with Phase 2/3/4a) (⏸ Deferred)

**Goal: deliver the infrastructure for time-dimension memory management; can start independently once Phase 1 is done (deferred — see Status below)**

**Time estimate (1–2 senior Rust engineers):** optimistic 1.5 months / P50 2–3 months / long tail 4 months
**Risk:** 🟡 Medium — kept low only while it ran in parallel with the main line (Phase 1 gate; the segment-merge reuse depends on Phase 3's Tier-2 async pipeline and is incremental)

**Status (2026-12-15): deferred.** EAM, the first real user, does not need the TimeSeries AM. Its time needs are time columns on ordinary rows — 23 TIMESTAMPTZ columns and 8 time indexes, the most important being `(scope, at)` — used for ordering and keyset pagination, fact validity intervals, retention cleanup, and recency scoring. B+Tree paths serve those (Phase E3: indexable and bindable TIMESTAMPTZ, multi-column B+Tree, index scans with residual filters), and its retention cleanup is a facade-level delete that Phase 5b-1's GC already reclaims. Its scale (a 20,000-row hot layer, telemetry kept 30–90 days) is three to four orders of magnitude below the 100M-point acceptance below. Restoring Phase 5a is therefore an AMS-own decision (columnar analytics for service deployments), not an EAM one.

Restart when any of these holds:
- a table's time-ordered rows grow past roughly ten million, or its retention purge no longer fits the window it is given;
- time-bucketed aggregation or analytics is needed beyond what the DataFusion path handles on row storage;
- a consumer appears for declarative partition TTL or downsampling.

The distillation stub belongs to the SDK, not the kernel, and EAM already owns distillation in its L3; it is not scheduled here. Phase 4b and Phase 5b-3 no longer depend on this phase.

### 5a.1 Kernel deliverables (required)

| Module | Notes |
|------|------|
| TimeSeries AM | Time-partitioned storage (auto day/hour partitions), range scans, downsampling aggregation (segment-merge reuse depends on Phase 3's Tier-2 async pipeline) |
| TTL auto-expiry | Declarative TTL (WITH ts_partition = 'day', ttl = '90d'), automatic cleanup of expired partitions in the background |
| Columnar projection prototype | Lightweight columnar materialized views for time-series/memory analytics, maintained asynchronously by Tier 2, validating HTAP architecture feasibility; **prototype excludes compression encoding** (plain column layout is enough; encoding/compression belongs to the Phase 7b production version, registered 2026-09-02) |

### 5a.2 SDK deliverables (deferred; not in the kernel)

| Module | Notes |
|------|------|
| Memory distillation SDK | Many detailed memories → one summary memory (via external LLM), executed as a background async job that never blocks write transactions; distilled results are written back as new tuples and re-indexed (the stub may start in parallel at Phase 5a) |

### Acceptance

- Time-series query performance: 100M time points, hot-partition range-query latency < 5ms (SSD, no aggregation); queries with downsampling aggregation < 50ms
- TTL correctness: expired data is not queryable after background cleanup, space is reclaimed
- Distillation correctness: distilled summary memories are retrievable by both vector and full-text indexes

---

## Phase 5b: Graph + GC + forgetting/layering + Fusion integration (🚧 In progress)

**Goal: complete the relationship dimension, unified GC, forgetting/layering, and wire time-series/graph into MultiIndexScan**

**Time estimate (1–2 senior Rust engineers):** optimistic 2 months / P50 3–4 months / long tail 6 months
**Risk:** 🟡 Many gates (4a / ≥2 AM / 4b landing progressively)

### 5b.0 Current stage status

| Stage | Status | Delivered or remaining |
|---|---|---|
| Stage 0 — contracts and formats | ✅ Complete | GraphItem/GraphKeyCodec, JSONB, Graph side file, GC contracts, PageFreeV2 and CI registration |
| Stage A — Graph DDL/DML and indexes | ✅ Complete | Graph registry, node/edge DML, identity/out/in derived indexes, transaction and concurrent-integrity regressions |
| Stage B — Traversal and protocols | ✅ Complete | Deterministic BFS/DFS, OUT/IN/BOTH, traversal budgets, Graph registry/EXPLAIN/wire, BETWEEN and Timestamptz binding (`0a50795`) |
| Stage C — multi-AM GC coordinator | ✅ Complete (`b768839`) | Incremental coordinator, page/byte budgets, horizon merge and recollect, weak worker with join, heap/B+Tree/Graph/inverted/HNSW integration; full tests and adversarial reviews passed |
| Stage D — merge and lifecycle | ✅ Complete | Empty-leaf merge with exact-sibling checks, 26-byte B+Tree meta V2, heap/page generations, BTreePageCleanup + PageFreeV2 idempotent recovery, checkpoint-replayed pending merges, and generation-checked durable DROP cleanup; split/bulk trees, pre-WAL/cleanup/free crash windows, page reuse, multi-level Graph DROP and full regression gates passed. Adversarial-review fixes applied: FPI before unlink records, right-sibling `prev` repair, internal pages never emptied (separator hand-over, empty live left neighbour), checkpoint persistence of page/heap generations, crash windows of the merge WAL protocol, and DROP reclaiming index and TOAST pages. Residual: internal pages are not removed; a fully drained internal page keeps one empty leaf. Follow-up review (tech-selection v1.41): `prev` is a hint verified against `next` and resolved through the downlinks when it names a reused PageId, the trusted lookup's anchor is key-range checked (slot order differs from chain order under equal separators), and the pessimistic descent accumulates its left-neighbour resolutions. Deep review (tech-selection v1.43): a page-generation snapshot not older than the superblock is seeded and validated independently of the freelist snapshot, and a checkpoint that cannot write it stops before advancing the superblock (a crash in between used to make every pre-checkpoint page permanently unmergeable); post-commit DROP cleanup can no longer fail the DROP (it used to hand back an error while the marker was durable, the table stayed writable and its pages were never reclaimed); `DROP TABLE` reclaims the HNSW meta, directory and node pages and the whole sidecar map (77 of 111 pages used to leak). Round three (tech-selection v1.44): the page list of a DROP is made durable before the commit and released only after it (a crash in between used to orphan every page of the relation), the `BTreePageCleanup` redo parses the parent only under the `pd_lsn` guard, a finished DROP clears its GC queue/quarantine entries once its in-flight batches settle, and index merges are counted as `btree_pages_merged/freed`. A fourth round (tech-selection v1.45) closed the last registered leak: a heap page unlink and its release are now one registered operation (records logged back to back, re-appended by a checkpoint, returned by the `HeapCleanup` redo), where a crash between the unlink and the free used to leak one page per hit. Its review follow-up (tech-selection v1.46) logs the post-free relation generation ahead of those records, so recovery never lands on a released page under its old generation. Registered by decision: an unchecked GC `base_generation` (to be designed before online merge). The load-sensitive GC timing regression was settled in Stage E by checking FIFO lock-queue order directly. |
| Stage E — joint validation | ✅ Complete | Ordinary, Graph and HNSW-map GC dead keys are sorted by `(encoded key, TID)` before hinted deletion; `delete_with_hint` recomputes and bounds-checks the slot under the write latch and uses it for both WAL and removal. Default 64-page GC batches record every merge and complete batch: the final 4×50,000-row run has merge/batch p99 of 5.894/18.017ms, the 4×200,000-row run 6.245/17.857ms, and a shuffled 200,000-row relation 4.874/19.049ms, with no dropped history. Graph traversal avoids JSONB decoding on its hot path. Bounded 768-node components pass <50ms (directed/undirected maxima 29.776/38.623ms). The genuinely connected graph's original <50ms BFS target was not met; its formally adjusted <500ms gate passes clean multi-round runs (directed five-round maximum 353.415ms, undirected four-round maximum 358.328ms), while loaded overruns up to 519.6ms externally and 653.776ms locally are registered instead of claiming a stable guarantee. B+Tree functional 54/54, GC 32/32 in both engine configurations, related regressions, static gates, MSRV and B+Tree loom 2/2 passed. |
| Stage F — closeout | ✅ Complete | First review added a GraphItem fixed-width decode-equivalence regression and found no P0–P2; second review found no new P1/P2/P3. Workspace debug completed via segmented continuation after a two-hour timeout, workspace release and DataFusion debug/release passed; Graph debug/release 9/9, engine lib 161/161, all-feature check, MSRV 1.86, ten-crate Clippy/rustdoc, CI guards, B+Tree loom 2/2 and HNSW loom 4/4 passed. `docs/stage_spec.md` and benchmarks are archived; Phase 5b-1 is merged through PR #10 (`686d1f6`). |

### 5b.1 Kernel deliverables (required)

| Module | Notes | Start gate |
|------|------|--------|
| Time-range queries | `WHERE created_at BETWEEN … AND …` on ordinary tables goes through B+Tree paths — indexable and bindable TIMESTAMPTZ, multi-column B+Tree, index scans with residual filters — delivered in Phase E3; the TimeSeries AM is no longer a prerequisite | Phase E3 |
| Graph AM (lightweight) | Adjacency-list storage, directed/undirected edges, edge properties (JSONB), BFS/DFS up to 3 hops | Phase 4a (SQL layer ready) |
| Graph query syntax | SQL extensions (LATERAL recursion or Cypher-like clauses) | Phase 4a |
| Multi-AM unified GC coordinator | Unified Vacuum coordination driven by oldest_active_snapshot; when dead tuples are reclaimed, every index referencing the TID is notified. **Includes online Vacuum**: online incremental vacuum for heap/B+Tree plus **B+Tree page merge + in-page dead-space compaction** (Phase 1 M2 deferred items: delete-drain empty-page merge + page release, leaf dead-space reclamation — requires breaking the one-way lock order and reusing the horizon safety judgment) landing as the coordinator's first consumers (page-level TOCTOU re-verification, throttling/backpressure, incremental progress tracking, background scheduling lifecycle). Also settled in the same window, the Phase 1 small items: batched/per-page index-cleanup interfaces for vacuum (replacing per-entry random descents), lock-free reader chain-generation checks for cross-relation page reuse, vacuum crash-window ② elimination (the single-page leak between unlink→free, needs PageFree payload versioning). All M3 offline-vacuum deliverables (watermark registry, compaction primitives, index notification path, `HeapCleanup`/`PageFree` WAL families) are reused directly as its underlying capabilities | ≥2 AM landed (orthogonal to 4b) |
| Graph into Fusion | Graph traversal results can be jointly retrieved with vector/full-text/structured | Phase 4b (MultiIndexScan operator) |
| Time series into Fusion | Time-series index joins MultiIndexScan, enabling "last 7 days + semantic similarity + keyword match" combinations | Phase 4b, and only if Phase 5a is restarted |

### 5b.2 SDK deliverables (deferred; not in the kernel)

**Status (2026-12-15): deferred.** The kernel primitives this stage needed are delivered by 5b-1's GC coordinator. EAM runs its forgetting, retention and layering policy in its own semantic layer (its design document §7.1 states that the kernel only provides reclamation primitives), so the SDK has no consumer yet. Restart when two applications need the same scoring/layering code, or when a workload shows that application-level purge cannot keep a store bounded.

| Module | Notes | Start gate |
|------|------|--------|
| Forgetting-curve SDK | Importance scoring from access frequency + time decay, marking memories as evictable (application-layer scoring + kernel GC trigger) | GC coordinator landed (≥2 AM) |
| Memory-layering SDK | View abstractions for short-term (in-session) → working (task-level) → long-term (persistent) memory | GC coordinator landed (≥2 AM) |

**Layer-boundary notes:**
- Kernel traits expose only atomic capabilities like `mark_for_gc(tids) / vacuum_range()` (provided by Phase 5b's multi-AM GC coordinator)
- Scoring algorithms, LLM calls, and layering policy all live in the SDK, never in the kernel
- Graph AM stays wholly in 5b (avoid building the implementation before the SQL layer is settled); if parallel work is needed earlier, split "adjacency-list storage + traversal operators" from "SQL/query syntax" into storage/query halves — the storage half may drop to 5a, but the query half still needs 4a, and the storage-interface rework risk must be accepted

### Acceptance

- Graph traversal: million-edge storage with bounded 768-node components, 3-hop traversal < 50ms; a genuinely connected million-edge graph (explicit ring edges), 3-hop traversal < 500ms, reported separately
- Graph into Fusion: traversal results fused with the vector, full-text and time paths on one snapshot equal the application-level merge (EAM's entity-graph channel)
- GC coordination: no TID leaks and no dangling index entries across multiple AMs
- Merge/lifecycle: compact/unlink/free are replayable at every crash point, with no half-merged pages, duplicate frees, or graph resurrection after DROP
- Long-run behavior: high-delete churn preserves recall and keeps index size bounded; with the default 64-page batches, both single-page merge and complete coordinator-batch p99 are < 100ms, with queue depth, total pause time and resource usage recorded. Phase 5b final acceptance adds the mixed insert/update/delete long-run EAM asked for (its design §7.2 item 2), reported for the delete-majority case
- Closeout: full debug/release regression, MSRV/Clippy/rustdoc checks, and two adversarial reviews with fixes documented in phase5b-1-benchmarks.md

### Value of Phase 5 (5a+5b) for the Agent team

- "Show every interaction from the last 7 days on a timeline" — time filters on ordinary tables (Phase E3); the TimeSeries AM (5a) is deferred
- "User A complained about shipping last week → link to order X" — graph traversal (5b-1)
- Automatic forgetting of unimportant memories, keeping the memory store from growing without bound — reclamation primitives (5b-1); the SDK (5b-2) is deferred
- Memory distillation — lives in the SDK and in applications such as EAM, not in the kernel (the 5a stub is not scheduled)

---

## Phase E: EAM enablement — AMS as a memory system's storage foundation (🚧 Next)

**Goal: let EAM (an evolvable agent-memory system, the first real user) store its complete data model on AMS and run its contract on AMS without degraded paths — so that Phase E done means EAM runs on the capability set it calls complete AMS (every bit of `Capabilities::ams_complete`, plus exact filtered vector search)**

**Time estimate (1–2 senior Rust engineers):** optimistic 4 months / P50 6 months / long tail 10 months — rough, widened on 2026-12-15 after transactional DDL, the exact filtered-search contract and E6 were added, to be refined in the Phase E coding plan; v1.1 of the design adds the index-entry lifecycle change (Stage 7), which is not re-estimated yet
**Risk:** 🟡 Medium (catalog recovery, transactional DDL, the index-entry lifecycle and the exact filtered-search contract carry the risk; the rest is bounded work on existing machinery)

**How EAM uses AMS:** in both deployment modes. EAM's own adapter embeds AMS as a library inside the EAM process through `Engine`'s public methods and SQL, single writer; EAM also asked for a PG-wire latency baseline (its design §7.2 item 3), and the same storage contract must hold when AMS runs as a standalone service (Phase 6). PostgreSQL 17 + pgvector is the reference backend, and the two adapters share one storage contract. EAM's L1 deliberately uses the intersection of both engines' SQL (point reads, AND filters, keyset pagination, `count(*)`, `ORDER BY … LIMIT`), so most missing SQL has a workaround on the EAM side; the rows without one are what Phase E removes first. EAM documents: design `evolvable-agent-memory-system-design.md` §7.1–7.2, plan `eam-l1-coding-plan.md` Stage 5, probe list `ams-l1-probe-findings.md` (all under `coding_agent/`).

### Gap baseline (re-probed on 2026-12-15 at `686d1f6`, PR #10; the reviewed branch head `5dab245` has the same tree)

| Finding (EAM's probe id) | Status | Milestone |
|---|---|---|
| A1 system-catalog capacity: `pg_attribute`'s first page fills after ~30–40 columns | **Open — hard blocker.** EAM's full DDL (22 tables, 58 indexes in the complete dialect) passes 78/78 when each table group gets a fresh database, and fails from the second table on inside one database | E1 |
| DDL inside a transaction: `BEGIN; CREATE TABLE …; COMMIT` is rejected (“DDL inside explicit transactions is not supported in M2b”) | **Open — hard blocker for `apply_ddl`.** EAM's contract requires the whole schema to be applied all-or-nothing | E1 |
| A15 / U7 stale data-directory lock after SIGTERM or SIGKILL; no same-process double-open guard | **Closed by Stage 3.** The OS releases the file lock on process death, including SIGKILL; a second open of a live engine in the same process is rejected. The four-scenario SIGTERM/SIGKILL reopen matrices pass without manual cleanup | E1 |
| HNSW index can only be built on an empty table | **Closed by Stage 4.** Populated tables are backfilled in one DDL transaction; recall matches create-first insertion, and old row versions are reclaimed | E1 |
| U1 typed writes are auto-commit; U4 `scan` materializes the table without index use or the caller's snapshot; U6 no typed BM25 search | Open — EAM routes everything through the SQL parser instead | E3 |
| A9 TIMESTAMPTZ is not indexable, not bindable, rejects string literals | Open — EAM's AMS dialect stores all 43 time columns as BIGINT micros | E3 |
| A6 single-column, unnamed B+Tree; A8 one extra WHERE predicate falls back to SeqScan | Open — “scope = … AND time range ORDER BY time”, EAM's core scan, is a full table scan | E3 |
| A10–A13 SQL surface: `count(*)`, multi-column `ORDER BY`, `LIMIT $n`, `OR`/`IN`/`IS NULL`/`<>`, `UPDATE SET c = c + n`, comments, `ALTER`/`DROP`, `OFFSET`, `INSERT … SELECT`, FLOAT8 compared with integer literals | Open; enabling the `datafusion` feature does not change it (explicit `exec_datafusion` API only) | E3 (`ALTER`/`DROP`: E5) |
| A3 column types `BOOLEAN` and `FLOAT4`; A2/A4 column `DEFAULT` and 64-bit identity (`BIGSERIAL`) are rejected | Open — EAM's AMS dialect stores `bool` as `INT` and narrows 64-bit ids to 32-bit `SERIAL`; its complete dialect still does, registering the narrowing as `IdentityNarrowed`, which clears only when EAM adopts `BIGSERIAL` | E3 |
| Full-text with an extra predicate plans as `SeqScan (reason=ExtraWhere)`; `ORDER BY bm25_score(…) DESC, id` does not parse; a full-text query inside a read transaction plans as `SeqScan (reason=SnapshotFallback)` once any other transaction has started | Open — EAM's `fulltext(k, filter)` is a full table scan, and so is every full-text read in a read transaction under concurrency | E3 |
| A2/A4 constraints (`PRIMARY KEY`, `UNIQUE`, `NOT NULL`, `DEFAULT`, foreign keys, `CHECK`); `ON CONFLICT`; `RETURNING` are rejected | Open — EAM enforces integrity in its write facade and emulates upsert | E6 |
| A14 SQL ANN pads NULL-vector rows; filtered vector search degrades to an exact scan; EAM's contract defines filtered `knn` as exact | Open — EAM computes cosine similarity in the application | E3, E4 |
| Queryable JSONB; native provenance in SQL (`t_agent_id`/`t_trace_id`) | Open — JSONB is an opaque column for EAM; provenance lives only in the tuple header | Phase 6 |
| Full-text scoring and tokenizer mismatch (BM25 with jieba precise mode vs `ts_rank` with jieba search mode) | Open — registered as a risk by EAM | decision |

### Deliverables

| Milestone | Scope | Acceptance |
|---|---|---|
| E1 — full-schema unlock | Multi-page system catalog: catalog tables grow along the heap page chain and `Catalog::open` reads the whole chain (both `read_tuples` and the `user_ddl_present` self-heal gate). DDL inside explicit transactions: `BEGIN … CREATE TABLE / CREATE INDEX … COMMIT` is all-or-nothing, an abort releases the relations and index pages it allocated, and the in-memory registry publishes new objects to other transactions only at commit (a transaction's own creates, drops and `ALTER`s live in a per-transaction overlay, so `DROP` followed by a same-name `CREATE` keeps the old and the new object apart by OID). Atomic stale-lock recovery plus a same-process double-open guard. HNSW backfill on populated tables | EAM's full DDL (22 tables, 262 columns, 58 indexes) runs whole inside one transaction in one database and survives reopen; a failing statement leaves no partial schema. Crash matrix at every WAL point of catalog chain growth and of transactional DDL: reopen yields a usable catalog, and the pages left allocated are no more than the documented window allows. SIGKILL then reopen needs no manual unlock, or fails with an actionable error. An HNSW index built on a populated table has the same recall as one built before insert when the table sees no further writes, and stays above the Phase 2 recall gate once writes resume |
| E2 — EAM as the standing acceptance workload | A cross-repo CI job runs EAM's AMS smoke profile — and after E1 its full-schema equivalence suite and its maintenance acceptance (a crash in the middle of consolidation, bounded bloat on a long run) — against every AMS pull request; after Phase 6 the same suite also runs over the wire | The job is green on an AMS PR. An AMS change that breaks EAM's L1 contract fails CI |
| E3 — library API, time columns and types | Typed `insert`/`update`/`delete` accept a transaction handle; key-paginated range reads under the caller's snapshot (or `scan` predicate pushdown); typed full-text search with BM25 score and limit. `TIMESTAMPTZ` indexable, bindable, accepts string literals; `BOOLEAN`, `FLOAT4` and `BIGSERIAL` column types. Multi-column, named B+Tree. B+Tree index entries are inserted at statement time and removed by GC only once no live snapshot can see the dead version, so an index is usable from every live snapshot (`SnapshotFallback` is removed; snapshots taken before an index was built do not use it). The inverted index gets the same treatment — its deletes are applied only once no live snapshot can see the deleted version — so full-text search inside a read transaction stays an `InvertedScan` while other sessions write (a transaction that has itself written to the indexed table — any insert, delete or non-HOT update — still scans). The planner uses an index when extra predicates remain (residual filter instead of SeqScan), for full-text as well. `count(*)`, multi-column and score `ORDER BY`, `LIMIT $n`, `UPDATE SET c = c + n`, `OR`/`IN`/`IS NULL`/`<>`, `OFFSET`, `INSERT … SELECT`, SQL comments | EAM's core scan (`scope = … AND at BETWEEN … ORDER BY at, id LIMIT n`) is an index scan, and so is its full-text scan (`WHERE col @@ $q AND scope = $1 ORDER BY bm25_score(col, $q) DESC, id LIMIT $k`); both stay index scans while another session writes, and a plain full-text query inside a read transaction stays an `InvertedScan` after another session has committed. EAM's contract suite on AMS needs no degraded path for count, pagination, increment, types or identity. Point-read latency is unchanged |
| E4 — filtered vector search | Two contracts, both on one snapshot and both generic (any predicate the planner can evaluate). **Exact:** the rows passing the filter are enumerated through the B+Tree or inverted path and ranked exactly, so results equal an exact scan at a cost that follows the number of passing rows. **Approximate:** the predicate is evaluated inside the HNSW search for the fusion ranking path, under a recall gate | Exact contract: results equal an exact scan, including when every match ranks outside the global top-k. Approximate contract: recall against the exact contract meets the gate on EAM's scope-filter distributions at every selectivity measured, and latency scales with search work, not with table size. EAM's `filtered_ann` bit (defined by EAM as index-backed and exact) can be turned on |
| E5 — schema evolution | `ALTER TABLE t ADD COLUMN c type` (nullable first: catalog-only, no row rewrite), then `ADD COLUMN … DEFAULT`, `DROP COLUMN` (logical), `RENAME COLUMN`; `DROP TABLE` / `DROP INDEX` / `CREATE INDEX IF NOT EXISTS` in SQL, each runnable inside a transaction like other DDL | Adding a column to a 100,000-row table takes time independent of row count; old rows read NULL and new writes are full rows. A crash at every WAL point of the `ALTER` leaves either the old or the new schema after reopen. Every AM keeps working before and after. GC still reclaims the dead tuples that a rolled-back or crashed `ADD COLUMN` transaction left behind. EAM no longer needs an export/rebuild to add a column |
| E6 — integrity and write paths | Constraints: `PRIMARY KEY` with its implicit unique index, `UNIQUE`, `NOT NULL`, `DEFAULT`, foreign keys with `NO ACTION`/`RESTRICT`/`CASCADE`/`SET NULL` (including `BIGINT` columns that reference a `SERIAL` key, as four of EAM's six foreign keys do), `CHECK` over the E3 predicate language. `INSERT … ON CONFLICT (cols) DO UPDATE / DO NOTHING`. `RETURNING` on `INSERT`/`UPDATE`/`DELETE`. EAM's complete-AMS DDL (`ams_complete`) runs unmodified | Every constraint rejects a violating write with the SQLSTATE EAM's adapter maps (23502, 23503, 23505, 23514); incompatible foreign-key column types are rejected at DDL with 42804. A uniqueness conflict with an uncommitted writer fails at once with a retryable 23505 instead of waiting (waiting is Phase 6). Upsert is idempotent under EAM's single-writer contract and hands the generated identity back through `RETURNING`. Every bit of `Capabilities::ams_complete` is true except those EAM keeps off by its own choice (`jsonb_query`, `triggers`, `in_engine_fusion`, `online_gc`) |

Order: E1 → E2 → E3 → E4 → E6. E5 depends only on E1 and may run in parallel; E6 also needs E3's multi-column B+Tree and predicate language. Phase 4b starts after E1–E3; E4 may land together with it.

Design: `docs/phase-e-tech-selection.md` (v1.41) — the E1–E6 decisions, the index-entry lifecycle for B+Tree and for the inverted index, the suggested stage split (0–14; the two lifecycles are Stages 7a and 7b and depend on nothing, so they can land early) and the discriminating tests each stage is held to. v1.3 and v1.4 close the gaps found by static review: the build snapshot of `CREATE INDEX` is re-taken after the table lock and carries the transaction's own XID; the DDL in-progress manifest records (object OID, root page), and the pages a crash can still leak are listed window by window with an upper bound (2 pages for `CREATE TABLE`, 3 or 1 for HNSW, 1 or one 256-page chunk for a B+Tree build); the base registries hold committed objects only and change only at commit, while a transaction's own creates, drops and `ALTER`s live in a per-transaction overlay, so a `DROP` followed by a same-name `CREATE` keeps the two objects apart by OID; column `DEFAULT`s get a typed catalog layout that can hold text and JSONB; the exact filtered-vector contract has no candidate cap and is never switched to the approximate one; the catalog version covers E3 too and is checked before any catalog read; the open order is fixed (`TxnManager` before `Catalog::open`). v1.6 adds what a review of the coding plan found: row-value comparisons (EAM's pagination cursor) are pushed down as index bounds instead of being expanded into `OR`, so keyset pagination stays an index scan; the uniqueness check follows a HOT chain instead of looking only at its root (v1.7 tightens which version it classifies); the two-phase drop list's liveness predicate has to cover indexes before `DROP INDEX` exists; bootstrap rows stay visible under snapshot reads of the catalog; and `CREATE GRAPH` stays rejected inside transactions. v1.7 is the round that reviewed v1.6 and the coding plan: XID 1 is reserved for the bootstrap (a new database's clock starts at 2, and every open marks XID 1 committed), because the first real transaction used to be handed the same XID, so an aborted DDL could be judged committed and catalog compaction could treat bootstrap rows as dead; the uniqueness check classifies the newest version on a HOT chain whose inserter has not aborted, which is not necessarily the tip, since the tip may be an aborted update; a closed upper bound (EAM's `at <= $3`) is covered by scanning on past the bound for keys that have it as a prefix, because `lookup_all` compares whole keys; `upsert_in` returns the `RETURNING *` row; and the catalog version moves to 6 in the step that introduces `pg_constraint`.

Coding plan: `docs/phase-e-coding-plan.md` (v1.39) — the same Stage 0–14 in delivery order (main line 0 → 1 → 2 → 7a → 7b → 6 → 8 → 9 → 10 → 12 → 13 → 14; Stages 3, 4, 5 and 11 slot in around it), each stage with the files it touches, the commands and discriminating tests that close it, and which decisions block it. Two placements differ from the design's §13: the first half of the open order lands in Stage 1, because the self-heal gate already has to judge by visibility; Stages 2, 8 and 12 are split into separately mergeable steps. The plan also settles what the design left to it: GC never touches catalog relations today, eager B+Tree deletion has exactly three call sites (the third is Stage 4's backfill loop), `BYTEA` can be a catalog column type once one existing assertion is updated, and initial gates are given for backfill time and size and for `count(*)`. v1.1 is its review round: the cursor pushdown, the HOT-chain uniqueness check and the drop-list liveness predicate are explicit tasks with discriminating tests, Stage 3's test migration covers about 150 sites across six crates, and each stage's exit includes one adversarial review. v1.2 is its next review round, made together with v1.7 of the design: hard constraint 20 and a Stage 1 task reserve XID 1 for the bootstrap, with tests that the first real transaction can commit or abort without touching bootstrap rows (the explicit-transaction form waits for Stage 2, where DDL inside a transaction is allowed); Stage 8b covers closed upper bounds; Stages 12b and 13 take the newest non-aborted version of a HOT chain; `upsert_in` is typed to return the affected row; and the catalog version bump sits in Stage 12c, where `pg_constraint` is introduced.

### Decisions needed

| Decision | Options | Who is bound |
|---|---|---|
| Stale-lock mechanism (before E1) | **Decided:** raise MSRV to 1.89 and use std `File::lock` (released by the OS when the process dies); no `libc` pid-liveness check | EAM follows AMS's MSRV, so both repositories move together |
| `coding_agent` repository access for the E2 job (before E2) | **Decided:** private repository, use a read-only token in `CODING_AGENT_READ_TOKEN`; enable the job with `EAM_CONTRACT_ENABLED=true` in a dedicated PR. Until both are configured, the job skips with a reason |
| Initial acceptance thresholds (before the acceptance runs) | Filtered-ANN recall gate 0.95 and its ef cap, the 256-page chunk in which a B+Tree bulk build records its pages in the DDL in-progress manifest, the p50 and DDL-transaction tolerances of 1.2×; p99 is retained only as a reference — all initial values to be fixed by measurement on EAM's distributions | The gates of E1, E3 and E4; a wrong value either lets a regression through or blocks merges |
| BM25 scores under concurrency (before E3's inverted-index lifecycle, Stage 7b) | The hit set always equals an exact scan; the scores and therefore the top-k boundary and order are taken from the index's current statistics and may differ for a snapshot older than the index content (registered deviation, measured on EAM's distributions), or statistics are computed per snapshot so scores match bit for bit (a larger change: per-document XIDs or per-query visibility) | EAM's full-text readings: today it already accepts BM25-vs-`ts_rank` differences, but it has not said whether top-k order under concurrent writers is contractual |
| Full-text alignment (before EAM's equivalence readings) | AMS accepts pre-tokenized input so both engines index the same tokens, or AMS aligns its analyzer mode and documents the BM25-vs-`ts_rank` difference | EAM's cross-engine equivalence readings (its Stage 7) |

### Not in Phase E

- Phase 6 owns the rest of the coverage table: queryable JSONB, RLS, quotas, MCP, COPY, native provenance and the standalone-service protocol work. Phase 7a owns backup and repair beyond the catalog. None of it is dropped — the completeness standard requires all of it.

---

## Phase 6: Full protocol layer + multi-agent isolation (⏳ Not started)

**Goal: provide standard service capabilities externally — AMS as a standalone service, not only an embedded library**

**Time estimate (1–2 senior Rust engineers):** optimistic 6 months / P50 9–12 months / long tail 18+ months
**Risk:** 🔴 High (full PG protocol compatibility + RLS correctness)

**Scope (2026-12-15):** the whole phase is on the path to “complete for EAM”. It closes EAM's remaining needs (RLS, quotas, MCP, COPY, queryable JSONB, native provenance) and it is what makes AMS deployable as a standalone service. It may run alongside Phase 4b and Phase 5b-3. ALTER TABLE, HNSW backfill, the multi-page catalog and constraints moved to Phase E.

### Deliverables

| Module | Notes |
|------|------|
| Full PG Wire Protocol | Full Extended Query support, prepared statements, parameter binding, type mapping, error-code compatibility |
| Service authentication and transport (service) | Password and SCRAM authentication (today every connection is answered `AuthenticationOk` at once), TLS (today `SSLRequest` is declined), connection limits and idle/statement timeouts, graceful shutdown that releases the data-directory lock, run-time configuration |
| General SQL and schema completion | JSONB query/path operators (EAM treats JSONB as opaque until they exist), COPY/bulk import (ALTER TABLE, HNSW backfill and constraints moved to Phase E) |
| MCP Server | Native MCP tool interface exposing memory read/write/retrieval/management, in both deployment modes |
| RLS (Row Level Security) | Agent-level row-level security policies, data isolation across agents; the native provenance column can serve as the default policy key |
| Native provenance in SQL | The tuple header's `t_agent_id` / `t_trace_id` (Phase 1's row-level provenance) exposed as queryable, filterable and indexable columns, so EAM's application-level `scope` and origin columns can be replaced (its design §7.2 item 4) |
| Multi-tenant quotas | Per-agent storage/query quota limits |
| IS/IX intention locks | Coordination between table-level operations (VACUUM FULL; ALTER TABLE) and row-level operations. Phase E5's `ALTER TABLE ADD COLUMN` runs under the existing AccessExclusive table lock; IS/IX is the later refinement |
| Full multixact | Phase 1 deferred item: durable segment storage for shared row locks, off-page member sets, exact recovery after crashes (currently a single-bit + in-memory holder registry simplified version, discarded on crash with the "dead XID stamp counts as aborted" fallback). lock_timeout / NOWAIT / SKIP LOCKED land in the same window |
| Subtransactions and statement-level rollback | Phase 1 trimmed item: SAVEPOINT / failed-txn state / statement failure must not destroy the transaction; on landing, re-review EPQ (EvalPlanQual) and the cmin/cmax combo CID, plus the three `lock_tuple` entries covering the lossy `t_cid` bookkeeping |
| System-table-ization and catalog expansion | pg_type-family catalog probes (psql `\d` works), QueryStats moved into system tables (replacing the in-memory ring buffer); the multi-page catalog moved to Phase E1 |

### Acceptance

- PG protocol compatibility: full test matrix across mainstream PG drivers (psycopg2, node-postgres, rust-postgres, asyncpg)
- Service: a client without valid credentials is rejected, sessions work over TLS, connection limits are enforced, and SIGTERM releases the data-directory lock
- PG-wire latency baseline published for EAM's point-read, range and search shapes next to the embedded numbers (EAM's request, its design §7.2 item 3)
- EAM's contract suite passes over the wire as well as embedded
- JSONB: containment and path extraction on a JSONB column return the same rows as PostgreSQL
- Native provenance: rows are filtered and indexed by `t_agent_id` without an application-level `scope` column
- MCP integration: Claude Code / Dify can use memory capabilities directly through MCP
- RLS correctness: Agent A cannot read Agent B's data (also correct under hybrid retrieval)
- RLS predicates injected uniformly through the Fusion operator, per-tenant isolation tests pass
- Bulk import: COPY loads a 100,000-row table through the SQL layer and the wire with PostgreSQL's semantics; schema-evolution acceptance lives in Phase E5

### Value of Phase 6 for the Agent team

- Multi-agent collaboration: shared memory with permission boundaries
- Outward adoption: standard interfaces, third-party Agent frameworks integrate directly
- Claude Code / Dify / LangChain and other mainstream frameworks can use it via MCP or the PG protocol

---

## Phase 7: Production hardening (⏳ Not started)

**Goal: reach externally deployable production quality**

**Time estimate:** ongoing / 12+ months
**Risk:** 🟢 Low (optimization phase, no architectural risk)

### Phase 7a: Observability + backup/restore (3–4 months)

| Module | Notes |
|------|------|
| Monitoring | Prometheus metrics export, slow-query log, query heatmaps, oldest-snapshot age (the GC watermark EAM's GC discipline watches) |
| Physical backup | File-level snapshots (CoW minimal version, used only for snapshot backup) |
| Logical backup | Export/import tooling |
| PITR | WAL-based Point-in-Time Recovery |
| WAL Shipping | For hot standby (no automatic primary-replica failover) |
| Autovacuum in production form | Background automatic vacuum scheduling (built on Phase 5b's online vacuum capabilities: watermark monitoring, throttle parameters, trigger policy) + VACUUM FULL/CLUSTER |

**Order for the first real user (2026-12-15):** EAM is an unattended, single-node store and needs three things from 7a, in this order. (1) Catalog-corruption repair tooling: it shares its code with Phase E1's multi-page catalog and should land with it. (2) Physical snapshot backup and a logical dump: while the on-disk format still changes between AMS versions, the logical dump is the only backup that survives an upgrade. (3) PITR, only after a redaction policy is fixed: EAM guarantees that a redacted secret is absent from every table and every export, and a restore must not bring it back, so either backups expire with retention, or redactions are replayed after any restore, or the PITR target never precedes the latest redaction. The rest of 7a (autovacuum in production form, WAL shipping with its WAL page-header prerequisite) keeps its original place: WAL shipping is not an EAM need, but it stays for service deployments that want a warm standby.

**Outstanding technical debt (from Phase 1 Stage B):**
- **WAL LSN hole compatibility**: Phase 1's `LsnClock::reserve` placeholder mechanism (used to eliminate the checkpoint FPI race) allows legitimate zero-byte holes in the WAL stream (process crashes after `reserve` without executing `append_at`). The current recovery scanner treats zero bytes as end-of-WAL, which is correct locally. But in a WAL Shipping setup, a receiver hitting zero bytes cannot distinguish "sender has not finished sending" from "a legitimate hole meaning end of WAL". **Direction**: introduce a PostgreSQL-like WAL page header (with `xlp_pageaddr` continuity checking + page magic) so the receiver can tell whether a page was fully received. This MUST land before WAL Shipping is implemented.
- **WAL/Recovery hardening bundle (a Phase 1 leftover cluster; fixes are all recorded in stage_spec)**: ① ~~Torn-page exposure on reclaimed pages~~ **pulled forward and fixed in Phase 2 M4** (decision 2026-08-31: after the new AM lands, page recycling happens more often and exposure probability rises; see docs/phase2-m4-coding-plan.md); ② split-CLR redo isomorphic asymmetry window (the `force_reload_from_disk` repair mode is known); ③ WAL torn-tail header self-CRC (the PG xl_crc model, eliminating the silent truncation window from payload_len bit-rot amplification); ④ `reserve_and_append` >32B hole miss-detection (validate payload length before advancing + poison the writer on IO failure); ⑤ `open_at` missing-initial-segment warn + empty-baseline fallback is unimplemented; ⑥ analysis/replay catch-all still does warn+break on `MetadataCorrupted`/`WalReadFailed`, a silent truncation surface.
- **Catalog-corruption repair tooling**: with a corrupted system page header and existing user DDL, open is currently rejected with no repair path (self-healing rewrite would orphan user tables); delivered as part of 7a's backup/restore tool family.
- **Recovery performance**: merge the three full scans (find_latest can short-circuit) + the two full-page scans in undo (`scan_split_incomplete_pages`/`find_parent_page`) for large-database recovery I/O optimization.
- **Long-run stability bundle**: concurrent crash 1000 rounds and the 100-conn × 60min challenge configuration enter 7a acceptance (a Phase 1 unexecuted item; commands in docs/phase1-m2-benchmarks.md §reproduction); the WAL-segment recycling boundary of loser index compensation resolves naturally once WAL archiving lands.

### Phase 7b: Performance and compression (3–4 months)

| Module | Notes |
|------|------|
| Columnar projection (production) | Columnar materialized views for general AP workloads, maintained asynchronously by Tier 2, vectorized scans; **columnar encoding details (not previously listed, registered 2026-09-02)**: dictionary encoding / RLE / bit-packing selected automatically per column type + block-level compression (LZ4/zstd chosen at 7b kickoff, aligned with PG 14+ TOAST/backup-chain algorithms) |
| Vector compression | Scalar Quantization (SQ) / Product Quantization (PQ), automatic strategy selection |
| Full SIMD optimization | All distance functions, B+Tree comparisons, CRC checks |
| io_uring | Linux async I/O |
| Huge pages | Fewer TLB misses |
| Phase 1 performance-debt payoff | Batch commit to amortize fsync (the M1/M2 unmet-item root fix), commit/checkpoint barrier narrowed to the critical section, ClogBuffer sharding, moving fsync waits out of allocation_lock, early release of B+Tree pessimistic-write "safe nodes", hint-bit write-back wiring (replacing per-access CLOG lookups), CLOCK-Pro / freelist bitmap / WAL segment reuse and compression / multi-file data storage, TOAST compression (LZ4/PGLZ, contingent on Phase 4a's TOAST implementation) |
| B+Tree structural maintenance | tid separators (root fix for ~200k duplicate-key degradation across internal pages) + root fix for stale internal separator-key gaps wedging (separator-key maintenance / internal-level left-jump protocol, eliminating the durable loud Unsupported surface); before landing, the accepted position is probability argument + the REINDEX escape hatch |

### Phase 7c: Full CBO (4–6 months)

| Module | Notes |
|------|------|
| Cross-modal statistics collection | Per-AM statistics shapes: B+Tree histograms, HNSW distance distributions, Inverted term frequencies, TimeSeries bucket distributions |
| Cost-model calibration | Cost-parameter calibration tooling driven by real workloads |
| EXPLAIN cross-modal decomposition | Per-access-path cost breakdown, making plan choices explainable |

### Phase 7d: High availability + advanced features (ongoing)

| Module | Notes |
|------|------|
| Jepsen testing | Standardized testing of transaction isolation + crash recovery |
| SSI (Serializable) | Full SSI conflict detection (predicate locks + dangerous structures) |
| Primary-replica failover | WAL Shipping + Raft/Paxos leader election |
| Documentation and SDKs | Python/TypeScript/Go SDKs + full API docs + example projects |

### Phase 7 acceptance (overall)

- Jepsen tests pass (transaction isolation + crash recovery)
- 7×24 stable operation (72 hours of high-concurrency stress with no OOM/deadlock/data loss)
- Comprehensive benchmark comparison: end-to-end performance in the Agent-memory scenario ≥ 80% of the PG+pgvector+ES solution

---

## Milestones and Agent-team integration points

| Completed phase | Capabilities the Agent team can start using | External components replaced |
|----------|------------------------|--------------|
| Phase 1 M3 | Structured metadata read/write (psql / Python clients) | SQLite / PG (basic CRUD) |
| Phase 2a | Semantic memory retrieval (in-memory, lost on restart) | Prototyping/validation only |
| Phase 2c | Semantic memory retrieval (persistent + concurrency-safe) | pgvector / Qdrant |
| Phase 3 | Keyword memory retrieval (BM25 full-text) | Elasticsearch / Meilisearch |
| Phase 5b-1 | Graph relations + unified multi-AM reclamation | Custom GC and index-cleanup plumbing |
| Phase E | AMS as the storage foundation of a real memory system — EAM's L1 runs its full schema and contract on its complete-AMS capability set | — |
| Phase 4b | **One SQL statement for hybrid recall** (the core demo) | Application-layer multi-service assembly |
| Phase 5b-2 / Phase 5a | Deferred — forgetting/layering SDK, TimeSeries AM, columnar prototype | — |
| Phase 6 | Standard-protocol external service + multi-agent isolation | — |
| Phase 7 | Production-grade deployment | The whole multi-engine architecture |

---

## Benchmark strategy per phase

| Phase | Comparison target | Test scenario | Pass line |
|------|---------|---------|--------|
| Phase 1 | SQLite / PG | Pure TP (mixed CRUD workload) | ≥ 50% of SQLite performance |
| Phase 2 | pgvector / Qdrant | Pure vector retrieval (ANN benchmark) | recall@10 ≥ 95%, latency gap < 2x |
| Phase 3 | Tantivy / ES | Pure full-text retrieval (standard IR datasets) | NDCG@10 aligned, latency gap < 3x |
| Phase 4b | PG+pgvector+ES assembly | End-to-end hybrid retrieval | Total latency < 50% of the assembled solution |
| Phase E | PostgreSQL 17 + pgvector (EAM's reference backend) | EAM L1 contract and facade suites; 100,000-row exchanges with scope and time filters | Same results as PG apart from registered deviations; the exact filtered-search cost follows the rows passing the filter, and time-filter scans are bounded by index work |
| Phase 5b-1 | Neo4j | Graph traversal | Latency gap < 3x (the time-series comparison is deferred with Phase 5a) |

---

## Explicit strategic boundaries

| Capability | Decision | Phase | Notes |
|---|---|---|---|
| HTAP (unified row+column engine) | **Do (prototype + production)** | Phase 5 (columnar projection prototype) + Phase 7b (production) | Supports the "unified engine" differentiator |
| CoW snapshots (basics) | **Do (minimal)** | Phase 7a (inside backup/restore) | Used only for snapshot backup, not a general feature |
| CoW second-level branching (Agent sandbox) | **Defer** | Not in the 7-phase roadmap | Not required by current Agent scenarios |
| Serverless / compute-storage separation | **Do not** | — | Strategic choice: focus on kernel quality, do not compete with Neon |
| Cross-region distributed transactions | **Do not** | — | Single-node route |
| Multi-tenant RLS | **Do** | Phase 6 | Hard requirement for multi-agent isolation |
| Multi-tenant quotas | **Do** | Phase 6 | Same as above |
| Application-level fallbacks for EAM needs | **Do not** | — | Completeness standard (2026-12-15): every EAM need closes in a named milestone of the coverage table |
| TimeSeries AM, declarative partition TTL, columnar prototype | **Defer** | Phase 5a | EAM needs time columns on ordinary rows (Phase E3), not a time-series access method; restart conditions in the Phase 5a section |
| Kernel forgetting/layering SDK | **Defer** | Phase 5b-2 | Policy belongs to the application; the kernel's reclamation primitives are delivered by 5b-1 |
