# Phase E benchmarks

## Stage 4 — HNSW backfill on populated tables

Date: 2026-12-23 (local release build, single run)

Command:

```bash
cargo test -p pg-engine --release --test phase_e_hnsw_backfill \
  backfill_scale_time_heap_size_wal_and_recall -- --ignored --exact --nocapture
```

Fixture: 100,000 rows, of which 10,000 have 256-dimensional vectors and 90,000 have NULL vectors. NULL rows are inserted first so old vector pages contain only backfill candidates; mixing live NULL rows into old vector pages would make those pages ineligible for release regardless of the backfill strategy.

Scope of the size gate. The 1.1x gate is a property of the layout above, not of the backfill in general. A second reading interleaves vector rows with NULL rows 1:9 (20,000 rows / 2,000 vectors at 256 dimensions, debug build, single run): heap pages go 500 → 786 after the backfill → 786 after full vacuum (1.572x). Full vacuum reclaims the 2,000 dead row versions but cannot release pages that still hold live NULL rows, so the rewritten copies remain as net growth. The same fixture with NULL rows inserted first gives 464 → 750 → 465 (1.002x).

| Measurement | Result | Gate |
|---|---:|---:|
| Create-first insertion time | 45.735s | comparison only |
| Populated-table backfill time | 39.359s | <= 2x create-first |
| Backfill / create-first ratio | 0.861x | 0.861x <= 2x |
| WAL written during backfill | 83,942,400 bytes | recorded |
| Allocated pages after build | 9,248 | recorded |
| Allocated pages after full vacuum | 7,878 | recorded |
| Heap pages before backfill / after full vacuum | 2,320 / 2,329 | after GC <= 1.1x before |
| Dead tuples reclaimed by full vacuum | 10,100 | reclamation required |

Recall for the boundary vectors (IDs 0 and 9,999) is identical between populated-table backfill and create-first insertion. After 50 updates, 50 deletes and 100 inserts, recall@10 for eight representative queries is at least 0.95 and identical to create-first. NULL-row TID regressions are covered by the non-ignored `phase_e_hnsw_backfill` tests.

Vectors of 512 or more dimensions are stored externally (TOAST), unlike the 256-dimensional vectors of this fixture. Their backfill is covered by `backfill_rewrites_toasted_vectors_without_copying_their_chunks` (1024 dimensions): the rewritten version reuses the old external pointer, the value reads back intact before and after GC, and GC reclaims no chunk.

The nine-page heap increase after full vacuum is small relative to the 1.1x gate. Allocated pages fall by 1,370 after full vacuum, and the earlier direct reclaim probe released 1,428 old vector pages.
