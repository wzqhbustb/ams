# EAM schema fixtures

These files are read-only test fixtures copied from EAM's snapshot directory.
Do not regenerate them from an adapter, and do not execute repository scripts
against them.

- Source commit: `3a5217a`
- Source files:
  - `eam/crates/eam-l1/tests/snapshots/ams_complete.sql`
  - `eam/crates/eam-l1/tests/snapshots/ams_current.sql`
- Copy date: 2026-12-16
- Pinned shapes:
  - `ams_complete.sql`: 22 tables, 25 explicit `CREATE INDEX` statements,
    47 statements in total
  - `ams_current.sql`: 22 tables, 56 explicit `CREATE INDEX` statements,
    78 statements in total

The committed snapshot is used deliberately instead of EAM's later uncommitted
working-tree edits. `phase_e_fixtures.rs` checks the table/index/statement
counts so an upstream change cannot silently redefine the acceptance input.
