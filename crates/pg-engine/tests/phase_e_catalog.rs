//! Stage 1: multi-page catalog reads, writes, self-heal and bootstrap XID.

mod common;

use common::{assert_schema, exec_script_auto, open};
use pg_am_heap::tuple::{decode_tuple, encode_tuple, Datum, TupleHeader, HEAP_XMIN_COMMITTED};
use pg_am_heap::SlottedPage;
use pg_catalog::system_tables::{PG_ATTRIBUTE, PG_CLASS};
use pg_storage::types::{Oid, PageId, Tid, TxnId};

fn user_attribute_tuple(page_id: PageId, committed: bool) -> Vec<u8> {
    let tid = Tid {
        page_id,
        slot_id: 0,
    };
    let mut header = TupleHeader::new(TxnId(2), TxnId::INVALID, 0, [0; 16], tid, 0);
    if committed {
        header.t_infomask = HEAP_XMIN_COMMITTED;
    }
    let values = vec![
        Some(Datum::Int8(Oid::FIRST_USER.0 as i64)),
        Some(Datum::Text("payload".to_string())),
        Some(Datum::Int8(23)),
        Some(Datum::Int4(8)),
        Some(Datum::Int4(1)),
        Some(Datum::Int4(0)),
        Some(Datum::Int4(1)),
        None,
    ];
    encode_tuple(header, &PG_ATTRIBUTE.column_types(), &values).unwrap()
}

fn insert_attribute_tuple(engine: &pg_engine::Engine, page_id: PageId, committed: bool) {
    let mut guard = engine.storage().buffer_pool().pin_mut(page_id).unwrap();
    let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
    let bytes = user_attribute_tuple(page_id, committed);
    SlottedPage::add_tuple(page, &bytes).unwrap();
}

fn corrupt_t_hoff(
    engine: &pg_engine::Engine,
    def: &pg_catalog::system_tables::SystemTableDef,
    slot: u16,
) {
    let mut guard = engine
        .storage()
        .buffer_pool()
        .pin_mut(def.first_page)
        .unwrap();
    let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
    let off = SlottedPage::line_pointer(page, slot).unwrap().off() as usize;
    page[off + 56..off + 58].copy_from_slice(&0u16.to_le_bytes());
}

fn user_attribute_slot(engine: &pg_engine::Engine, table_oid: Oid, attnum: i32) -> u16 {
    let guard = engine
        .storage()
        .buffer_pool()
        .pin(PG_ATTRIBUTE.first_page)
        .unwrap();
    let page: &[u8; pg_storage::types::PAGE_SIZE] = guard.page().try_into().unwrap();
    for slot in 0..SlottedPage::slot_count(page) {
        let Some(bytes) = SlottedPage::tuple(page, slot as u16).unwrap() else {
            continue;
        };
        let (_, values) = decode_tuple(bytes, &PG_ATTRIBUTE.column_types()).unwrap();
        if values[0] == Some(Datum::Int8(table_oid.0 as i64))
            && values[4] == Some(Datum::Int4(attnum))
        {
            return slot as u16;
        }
    }
    panic!("attribute {attnum} of {table_oid:?} not found")
}

fn rewrite_pg_class_natts(engine: &pg_engine::Engine, table_oid: Oid, natts: i32) {
    let mut guard = engine
        .storage()
        .buffer_pool()
        .pin_mut(PG_CLASS.first_page)
        .unwrap();
    let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
    for slot in 0..SlottedPage::slot_count(page) {
        let Some(bytes) = SlottedPage::tuple(page, slot as u16).unwrap() else {
            continue;
        };
        let (header, mut values) = decode_tuple(bytes, &PG_CLASS.column_types()).unwrap();
        if values[0] != Some(Datum::Int8(table_oid.0 as i64)) {
            continue;
        }
        values[3] = Some(Datum::Int4(natts));
        let corrupted = encode_tuple(header, &PG_CLASS.column_types(), &values).unwrap();
        assert_eq!(corrupted.len(), bytes.len());
        let off = SlottedPage::line_pointer(page, slot as u16).unwrap().off() as usize;
        page[off..off + corrupted.len()].copy_from_slice(&corrupted);
        return;
    }
    panic!("pg_class row for {table_oid:?} not found")
}

fn catalog_estimated_live_bytes(catalog: &pg_catalog::catalog::Catalog) -> usize {
    use pg_catalog::catalog::RelationRow;
    use std::mem::{size_of, size_of_val};

    let mut bytes = size_of::<pg_catalog::catalog::Catalog>();
    for relation in catalog.relations() {
        bytes += size_of::<RelationRow>() + relation.name.capacity() + relation.kind.capacity();
        let attributes = catalog.attributes_of(relation.oid);
        bytes += size_of_val(attributes);
        bytes += attributes
            .iter()
            .map(|attribute| attribute.name.capacity())
            .sum::<usize>();
    }
    bytes += size_of_val(catalog.types());
    bytes += catalog
        .types()
        .iter()
        .map(|row| row.name.capacity())
        .sum::<usize>();
    bytes += size_of_val(catalog.access_methods());
    bytes += catalog
        .access_methods()
        .iter()
        .map(|row| row.name.capacity())
        .sum::<usize>();
    bytes += size_of_val(catalog.relpages());
    bytes
}

static COMMIT_FAIL_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct CommitFailGuard;

impl CommitFailGuard {
    fn arm() -> Self {
        pg_txn::manager::test_hooks::set_commit_txn_force_fail(true);
        Self
    }
}

impl Drop for CommitFailGuard {
    fn drop(&mut self) {
        pg_txn::manager::test_hooks::set_commit_txn_force_fail(false);
    }
}

#[test]
fn current_schema_runs_and_survives_reopen_in_auto_commit_mode() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    exec_script_auto(&engine, include_str!("fixtures/eam/ams_current.sql"));
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    assert_schema(&engine, include_str!("fixtures/eam/ams_current.sql"), 56);
}

#[test]
fn committed_user_row_is_found_on_a_later_catalog_page() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let second = {
        let mut guard = engine.storage().buffer_pool().new_page().unwrap();
        let page_id = guard.page_id();
        let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
        SlottedPage::init_with_special(page, pg_am_heap::slotted_page::HEAP_SPECIAL_SIZE);
        page_id
    };
    engine
        .storage()
        .clog()
        .set_state(TxnId(2), pg_storage::clog::TxnState::Committed);
    insert_attribute_tuple(&engine, second, true);
    {
        let mut guard = engine
            .storage()
            .buffer_pool()
            .pin_mut(PG_ATTRIBUTE.first_page)
            .unwrap();
        let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
        SlottedPage::set_next_page(page, Some(second)).unwrap();
    }

    let (snapshot, _guard) = engine.txn_manager().snapshot(TxnId::INVALID);
    assert!(pg_catalog::catalog::committed_user_ddl_present(
        engine.storage(),
        &snapshot,
        engine.storage().clog().as_ref(),
    )
    .unwrap());
}

#[test]
fn aborted_user_row_does_not_trigger_committed_user_ddl_gate() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .storage()
        .clog()
        .set_state(TxnId(2), pg_storage::clog::TxnState::Aborted);
    insert_attribute_tuple(&engine, PG_ATTRIBUTE.first_page, false);

    let (snapshot, _guard) = engine.txn_manager().snapshot(TxnId::INVALID);
    assert!(!pg_catalog::catalog::committed_user_ddl_present(
        engine.storage(),
        &snapshot,
        engine.storage().clog().as_ref(),
    )
    .unwrap());
}

#[test]
fn first_user_transaction_commit_and_abort_preserve_bootstrap_rows() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .create_table(
            None,
            "first",
            &[pg_engine::ColumnDef {
                name: "id".to_string(),
                col_type: pg_engine::ColumnType::Int8,
                ..Default::default()
            }],
        )
        .unwrap();
    engine.shutdown();
    drop(engine);

    // The first user DDL transaction commits after engine initialization.
    // Reopen must find it while bootstrap XID 1 stays reserved.
    let engine = open(tmp.path());
    assert!(engine.describe_table("first").is_some());

    // A later aborted transaction must not turn bootstrap tuples into garbage.
    let txn = engine.begin_txn().unwrap();
    txn.abort().unwrap();
    engine
        .compact_catalog_relation_for_test(&PG_ATTRIBUTE)
        .unwrap();
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    assert!(engine.describe_table("first").is_some());
    let (snapshot, _guard) = engine.txn_manager().snapshot(TxnId::INVALID);
    let catalog = pg_catalog::catalog::Catalog::open(
        engine.storage(),
        &snapshot,
        engine.storage().clog().as_ref(),
    )
    .unwrap();
    assert!(!catalog.relations().is_empty());
    assert!(!catalog.types().is_empty());
}

#[test]
fn first_user_aborted_transaction_compaction_preserves_bootstrap_rows() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());

    // Abort the first user transaction after engine initialization and run
    // catalog compaction: bootstrap rows must survive. This is a regression
    // test, not the XID 1 discriminator — the only real work that can hold XID 1
    // is engine initialization's internal DDL; see
    // `internal_catalog_write_failure_retries_on_next_open` (phase4a_sequence.rs).
    let txn = engine.begin_txn().unwrap();
    txn.abort().unwrap();
    engine
        .compact_catalog_relation_for_test(&PG_ATTRIBUTE)
        .unwrap();

    let (snapshot, _guard) = engine.txn_manager().snapshot(TxnId::INVALID);
    let catalog = pg_catalog::catalog::Catalog::open(
        engine.storage(),
        &snapshot,
        engine.storage().clog().as_ref(),
    )
    .unwrap();
    assert!(
        !catalog.was_bootstrapped(),
        "compaction destroyed bootstrap rows and forced a rebootstrap"
    );
    assert!(!catalog.relations().is_empty());
    assert!(!catalog.types().is_empty());
    assert!(!catalog.access_methods().is_empty());
}

#[test]
fn aborted_first_create_table_stays_invisible_and_does_not_reuse_oid() {
    let _serialization = COMMIT_FAIL_LOCK
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let columns = [pg_engine::ColumnDef {
        name: "id".to_string(),
        col_type: pg_engine::ColumnType::Int8,
        ..Default::default()
    }];

    // Fail the commit after every catalog row has been written. XID 1 must
    // remain exclusive to bootstrap rather than being recycled for this CREATE.
    let failure = CommitFailGuard::arm();
    engine.create_table(None, "aborted", &columns).unwrap_err();
    drop(failure);
    assert!(engine.describe_table("aborted").is_none());
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    assert!(
        engine.describe_table("aborted").is_none(),
        "reopen resurrected the aborted CREATE TABLE"
    );
    let next_oid = engine.create_table(None, "after_abort", &columns).unwrap();
    assert!(
        next_oid.0 > Oid::FIRST_USER.0,
        "OID from the aborted CREATE was reused: {next_oid:?}"
    );
}

#[test]
fn catalog_chain_error_refuses_rebootstrap_and_preserves_sequence() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine.create_sequence(None, "s").unwrap();
    engine.shutdown();
    drop(engine);

    let engine = open(tmp.path());
    {
        let mut guard = engine
            .storage()
            .buffer_pool()
            .pin_mut(PG_CLASS.first_page)
            .unwrap();
        let page: &mut [u8; pg_storage::types::PAGE_SIZE] = guard.page_mut().try_into().unwrap();
        SlottedPage::set_next_page(page, Some(PG_CLASS.first_page)).unwrap();
    }
    engine.storage().trigger_checkpoint().unwrap();
    engine.shutdown();
    drop(engine);

    // A sequence has no pg_attribute/pg_rust_relpages user row. Treating the
    // pg_class cycle as an empty catalog therefore used to rebootstrap and
    // silently delete the sequence. It must now fail closed instead.
    let error = match pg_engine::Engine::open(tmp.path(), pg_engine::EngineConfig::new(tmp.path()))
    {
        Ok(_) => panic!("a cyclic pg_class chain must refuse to open"),
        Err(error) => error,
    };
    assert!(
        format!("{error:?}").contains("cycle"),
        "unexpected open error: {error:?}"
    );
}

#[test]
fn catalog_compaction_persists_oid_high_water_before_reclaim() {
    let _serialization = COMMIT_FAIL_LOCK
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());

    let failure = CommitFailGuard::arm();
    engine.create_sequence(None, "aborted_seq").unwrap_err();
    drop(failure);
    engine.compact_catalog_relation_for_test(&PG_CLASS).unwrap();
    engine.storage().buffer_pool().flush_all_dirty().unwrap();
    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);

    // The aborted sequence had no pg_rust_relpages row. Unless compaction
    // first persists next_oid, removing its pg_class row erases every trace
    // of the burned OID and the next CREATE receives it again.
    let engine = open(tmp.path());
    let next_oid = engine
        .create_table(
            None,
            "after_crash",
            &[pg_engine::ColumnDef {
                name: "id".to_string(),
                col_type: pg_engine::ColumnType::Int8,
                ..Default::default()
            }],
        )
        .unwrap();
    assert!(
        next_oid.0 > Oid::FIRST_USER.0,
        "OID from the aborted sequence was reused after compaction: {next_oid:?}"
    );
}

#[test]
fn current_schema_survives_crash_without_a_checkpoint() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    exec_script_auto(&engine, include_str!("fixtures/eam/ams_current.sql"));
    engine.storage().wal_writer().flush().unwrap();
    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);

    let engine = open(tmp.path());
    assert_schema(&engine, include_str!("fixtures/eam/ams_current.sql"), 56);
}

#[test]
fn undecodable_user_attribute_is_rejected_instead_of_truncating_the_table() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE t (id INT8, v INT8)")
        .unwrap();
    let table_oid = engine.describe_table("t").unwrap().oid;
    let slot = user_attribute_slot(&engine, table_oid, 2);
    corrupt_t_hoff(&engine, &PG_ATTRIBUTE, slot);
    engine.storage().trigger_checkpoint().unwrap();
    engine.shutdown();
    drop(engine);

    let error = match pg_engine::Engine::open(tmp.path(), pg_engine::EngineConfig::new(tmp.path()))
    {
        Ok(_) => panic!("an undecodable user attribute must not be skipped"),
        Err(error) => error,
    };
    assert!(
        format!("{error:?}").contains("t_hoff"),
        "unexpected open error: {error:?}"
    );
}

fn assert_relnatts_is_rejected(natts: i32) {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    engine
        .exec(None, "CREATE TABLE t (id INT8, v INT8)")
        .unwrap();
    let table_oid = engine.describe_table("t").unwrap().oid;
    rewrite_pg_class_natts(&engine, table_oid, natts);
    engine.storage().trigger_checkpoint().unwrap();
    engine.shutdown();
    drop(engine);

    let error = match pg_engine::Engine::open(tmp.path(), pg_engine::EngineConfig::new(tmp.path()))
    {
        Ok(_) => panic!("invalid relnatts {natts} must not open"),
        Err(error) => error,
    };
    assert!(
        format!("{error:?}").contains("relnatts"),
        "unexpected open error for relnatts={natts}: {error:?}"
    );
}

#[test]
fn negative_relnatts_is_a_controlled_corruption_error() {
    assert_relnatts_is_rejected(-1);
}

#[test]
fn mismatched_relnatts_is_a_controlled_corruption_error() {
    assert_relnatts_is_rejected(1);
}

#[test]
#[ignore = "manual Stage 1 scale benchmark: 10k tables / 100k columns"]
fn catalog_scale_reopen_time_and_memory() {
    const TABLES: usize = 10_000;
    const COLUMNS: usize = 10;

    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let columns = (0..COLUMNS)
        .map(|column| pg_engine::ColumnDef {
            name: format!("c{column}"),
            col_type: pg_engine::ColumnType::Int8,
            ..Default::default()
        })
        .collect::<Vec<_>>();
    let build_started = std::time::Instant::now();
    for table in 0..TABLES {
        engine
            .create_table(None, &format!("t_{table}"), &columns)
            .unwrap();
    }
    let build_elapsed = build_started.elapsed();
    engine.shutdown();
    drop(engine);

    let reopen_started = std::time::Instant::now();
    let engine = open(tmp.path());
    let reopen_elapsed = reopen_started.elapsed();
    assert!(engine.describe_table("t_9999").is_some());

    let (snapshot, _guard) = engine.txn_manager().snapshot(TxnId::INVALID);
    let catalog = pg_catalog::catalog::Catalog::open(
        engine.storage(),
        &snapshot,
        engine.storage().clog().as_ref(),
    )
    .unwrap();
    let relation = catalog
        .relations()
        .iter()
        .find(|relation| relation.name == "t_9999")
        .unwrap();
    assert_eq!(catalog.attributes_of(relation.oid).len(), COLUMNS);
    let estimated_bytes = catalog_estimated_live_bytes(&catalog);
    println!(
        "Stage 1 catalog scale: tables={TABLES}, columns={}, build={build_elapsed:?}, reopen={reopen_elapsed:?}, catalog_live_estimate={} MiB (excludes BTreeMap/allocator overhead)",
        TABLES * COLUMNS,
        estimated_bytes as f64 / (1024.0 * 1024.0),
    );
}
