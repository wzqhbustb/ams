//! Integration tests for superblock versioning. Older layouts are rejected
//! rather than migrated; fresh databases start real transactions at XID 2 so
//! XID 1 remains reserved for bootstrap tuples.

use std::path::Path;

use pg_storage::superblock::{Superblock, SUPERBLOCK_MAGIC, SUPERBLOCK_SIZE, SUPERBLOCK_VERSION};
use pg_storage::types::{Oid, TxnId, PAGE_SIZE};

fn encode_legacy_v1_copy(buf: &mut [u8], checkpoint_lsn: u64, created_at: u64) {
    assert_eq!(buf.len(), SUPERBLOCK_SIZE);
    buf[0..4].copy_from_slice(&SUPERBLOCK_MAGIC.to_le_bytes());
    buf[4..8].copy_from_slice(&1u32.to_le_bytes());
    buf[8..12].copy_from_slice(&(PAGE_SIZE as u32).to_le_bytes());
    buf[16..24].copy_from_slice(&checkpoint_lsn.to_le_bytes());
    buf[24..32].copy_from_slice(&7u64.to_le_bytes());
    buf[32..40].copy_from_slice(&3u64.to_le_bytes());
    buf[40..48].copy_from_slice(&created_at.to_le_bytes());

    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&buf[0..48]);
    hasher.update(&buf[52..SUPERBLOCK_SIZE]);
    let crc = hasher.finalize();
    buf[48..52].copy_from_slice(&crc.to_le_bytes());
}

fn encode_legacy_v2_copy(buf: &mut [u8], checkpoint_lsn: u64, created_at: u64) {
    assert_eq!(buf.len(), SUPERBLOCK_SIZE);
    buf[0..4].copy_from_slice(&SUPERBLOCK_MAGIC.to_le_bytes());
    buf[4..8].copy_from_slice(&2u32.to_le_bytes());
    buf[8..12].copy_from_slice(&(PAGE_SIZE as u32).to_le_bytes());
    buf[16..24].copy_from_slice(&checkpoint_lsn.to_le_bytes());
    buf[24..32].copy_from_slice(&7u64.to_le_bytes());
    buf[32..40].copy_from_slice(&1u64.to_le_bytes());
    buf[40..48].copy_from_slice(&Oid::FIRST_USER.0.to_le_bytes());
    buf[48..56].copy_from_slice(&created_at.to_le_bytes());

    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&buf[0..56]);
    hasher.update(&buf[60..SUPERBLOCK_SIZE]);
    let crc = hasher.finalize();
    buf[56..60].copy_from_slice(&crc.to_le_bytes());
}

fn encode_legacy_v3_copy(buf: &mut [u8], checkpoint_lsn: u64, created_at: u64) {
    encode_legacy_v2_copy(buf, checkpoint_lsn, created_at);
    buf[4..8].copy_from_slice(&3u32.to_le_bytes());
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&buf[0..56]);
    hasher.update(&buf[60..SUPERBLOCK_SIZE]);
    let crc = hasher.finalize();
    buf[56..60].copy_from_slice(&crc.to_le_bytes());
}

fn write_legacy_file(path: &Path) {
    let created_at = 1_700_000_000_000_000_000u64;
    let mut copy_a = [0u8; SUPERBLOCK_SIZE];
    encode_legacy_v1_copy(&mut copy_a, 1024, created_at);
    let mut copy_b = [0u8; SUPERBLOCK_SIZE];
    encode_legacy_v1_copy(&mut copy_b, 2048, created_at);
    let mut bytes = Vec::with_capacity(SUPERBLOCK_SIZE * 2);
    bytes.extend_from_slice(&copy_a);
    bytes.extend_from_slice(&copy_b);
    std::fs::write(path, bytes).unwrap();
}

fn assert_current_copy(copy: &[u8], expected_next_oid: u64, expected_created_at: u64) {
    assert_eq!(
        u32::from_le_bytes(copy[4..8].try_into().unwrap()),
        SUPERBLOCK_VERSION
    );
    assert_eq!(
        u64::from_le_bytes(copy[40..48].try_into().unwrap()),
        expected_next_oid
    );
    assert_eq!(
        u64::from_le_bytes(copy[48..56].try_into().unwrap()),
        expected_created_at
    );
    let stored_crc = u32::from_le_bytes(copy[56..60].try_into().unwrap());
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&copy[0..56]);
    hasher.update(&copy[60..SUPERBLOCK_SIZE]);
    assert_eq!(hasher.finalize(), stored_crc);
}

#[test]
fn v1_superblock_is_rejected_with_valid_checksums() {
    let tmp = tempfile::TempDir::new().unwrap();
    let path = Superblock::path(tmp.path());
    write_legacy_file(&path);

    let error = Superblock::read(&path).unwrap_err();
    assert!(
        error.to_string().contains("unsupported version 1"),
        "{error}"
    );
    assert!(error.to_string().contains("export"), "{error}");
}

#[test]
fn v2_superblock_is_rejected_with_valid_checksums() {
    let tmp = tempfile::TempDir::new().unwrap();
    let path = Superblock::path(tmp.path());
    let created_at = 1_700_000_000_000_000_000u64;
    let mut copy = [0u8; SUPERBLOCK_SIZE];
    encode_legacy_v2_copy(&mut copy, 2048, created_at);
    let mut bytes = Vec::with_capacity(SUPERBLOCK_SIZE * 2);
    bytes.extend_from_slice(&copy);
    bytes.extend_from_slice(&copy);
    std::fs::write(&path, bytes).unwrap();

    let error = Superblock::read(&path).unwrap_err();
    assert!(
        error.to_string().contains("unsupported version 2"),
        "{error}"
    );
    assert!(error.to_string().contains("export"), "{error}");
}

#[test]
fn v3_superblock_is_rejected_with_valid_checksums() {
    let tmp = tempfile::TempDir::new().unwrap();
    let path = Superblock::path(tmp.path());
    let created_at = 1_700_000_000_000_000_000u64;
    let mut copy = [0u8; SUPERBLOCK_SIZE];
    encode_legacy_v3_copy(&mut copy, 2048, created_at);
    let mut bytes = Vec::with_capacity(SUPERBLOCK_SIZE * 2);
    bytes.extend_from_slice(&copy);
    bytes.extend_from_slice(&copy);
    std::fs::write(&path, bytes).unwrap();

    let error = Superblock::read(&path).unwrap_err();
    assert!(
        error.to_string().contains("unsupported version 3"),
        "{error}"
    );
    assert!(error.to_string().contains("export"), "{error}");
}

#[test]
fn fresh_database_creates_current_superblock() {
    let tmp = tempfile::TempDir::new().unwrap();
    let path = Superblock::path(tmp.path());

    let sb = Superblock::create(&path, PAGE_SIZE as u32).unwrap();
    assert_eq!(sb.version, SUPERBLOCK_VERSION);
    assert_eq!(sb.next_oid, Oid::FIRST_USER);
    assert_eq!(
        sb.next_txn_id,
        TxnId(2),
        "real transactions start after bootstrap XID 1"
    );

    let raw = std::fs::read(&path).unwrap();
    assert_current_copy(&raw[0..SUPERBLOCK_SIZE], Oid::FIRST_USER.0, sb.created_at);
    assert_current_copy(&raw[SUPERBLOCK_SIZE..], Oid::FIRST_USER.0, sb.created_at);

    let read = Superblock::read(&path).unwrap();
    assert_eq!(read, sb);
}
