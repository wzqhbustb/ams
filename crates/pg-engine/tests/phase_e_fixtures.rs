//! Guard the pinned EAM schema fixtures against accidental drift.

use sha2::{Digest, Sha256};

const AMS_COMPLETE_SHA256: &str =
    "3f4bb04db1c10d026023c744882e844aa163290901d06dd926be05f18d3e2114";
const AMS_CURRENT_SHA256: &str = "7420c25364a00253e7024365409d252130d49fd3038e8b351b870559a473ba1d";

fn table_count(sql: &str) -> usize {
    sql.lines()
        .filter(|line| line.starts_with("CREATE TABLE "))
        .count()
}

fn index_count(sql: &str) -> usize {
    sql.lines()
        .filter(|line| {
            line.starts_with("CREATE INDEX ")
                || line.starts_with("CREATE UNIQUE INDEX ")
                || line.starts_with("CREATE HNSW INDEX ")
                || line.starts_with("CREATE INVERTED INDEX ")
        })
        .count()
}

fn sha256_hex(sql: &str) -> String {
    Sha256::digest(sql.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn statement_count(sql: &str) -> usize {
    sql.split(';')
        .map(str::trim)
        .filter(|statement| !statement.is_empty())
        .count()
}

fn assert_shape(
    sql: &str,
    tables: usize,
    indexes: usize,
    statements: usize,
    expected_sha256: &str,
) {
    assert_eq!(table_count(sql), tables);
    assert_eq!(index_count(sql), indexes);
    assert_eq!(statement_count(sql), statements);
    assert_eq!(sha256_hex(sql), expected_sha256);
}

#[test]
fn ams_complete_fixture_is_pinned() {
    assert_shape(
        include_str!("fixtures/eam/ams_complete.sql"),
        22,
        25,
        47,
        AMS_COMPLETE_SHA256,
    );
}

#[test]
fn ams_current_fixture_is_pinned() {
    assert_shape(
        include_str!("fixtures/eam/ams_current.sql"),
        22,
        56,
        78,
        AMS_CURRENT_SHA256,
    );
}
