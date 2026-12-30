//! Sequence catalog definitions, shared state, and WAL recovery.

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use pg_am_heap::tuple::ColumnType;
use pg_catalog::builtin_types::{BYTEA_OID, INT4_OID, INT8_OID, TEXT_OID};
use pg_catalog::system_tables::{SysColumn, SystemTableDef, HEAP_AM_OID};
use pg_catalog::{TableOid, TypeOid};
use pg_storage::error::Result as StorageResult;
use pg_storage::recovery::{RedoContext, RedoHandler};
use pg_storage::types::Oid;
use pg_storage::wal::record::{SequenceAdvanceRecord, WalRecord, WalRecordType};

use crate::error::{EngineError, Result};

#[doc(hidden)]
pub mod test_hooks {
    use std::cell::Cell;

    thread_local! {
        static FAIL_NEXTVAL_FLUSH: Cell<bool> = const { Cell::new(false) };
        static FAIL_COMPACTION: Cell<bool> = const { Cell::new(false) };
        static FAIL_INTERNAL_CATALOG_WRITE: Cell<bool> = const { Cell::new(false) };
    }

    pub fn set_fail_nextval_flush(on: bool) {
        FAIL_NEXTVAL_FLUSH.with(|flag| flag.set(on));
    }

    pub fn set_fail_compaction(on: bool) {
        FAIL_COMPACTION.with(|flag| flag.set(on));
    }

    pub fn set_fail_internal_catalog_write(on: bool) {
        FAIL_INTERNAL_CATALOG_WRITE.with(|flag| flag.set(on));
    }

    pub(crate) fn fail_nextval_flush() -> bool {
        FAIL_NEXTVAL_FLUSH.with(Cell::get)
    }

    pub(crate) fn fail_compaction() -> bool {
        FAIL_COMPACTION.with(Cell::get)
    }

    pub(crate) fn fail_internal_catalog_write() -> bool {
        FAIL_INTERNAL_CATALOG_WRITE.with(Cell::get)
    }
}

pub(crate) const RELKIND_SEQUENCE: &str = "s";
pub(crate) const RELKIND_INTERNAL: &str = "c";
pub(crate) const PG_RUST_SEQUENCES_OID: Oid = Oid(9022);
pub(crate) const PG_RUST_ATTRDEFAULTS_OID: Oid = Oid(9023);
pub(crate) const PG_RUST_SEQUENCES_NAME: &str = "pg_rust_sequences";
pub(crate) const PG_RUST_ATTRDEFAULTS_NAME: &str = "pg_rust_attrdefaults";

const fn col(
    name: &'static str,
    type_oid: TypeOid,
    column_type: ColumnType,
    len: i32,
) -> SysColumn {
    SysColumn {
        name,
        type_oid,
        column_type,
        len,
        not_null: true,
    }
}

const SEQUENCE_COLUMNS: [SysColumn; 3] = [
    col("oid", INT8_OID, ColumnType::Int8, 8),
    col("name", TEXT_OID, ColumnType::Text, -1),
    col("high_water", INT8_OID, ColumnType::Int8, 8),
];
pub(crate) const DEFAULT_KIND_SEQUENCE: i32 = 1;
pub(crate) const DEFAULT_KIND_CONSTANT: i32 = 2;

const ATTRDEFAULT_COLUMNS: [SysColumn; 4] = [
    col("rel_oid", INT8_OID, ColumnType::Int8, 8),
    col("attnum", INT4_OID, ColumnType::Int4, 4),
    col("default_kind", INT4_OID, ColumnType::Int4, 4),
    col("payload", BYTEA_OID, ColumnType::Bytea, -1),
];

pub(crate) fn sequences_table(first_page: pg_storage::types::PageId) -> SystemTableDef {
    SystemTableDef {
        oid: TableOid(PG_RUST_SEQUENCES_OID),
        name: PG_RUST_SEQUENCES_NAME,
        first_page,
        columns: &SEQUENCE_COLUMNS,
    }
}

pub(crate) fn attrdefaults_table(first_page: pg_storage::types::PageId) -> SystemTableDef {
    SystemTableDef {
        oid: TableOid(PG_RUST_ATTRDEFAULTS_OID),
        name: PG_RUST_ATTRDEFAULTS_NAME,
        first_page,
        columns: &ATTRDEFAULT_COLUMNS,
    }
}

pub(crate) fn sequence_oid_payload(oid: Oid) -> Vec<u8> {
    (oid.0 as i64).to_le_bytes().to_vec()
}

pub(crate) fn decode_sequence_oid_payload(payload: &[u8]) -> Result<Oid> {
    let bytes: [u8; 8] = payload.try_into().map_err(|_| {
        EngineError::Corrupted(format!(
            "sequence default payload must be 8 bytes, got {}",
            payload.len()
        ))
    })?;
    let raw = i64::from_le_bytes(bytes);
    let raw = u64::try_from(raw)
        .map_err(|_| EngineError::Corrupted(format!("negative default sequence OID {raw}")))?;
    Ok(Oid(raw))
}

/// Encode one constant default using its column's inline scalar representation.
pub(crate) fn encode_default_payload(
    col_type: ColumnType,
    datum: &pg_am_heap::Datum,
) -> Result<Vec<u8>> {
    use pg_am_heap::Datum;

    let mismatch = || {
        EngineError::InvalidArgument(format!(
            "default {datum:?} is not compatible with column type {col_type:?}"
        ))
    };
    match (col_type, datum) {
        (ColumnType::Int4, Datum::Int4(value)) => Ok(value.to_le_bytes().to_vec()),
        (ColumnType::Int8, Datum::Int8(value)) => Ok(value.to_le_bytes().to_vec()),
        (ColumnType::Float4, Datum::Float4(value)) => Ok(value.to_le_bytes().to_vec()),
        (ColumnType::Float8, Datum::Float8(value)) => Ok(value.to_le_bytes().to_vec()),
        (ColumnType::Bool, Datum::Bool(value)) => Ok(vec![u8::from(*value)]),
        (ColumnType::Timestamptz, Datum::Timestamptz(value)) => Ok(value.to_le_bytes().to_vec()),
        (ColumnType::Text, Datum::Text(value)) => Ok(value.as_bytes().to_vec()),
        (ColumnType::Bytea, Datum::Bytea(value)) => Ok(value.clone()),
        (ColumnType::Jsonb, Datum::Jsonb(value)) => {
            let normalized = serde_json::from_str::<serde_json::Value>(value).map_err(|error| {
                EngineError::InvalidArgument(format!("invalid JSONB default: {error}"))
            })?;
            Ok(normalized.to_string().into_bytes())
        }
        (ColumnType::Vector(dim), Datum::Vector(values)) if values.len() == dim as usize => {
            let mut payload = Vec::with_capacity(values.len() * 4);
            for value in values {
                payload.extend_from_slice(&value.to_le_bytes());
            }
            Ok(payload)
        }
        _ => Err(mismatch()),
    }
}

/// Decode a constant default using the owning attribute's type.
pub(crate) fn decode_default_payload(
    col_type: ColumnType,
    payload: &[u8],
) -> Result<pg_am_heap::Datum> {
    use pg_am_heap::Datum;

    fn fixed<const N: usize>(payload: &[u8], col_type: ColumnType) -> Result<[u8; N]> {
        payload.try_into().map_err(|_| {
            EngineError::Corrupted(format!(
                "{col_type:?} default payload must be {N} bytes, got {}",
                payload.len()
            ))
        })
    }

    match col_type {
        ColumnType::Int4 => Ok(Datum::Int4(i32::from_le_bytes(fixed(payload, col_type)?))),
        ColumnType::Int8 => Ok(Datum::Int8(i64::from_le_bytes(fixed(payload, col_type)?))),
        ColumnType::Float4 => Ok(Datum::Float4(f32::from_le_bytes(fixed(payload, col_type)?))),
        ColumnType::Float8 => Ok(Datum::Float8(f64::from_le_bytes(fixed(payload, col_type)?))),
        ColumnType::Bool => match fixed::<1>(payload, col_type)?[0] {
            0 => Ok(Datum::Bool(false)),
            1 => Ok(Datum::Bool(true)),
            value => Err(EngineError::Corrupted(format!(
                "invalid BOOLEAN default payload byte {value}"
            ))),
        },
        ColumnType::Timestamptz => Ok(Datum::Timestamptz(i64::from_le_bytes(fixed(
            payload, col_type,
        )?))),
        ColumnType::Text => Ok(Datum::Text(String::from_utf8(payload.to_vec()).map_err(
            |_| EngineError::Corrupted("TEXT default payload is not UTF-8".to_string()),
        )?)),
        ColumnType::Bytea => Ok(Datum::Bytea(payload.to_vec())),
        ColumnType::Jsonb => {
            let text = std::str::from_utf8(payload).map_err(|_| {
                EngineError::Corrupted("JSONB default payload is not UTF-8".to_string())
            })?;
            let value = serde_json::from_str::<serde_json::Value>(text).map_err(|error| {
                EngineError::Corrupted(format!("invalid JSONB default payload: {error}"))
            })?;
            Ok(Datum::Jsonb(value.to_string()))
        }
        ColumnType::Vector(dim) => {
            if payload.len() != dim as usize * 4 {
                return Err(EngineError::Corrupted(format!(
                    "VECTOR({dim}) default payload has {} bytes",
                    payload.len()
                )));
            }
            let values = payload
                .chunks_exact(4)
                .map(|chunk| f32::from_le_bytes(chunk.try_into().expect("four-byte chunk")))
                .collect();
            Ok(Datum::Vector(values))
        }
        ColumnType::Uuid => Err(EngineError::Unsupported(
            "UUID constant defaults are not supported".to_string(),
        )),
    }
}

#[derive(Debug, Clone)]
pub(crate) struct SequenceState {
    pub(crate) name: String,
    /// Last value issued in this process. Ordinary sequences persist every
    /// increment; Graph edge IDs may reserve a range ahead of this value.
    pub(crate) high_water: i64,
    /// Durable upper bound reserved through WAL and the sequence catalog.
    /// Recovery resumes after this bound, so unused reservations become holes.
    pub(crate) reserved_high_water: i64,
}

#[derive(Debug, Default)]
pub(crate) struct SequenceManager {
    pub(crate) states: Mutex<HashMap<Oid, SequenceState>>,
    pub(crate) relation_pages: Mutex<HashMap<Oid, pg_storage::types::PageId>>,
    recovered: Arc<Mutex<HashMap<Oid, i64>>>,
}

impl SequenceManager {
    pub(crate) fn redo_handler(&self) -> SequenceAdvanceRedoHandler {
        SequenceAdvanceRedoHandler {
            recovered: Arc::clone(&self.recovered),
        }
    }

    pub(crate) fn recovered_high_water(&self) -> HashMap<Oid, i64> {
        self.recovered.lock().clone()
    }
}

pub(crate) struct SequenceAdvanceRedoHandler {
    recovered: Arc<Mutex<HashMap<Oid, i64>>>,
}

impl RedoHandler for SequenceAdvanceRedoHandler {
    fn kind(&self) -> WalRecordType {
        WalRecordType::SequenceAdvance
    }

    fn apply(&self, record: &WalRecord, _ctx: &mut RedoContext<'_>) -> StorageResult<()> {
        let decoded = SequenceAdvanceRecord::decode(&record.payload)?;
        self.recovered
            .lock()
            .entry(decoded.sequence_oid)
            .and_modify(|current| *current = (*current).max(decoded.high_water))
            .or_insert(decoded.high_water);
        Ok(())
    }
}

pub(crate) fn sequence_class_row(oid: Oid, name: &str) -> Vec<Option<pg_am_heap::tuple::Datum>> {
    vec![
        Some(pg_am_heap::tuple::Datum::Int8(oid.0 as i64)),
        Some(pg_am_heap::tuple::Datum::Text(name.to_string())),
        Some(pg_am_heap::tuple::Datum::Text(RELKIND_SEQUENCE.to_string())),
        Some(pg_am_heap::tuple::Datum::Int4(0)),
        Some(pg_am_heap::tuple::Datum::Int8(0)),
        Some(pg_am_heap::tuple::Datum::Int8(HEAP_AM_OID.0 as i64)),
    ]
}
