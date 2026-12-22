//! Durable inventory of pages allocated by an in-flight DDL transaction.
//!
//! An atomically replaced main object file plus independently appended page
//! chunks per XID closes the gap between page allocation and catalog
//! publication. Recovery runs after physical catalog rows are read but before
//! catalog validation; page release uses the same generation-checked
//! `DropCleanup` protocol as ordinary DROP.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use pg_am_heap::slotted_page::SlottedPage;
use pg_am_heap::tuple::ColumnType;
use pg_catalog::system_tables::SYSTEM_TABLES;
use pg_catalog::RelationRow;
use pg_storage::clog::{ClogAccessor, TxnState};
use pg_storage::engine::StorageEngine;
use pg_storage::io::write_atomic;
use pg_storage::metadata::MetadataFrame;
use pg_storage::types::{Oid, PageId, TxnId, PAGE_SIZE};

use crate::engine::drop_cleanup::DropCleanup;
use crate::engine::Engine;
use crate::{EngineError, Result};

const DDL_MANIFEST_FRAME: MetadataFrame<{ 64 * 1024 * 1024 }> = MetadataFrame::new(*b"PGDM", 1);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum DdlObjectKind {
    Heap,
    Toast,
    Hnsw,
    Btree,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredObject {
    owner_oid: u64,
    oid: u64,
    kind: DdlObjectKind,
    root_page: u64,
    root_generation: u64,
    created: bool,
    dropped: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredChunk {
    owner_oid: u64,
    pages: Vec<(u64, u64)>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct StoredManifest {
    xid: u64,
    objects: Vec<StoredObject>,
    chunks: Vec<StoredChunk>,
}

#[derive(Debug)]
pub(crate) struct DdlManifest {
    data_dir: PathBuf,
    xid: TxnId,
    objects: BTreeMap<Oid, StoredObject>,
    chunks: BTreeMap<Oid, BTreeSet<(PageId, u64)>>,
    dirty_objects: bool,
    dirty_chunks: BTreeMap<Oid, BTreeSet<(PageId, u64)>>,
    next_chunk: usize,
}

impl DdlManifest {
    pub(crate) fn new(data_dir: &Path, xid: TxnId) -> Self {
        Self {
            data_dir: data_dir.to_path_buf(),
            xid,
            objects: BTreeMap::new(),
            chunks: BTreeMap::new(),
            dirty_objects: false,
            dirty_chunks: BTreeMap::new(),
            next_chunk: 0,
        }
    }

    pub(crate) fn record_create(
        &mut self,
        owner_oid: Oid,
        oid: Oid,
        kind: DdlObjectKind,
        root_page: PageId,
        root_generation: u64,
    ) {
        self.dirty_objects = true;
        self.objects.insert(
            oid,
            StoredObject {
                owner_oid: owner_oid.0,
                oid: oid.0,
                kind,
                root_page: root_page.0,
                root_generation,
                created: true,
                dropped: false,
            },
        );
    }

    pub(crate) fn mark_dropped(
        &mut self,
        owner_oid: Oid,
        oid: Oid,
        kind: DdlObjectKind,
        root_page: PageId,
        root_generation: u64,
    ) {
        self.dirty_objects = true;
        self.objects
            .entry(oid)
            .and_modify(|object| object.dropped = true)
            .or_insert_with(|| StoredObject {
                owner_oid: owner_oid.0,
                oid: oid.0,
                kind,
                root_page: root_page.0,
                root_generation,
                created: false,
                dropped: true,
            });
    }

    pub(crate) fn record_pages(&mut self, owner_oid: Oid, pages: &[(PageId, u64)]) {
        self.chunks.entry(owner_oid).or_default().extend(pages);
        self.dirty_chunks
            .entry(owner_oid)
            .or_default()
            .extend(pages);
    }

    pub(crate) fn mark_dropped_oid(&mut self, oid: Oid) {
        self.dirty_objects = true;
        if let Some(object) = self.objects.get_mut(&oid) {
            object.dropped = true;
        }
    }

    pub(crate) fn unmark_dropped_oid(&mut self, oid: Oid) {
        self.dirty_objects = true;
        if let Some(object) = self.objects.get_mut(&oid) {
            object.dropped = false;
        }
    }

    /// Resolve a live process's transaction after its CLOG state is final.
    /// Physical catalog rows are unnecessary here: `created` was recorded at
    /// the allocation point and old DROP targets always have `created=false`.
    pub(crate) fn resolve(
        self,
        storage: &StorageEngine,
        committed: bool,
        cleanup: &DropCleanup,
        stop_after_release: impl FnOnce() -> bool,
    ) {
        let stored = self.stored();
        let result = recover_one(storage, &[], cleanup, self.xid, stored, committed);
        if let Err(error) = result {
            tracing::warn!(%error, xid = self.xid.0, "failed to resolve the DDL in-progress manifest; leaving it for reopen");
            return;
        }
        if !stop_after_release() {
            self.remove();
        }
    }

    fn stored(&self) -> StoredManifest {
        StoredManifest {
            xid: self.xid.0,
            objects: self.objects.values().cloned().collect(),
            chunks: self
                .chunks
                .iter()
                .map(|(owner_oid, pages)| StoredChunk {
                    owner_oid: owner_oid.0,
                    pages: pages
                        .iter()
                        .map(|(page, generation)| (page.0, *generation))
                        .collect(),
                })
                .collect(),
        }
    }

    pub(crate) fn persist(&mut self) -> Result<()> {
        if !self.dirty_objects && self.dirty_chunks.is_empty() {
            return Ok(());
        }
        if self.dirty_objects {
            let mut stored = self.stored();
            stored.chunks.clear();
            let bytes = DDL_MANIFEST_FRAME
                .encode(&stored)
                .map_err(EngineError::Corrupted)?;
            write_atomic(&Self::path(&self.data_dir, self.xid), &bytes)
                .map_err(EngineError::from)?;
            self.dirty_objects = false;
        }
        if !self.dirty_chunks.is_empty() {
            let chunks = std::mem::take(&mut self.dirty_chunks);
            for (owner_oid, pages) in chunks {
                let stored = StoredChunk {
                    owner_oid: owner_oid.0,
                    pages: pages
                        .iter()
                        .map(|(page, generation)| (page.0, *generation))
                        .collect(),
                };
                let bytes = DDL_MANIFEST_FRAME
                    .encode(&stored)
                    .map_err(EngineError::Corrupted)?;
                write_atomic(
                    &Self::chunk_path(&self.data_dir, self.xid, self.next_chunk),
                    &bytes,
                )
                .map_err(EngineError::from)?;
                self.next_chunk += 1;
            }
        }
        Ok(())
    }

    pub(crate) fn remove(&self) {
        let path = Self::path(&self.data_dir, self.xid);
        if let Err(error) = std::fs::remove_file(&path) {
            if error.kind() != std::io::ErrorKind::NotFound {
                // A committed transaction remains recoverable on the next open;
                // an aborted one's objects are released again idempotently.
                tracing::warn!(%error, path = %path.display(), "failed to remove the DDL in-progress manifest");
            }
        }
        let prefix = format!("{}.chunk.", self.xid.0);
        if let Ok(entries) = std::fs::read_dir(path.parent().expect("manifest has a parent")) {
            for entry in entries.flatten() {
                let entry_path = entry.path();
                if entry_path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with(&prefix))
                {
                    let _ = std::fs::remove_file(entry_path);
                }
            }
        }
    }

    fn path(data_dir: &Path, xid: TxnId) -> PathBuf {
        data_dir
            .join("meta")
            .join("ddl-in-progress")
            .join(xid.0.to_string())
    }

    fn chunk_path(data_dir: &Path, xid: TxnId, chunk: usize) -> PathBuf {
        data_dir
            .join("meta")
            .join("ddl-in-progress")
            .join(format!("{}.chunk.{chunk}", xid.0))
    }
}

/// Recover every durable DDL inventory. An unreadable inventory never causes
/// speculative page release: its allocations stay leaked for manual diagnosis.
pub(crate) fn recover(
    data_dir: &Path,
    storage: &StorageEngine,
    clog: &dyn ClogAccessor,
    relations: &[RelationRow],
) -> Result<(bool, Vec<PathBuf>)> {
    let directory = data_dir.join("meta").join("ddl-in-progress");
    let entries = match std::fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok((false, Vec::new()));
        }
        Err(error) => return Err(EngineError::Storage(error.into())),
    };
    let cleanup = DropCleanup::open(data_dir)?;
    let mut census_required = false;
    let mut temporary_manifests = Vec::new();
    let mut manifests = BTreeMap::new();
    for entry in entries {
        let entry = entry.map_err(|error| EngineError::Storage(error.into()))?;
        let path = entry.path();
        if !entry
            .file_type()
            .map_err(|error| EngineError::Storage(error.into()))?
            .is_file()
        {
            continue;
        }
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            census_required = true;
            temporary_manifests.push(path);
            continue;
        };
        if let Some((xid_text, _chunk)) = name.split_once(".chunk.") {
            let Ok(xid) = xid_text.parse::<u64>().map(TxnId) else {
                census_required = true;
                temporary_manifests.push(path);
                continue;
            };
            let bytes = match std::fs::read(&path) {
                Ok(bytes) => bytes,
                Err(error) => {
                    tracing::warn!(%error, path = %path.display(), "DDL chunk cannot be read; running the orphan census");
                    census_required = true;
                    temporary_manifests.push(path);
                    continue;
                }
            };
            match DDL_MANIFEST_FRAME.decode::<StoredChunk>(&bytes) {
                Ok(chunk) => {
                    manifests.entry(xid).or_insert_with(|| StoredManifest {
                        xid: xid.0,
                        ..Default::default()
                    });
                    if let Some(manifest) = manifests.get_mut(&xid) {
                        manifest.chunks.push(chunk);
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, path = %path.display(), "DDL chunk is unreadable; running the orphan census");
                    census_required = true;
                    temporary_manifests.push(path);
                }
            }
            continue;
        }
        let Ok(xid) = name.parse::<u64>().map(TxnId) else {
            tracing::warn!(path = %path.display(), "DDL manifest has a non-XID filename; running the orphan census");
            census_required = true;
            temporary_manifests.push(path);
            continue;
        };
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) => {
                tracing::warn!(%error, path = %path.display(), "DDL manifest cannot be read; running the orphan census");
                census_required = true;
                temporary_manifests.push(path);
                continue;
            }
        };
        match DDL_MANIFEST_FRAME.decode::<StoredManifest>(&bytes) {
            Ok(stored) if stored.xid == xid.0 => {
                let manifest = manifests.entry(xid).or_insert_with(|| StoredManifest {
                    xid: xid.0,
                    ..Default::default()
                });
                manifest.objects = stored.objects;
            }
            Ok(_) => {
                tracing::warn!(path = %path.display(), "DDL manifest XID does not match its filename; running the orphan census");
                census_required = true;
                temporary_manifests.push(path);
            }
            Err(error) => {
                tracing::warn!(%error, path = %path.display(), "DDL manifest is unreadable; running the orphan census");
                census_required = true;
                temporary_manifests.push(path);
            }
        }
    }
    for (xid, stored) in manifests {
        recover_one(
            storage,
            relations,
            &cleanup,
            xid,
            stored,
            clog.get_state(xid) == TxnState::Committed,
        )?;
        let manifest = DdlManifest::new(data_dir, xid);
        manifest.remove();
    }
    Ok((census_required, temporary_manifests))
}

fn recover_one(
    storage: &StorageEngine,
    relations: &[RelationRow],
    cleanup: &DropCleanup,
    xid: TxnId,
    stored: StoredManifest,
    committed: bool,
) -> Result<()> {
    let mut release_by_owner = BTreeMap::new();
    for object in &stored.objects {
        let owner = Oid(object.owner_oid);
        let created = relations
            .iter()
            .find(|row| row.oid.raw() == owner && row.kind != "d")
            .map_or(object.created, |row| row.xmin == xid);
        release_by_owner.insert(owner, if committed { object.dropped } else { created });
    }

    for object in stored.objects {
        if !release_by_owner
            .get(&Oid(object.owner_oid))
            .copied()
            .unwrap_or(false)
        {
            continue;
        }
        let root = PageId(object.root_page);
        let mut pages = Vec::new();
        match object.kind {
            DdlObjectKind::Heap | DdlObjectKind::Toast => {
                if generation_matches(storage, root, object.root_generation) {
                    pages = walk_chain(storage, root)?;
                }
            }
            DdlObjectKind::Hnsw => {
                if generation_matches(storage, root, object.root_generation) {
                    pages = pg_am_hnsw::relation_pages(storage.buffer_pool(), root)?;
                }
            }
            // B+Tree pages are recorded incrementally before the root is
            // published. The chunks below are authoritative even when the meta
            // page still has no root pointer.
            DdlObjectKind::Btree => {}
        }
        let staged = pages
            .into_iter()
            .map(|page| {
                let generation = storage.buffer_pool().page_generation(page).unwrap_or(0);
                (page, generation)
            })
            .collect::<Vec<_>>();
        if !staged.is_empty() {
            cleanup.stage(Oid(object.oid), staged)?;
            cleanup.release_relation(storage, Oid(object.oid), "DDL recovery");
        }
    }

    let mut pages_by_owner: BTreeMap<Oid, Vec<(PageId, u64)>> = BTreeMap::new();
    for chunk in stored.chunks {
        let owner = Oid(chunk.owner_oid);
        if !release_by_owner.get(&owner).copied().unwrap_or(!committed) {
            continue;
        }
        pages_by_owner.entry(owner).or_default().extend(
            chunk
                .pages
                .into_iter()
                .map(|(page, generation)| (PageId(page), generation)),
        );
    }
    for (owner, pages) in pages_by_owner {
        cleanup.stage(owner, pages)?;
        cleanup.release_relation(storage, owner, "DDL recovery");
    }
    Ok(())
}

fn generation_matches(storage: &StorageEngine, page: PageId, expected: u64) -> bool {
    // A freelist entry is not proof of ownership: its stale next pointer may
    // lead to a page now owned by another relation. Only the exact allocation
    // generation authorizes a chain walk.
    storage.buffer_pool().page_generation(page) == Some(expected)
}

fn walk_chain(storage: &StorageEngine, first_page: PageId) -> Result<Vec<PageId>> {
    let mut pages = vec![first_page];
    let mut seen = BTreeSet::from([first_page]);
    loop {
        let current = *pages.last().expect("chain starts non-empty");
        let guard = storage.buffer_pool().pin(current)?;
        let page: &[u8; PAGE_SIZE] = guard.page().try_into().expect("frame is PAGE_SIZE");
        if SlottedPage::header(page).pd_upper == 0 {
            break;
        }
        let Some(next) = SlottedPage::next_page(page)? else {
            break;
        };
        if !seen.insert(next) {
            return Err(EngineError::Corrupted(format!(
                "DDL manifest page chain cycle at {next} (head {first_page})"
            )));
        }
        pages.push(next);
    }
    Ok(pages)
}

/// Last-resort census for an unreadable manifest. A page is released only
/// when two independent checks agree: it is unreachable from every committed
/// relation, and no registry/root directory references it. Every walk is
/// strict; an error aborts the census before any candidate is released.
pub(crate) fn census(engine: &Engine) -> Result<()> {
    let storage = &engine.storage;
    let mut reachable = BTreeSet::new();
    let mut referenced_roots = BTreeSet::new();

    for def in SYSTEM_TABLES {
        referenced_roots.insert(def.first_page);
        reachable.extend(walk_chain(storage, def.first_page)?);
    }

    let table_entries = engine.registry.read().values().cloned().collect::<Vec<_>>();
    for entry in table_entries {
        referenced_roots.insert(entry.first_page);
        reachable.extend(walk_chain(storage, entry.first_page)?);
        if let Some(toast) = entry.toast {
            referenced_roots.insert(toast.first_page);
            reachable.extend(walk_chain(storage, toast.first_page)?);
        }
    }

    let index_entries = engine.indexes.read().clone();
    for index in index_entries {
        referenced_roots.insert(index.meta_page);
        if let Some(map_page) = index.map_page {
            referenced_roots.insert(map_page);
        }
        match index.kind {
            crate::planner::AmKind::BTree | crate::planner::AmKind::Graph => {
                let btree = engine.open_btree(&index)?;
                reachable.extend(btree.relation_pages()?);
            }
            _ if matches!(index.key_type, ColumnType::Vector(_)) => {
                reachable.extend(pg_am_hnsw::relation_pages(
                    storage.buffer_pool(),
                    index.meta_page,
                )?);
                if let Some(map) = engine.open_hnsw_map(index.index_oid)? {
                    reachable.extend(map.relation_pages()?);
                }
            }
            _ => {}
        }
    }

    let internal_pages = engine
        .sequences
        .relation_pages
        .lock()
        .values()
        .copied()
        .collect::<Vec<_>>();
    for first_page in internal_pages {
        referenced_roots.insert(first_page);
        reachable.extend(walk_chain(storage, first_page)?);
    }

    // The legacy minimal HNSW registration has no pg_class/pg_index entry.
    // Its relpages row is therefore a separate live-root source. Dropped HNSW
    // rows may be retained conservatively as well; conservative retention is
    // always preferable to reclaiming a live page.
    for row in engine.catalog.relpages() {
        let first_page = row.first_page;
        let map_page = (row.last_page != row.first_page).then_some(row.last_page);
        let guard = storage.buffer_pool().pin(first_page)?;
        let page: &[u8; PAGE_SIZE] = guard.page().try_into().expect("frame is PAGE_SIZE");
        if pg_am_hnsw::page::page_type(page) != pg_am_hnsw::page::PAGE_TYPE_META {
            continue;
        }
        drop(guard);
        referenced_roots.insert(first_page);
        if let Some(map_page) = map_page {
            referenced_roots.insert(map_page);
        }
        reachable.extend(pg_am_hnsw::relation_pages(
            storage.buffer_pool(),
            first_page,
        )?);
        if let Some(map_page) = map_page {
            let map = pg_am_btree::BTreeIndex::open(
                std::sync::Arc::clone(storage.buffer_pool()),
                std::sync::Arc::clone(storage.wal_writer()),
                row.rel_oid.raw(),
                map_page,
                ColumnType::Int8,
            )?;
            reachable.extend(map.relation_pages()?);
        }
    }

    let (next_page, free_pages) = {
        let allocator = storage.page_allocator();
        let allocator = allocator.lock();
        (allocator.next_page_id(), allocator.freelist().to_vec())
    };
    let free_pages = free_pages.into_iter().collect::<BTreeSet<_>>();
    let candidates = (1..next_page.0)
        .map(PageId)
        .filter(|page| {
            !free_pages.contains(page)
                && !reachable.contains(page)
                && !referenced_roots.contains(page)
        })
        .map(|page| {
            let generation = storage.buffer_pool().page_generation(page).unwrap_or(0);
            (page, generation)
        })
        .collect::<Vec<_>>();
    if !candidates.is_empty() {
        engine.drop_cleanup.stage(Oid::INVALID, candidates)?;
        engine
            .drop_cleanup
            .release_relation(storage, Oid::INVALID, "DDL orphan census");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_persistence_appends_without_rewriting_the_object_file() {
        let tmp = tempfile::TempDir::new().unwrap();
        let xid = TxnId(42);
        let mut manifest = DdlManifest::new(tmp.path(), xid);
        manifest.record_create(Oid(7), Oid(7), DdlObjectKind::Heap, PageId(9), 1);
        manifest.persist().unwrap();
        let object_path = DdlManifest::path(tmp.path(), xid);
        let before = std::fs::read(&object_path).unwrap();

        manifest.record_pages(Oid(7), &[(PageId(10), 2), (PageId(11), 3)]);
        manifest.persist().unwrap();

        assert_eq!(std::fs::read(&object_path).unwrap(), before);
        assert!(DdlManifest::chunk_path(tmp.path(), xid, 0).exists());
        manifest.remove();
        assert!(!object_path.exists());
        assert!(!DdlManifest::chunk_path(tmp.path(), xid, 0).exists());
    }
}
