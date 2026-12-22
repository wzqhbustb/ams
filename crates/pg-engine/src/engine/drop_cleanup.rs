//! Durable, generation-checked page release for dropped relations.
//!
//! Two phases, so that no crash can orphan a dropped relation's pages. The
//! relation's page list is made durable BEFORE the DROP commits and stays on
//! disk through the commit; the pages are released after it. A list found at
//! open belongs to a DROP that committed exactly when its relation is no
//! longer live — OIDs are never reused — so recovery can always tell a list
//! to release from one to discard.
//!
//! Persisting the list only after the commit left a window as long as the
//! page walk: a crash in it found the relation gone from the catalog and
//! nothing left that named its pages.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use pg_storage::engine::StorageEngine;
use pg_storage::io::write_atomic;
use pg_storage::metadata::MetadataFrame;
use pg_storage::types::{Oid, PageId};

use crate::{EngineError, Result};

/// An entry is a varint OID plus two varints per page (about 9 bytes at
/// realistic PageId and LSN magnitudes), so this bound holds several million
/// pages — tens of GB — while the file itself stays as small as the lists on
/// it. The first 1 MiB frame gave up near 80 000 pages.
const DROP_PAGE_FRAME: MetadataFrame<{ 64 * 1024 * 1024 }> = MetadataFrame::new(*b"PGDP", 2);

/// What the file holds: one list per dropped relation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct StoredList {
    /// The dropped relation's OID. OIDs are never reused, which is what lets
    /// recovery tell a committed DROP from one that never committed.
    relation_oid: u64,
    /// `(page, allocation generation)` when the list was staged. A zero
    /// generation is a legacy page with no provenance.
    pages: Vec<(u64, u64)>,
}

#[derive(Debug)]
pub(crate) struct DropCleanup {
    data_dir: std::path::PathBuf,
    /// Per relation, the pages its DROP still has to release.
    pending: parking_lot::Mutex<BTreeMap<Oid, Vec<(PageId, u64)>>>,
}

impl DropCleanup {
    pub(crate) fn open(data_dir: &Path) -> Result<Self> {
        let path = Self::path(data_dir);
        let pending = match std::fs::read(&path) {
            Ok(bytes) => match DROP_PAGE_FRAME.decode::<Vec<StoredList>>(&bytes) {
                Ok(lists) => lists
                    .into_iter()
                    .map(|list| {
                        let pages = list
                            .pages
                            .into_iter()
                            .map(|(page, generation)| (PageId(page), generation))
                            .collect();
                        (Oid(list.relation_oid), pages)
                    })
                    .filter(|(_, pages): &(Oid, Vec<(PageId, u64)>)| !pages.is_empty())
                    .collect(),
                Err(error) => {
                    // The file only guards against leaks, so a damaged one
                    // must not keep the database from opening (the sibling
                    // generation snapshots only warn as well). Its pages stay
                    // allocated; the next persist replaces the file.
                    tracing::warn!(%error, path = %path.display(), "dropped-pages.bin is unreadable; the pages it named stay allocated");
                    BTreeMap::new()
                }
            },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(error) => return Err(EngineError::Storage(error.into())),
        };
        Ok(Self {
            data_dir: data_dir.to_path_buf(),
            pending: parking_lot::Mutex::new(pending),
        })
    }

    /// Settle the lists an earlier process left on disk. A list is released
    /// only when its relation is gone. The DROP that staged it either
    /// committed — and the relation is no longer live — or it did not, and
    /// the live relation's pages must stay allocated: that list is
    /// discarded. Run once at open, after every registry is built.
    pub(crate) fn resolve(&self, storage: &StorageEngine, is_live: &dyn Fn(Oid) -> bool) {
        let live: Vec<Oid> = {
            let pending = self.pending.lock();
            pending
                .keys()
                .copied()
                .filter(|relation_oid| is_live(*relation_oid))
                .collect()
        };
        if !live.is_empty() {
            let mut pending = self.pending.lock();
            for relation_oid in &live {
                tracing::debug!(pages = pending[relation_oid].len(), %relation_oid, "discarding the page list of a DROP that did not commit");
                pending.remove(relation_oid);
            }
            // A failure leaves the stale list on disk; the next reopen
            // discards it just the same.
            let _ = self.persist_locked(&pending, "recovery");
        }
        self.release(storage, "recovery");
    }

    /// Phase one, before a DROP commits: make the relation's page list
    /// durable.
    ///
    /// Fails when the list cannot be persisted. The DROP must then not
    /// commit: nothing would name its pages if a crash followed.
    pub(crate) fn stage(&self, relation_oid: Oid, pages: Vec<(PageId, u64)>) -> Result<()> {
        let mut pending = self.pending.lock();
        let previous = pending.get(&relation_oid).cloned();
        let mut merged: BTreeMap<PageId, u64> = previous
            .as_ref()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .collect();
        // DDL recovery can add a root-only list to the complete DROP list.
        // Merge instead of replacing so the narrower list cannot hide pages.
        merged.extend(pages);
        pending.insert(relation_oid, merged.into_iter().collect());
        if let Err(error) = self.persist_locked(&pending, "staged DROP") {
            match previous {
                Some(previous) => {
                    pending.insert(relation_oid, previous);
                }
                None => {
                    pending.remove(&relation_oid);
                }
            }
            return Err(error);
        }
        Ok(())
    }

    /// The DROP did not commit. Its list must release nothing, now or after
    /// a reopen.
    pub(crate) fn unstage(&self, relation_oid: Oid) {
        let mut pending = self.pending.lock();
        if pending.remove(&relation_oid).is_some() {
            if let Err(error) = self.persist_locked(&pending, "aborted DROP") {
                // Recovery reaches the same end by itself: the relation is
                // live, so the list left on disk is discarded there.
                tracing::warn!(%error, "failed to forget the page list of a DROP that did not commit");
            }
        }
    }

    /// Phase two, after the DROP committed — and at open, for whatever an
    /// earlier process left. Every listed page is released when its tenant
    /// is still the one the list recorded. Pages already freed, or freed and
    /// reused since, are dropped from the list without touching the new
    /// tenant.
    pub(crate) fn release(&self, storage: &StorageEngine, context: &str) {
        self.release_impl(storage, None, context);
    }

    /// Release only one relation's staged pages. Transactional DDL keeps
    /// several generations staged concurrently, so a global release could
    /// reclaim a live same-name replacement or an uncommitted DROP's victim.
    pub(crate) fn release_relation(
        &self,
        storage: &StorageEngine,
        relation_oid: Oid,
        context: &str,
    ) {
        self.release_impl(storage, Some(relation_oid), context);
    }

    fn release_impl(&self, storage: &StorageEngine, scope: Option<Oid>, context: &str) {
        let candidates: Vec<(Oid, PageId, u64)> = {
            let pending = self.pending.lock();
            pending
                .iter()
                .filter(|(relation_oid, _)| scope.is_none_or(|scope| scope == **relation_oid))
                .flat_map(|(relation_oid, pages)| {
                    pages
                        .iter()
                        .map(|(page, generation)| (*relation_oid, *page, *generation))
                })
                .collect()
        };
        let mut settled = Vec::new();
        for (relation_oid, page_id, expected_generation) in candidates {
            if Self::release_page(storage, page_id, expected_generation, context) {
                settled.push((relation_oid, page_id));
            }
        }
        if settled.is_empty() {
            return;
        }
        let mut pending = self.pending.lock();
        for (relation_oid, page_id) in settled {
            if let Some(pages) = pending.get_mut(&relation_oid) {
                pages.retain(|(page, _)| *page != page_id);
                if pages.is_empty() {
                    pending.remove(&relation_oid);
                }
            }
        }
        // A failure leaves the released pages listed; the next reopen finds
        // them free and drops them from the list.
        let _ = self.persist_locked(&pending, context);
    }

    /// Release one page, or drop it from its list. Returns false only when
    /// the page stays listed for a later retry.
    fn release_page(
        storage: &StorageEngine,
        page_id: PageId,
        expected_generation: u64,
        context: &str,
    ) -> bool {
        let current_generation = storage.buffer_pool().page_generation(page_id);
        if storage
            .page_allocator()
            .lock()
            .freelist()
            .contains(&page_id)
        {
            return true;
        }
        if current_generation.is_some() && current_generation != Some(expected_generation) {
            // The failed release was followed by reuse. Never reclaim the new
            // tenant.
            return true;
        }
        let can_attempt = if expected_generation == 0 {
            current_generation.is_none()
        } else {
            current_generation == Some(expected_generation)
        };
        if !can_attempt {
            tracing::warn!(%page_id, expected_generation, ?current_generation, %context, "DROP page generation is unavailable; keeping cleanup pending");
            return false;
        }
        match storage.page_allocator().lock().free_page(page_id) {
            Ok(()) => true,
            Err(error) => {
                let already_free = storage
                    .page_allocator()
                    .lock()
                    .freelist()
                    .contains(&page_id);
                if already_free {
                    true
                } else {
                    tracing::warn!(%error, %page_id, %context, "DROP page release failed; cleanup will retry");
                    false
                }
            }
        }
    }

    /// The lists on disk, for tests that check what a DROP made durable.
    #[cfg(test)]
    pub(crate) fn stored(data_dir: &Path) -> Vec<(Oid, Vec<(PageId, u64)>)> {
        let Ok(bytes) = std::fs::read(Self::path(data_dir)) else {
            return Vec::new();
        };
        DROP_PAGE_FRAME
            .decode::<Vec<StoredList>>(&bytes)
            .unwrap_or_default()
            .into_iter()
            .map(|list| {
                let pages = list
                    .pages
                    .into_iter()
                    .map(|(page, generation)| (PageId(page), generation))
                    .collect();
                (Oid(list.relation_oid), pages)
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn pending_len(&self) -> usize {
        self.pending.lock().len()
    }

    fn persist_locked(
        &self,
        pending: &BTreeMap<Oid, Vec<(PageId, u64)>>,
        context: &str,
    ) -> Result<()> {
        let lists: Vec<StoredList> = pending
            .iter()
            .map(|(relation_oid, pages)| StoredList {
                relation_oid: relation_oid.0,
                pages: pages
                    .iter()
                    .map(|(page, generation)| (page.0, *generation))
                    .collect(),
            })
            .collect();
        DROP_PAGE_FRAME
            .encode(&lists)
            .map_err(EngineError::Corrupted)
            .and_then(|bytes| {
                write_atomic(&Self::path(&self.data_dir), &bytes).map_err(EngineError::from)
            })
            .inspect_err(|error| {
                tracing::warn!(%error, %context, "failed to persist the DROP page lists; cleanup will retry after reopen");
            })
    }

    fn path(data_dir: &Path) -> std::path::PathBuf {
        data_dir.join("meta").join("dropped-pages.bin")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pg_storage::config::StorageConfig;
    use tempfile::TempDir;

    fn stage_one(engine: &StorageEngine, relation_oid: Oid) -> (DropCleanup, PageId) {
        let page_id = engine.buffer_pool().new_page().unwrap().page_id();
        let generation = engine.buffer_pool().page_generation(page_id).unwrap();
        let cleanup = DropCleanup::open(engine.data_dir()).unwrap();
        cleanup
            .stage(relation_oid, vec![(page_id, generation)])
            .unwrap();
        (cleanup, page_id)
    }

    fn on_freelist(engine: &StorageEngine, page_id: PageId) -> bool {
        engine.page_allocator().lock().freelist().contains(&page_id)
    }

    #[test]
    fn staging_merges_a_root_only_list_with_the_complete_drop_list() {
        let tmp = TempDir::new().unwrap();
        let engine = StorageEngine::open(tmp.path(), &StorageConfig::new(tmp.path())).unwrap();
        let first = engine.buffer_pool().new_page().unwrap().page_id();
        let second = engine.buffer_pool().new_page().unwrap().page_id();
        let generations =
            [first, second].map(|page| engine.buffer_pool().page_generation(page).unwrap());
        let cleanup = DropCleanup::open(tmp.path()).unwrap();
        cleanup
            .stage(Oid(7), vec![(first, generations[0])])
            .unwrap();
        cleanup
            .stage(Oid(7), vec![(second, generations[1])])
            .unwrap();
        assert_eq!(
            DropCleanup::stored(tmp.path()),
            vec![(
                Oid(7),
                vec![(first, generations[0]), (second, generations[1])]
            )]
        );
    }

    /// Phase one makes the list durable and releases nothing: the DROP has
    /// not committed.
    #[test]
    fn staged_list_is_durable_and_releases_nothing() {
        let tmp = TempDir::new().unwrap();
        let engine = StorageEngine::open(tmp.path(), &StorageConfig::new(tmp.path())).unwrap();
        let page_id = engine.buffer_pool().new_page().unwrap().page_id();
        let generation = engine.buffer_pool().page_generation(page_id).unwrap();
        let cleanup = DropCleanup::open(tmp.path()).unwrap();
        cleanup.stage(Oid(7), vec![(page_id, generation)]).unwrap();
        assert_eq!(
            DropCleanup::stored(tmp.path()),
            vec![(Oid(7), vec![(page_id, generation)])]
        );
        assert!(!on_freelist(&engine, page_id));

        // Another process opening the directory sees the same list.
        let cleanup = DropCleanup::open(tmp.path()).unwrap();
        assert_eq!(cleanup.pending_len(), 1);
    }

    /// A crash right after the commit, before any page was released. The list
    /// was durable before the commit, so recovery finds it, sees the relation
    /// is gone, and releases every page exactly once.
    #[test]
    fn list_of_a_committed_drop_is_released_by_recovery() {
        let tmp = TempDir::new().unwrap();
        let relation_oid = Oid(7);
        let (page_id, generation) = {
            let engine = StorageEngine::open(tmp.path(), &StorageConfig::new(tmp.path())).unwrap();
            let page_id = engine.buffer_pool().new_page().unwrap().page_id();
            let generation = engine.buffer_pool().page_generation(page_id).unwrap();
            let cleanup = DropCleanup::open(tmp.path()).unwrap();
            cleanup
                .stage(relation_oid, vec![(page_id, generation)])
                .unwrap();
            assert!(!on_freelist(&engine, page_id));
            (page_id, generation)
        };

        let engine = StorageEngine::open(tmp.path(), &StorageConfig::new(tmp.path())).unwrap();
        let cleanup = DropCleanup::open(tmp.path()).unwrap();
        assert_eq!(
            DropCleanup::stored(tmp.path()),
            vec![(relation_oid, vec![(page_id, generation)])]
        );
        cleanup.resolve(&engine, &|oid| oid != relation_oid);
        assert!(on_freelist(&engine, page_id));
        assert_eq!(cleanup.pending_len(), 0);
        assert!(DropCleanup::stored(tmp.path()).is_empty());

        // A second recovery changes nothing: the page is released once.
        let cleanup = DropCleanup::open(tmp.path()).unwrap();
        cleanup.resolve(&engine, &|oid| oid != relation_oid);
        assert_eq!(
            engine
                .page_allocator()
                .lock()
                .freelist()
                .iter()
                .filter(|page| **page == page_id)
                .count(),
            1
        );
    }

    /// The DROP staged its list and then never committed — its process died
    /// first, or the commit failed. The relation is still live and so are its
    /// pages: the list is discarded, not released.
    #[test]
    fn list_of_a_drop_that_did_not_commit_is_discarded() {
        let tmp = TempDir::new().unwrap();
        let relation_oid = Oid(7);
        let page_id = {
            let engine = StorageEngine::open(tmp.path(), &StorageConfig::new(tmp.path())).unwrap();
            let (_cleanup, page_id) = stage_one(&engine, relation_oid);
            page_id
        };

        let engine = StorageEngine::open(tmp.path(), &StorageConfig::new(tmp.path())).unwrap();
        let cleanup = DropCleanup::open(tmp.path()).unwrap();
        assert_eq!(cleanup.pending_len(), 1);
        cleanup.resolve(&engine, &|oid| oid == relation_oid);
        assert!(
            !on_freelist(&engine, page_id),
            "a live relation's page must never be released"
        );
        assert_eq!(cleanup.pending_len(), 0);
        assert!(DropCleanup::stored(tmp.path()).is_empty());
    }

    /// Only part of a list was released before the crash. The page reused
    /// since is left to its new tenant; the rest is released.
    #[test]
    fn recovery_releases_what_is_left_and_spares_reused_pages() {
        let tmp = TempDir::new().unwrap();
        let relation_oid = Oid(7);
        let (reused, kept, old_generation) = {
            let engine = StorageEngine::open(tmp.path(), &StorageConfig::new(tmp.path())).unwrap();
            let reused = engine.buffer_pool().new_page().unwrap().page_id();
            let kept = engine.buffer_pool().new_page().unwrap().page_id();
            let old_generation = engine.buffer_pool().page_generation(reused).unwrap();
            let kept_generation = engine.buffer_pool().page_generation(kept).unwrap();
            let cleanup = DropCleanup::open(tmp.path()).unwrap();
            cleanup
                .stage(
                    relation_oid,
                    vec![(reused, old_generation), (kept, kept_generation)],
                )
                .unwrap();
            // The crash came after `reused` was released; another relation
            // has it now.
            engine.page_allocator().lock().free_page(reused).unwrap();
            let tenant = engine.buffer_pool().new_page().unwrap();
            assert_eq!(tenant.page_id(), reused);
            drop(tenant);
            (reused, kept, old_generation)
        };

        let engine = StorageEngine::open(tmp.path(), &StorageConfig::new(tmp.path())).unwrap();
        let cleanup = DropCleanup::open(tmp.path()).unwrap();
        cleanup.resolve(&engine, &|oid| oid != relation_oid);
        assert!(on_freelist(&engine, kept));
        assert!(
            !on_freelist(&engine, reused),
            "the reused page belongs to its new tenant"
        );
        assert_ne!(
            engine.buffer_pool().page_generation(reused),
            Some(old_generation)
        );
        assert_eq!(cleanup.pending_len(), 0);
    }

    /// A list that cannot be made durable must not be staged: the DROP would
    /// otherwise commit with nothing naming its pages.
    #[test]
    fn unstorable_list_is_not_staged() {
        let tmp = TempDir::new().unwrap();
        let engine = StorageEngine::open(tmp.path(), &StorageConfig::new(tmp.path())).unwrap();
        let page_id = engine.buffer_pool().new_page().unwrap().page_id();
        let generation = engine.buffer_pool().page_generation(page_id).unwrap();
        let cleanup = DropCleanup::open(tmp.path()).unwrap();
        // A directory where the atomic write puts its temp file.
        let blocker = pg_storage::io::atomic_temp_path(&DropCleanup::path(tmp.path()));
        std::fs::create_dir(&blocker).unwrap();
        assert!(cleanup.stage(Oid(7), vec![(page_id, generation)]).is_err());
        assert_eq!(cleanup.pending_len(), 0, "the failed list is not kept");
        assert!(!on_freelist(&engine, page_id));
    }

    /// An aborted DROP forgets its list on the spot.
    #[test]
    fn unstaged_list_is_gone() {
        let tmp = TempDir::new().unwrap();
        let engine = StorageEngine::open(tmp.path(), &StorageConfig::new(tmp.path())).unwrap();
        let (cleanup, page_id) = stage_one(&engine, Oid(7));
        cleanup.unstage(Oid(7));
        assert_eq!(cleanup.pending_len(), 0);
        assert!(DropCleanup::stored(tmp.path()).is_empty());
        // A later release, for any other DROP, cannot reach the page.
        cleanup.release(&engine, "later DROP");
        assert!(!on_freelist(&engine, page_id));
    }

    #[test]
    fn unreadable_memo_starts_empty_and_never_blocks_open() {
        let tmp = TempDir::new().unwrap();
        std::fs::create_dir_all(tmp.path().join("meta")).unwrap();
        std::fs::write(DropCleanup::path(tmp.path()), b"PGDP not a frame").unwrap();
        assert_eq!(DropCleanup::open(tmp.path()).unwrap().pending_len(), 0);

        let engine = StorageEngine::open(tmp.path(), &StorageConfig::new(tmp.path())).unwrap();
        let cleanup = DropCleanup::open(tmp.path()).unwrap();
        cleanup.resolve(&engine, &|_| false);
        assert_eq!(
            DropCleanup::open(tmp.path()).unwrap().pending_len(),
            0,
            "recovery replaces the damaged file"
        );
    }

    #[test]
    fn page_memo_holds_a_large_table() {
        // Two million pages (16 GB): PageIds below 2^21, generations at a WAL
        // offset past 1 TiB.
        let pages: Vec<(u64, u64)> = (0..2_000_000u64)
            .map(|i| (i + 1, (1u64 << 40) + 0x1234_5678 + i))
            .collect();
        let lists = vec![StoredList {
            relation_oid: 7,
            pages: pages.clone(),
        }];
        let bytes = DROP_PAGE_FRAME.encode(&lists).unwrap();
        let decoded = DROP_PAGE_FRAME.decode::<Vec<StoredList>>(&bytes).unwrap();
        assert_eq!(decoded[0].pages, pages);
    }
}
