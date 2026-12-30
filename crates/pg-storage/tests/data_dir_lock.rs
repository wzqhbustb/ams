//! Exclusive data-directory lock acceptance.
//!
//! The kernel owns the lock; the diagnostic `lock` file is never deleted.
//! A foreign holder makes `StorageEngine::open` fail cleanly, a clean close
//! leaves the file in place while allowing reopen, and the crash-only release
//! method simulates SIGKILL without running any other engine cleanup.

use pg_storage::config::StorageConfig;
use pg_storage::engine::StorageEngine;
use pg_storage::error::StorageError;
use tempfile::TempDir;

fn open(tmp: &TempDir) -> pg_storage::error::Result<StorageEngine> {
    StorageEngine::open(tmp.path(), &StorageConfig::new(tmp.path()))
}

#[test]
fn live_engine_second_open_is_rejected() {
    let tmp = TempDir::new().unwrap();
    let engine = open(&tmp).unwrap();
    let err = open(&tmp).unwrap_err();
    match err {
        StorageError::InvalidOperation(msg) => {
            assert!(msg.contains("in this process"), "{msg}");
            assert!(msg.contains("close the existing engine"), "{msg}");
        }
        other => panic!("expected InvalidOperation, got {other:?}"),
    }
    drop(engine);
    assert!(open(&tmp).is_ok());
}

#[test]
fn clean_close_leaves_the_file_and_allows_reopen() {
    let tmp = TempDir::new().unwrap();
    let first = open(&tmp).unwrap();
    drop(first);
    assert!(tmp.path().join("lock").exists());
    let second = open(&tmp).unwrap();
    drop(second);
    assert!(tmp.path().join("lock").exists());
}

#[test]
fn release_then_forget_allows_reopen_without_other_cleanup() {
    let tmp = TempDir::new().unwrap();
    let engine = open(&tmp).unwrap();
    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);
    assert!(tmp.path().join("lock").exists());
    let _reopened = open(&tmp).unwrap();
}
