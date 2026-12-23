//! Exclusive data-directory lock backed by the operating system.
//!
//! The held file descriptor owns the mutual exclusion. The kernel releases it
//! when the process exits, including SIGKILL, so crash recovery never depends
//! on deleting a stale lock file. On the supported Linux and macOS local
//! filesystems, independently opened descriptors conflict even within one
//! process; network-filesystem locking semantics are unsupported.
//!
//! The `lock` file itself is diagnostic only: it records `pid=<n>` and is never
//! removed, including during normal `Drop`. The recorded pid may be stale; the
//! kernel file lock, not the file's existence or contents, is authoritative.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;

use crate::error::{Result, StorageError};

/// Lock file name inside the data directory.
pub(crate) const LOCK_FILE_NAME: &str = "lock";

/// Held for the lifetime of a [`StorageEngine`](crate::engine::StorageEngine).
#[derive(Debug)]
pub(crate) struct DataDirLock {
    _file: File,
}

impl DataDirLock {
    /// Acquire the directory lock, or fail with an actionable error.
    pub(crate) fn acquire(data_dir: &Path) -> Result<Self> {
        let path = data_dir.join(LOCK_FILE_NAME);
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(StorageError::Io)?;
        match file.try_lock() {
            Ok(()) => {
                file.set_len(0).map_err(StorageError::Io)?;
                writeln!(file, "pid={}", std::process::id()).map_err(StorageError::Io)?;
                Ok(Self { _file: file })
            }
            Err(std::fs::TryLockError::WouldBlock) => {
                let holder = std::fs::read_to_string(&path).unwrap_or_default();
                let message = if holder_pid(&holder) == Some(std::process::id()) {
                    format!(
                        "data directory {} is already open in this process (lock file {}); \
                         close the existing engine before reopening it",
                        data_dir.display(),
                        path.display()
                    )
                } else {
                    let holder = holder.trim();
                    format!(
                        "data directory {} is already in use (lock file {} held by {}); \
                         the file lock is authoritative and the recorded pid may be stale",
                        data_dir.display(),
                        path.display(),
                        if holder.is_empty() {
                            "an unknown process".to_string()
                        } else {
                            holder.to_string()
                        },
                    )
                };
                Err(StorageError::InvalidOperation(message))
            }
            Err(std::fs::TryLockError::Error(error)) => Err(StorageError::Io(error)),
        }
    }

    /// Simulate a process crash in tests: release only the kernel file lock,
    /// leaving every other engine subsystem untouched.
    #[cfg(any(test, feature = "test-harness"))]
    pub(crate) fn release(&self) {
        self._file
            .unlock()
            .expect("failed to release the data-directory file lock");
    }

    #[cfg(not(any(test, feature = "test-harness")))]
    #[allow(dead_code)]
    pub(crate) fn release(&self) {}
}

/// Parse the `pid=<n>` line written by [`DataDirLock::acquire`].
fn holder_pid(contents: &str) -> Option<u32> {
    contents.trim().strip_prefix("pid=")?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn second_acquire_same_process_is_rejected_until_release() {
        let tmp = tempfile::TempDir::new().unwrap();
        let first = DataDirLock::acquire(tmp.path()).unwrap();
        let error = DataDirLock::acquire(tmp.path()).unwrap_err();
        assert!(error.to_string().contains("in this process"), "{error}");
        first.release();
        assert!(DataDirLock::acquire(tmp.path()).is_ok());
    }

    #[test]
    fn foreign_pid_lock_file_is_rejected_with_instructions() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let first = DataDirLock::acquire(dir).unwrap();
        std::fs::write(
            dir.join(LOCK_FILE_NAME),
            format!("pid={}", std::process::id() + 1_000_000),
        )
        .unwrap();
        let err = DataDirLock::acquire(dir).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("already in use"), "{msg}");
        assert!(msg.contains("file lock is authoritative"), "{msg}");
        drop(first);
        assert!(DataDirLock::acquire(dir).is_ok());
    }

    #[test]
    fn lock_file_survives_normal_drop() {
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join(LOCK_FILE_NAME);
        let first = DataDirLock::acquire(tmp.path()).unwrap();
        drop(first);
        assert!(path.exists());
        let second = DataDirLock::acquire(tmp.path()).unwrap();
        drop(second);
        assert!(path.exists());
    }
}
