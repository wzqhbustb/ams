//! Phase E Stage 3: kernel-backed data-directory locking.

use pg_engine::{Engine, EngineConfig};

fn open(dir: &std::path::Path) -> Engine {
    Engine::open(dir, EngineConfig::new(dir)).expect("open test engine")
}

#[test]
fn live_engine_rejects_second_open_and_crash_release_allows_reopen() {
    let tmp = tempfile::TempDir::new().unwrap();
    let engine = open(tmp.path());
    let error = match Engine::open(tmp.path(), EngineConfig::new(tmp.path())) {
        Ok(_) => panic!("second open unexpectedly succeeded"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("in this process"), "{error}");

    engine.release_data_dir_lock_for_test();
    std::mem::forget(engine);
    let reopened = open(tmp.path());
    assert!(tmp.path().join("lock").exists());
    drop(reopened);
    assert!(tmp.path().join("lock").exists());
}

const CHILD_SCENARIO: &str = "PG_RUST_DIR_LOCK_SCENARIO";
const CHILD_DIR: &str = "PG_RUST_DIR_LOCK_DIR";

#[test]
#[ignore = "manual SIGTERM/SIGKILL matrix"]
fn subprocess_crash_reopens() {
    if let Ok(scenario) = std::env::var(CHILD_SCENARIO) {
        let scenario = scenario.parse::<u8>().unwrap();
        let dir = std::env::var_os(CHILD_DIR).unwrap();
        let dir = std::path::PathBuf::from(dir);
        let engine = open(&dir);
        let _txn = match scenario {
            0 => None,
            1 => {
                engine.exec(None, "CREATE TABLE t (id INT8)").unwrap();
                engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();
                None
            }
            2 => {
                engine.exec(None, "CREATE TABLE t (id INT8)").unwrap();
                engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();
                let txn = engine.begin_txn().unwrap();
                engine.exec(Some(&txn), "INSERT INTO t VALUES (8)").unwrap();
                Some(txn)
            }
            3 => {
                engine.exec(None, "CREATE TABLE t (id INT8)").unwrap();
                engine.exec(None, "INSERT INTO t VALUES (7)").unwrap();
                engine.create_index(None, "t", "id").unwrap();
                None
            }
            other => panic!("unknown crash scenario {other}"),
        };
        // Scenario 2 keeps `_txn` alive across the ready marker and the sleep,
        // so the signal really hits an engine with an in-flight transaction.
        std::fs::write(dir.join("ready"), b"1").unwrap();
        std::thread::sleep(std::time::Duration::from_secs(60));
        return;
    }

    for scenario in 0..4 {
        for signal in [libc::SIGKILL, libc::SIGTERM] {
            run_crash_scenario(scenario, signal);
        }
    }
}

/// CI smoke for the core Stage 3 guarantee: no manual lock-file cleanup.
#[test]
fn sigterm_and_sigkill_reopen_without_lock_cleanup() {
    for signal in [libc::SIGKILL, libc::SIGTERM] {
        run_crash_scenario(1, signal);
    }
}

fn run_crash_scenario(scenario: u8, signal: i32) {
    let tmp = tempfile::TempDir::new().unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "subprocess_crash_reopens",
            "--nocapture",
        ])
        .env(CHILD_SCENARIO, scenario.to_string())
        .env(CHILD_DIR, tmp.path())
        .spawn()
        .unwrap();
    let ready = tmp.path().join("ready");
    for _ in 0..600 {
        if ready.exists() {
            break;
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("crash child exited before becoming ready: {status}");
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(ready.exists(), "crash child did not become ready");
    let error = match Engine::open(tmp.path(), EngineConfig::new(tmp.path())) {
        Ok(_) => panic!("a second process unexpectedly opened the live data directory"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("already in use"), "{error}");
    unsafe { libc::kill(child.id() as i32, signal) };
    let _ = child.wait().unwrap();

    let engine = open(tmp.path());
    assert!(tmp.path().join("lock").exists());
    if scenario > 0 {
        assert_eq!(
            engine
                .exec(None, "SELECT * FROM t")
                .map(|result| match result {
                    pg_engine::QueryResult::Rows { rows, .. } => rows.len(),
                    other => panic!("unexpected result {other:?}"),
                })
                .unwrap(),
            1
        );
    }
}
