use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use sqlitefs_core::chunk::sha256;
use sqlitefs_core::{FsConfig, SqliteFs};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_db_path(label: &str) -> std::path::PathBuf {
    let id = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "sqlitefs_chaos_{}_{}_{}.db",
        label,
        std::process::id(),
        id
    ))
}

fn cleanup_db(path: &Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
}

fn bin_path() -> &'static str {
    env!("CARGO_BIN_EXE_sqlite-virtiofsd")
}

fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn sigkill_chaos_mid_write_storm_preserves_checkpoints_and_fsck() {
    let db = temp_db_path("writes");
    cleanup_db(&db);
    let mut checkpoints: Vec<(u64, String)> = Vec::new();

    for round in 1..=5 {
        let mut child = Command::new(bin_path())
            .args(["chaos-worker", "--db"])
            .arg(&db)
            .args(["--mode", "writes"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn chaos-worker writes");

        let stdout = child.stdout.take().unwrap();
        let mut reader = BufReader::new(stdout);
        let mut seen_this_round = 0usize;
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap() > 0 {
            if let Some(rest) = line.strip_prefix("CHECKPOINT ") {
                let mut parts = rest.split_whitespace();
                let seq: u64 = parts.next().unwrap().parse().unwrap();
                let hex = parts.next().unwrap().to_string();
                checkpoints.push((seq, hex));
                seen_this_round += 1;
                if seen_this_round >= 3 {
                    break;
                }
            }
            line.clear();
        }
        assert!(seen_this_round >= 3, "round {round} produced too few checkpoints");

        // Let the worker enter the dirty write-back storm before SIGKILL.
        std::thread::sleep(Duration::from_millis(8 + round * 3));
        let _ = child.kill();
        let _ = child.wait();

        // Reopen DB after SIGKILL: fsck MUST pass and every synced checkpoint MUST match SHA-256.
        let fs = SqliteFs::open(&db, FsConfig::default()).expect("reopen after SIGKILL");
        let report = fs.fsck().expect("fsck after SIGKILL");
        assert!(
            report.ok,
            "round {round} fsck failed: {:?}",
            report.errors
        );
        for (seq, expected_hex) in &checkpoints {
            let data = fs
                .read_file(&format!("/chk_{seq}.bin"))
                .unwrap_or_else(|e| panic!("round {round} missing /chk_{seq}.bin: {e}"));
            let actual_hex = to_hex(&sha256(&data));
            assert_eq!(
                &actual_hex, expected_hex,
                "round {round} checksum mismatch for /chk_{seq}.bin"
            );
        }
    }

    assert!(checkpoints.len() >= 15);
    cleanup_db(&db);
}

#[test]
fn sigkill_chaos_mid_snapshot_storm_preserves_fsck() {
    let db = temp_db_path("snapshots");
    cleanup_db(&db);

    for round in 1..=5 {
        let mut child = Command::new(bin_path())
            .args(["chaos-worker", "--db"])
            .arg(&db)
            .args(["--mode", "snapshots"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn chaos-worker snapshots");

        let stdout = child.stdout.take().unwrap();
        let mut reader = BufReader::new(stdout);
        let mut seen = 0usize;
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap() > 0 {
            if line.starts_with("SNAP_STEP ") {
                seen += 1;
                if seen >= 4 {
                    break;
                }
            }
            line.clear();
        }
        assert!(seen >= 4, "round {round} produced too few snap steps");

        std::thread::sleep(Duration::from_millis(5 + round * 4));
        let _ = child.kill();
        let _ = child.wait();

        let fs = SqliteFs::open(&db, FsConfig::default()).expect("reopen after snapshot SIGKILL");
        let report = fs.fsck().expect("fsck after snapshot SIGKILL");
        assert!(
            report.ok,
            "round {round} snapshot fsck failed: {:?}",
            report.errors
        );
    }

    cleanup_db(&db);
}

#[test]
fn cli_fsck_and_backup_roundtrip() {
    let db = temp_db_path("cli_src");
    let bak = temp_db_path("cli_bak");
    let src_file = temp_db_path("cli_payload");
    cleanup_db(&db);
    cleanup_db(&bak);
    std::fs::write(&src_file, b"operational polish payload").unwrap();

    let status = Command::new(bin_path())
        .args(["put", "--db"])
        .arg(&db)
        .args(["--from"])
        .arg(&src_file)
        .args(["--to", "/hello.txt"])
        .status()
        .unwrap();
    assert!(status.success());

    let status = Command::new(bin_path())
        .args(["snapshot", "create", "--db"])
        .arg(&db)
        .args(["v1"])
        .status()
        .unwrap();
    assert!(status.success());

    let status = Command::new(bin_path())
        .args(["backup", "--db"])
        .arg(&db)
        .args(["--to"])
        .arg(&bak)
        .status()
        .unwrap();
    assert!(status.success());

    for target in [&db, &bak] {
        let out = Command::new(bin_path())
            .args(["fsck", "--db"])
            .arg(target)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "fsck failed for {}: {}",
            target.display(),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(String::from_utf8_lossy(&out.stdout).contains("FSCK OK"));
    }

    let _ = std::fs::remove_file(&src_file);
    cleanup_db(&db);
    cleanup_db(&bak);
}
