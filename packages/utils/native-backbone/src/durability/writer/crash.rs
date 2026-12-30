//! Exercise the real OS lease, unclean shutdown and replay, without sleeps.
use super::{JournalWriter, Replay, WriterError};
use crate::durability::{DurabilityOperationKind, DurabilityPhase::*};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const DIRECTORY: &str = "PEERBIT_WRITER_CRASH_DIRECTORY";
const POINT: &str = "PEERBIT_WRITER_CRASH_POINT";

fn await_kill() -> ! {
    println!("writer-ready");
    std::io::stdout().flush().unwrap();
    // If the parent exits early its pipe closes; never leave an orphan waiting.
    let _ = std::io::stdin().read_exact(&mut [0]);
    panic!("expected process death");
}

#[test]
#[ignore = "subprocess fixture"]
fn child() {
    let Some(dir) = std::env::var_os(DIRECTORY) else {
        return;
    };
    let dir = PathBuf::from(dir);
    let point = std::env::var(POINT).unwrap();
    if let Some(target) = point.strip_prefix("rotate-") {
        let mut writer = JournalWriter::create(&dir, b"program", "domain", 65536).unwrap();
        append(&mut writer, 1);
        let token = writer.checkpoint_token().unwrap();
        writer
            .rotate_with(&token, b"snapshot", |stage| {
                if stage == target {
                    await_kill();
                }
                Ok(())
            })
            .unwrap();
        panic!("missing rotation boundary: {target}");
    }
    if point == "prepare" {
        let mut writer = JournalWriter::create(&dir, b"program", "domain", 65536).unwrap();
        writer
            .prepare(1, "tx", DurabilityOperationKind::Append, [7; 32], b"data")
            .unwrap();
        assert_eq!(writer.last_lsn(), 1);
        await_kill();
    }

    let mut phases = Vec::new();
    let mut writer = JournalWriter::open(&dir, b"program", "domain", |record| {
        assert_eq!(record.transaction_id, "tx");
        assert_eq!(record.tx_sequence, 1);
        assert_eq!(record.plan_digest, [7; 32]);
        assert_eq!(record.record_lsn, phases.len() as u64 + 1);
        phases.push(record.phase);
        if record.phase == DurablePrepared {
            assert_eq!(record.payload, b"data");
            if point == "replay" {
                await_kill()
            }
        }
        Ok(())
    })
    .unwrap();
    if point == "finish" {
        assert_eq!(phases, [DurablePrepared]);
        writer.finish(1, "tx", [7; 32]).unwrap();
        assert_eq!(writer.last_lsn(), 5);
        await_kill();
    }
    assert_eq!(point, "verify");
    assert_eq!(
        phases,
        [DurablePrepared, NativeApplied, Published, Committed, Clean]
    );
    assert_eq!(writer.last_lsn(), 5);
    await_kill();
}

fn fresh_dir() -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("peerbit-writer-{}-{nonce}-{n}", std::process::id()))
}

fn kill_at(dir: &Path, point: &str) {
    let mut worker = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "durability::writer::crash::child",
            "--ignored",
            "--nocapture",
        ])
        .env(DIRECTORY, dir)
        .env(POINT, point)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = worker.stdout.take().unwrap();
    let (send, ready) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if line.ends_with("writer-ready") {
                let _ = send.send(());
                break;
            }
        }
    });
    if let Err(e) = ready.recv_timeout(Duration::from_secs(30)) {
        let _ = worker.kill();
        panic!("{point}: {e}; child status {:?}", worker.wait());
    }
    let busy = JournalWriter::open_with_checkpoint(dir, b"program", "domain", |_| Ok(()));
    let _stdin = worker.stdin.take(); // wait() must not close the pipe before SIGKILL.
    worker.kill().unwrap();
    assert_eq!(worker.wait().unwrap().signal(), Some(9));
    assert!(matches!(busy, Err(WriterError::Busy)), "{point}");
}

#[test]
fn kill_and_recover_with_exclusive_ownership() {
    let dir = fresh_dir();
    for point in ["prepare", "replay", "finish", "verify", "verify"] {
        kill_at(&dir, point);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

fn append(writer: &mut JournalWriter, seq: u64) {
    let id = format!("{seq}:tx");
    let digest = [seq as u8; 32];
    writer
        .prepare(
            seq,
            &id,
            DurabilityOperationKind::Append,
            digest,
            &[seq as u8],
        )
        .unwrap();
    writer.finish(seq, &id, digest).unwrap();
}

fn recovered(dir: &Path, switched: bool, latest: u64) -> JournalWriter {
    let mut snapshot = false;
    let mut through = 0;
    let writer = JournalWriter::open_with_checkpoint(dir, b"program", "domain", |event| {
        match event {
            Replay::Checkpoint { payload, .. } => {
                assert_eq!(through, 0);
                assert_eq!(payload, b"snapshot");
                snapshot = true;
                through = 5;
            }
            Replay::Record(record) => {
                through += 1;
                assert_eq!(record.record_lsn, through);
                if record.phase == DurablePrepared {
                    assert_eq!(record.payload, [record.tx_sequence as u8]);
                }
            }
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(snapshot, switched);
    assert_eq!(through, latest * 5);
    assert_eq!(writer.last_lsn(), through);
    assert!(writer.pending().is_none());
    writer
}

#[test]
fn kill_during_rotation_preserves_one_authority_and_allows_append() {
    for (point, switched) in [
        ("slot-synced", false),
        ("before-rename", false),
        ("after-rename", true),
        ("published", true),
    ] {
        let dir = fresh_dir();
        kill_at(&dir, &format!("rotate-{point}"));
        append(&mut recovered(&dir, switched, 1), 2);
        drop(recovered(&dir, switched, 2));
        std::fs::remove_dir_all(dir).unwrap();
    }
}
