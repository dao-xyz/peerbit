//! Exercise the real OS lease, unclean shutdown and replay, without sleeps.
use super::{JournalWriter, WriterError};
use crate::durability::{DurabilityOperationKind, DurabilityPhase::*};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::process::ExitStatusExt;
use std::process::{Command, Stdio};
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
    let dir = std::path::PathBuf::from(dir);
    let point = std::env::var(POINT).unwrap();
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

#[test]
fn kill_and_recover_with_exclusive_ownership() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("peerbit-writer-{}-{nonce}", std::process::id()));
    for point in ["prepare", "replay", "finish", "verify", "verify"] {
        let mut worker = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "durability::writer::crash::child",
                "--ignored",
                "--nocapture",
            ])
            .env(DIRECTORY, &dir)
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
        let busy = JournalWriter::open(&dir, b"program", "domain", |_| Ok(()));
        let _stdin = worker.stdin.take(); // wait() must not close the pipe before SIGKILL.
        worker.kill().unwrap();
        assert_eq!(worker.wait().unwrap().signal(), Some(9));
        assert!(matches!(busy, Err(WriterError::Busy)), "{point}");
    }
    std::fs::remove_dir_all(dir).unwrap();
}
