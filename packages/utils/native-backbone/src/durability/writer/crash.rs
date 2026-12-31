//! Exercise the real OS lease, unclean shutdown and replay, without sleeps.
use super::projection::{tests::signed_block, Change, ProjectionJournal, Table};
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

// Signed EntryV0 referencing signed_block() as its only parent.
const CHILD_CID: &str = "zb2rhYkrskZYS8vzFugGhhUz5mjQ7puDWDmBJ1DGKags1Cm5E";
const CHILD: &[u8] = &[
    0, 0, 0, 115, 0, 0, 0, 0, 0, 32, 0, 0, 0, 234, 74, 108, 99, 226, 156, 82, 10, 190, 245, 80,
    123, 19, 46, 197, 249, 149, 71, 118, 174, 190, 190, 123, 146, 66, 30, 234, 105, 20, 70, 210,
    44, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 120, 1, 0, 0, 0, 49, 0, 0, 0, 122, 98,
    50, 114, 104, 88, 75, 80, 51, 84, 84, 82, 78, 102, 101, 105, 84, 118, 83, 115, 84, 54, 80, 115,
    67, 74, 119, 119, 86, 110, 117, 52, 102, 81, 99, 112, 72, 104, 76, 75, 104, 116, 113, 86, 101,
    78, 104, 49, 80, 0, 0, 0, 0, 6, 0, 0, 0, 0, 1, 0, 0, 0, 97, 0, 0, 0, 0, 1, 0, 1, 0, 0, 0, 0, 0,
    103, 0, 0, 0, 0, 64, 0, 0, 0, 16, 222, 101, 248, 16, 26, 71, 67, 11, 240, 225, 89, 106, 57, 4,
    175, 103, 138, 1, 236, 28, 14, 113, 176, 55, 216, 112, 103, 221, 68, 117, 64, 161, 236, 126,
    88, 17, 95, 163, 85, 55, 223, 197, 67, 232, 41, 254, 43, 43, 158, 43, 128, 88, 32, 84, 169,
    228, 215, 16, 146, 220, 136, 89, 7, 0, 234, 74, 108, 99, 226, 156, 82, 10, 190, 245, 80, 123,
    19, 46, 197, 249, 149, 71, 118, 174, 190, 190, 123, 146, 66, 30, 234, 105, 20, 70, 210, 44, 0,
    0,
];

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
    if let Some(target) = point.strip_prefix("packed-") {
        let mut writer = ProjectionJournal::create(&dir, b"program", "domain", 65536).unwrap();
        let kind = DurabilityOperationKind::Append;
        let (cid, bytes) = signed_block();
        writer
            .commit(
                1,
                "1:tx",
                kind,
                &[
                    Change::Block(cid, &bytes),
                    Change::Put(Table::Document, "k", b"v"),
                ],
            )
            .unwrap();
        writer.rotate_packed().unwrap();
        writer
            .commit(2, "2:tx", kind, &[Change::Block(CHILD_CID, CHILD)])
            .unwrap();
        writer
            .rotate_packed_with(|stage| {
                if stage == target {
                    await_kill();
                }
                Ok(())
            })
            .unwrap();
        panic!("missing packed rotation boundary: {target}");
    }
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

#[test]
fn kill_during_packed_rotation_preserves_acknowledged_blocks() {
    let (cid, bytes) = signed_block();
    for (stage, generation) in [
        ("pack-written", 1),
        ("pack-synced", 1),
        ("before-rename", 1),
        ("after-rename", 2),
        ("published", 2),
    ] {
        let dir = fresh_dir();
        kill_at(&dir, &format!("packed-{stage}"));
        let open = || ProjectionJournal::open(&dir, b"program", "domain").unwrap();
        let mut w = open();
        assert_eq!(w.last_lsn(), 10);
        assert_eq!(w.rows(Table::Document).unwrap().entries()["k"], b"v");
        assert_eq!(w.blocks().unwrap().entries()[cid], bytes, "{stage}");
        let pack = dir.join("blocks.pack");
        assert_eq!(w.blocks().unwrap().entries()[CHILD_CID], CHILD, "{stage}");
        let both = [bytes.as_slice(), CHILD].concat();
        let expected = if generation == 1 { &bytes } else { &both };
        assert_eq!(&std::fs::read(&pack).unwrap(), expected, "{stage}");
        let receipt = w
            .commit(
                3,
                "3:tx",
                DurabilityOperationKind::Append,
                &[Change::Delete(Table::Document, "k")],
            )
            .unwrap();
        assert_eq!(receipt.generation, generation, "{stage}");
        w.rotate_packed().unwrap();
        drop(w);
        // Either the inline suffix was packed on retry, or the published
        // prefix was retained. Neither path should append another copy.
        assert_eq!(std::fs::read(&pack).unwrap(), both);
        let w = open();
        assert_eq!(w.last_lsn(), 15);
        assert!(w.rows(Table::Document).unwrap().entries().is_empty());
        assert_eq!(w.blocks().unwrap().entries()[cid], bytes);
        assert_eq!(w.graph().unwrap().heads(None), [CHILD_CID]);
        drop(w);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
