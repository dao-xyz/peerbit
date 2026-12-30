use super::*;
use std::sync::atomic::{AtomicU64, Ordering};
use DurabilityOperationKind::Append;
use WriterError::*;

pub(super) struct Temp(pub(super) PathBuf);
impl Temp {
    pub(super) fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "peerbit-rust-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&dir).unwrap();
        Self(dir.join("program"))
    }
    fn create(&self, limit: u64) -> JournalWriter {
        JournalWriter::create(&self.0, b"p", "d", limit).unwrap()
    }
    fn open(&self) -> Result<JournalWriter, WriterError> {
        JournalWriter::open(&self.0, b"p", "d", |_| Ok(()))
    }
    fn bytes(&self) -> Vec<u8> {
        fs::read(self.0.join(JOURNAL)).unwrap()
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        fs::remove_dir_all(self.0.parent().unwrap()).unwrap()
    }
}

#[test]
fn incremental_prefixes_match_full_scan_even_across_reopen() {
    let d = Temp::new();
    let mut w = d.create(1 << 20);
    for n in 1..=12 {
        let id = format!("tx-{n}");
        for prepare in [true, false] {
            let result = if prepare {
                w.prepare(n, &id, Append, [n as u8; 32], &vec![42; n as usize * 101])
            } else {
                w.finish(n, &id, [n as u8; 32])
            }
            .unwrap();
            let bytes = d.bytes();
            let full =
                scan_journal(&bytes, &context(b"p", "d", result.writer_epoch).unwrap()).unwrap();
            assert_eq!(full.last_record_lsn, w.last_lsn());
            assert_eq!(result.end_offset, bytes.len() as u64);
            assert_eq!(result.phase, full.records.last().unwrap().phase);
            assert_eq!(full.valid_length, bytes.len());
            if n % 4 == 0 {
                drop(w);
                let mut seen = vec![];
                w = JournalWriter::open(&d.0, b"p", "d", |r| {
                    seen.push(r.clone());
                    Ok(())
                })
                .unwrap();
                assert_eq!(seen, full.records);
            }
        }
    }
}

#[test]
fn drop_releases_lease_even_with_an_inherited_descriptor() {
    let d = Temp::new();
    let w = d.create(8192);
    // A concurrent process spawn can hold the open file description from
    // fork until exec, even with close-on-exec. Model it without a race.
    let inherited = w.directory.dir.try_clone().unwrap();
    assert!(matches!(d.open(), Err(Busy)));
    drop(w);
    let successor = d.open().unwrap();
    drop(inherited);
    assert!(matches!(d.open(), Err(Busy)));
    drop(successor);
}

#[test]
fn rejects_stale_identity_and_sequence_without_advancing() {
    let d = Temp::new();
    let mut w = d.create(8192);
    w.prepare(2, "t", Append, [1; 32], b"x").unwrap();
    assert!(matches!(
        w.prepare(3, "u", Append, [0; 32], b""),
        Err(Pending)
    ));
    for (n, id, digest) in [(1, "t", 1), (2, "u", 1), (2, "t", 0)] {
        assert!(matches!(
            w.finish(n, id, [digest; 32]),
            Err(WrongTransaction)
        ));
    }
    assert_eq!(w.last_lsn(), 1);
    w.finish(2, "t", [1; 32]).unwrap();
    drop(w);
    let mut w = d.open().unwrap();
    let bytes = d.bytes();
    for (n, id) in [(1, "u"), (2, "u"), (3, "t")] {
        assert!(matches!(
            w.prepare(n, id, Append, [2; 32], b""),
            Err(Journal(_))
        ));
    }
    assert_eq!(d.bytes(), bytes);
    let receipt = w.prepare(3, "u", Append, [2; 32], b"ok").unwrap();
    assert_eq!(receipt.writer_epoch, 2);
    assert_eq!(receipt.last_lsn, 6);
}

fn sample(d: &Temp) -> Vec<u8> {
    let mut w = d.create(8192);
    w.prepare(1, "t", Append, [7; 32], b"x").unwrap();
    w.finish(1, "t", [7; 32]).unwrap();
    d.bytes()
}

#[test]
fn reserves_entire_decision_before_preparing() {
    let exact = sample(&Temp::new()).len() as u64;
    let d = Temp::new();
    let mut w = d.create(exact);
    assert!(matches!(
        w.prepare(1, "t", Append, [7; 32], b"xx"),
        Err(Full)
    ));
    assert!(d.bytes().is_empty());
    w.prepare(1, "t", Append, [7; 32], b"x").unwrap();
    drop(w);
    let mut w = d.open().unwrap();
    assert_eq!(w.finish(1, "t", [7; 32]).unwrap().end_offset, exact);
    assert!(matches!(w.prepare(2, "u", Append, [0; 32], b""), Err(Full)));
    assert_eq!(d.bytes().len() as u64, exact);
}

#[test]
fn repairs_only_incomplete_suffix_and_resumes_at_next_phase() {
    let bytes = sample(&Temp::new());
    let mut at = 0;
    for have in 0..5 {
        let len = read_u32_at(&bytes[at..], 12) as usize;
        for extra in [0, 5, HEADER_LENGTH + 1, len - 1] {
            let d = Temp::new();
            drop(d.create(8192));
            fs::write(d.0.join(JOURNAL), &bytes[..at + extra]).unwrap();
            let mut w = d.open().unwrap();
            assert_eq!(d.bytes(), bytes[..at]);
            assert_eq!(w.last_lsn(), have);
            if have > 0 {
                assert_eq!(w.pending(), Some("t"));
                assert_eq!(w.finish(1, "t", [7; 32]).unwrap().last_lsn, 5);
                drop(w);
                assert_eq!(d.open().unwrap().pending(), None);
            } else {
                assert_eq!(w.pending(), None)
            }
        }
        at += len;
    }
}

#[test]
fn failed_write_or_sync_fences_writer_until_reopen() {
    for whole in [false, true] {
        let d = Temp::new();
        let mut w = d.create(8192);
        let r = w.record(1, "t", Append, [7; 32]);
        let frame = encode_journal_frame(&r).unwrap();
        let result = w.persist_with(&frame, &r, |file, bytes| {
            file.write_all(if whole { bytes } else { &bytes[..17] })?;
            Err(io::Error::other("injected failure"))
        });
        assert!(matches!(result, Err(OutcomeUnknown(_))));
        assert_eq!(w.last_lsn(), 0);
        assert!(matches!(
            w.prepare(2, "u", Append, [0; 32], b""),
            Err(Poisoned)
        ));
        assert!(matches!(w.finish(1, "t", [7; 32]), Err(Poisoned)));
        drop(w);
        let w = d.open().unwrap();
        assert_eq!(w.pending(), whole.then_some("t"));
    }
}

#[test]
fn rejects_corruption_or_rejected_redo_without_repairing() {
    let d = Temp::new();
    let bytes = sample(&d);
    let meta = fs::read(d.0.join(META)).unwrap();
    assert!(JournalWriter::open(&d.0, b"p", "d", |_| Err(io::Error::other("bad redo"))).is_err());
    for index in [0, HEADER_LENGTH + 1, bytes.len() - 1] {
        let mut bad = bytes.clone();
        bad[index] ^= 1;
        fs::write(d.0.join(JOURNAL), &bad).unwrap();
        assert!(matches!(d.open(), Err(Journal(_))));
        assert_eq!(d.bytes(), bad);
    }
    assert_eq!(fs::read(d.0.join(META)).unwrap(), meta);
}

#[test]
fn namespace_and_physical_files_are_not_silently_adopted() {
    let d = Temp::new();
    drop(d.create(8192));
    assert!(JournalWriter::create(&d.0, b"p", "d", 8192).is_err());
    for (p, domain) in [(b"q", "d"), (b"p", "x")] {
        assert!(matches!(
            JournalWriter::open(&d.0, p, domain, |_| Ok(())),
            Err(InvalidSegment)
        ));
    }
    let mut w = d.open().unwrap();
    fs::rename(d.0.join(JOURNAL), d.0.join("old")).unwrap();
    fs::write(d.0.join(JOURNAL), []).unwrap();
    assert!(matches!(
        w.prepare(1, "t", Append, [7; 32], b"x"),
        Err(InvalidSegment)
    ));
    assert!(matches!(
        w.prepare(1, "t", Append, [7; 32], b"x"),
        Err(Poisoned)
    ));
    drop(w);
    fs::remove_file(d.0.join(JOURNAL)).unwrap();
    assert!(d.open().is_err());
    assert!(!d.0.join(JOURNAL).exists());
}

fn put(w: &mut JournalWriter, n: u64, id: &str) {
    w.prepare(n, id, Append, [n as u8; 32], &n.to_le_bytes())
        .unwrap();
    w.finish(n, id, [n as u8; 32]).unwrap();
}

fn restored(d: &Temp) -> Result<(JournalWriter, Vec<u64>), WriterError> {
    let mut items = Vec::new();
    let w = JournalWriter::open_with_checkpoint(&d.0, b"p", "d", |event| {
        match event {
            Replay::Checkpoint {
                payload,
                last_lsn,
                tx_sequence,
                ..
            } => {
                assert!(items.is_empty());
                for word in payload.chunks_exact(8) {
                    items.push(u64::from_le_bytes(word.try_into().unwrap()))
                }
                assert_eq!(last_lsn, items.len() as u64 * 5);
                assert_eq!(items.last(), Some(&tx_sequence))
            }
            Replay::Record(r) if r.phase == DurabilityPhase::Clean => items.push(r.tx_sequence),
            _ => {}
        }
        Ok(())
    })?;
    Ok((w, items))
}

fn snapshot(w: &mut JournalWriter, n: u64) {
    let t = w.checkpoint_token().unwrap();
    let bytes = (1..=n).flat_map(u64::to_le_bytes).collect::<Vec<_>>();
    w.rotate(&t, &bytes).unwrap();
}

#[test]
fn repeated_rotation_bounds_slots_and_preserves_identity() {
    let d = Temp::new();
    let mut w = d.create(1250);
    for n in 1..=8 {
        let id = if n == 1 {
            "opaque".to_owned()
        } else {
            format!("{n}:item")
        };
        put(&mut w, n, &id);
        assert!(matches!(
            w.prepare(n + 1, "next", Append, [1; 32], b"x"),
            Err(Full)
        ));
        snapshot(&mut w, n);
        assert_eq!(w.validator.by_id.len(), 1);
        assert_eq!(w.validator.id_by_sequence.len(), 1);
        assert!(matches!(w.checkpoint_token(), Err(StaleCheckpoint)));
        assert_eq!(fs::read_dir(&d.0).unwrap().count(), 3);
        drop(w);
        assert!(d.open().is_err());
        let (next, items) = restored(&d).unwrap();
        assert_eq!(items, (1..=n).collect::<Vec<_>>());
        w = next;
        for (seq, id) in [(n, "new"), (n + 1, "opaque"), (n + 1, "1:item")] {
            assert!(w.prepare(seq, id, Append, [2; 32], b"x").is_err())
        }
    }
    put(&mut w, 9, "9:item");
    drop(w);
    assert_eq!(restored(&d).unwrap().1, (1..=9).collect::<Vec<_>>());
}

#[test]
fn rejects_stale_partial_and_pending_checkpoints() {
    let d = Temp::new();
    let mut w = d.create(8192);
    put(&mut w, 1, "1:tx");
    let first = w.checkpoint_token().unwrap();
    assert!(w.rotate(&first, b"").is_err());
    w.prepare(2, "2:tx", Append, [2; 32], b"x").unwrap();
    assert!(matches!(w.rotate(&first, b"old"), Err(Pending)));
    w.finish(2, "2:tx", [2; 32]).unwrap();
    assert!(matches!(w.rotate(&first, b"old"), Err(StaleCheckpoint)));
    let old = w.checkpoint_token().unwrap();
    drop(w);
    let mut w = d.open().unwrap();
    assert!(matches!(w.rotate(&old, b"old"), Err(StaleCheckpoint)));
    snapshot(&mut w, 2);
    drop(w);
    let manifest = fs::read(d.0.join(META)).unwrap();
    assert!(
        JournalWriter::open_with_checkpoint(&d.0, b"p", "d", |_| Err(io::Error::other(
            "rejected state"
        )))
        .is_err()
    );
    assert_eq!(manifest, fs::read(d.0.join(META)).unwrap());
    assert_eq!(restored(&d).unwrap().1, [1, 2]);
}

#[test]
fn checkpoint_is_local_to_one_lease() {
    let d = Temp::new();
    let d2 = Temp::new();
    let mut w = d.create(8192);
    let mut other = d2.create(8192);
    put(&mut w, 1, "1:tx");
    other.prepare(1, "1:tx", Append, [7; 32], b"other").unwrap();
    other.finish(1, "1:tx", [7; 32]).unwrap();
    assert!(matches!(
        w.rotate(&other.checkpoint_token().unwrap(), b"other"),
        Err(StaleCheckpoint)
    ));
    snapshot(&mut w, 1);
}

#[test]
fn bad_manifest_fences_rotation() {
    let d = Temp::new();
    let mut w = d.create(8192);
    put(&mut w, 1, "1:tx");
    let token = w.checkpoint_token().unwrap();
    fs::write(d.0.join(META), b"bad").unwrap();
    assert!(matches!(w.rotate(&token, b"state"), Err(InvalidSegment)));
    assert!(matches!(
        w.prepare(2, "2:tx", Append, [2; 32], b"x"),
        Err(Poisoned)
    ));
}

#[test]
fn corrupt_or_wrong_slot_never_falls_back() {
    let d = Temp::new();
    let mut w = d.create(8192);
    for n in 1..=3 {
        put(&mut w, n, &format!("{n}:tx"));
        snapshot(&mut w, n);
    }
    let active = d.0.join(w.base.journal());
    drop(w);
    let good = fs::read(&active).unwrap();
    let mut bad = good.clone();
    *bad.last_mut().unwrap() ^= 1;
    let manifest = fs::read(d.0.join(META)).unwrap();
    for bytes in [bad, good[..good.len() - 1].to_vec(), d.bytes()] {
        fs::write(&active, &bytes).unwrap();
        assert!(
            JournalWriter::open_with_checkpoint(&d.0, b"p", "d", |_| panic!("untrusted slot"))
                .is_err()
        );
        assert_eq!(fs::read(&active).unwrap(), bytes);
    }
    fs::write(&active, good).unwrap();
    let mut bad = manifest.clone();
    bad[24] ^= 1;
    fs::write(d.0.join(META), bad).unwrap();
    assert!(restored(&d).is_err());
    fs::write(d.0.join(META), manifest).unwrap();
    assert_eq!(restored(&d).unwrap().1, [1, 2, 3])
}

#[test]
fn failed_rotation_fences_until_manifest_recovery() {
    for stage in ["slot-synced", "before-rename", "after-rename"] {
        let d = Temp::new();
        let mut w = d.create(8192);
        put(&mut w, 1, "1:tx");
        snapshot(&mut w, 1);
        put(&mut w, 2, "2:tx");
        let t = w.checkpoint_token().unwrap();
        let state = [1u64.to_le_bytes(), 2u64.to_le_bytes()].concat();
        assert!(w
            .rotate_with(&t, &state, |s| if s == stage {
                Err(io::Error::other("failure"))
            } else {
                Ok(())
            })
            .is_err());
        assert!(matches!(w.checkpoint_token(), Err(Poisoned)));
        assert!(matches!(
            w.prepare(3, "3:tx", Append, [3; 32], b"x"),
            Err(Poisoned)
        ));
        drop(w);
        let (mut w, items) = restored(&d).unwrap();
        assert_eq!(items, [1, 2]);
        assert_eq!(w.base.lsn, if stage == "after-rename" { 10 } else { 5 });
        put(&mut w, 3, "3:tx");
        snapshot(&mut w, 3);
        drop(w);
        assert_eq!(restored(&d).unwrap().1, [1, 2, 3])
    }
}

#[test]
fn torn_suffix_rolls_forward_after_checkpoint() {
    let d = Temp::new();
    let mut w = d.create(8192);
    put(&mut w, 1, "1:tx");
    snapshot(&mut w, 1);
    put(&mut w, 2, "2:tx");
    w.file.set_len(w.end - 1).unwrap();
    drop(w);
    let (mut w, items) = restored(&d).unwrap();
    assert_eq!(items, [1]);
    assert_eq!(w.last_lsn(), 9);
    assert_eq!(w.pending(), Some("2:tx"));
    assert!(matches!(w.checkpoint_token(), Err(Pending)));
    let receipt = w.finish(2, "2:tx", [2; 32]).unwrap();
    assert_eq!(receipt.last_lsn, 10);
    assert_eq!(receipt.generation, 1);
    assert_eq!(receipt.writer_epoch, 2);
    snapshot(&mut w, 2);
    drop(w);
    let (mut w, items) = restored(&d).unwrap();
    assert_eq!(items, [1, 2]);
    w.last_lsn = u64::MAX - 4;
    assert!(matches!(
        w.prepare(3, "3:tx", Append, [3; 32], b"x"),
        Err(Full)
    ));
}
