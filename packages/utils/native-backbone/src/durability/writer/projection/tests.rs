use super::*;
use crate::durability::writer::tests::Temp;
use Change::{Block, Delete, Put};
use DurabilityOperationKind::{Append, Batch};
use Table::{Coordinate, Document, Host, Reference, Signer};

fn open(d: &Temp) -> ProjectionJournal {
    ProjectionJournal::open(&d.0, b"p", "d").unwrap()
}

#[test]
fn rotations_compact_overwrites_and_preserve_opaque_identity() {
    let d = Temp::new();
    let mut w = ProjectionJournal::create(&d.0, b"p", "d", 8192).unwrap();
    let mut first_size = None;
    for n in 1..=12u64 {
        // Gapped transaction sequences are independent of frame LSNs.
        let seq = n * 7;
        let id = if n == 1 {
            "opaque".into()
        } else {
            format!("{seq}:tx")
        };
        let row = [n as u8; 512];
        let refs = seq.to_le_bytes();
        let result = [n as u8];
        let changes = [
            Put(Document, "k", &row),
            Put(Host, "k", b"host"),
            Put(Reference, "k", &refs),
            Put(Table::Result, "latest", &result),
        ];
        let receipt = w.commit(seq, &id, Batch, &changes).unwrap();
        assert_eq!(receipt.last_lsn, n * 5);
        assert_eq!(receipt.generation, n - 1);
        let size = w.rotate().unwrap();
        assert_eq!(size, *first_size.get_or_insert(size));
        assert!(size < 1024);
        drop(w);
        w = open(&d);
        assert_eq!(w.last_lsn(), n * 5);
        assert_eq!(w.rows(Document).unwrap().entries()["k"], row);
        assert_eq!(w.rows(Host).unwrap().entries()["k"], b"host");
        assert_eq!(w.rows(Reference).unwrap().entries()["k"], seq.to_le_bytes());
        assert_eq!(
            w.rows(Table::Result).unwrap().entries()["latest"],
            [n as u8]
        );
        assert!(w.commit(seq + 1, "opaque", Batch, &changes).is_err());
        assert!(w.commit(seq, "different", Batch, &changes).is_err());
    }
}

#[test]
fn snapshot_and_suffix_preserve_row_order_across_delete_and_reinsert() {
    let d = Temp::new();
    let mut w = ProjectionJournal::create(&d.0, b"p", "d", 8192).unwrap();
    let put = |key| Put(Document, key, b"first");
    w.commit(1, "1:tx", Batch, &[put("m"), put("z"), put("a")])
        .unwrap();
    w.commit(
        2,
        "2:tx",
        Batch,
        &[Put(Document, "m", b"updated"), Delete(Document, "z")],
    )
    .unwrap();
    w.rotate().unwrap();
    drop(w);
    let mut w = open(&d);
    assert!(!w.rows(Document).unwrap().entries().contains_key("z"));
    w.commit(3, "3:tx", Append, &[Put(Document, "z", b"last")])
        .unwrap();
    drop(w);
    for pass in 0..2 {
        let mut w = open(&d);
        let entries = w.rows(Document).unwrap().entries();
        assert_eq!(
            entries.keys().map(String::as_str).collect::<Vec<_>>(),
            ["m", "a", "z"]
        );
        assert_eq!(entries["m"], b"updated");
        assert_eq!(entries["a"], b"first");
        assert_eq!(entries["z"], b"last");
        if pass == 0 {
            w.rotate().unwrap();
        }
    }
}

#[test]
fn invalid_batch_never_prepares_or_leaks_earlier_rows() {
    let d = Temp::new();
    let mut w = ProjectionJournal::create(&d.0, b"p", "d", 4096).unwrap();
    let good = Put(Document, "k", b"ok");
    assert!(w.commit(1, "1:tx", Batch, &[]).is_err());
    // Correct raw CID for b"unsigned", but not a signed entry.
    let cid = "zb2rhkaKW18WKc7FVu88MF3EdFw9yxPdVigs2GNXGs9hEknDj";
    for bad in [
        Block(cid, b"unsigned"),
        Put(Coordinate, "k", b"bad"),
        Put(Signer, "k", b"bad"),
        Put(Host, "", b"bad"),
        Delete(Host, ""),
        Put(Host, "large", &[0; 4096]),
    ] {
        assert!(w
            .commit(1, "1:tx", Batch, &[Put(Document, "k", b"ok"), bad])
            .is_err());
        assert_eq!(w.last_lsn(), 0);
        assert!(w.rows(Document).unwrap().entries().is_empty());
        assert!(w.blocks().unwrap().entries().is_empty());
        assert_eq!(w.graph().unwrap().len(), 0);
    }
    w.commit(1, "1:tx", Batch, &[good]).unwrap();
    w.rotate().unwrap();
    drop(w);
    assert!(ProjectionJournal::open(&d.0, b"other", "d").is_err());
    assert!(ProjectionJournal::open(&d.0, b"p", "other").is_err());
    assert_eq!(open(&d).rows(Document).unwrap().entries()["k"], b"ok");
}

#[test]
fn refuses_non_projection_redo_and_checkpoints_without_rewriting_them() {
    for rotated in [false, true] {
        let d = Temp::new();
        let mut raw = JournalWriter::create(&d.0, b"p", "d", 8192).unwrap();
        raw.prepare(7, "7:tx", Append, [1; 32], b"not a change")
            .unwrap();
        raw.finish(7, "7:tx", [1; 32]).unwrap();
        if rotated {
            raw.rotate(&raw.checkpoint_token().unwrap(), b"not a projection")
                .unwrap();
        }
        drop(raw);
        let manifest = d.0.join("segment");
        let before = std::fs::read(&manifest).unwrap();
        assert!(ProjectionJournal::open(&d.0, b"p", "d").is_err());
        assert_eq!(std::fs::read(&manifest).unwrap(), before);
        let raw = JournalWriter::open_with_checkpoint(&d.0, b"p", "d", |_| Ok(())).unwrap();
        assert_eq!(raw.last_lsn(), 5);
    }
}

pub(in crate::durability::writer) fn signed_block() -> (&'static str, Vec<u8>) {
    // Signed EntryV0 ("a", gid "x"). Both CIDs below match their bytes.
    let block: Vec<u8> = vec![
        0, 0, 0, 62, 0, 0, 0, 0, 0, 32, 0, 0, 0, 234, 74, 108, 99, 226, 156, 82, 10, 190, 245, 80,
        123, 19, 46, 197, 249, 149, 71, 118, 174, 190, 190, 123, 146, 66, 30, 234, 105, 20, 70,
        210, 44, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 120, 0, 0, 0, 0, 0, 0, 0, 0, 6,
        0, 0, 0, 0, 1, 0, 0, 0, 97, 0, 0, 0, 0, 1, 0, 1, 0, 0, 0, 0, 0, 103, 0, 0, 0, 0, 64, 0, 0,
        0, 153, 37, 121, 179, 202, 247, 204, 232, 122, 22, 250, 238, 231, 198, 73, 93, 88, 195,
        188, 213, 204, 253, 99, 109, 69, 249, 13, 166, 13, 115, 253, 251, 159, 141, 78, 102, 249,
        86, 162, 216, 228, 153, 213, 126, 37, 202, 221, 88, 249, 107, 221, 109, 155, 184, 191, 30,
        155, 181, 245, 107, 144, 93, 27, 12, 0, 234, 74, 108, 99, 226, 156, 82, 10, 190, 245, 80,
        123, 19, 46, 197, 249, 149, 71, 118, 174, 190, 190, 123, 146, 66, 30, 234, 105, 20, 70,
        210, 44, 0, 0,
    ];
    let cid = "zb2rhXKP3TTRNfeiTvSsT6PsCJwwVnu4fQcpHhLKhtqVeNh1P";
    (cid, block)
}

#[test]
fn signed_block_survives_without_redo_and_rejects_bad_signatures() {
    let (cid, mut block) = signed_block();
    let invalid = "zb2rhY1RfneX379191k3xdf15BAwRGH6S99B4tFBCfcVXURtq";
    let d = Temp::new();
    let mut w = ProjectionJournal::create(&d.0, b"p", "d", 8192).unwrap();
    let signature = block.len() - 36;
    block[signature] ^= 1;
    assert!(matches!(
        w.commit(1, "1:tx", Append, &[Block(invalid, &block)]),
        Err(WriterError::InvalidProjection)
    ));
    block[signature] ^= 1;
    w.commit(1, "1:tx", Append, &[Block(cid, &block)]).unwrap();
    w.rotate().unwrap();
    drop(w);
    let mut w = open(&d);
    assert_eq!(w.blocks().unwrap().entries()[cid], block);
    assert_eq!(w.graph().unwrap().heads(Some("x")), [cid]);
    assert!(w.commit(2, "2:tx", Append, &[Block(cid, &block)]).is_err());
    assert_eq!(w.last_lsn(), 5);
}

#[test]
fn pending_suffix_is_private_until_roll_forward_finishes() {
    let (cid, bytes) = signed_block();
    for (torn, packed) in [(false, false), (true, false), (false, true), (true, true)] {
        let d = Temp::new();
        let mut w = ProjectionJournal::create(&d.0, b"p", "d", 8192).unwrap();
        w.commit(2, "2:tx", Append, &[Put(Document, "k", b"old")])
            .unwrap();
        if packed {
            w.rotate_packed().unwrap();
        } else {
            w.rotate().unwrap();
        }
        let payload = codec::redo(&[Block(cid, &bytes), Put(Document, "k", b"new")]).unwrap();
        let digest = Sha256::digest(&payload).into();
        w.writer
            .prepare(8, "8:tx", Append, digest, &payload)
            .unwrap();
        assert!(matches!(w.rows(Document), Err(WriterError::Pending)));
        assert!(matches!(w.rotate(), Err(WriterError::Pending)));
        if torn {
            let receipt = w.writer.finish(8, "8:tx", digest).unwrap();
            w.writer.file.set_len(receipt.end_offset - 1).unwrap();
        }
        drop(w);
        for pass in 0..2 {
            let mut w = open(&d);
            assert_eq!(w.last_lsn(), 10);
            assert_eq!(w.rows(Document).unwrap().entries()["k"], b"new");
            assert_eq!(w.blocks().unwrap().entries()[cid], bytes);
            if packed {
                let path = d.0.join("blocks.pack");
                if pass == 0 {
                    assert!(fs::read(&path).unwrap().is_empty());
                    w.rotate().unwrap();
                }
                assert_eq!(fs::read(&path).unwrap(), bytes);
            }
        }
    }
}

#[test]
fn rejects_stale_and_noncanonical_snapshots_even_with_valid_outer_checksum() {
    let d = Temp::new();
    let mut w = ProjectionJournal::create(&d.0, b"p", "d", 8192).unwrap();
    w.commit(1, "1:tx", Append, &[Put(Document, "k", b"old")])
        .unwrap();
    let stale = codec::snapshot(
        &w.state,
        b"p",
        "d",
        &w.writer.checkpoint_token().unwrap(),
        false,
    )
    .unwrap();
    w.commit(4, "4:tx", Append, &[Put(Document, "k", b"new")])
        .unwrap();
    let fresh = w.writer.checkpoint_token().unwrap();
    let bytes = codec::snapshot(&w.state, b"p", "d", &fresh, false).unwrap();
    let check = |bytes: &[u8]| codec::restore(bytes, &d.0, b"p", "d", 10, 4);
    for i in 0..bytes.len() {
        assert!(check(&bytes[..i]).is_err());
    }
    assert!(check(&[&bytes[..], &[0]].concat()).is_err());
    let row = codec::redo(&[Put(Document, "k", b"new")]).unwrap();
    let dupe = [&bytes[..bytes.len() - 1], &row[8..]].concat();
    assert!(check(&dupe).is_err());
    assert!(codec::restore(&bytes, &d.0, b"q", "d", 10, 4).is_err());
    assert!(codec::restore(&bytes, &d.0, b"p", "d", 10, 5).is_err());
    let mut bad = bytes.clone();
    bad[bytes.len() - 14] = 99;
    assert!(check(&bad).is_err());
    w.writer.rotate(&fresh, &stale).unwrap();
    drop(w);
    assert!(ProjectionJournal::open(&d.0, b"p", "d").is_err());
}

fn packed_fixture(d: &Temp) -> ProjectionJournal {
    let mut j = ProjectionJournal::create(&d.0, b"p", "d", 8192).unwrap();
    let (cid, bytes) = signed_block();
    j.commit(1, "1:x", Append, &[Block(cid, &bytes)]).unwrap();
    j.rotate_packed().unwrap();
    j
}

#[test]
fn replacing_a_live_pack_fences_writes() {
    let d = Temp::new();
    let mut w = packed_fixture(&d);
    let path = d.0.join("blocks.pack");
    fs::rename(&path, d.0.join("old")).unwrap();
    fs::write(&path, signed_block().1).unwrap();
    assert!(w.commit(2, "2:x", Append, &[Put(Host, "k", b"v")]).is_err());
    assert_eq!(w.last_lsn(), 5);
    assert!(matches!(w.rotate(), Err(WriterError::Poisoned)));
}

#[test]
fn rejects_missing_corrupt_or_aliased_pack_without_fallback() {
    let d = Temp::new();
    drop(packed_fixture(&d));
    let path = d.0.join("blocks.pack");
    let meta = fs::read(d.0.join(META)).unwrap();
    let original = fs::read(&path).unwrap();
    let other = d.0.join("other");
    fs::rename(&path, &other).unwrap();
    let rejected = || {
        assert!(ProjectionJournal::open(&d.0, b"p", "d").is_err());
        assert_eq!(fs::read(d.0.join(META)).unwrap(), meta);
    };
    rejected();
    assert!(!path.exists());
    std::os::unix::fs::symlink(&other, &path).unwrap();
    rejected();
    fs::remove_file(&path).unwrap();
    fs::hard_link(&other, &path).unwrap();
    rejected();
    fs::remove_file(&path).unwrap();
    let mut corrupt = original.clone();
    corrupt[10] ^= 1;
    for bytes in [corrupt, original[..original.len() - 1].to_vec()].iter() {
        fs::write(&path, bytes).unwrap();
        rejected();
        assert_eq!(fs::read(&path).unwrap(), *bytes);
    }
    fs::write(&path, &original).unwrap();
    assert_eq!(open(&d).blocks().unwrap().entries().len(), 1);
}

#[test]
fn validate_suffix_before_discarding_an_orphan_tail() {
    let d = Temp::new();
    let mut w = packed_fixture(&d);
    w.commit(2, "2:x", Append, &[Put(Host, "k", b"v")]).unwrap();
    let slot = d.0.join(w.writer.base.journal());
    drop(w);
    let path = d.0.join("blocks.pack");
    let bytes = fs::read(&path).unwrap();
    let mut abandoned = bytes.clone();
    abandoned.extend_from_slice(b"partial append");
    fs::write(&path, &abandoned).unwrap();
    let journal = fs::read(&slot).unwrap();
    let mut broken = journal.clone();
    *broken.last_mut().unwrap() ^= 1;
    fs::write(&slot, broken).unwrap();
    assert!(ProjectionJournal::open(&d.0, b"p", "d").is_err());
    assert_eq!(fs::read(&path).unwrap(), abandoned);
    fs::write(&slot, journal).unwrap();
    let mut w = open(&d);
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert_eq!(w.rows(Host).unwrap().entries()["k"], b"v");
    w.rotate().unwrap();
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn explicit_conversion_retries_only_an_abandoned_prefix() {
    let d = Temp::new();
    let (cid, bytes) = signed_block();
    let mut w = ProjectionJournal::create(&d.0, b"p", "d", 8192).unwrap();
    w.commit(1, "1:x", Append, &[Block(cid, &bytes)]).unwrap();
    w.rotate().unwrap();
    w.commit(2, "2:x", Append, &[Put(Host, "k", b"v")]).unwrap();
    let path = d.0.join("blocks.pack");
    assert!(!path.exists());
    assert!(w
        .rotate_packed_with(|s| if s == "before-rename" {
            Err(io::Error::other("stop"))
        } else {
            Ok(())
        })
        .is_err());
    drop(w);
    assert_eq!(fs::read(&path).unwrap(), bytes);
    fs::write(&path, b"foreign").unwrap();
    let mut w = open(&d);
    assert_eq!(w.blocks().unwrap().entries()[cid], bytes);
    assert!(w.rotate_packed().is_err());
    drop(w);
    assert_eq!(fs::read(&path).unwrap(), b"foreign");
    fs::write(&path, &bytes[..77]).unwrap();
    let mut w = open(&d);
    w.rotate_packed().unwrap();
    for n in 3..=6 {
        drop(w);
        w = open(&d);
        assert_eq!(w.graph().unwrap().heads(Some("x")), [cid]);
        w.commit(n, &format!("{n}:x"), Append, &[Put(Host, "k", &[n as u8])])
            .unwrap();
        w.rotate_packed_with(|stage| {
            assert!(!stage.starts_with("pack-"));
            Ok(())
        })
        .unwrap();
    }
    drop(w);
    assert_eq!(fs::read(&path).unwrap(), bytes);
    for slot in ["journal", "journal.b"] {
        let data = fs::read(d.0.join(slot)).unwrap();
        assert!(!data.windows(bytes.len()).any(|x| x == bytes));
    }
    assert_eq!(open(&d).rows(Host).unwrap().entries()["k"], [6]);
}
