//! Manual native comparison. Time durable transactions including rotation;
//! verify full state and the uncheckpointed suffix outside the write interval.
use super::super::tests::Temp;
use super::*;
use std::time::Instant;

#[test]
#[ignore = "manual release benchmark; writes real synced journals"]
fn sustained_writes() {
    for size in [4096, 65536] {
        let mut order = ["plain", "history", "compact"];
        for _ in 0..3 {
            for mode in order {
                run(mode, size);
            }
            order.rotate_left(1);
        }
    }
}

fn run(mode: &str, size: usize) {
    const KEYS: usize = 8;
    const WRITES: usize = 384;
    const INTERVAL: usize = 16;
    let d = Temp::new();
    let mut w = ProjectionJournal::create(&d.0, b"bench", "local", 64 << 20).unwrap();
    let mut history = Vec::new();
    let mut pauses = Vec::new();
    let mut sizes = Vec::new();
    let mut latencies = Vec::new();
    let mut row = vec![42u8; size];
    let start = Instant::now();
    for n in 1..=WRITES {
        let before = Instant::now();
        let key = (n % KEYS).to_string();
        row[..8].copy_from_slice(&(n as u64).to_le_bytes());
        let delta = [Change::Put(Table::Document, &key, &row)];
        let (_, bytes) = w
            .commit_with_redo(
                n as u64,
                &format!("{n}:tx"),
                DurabilityOperationKind::Document,
                &delta,
            )
            .unwrap();
        if mode == "history" {
            history.extend((bytes.len() as u32).to_le_bytes());
            history.extend(bytes);
        }
        if n % INTERVAL == 0 && n != WRITES && mode != "plain" {
            let at = Instant::now();
            let size = if mode == "compact" {
                w.rotate().unwrap()
            } else {
                let t = w.writer.checkpoint_token().unwrap();
                w.writer.rotate(&t, &history).unwrap();
                history.len()
            };
            pauses.push(at.elapsed().as_micros());
            sizes.push(size);
        }
        latencies.push(before.elapsed().as_micros());
    }

    let elapsed = start.elapsed().as_micros();
    let file_bytes: u64 = fs::read_dir(&d.0)
        .unwrap()
        .map(|f| f.unwrap().metadata().unwrap().len())
        .sum();
    drop(w);
    drop(history);
    let at = Instant::now();
    if mode == "history" {
        let mut state = State::default();
        let writer = JournalWriter::open_with_checkpoint(&d.0, b"bench", "local", |event| {
            let mut apply = |redo: &[u8]| {
                let changes = codec::decode_redo(redo).unwrap();
                let graph = state.validate(&changes).unwrap();
                state.apply(&changes, graph);
            };
            match event {
                Replay::Checkpoint { mut payload, .. } => {
                    while !payload.is_empty() {
                        let len = u32::from_le_bytes(payload[..4].try_into().unwrap()) as usize;
                        apply(&payload[4..4 + len]);
                        payload = &payload[4 + len..];
                    }
                }
                Replay::Record(r) if r.phase == DurabilityPhase::DurablePrepared => {
                    assert_eq!(Sha256::digest(&r.payload)[..], r.plan_digest);
                    apply(&r.payload);
                }
                _ => {}
            }
            Ok(())
        })
        .unwrap();
        w = ProjectionJournal { writer, state };
    } else {
        w = ProjectionJournal::open(&d.0, b"bench", "local").unwrap();
    }
    let reopen = at.elapsed().as_micros();
    assert_eq!(w.last_lsn(), WRITES as u64 * 5);
    let entries = w.rows(Table::Document).unwrap().entries();
    assert_eq!(entries.len(), KEYS);
    for n in WRITES - KEYS + 1..=WRITES {
        row[..8].copy_from_slice(&(n as u64).to_le_bytes());
        assert_eq!(entries[&(n % KEYS).to_string()], row);
    }

    latencies.sort_unstable();
    let mut sorted = pauses.clone();
    sorted.sort_unstable();
    let p95 = |s: &[u128]| {
        s.get((s.len() * 95).div_ceil(100).saturating_sub(1))
            .copied()
            .unwrap_or(0)
    };
    println!(
        "mode={mode} size={size} writes={WRITES} elapsed_us={elapsed} tx_s={:.1} \
         p95_us={} rotations={} pause_p95_us={} pause_last_us={} last_payload={} \
         total_payload={} disk={file_bytes} reopen_us={reopen}",
        WRITES as f64 * 1e6 / elapsed as f64,
        p95(&latencies),
        pauses.len(),
        p95(&sorted),
        pauses.last().unwrap_or(&0),
        sizes.last().unwrap_or(&0),
        sizes.iter().sum::<usize>(),
    );
}
