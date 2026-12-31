//! Self-contained, no-trim projections for a private native journal. No external
//! side effects: an interrupted prepare can be rolled forward entirely in Rust.
use super::*;
use peerbit_indexer_core::persistence::DurableIndexState;
use peerbit_log_rust::{
    prepare_raw_entry_v0_blocks_with_expected_cids, LogGraphIndex, LogIndexEntry,
};
use WriterError::InvalidProjection;

#[cfg(test)]
mod bench;
mod codec;
mod pack;
#[cfg(test)]
pub(super) mod tests;

/// Ordered native fact tables. Coordinates and signer facts use native
/// encodings. Document, host, reference and result bytes are caller-defined.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Table {
    Coordinate = 1,
    Document,
    Signer,
    Host,
    Reference,
    Result,
}
const TABLES: [Table; 6] = [
    Table::Coordinate,
    Table::Document,
    Table::Signer,
    Table::Host,
    Table::Reference,
    Table::Result,
];

/// Caller-authorized mutations in application order. Blocks are signed
/// EntryV0 storage bytes keyed by CID; parents must precede their children.
#[derive(Clone, Copy, Debug)]
pub enum Change<'a> {
    Block(&'a str, &'a [u8]),
    Put(Table, &'a str, &'a [u8]),
    Delete(Table, &'a str),
}

#[derive(Default)]
struct State {
    graph: LogGraphIndex,
    blocks: DurableIndexState,
    pack: Option<pack::Pack>,
    tables: [DurableIndexState; TABLES.len()],
}

impl State {
    fn table(&self, t: Table) -> &DurableIndexState {
        &self.tables[t as usize - 1]
    }

    fn validate(&self, changes: &[Change<'_>]) -> Result<Vec<LogIndexEntry>, WriterError> {
        let mut added = std::collections::HashSet::new();
        let mut graph = Vec::new();
        for change in changes {
            match *change {
                Change::Block(cid, bytes) => {
                    let entry = signed_entry(cid, bytes)?;
                    if self.graph.has(cid)
                        || entry
                            .next
                            .iter()
                            .any(|p| !self.graph.has(p) && !added.contains(p.as_str()))
                        || !added.insert(cid)
                    {
                        return Err(InvalidProjection);
                    }
                    graph.push(entry);
                }
                Change::Put(t, key, value) => validate_row(t, key, value)?,
                Change::Delete(..) => {}
            }
        }
        Ok(graph)
    }

    fn apply(&mut self, changes: &[Change<'_>], graph: Vec<LogIndexEntry>) {
        self.graph.put_many(graph);
        for change in changes {
            match *change {
                Change::Block(k, v) => self.blocks.put(k, v),
                Change::Put(t, k, v) => self.tables[t as usize - 1].put(k, v),
                Change::Delete(t, k) => {
                    self.tables[t as usize - 1].delete(k);
                }
            }
        }
    }
}

fn signed_entry(cid: &str, bytes: &[u8]) -> Result<LogIndexEntry, WriterError> {
    let entry = prepare_raw_entry_v0_blocks_with_expected_cids(
        vec![bytes.to_vec()],
        Some(vec![cid.to_owned()]),
    )
    .map_err(|_| InvalidProjection)?
    .pop()
    .ok_or(InvalidProjection)?;
    if !entry.signature_verified {
        return Err(InvalidProjection);
    }
    entry.log_index_entry(true).map_err(|_| InvalidProjection)
}

fn validate_row(t: Table, key: &str, value: &[u8]) -> Result<(), WriterError> {
    match t {
        Table::Coordinate => {
            let row = crate::coordinates::decode_coordinate_value(value)
                .map_err(|_| InvalidProjection)?;
            if row.hash != key {
                return Err(InvalidProjection);
            }
        }
        Table::Signer => {
            crate::documents::decode_document_signer_fact(value).map_err(|_| InvalidProjection)?;
        }
        _ => {}
    }
    Ok(())
}

/// A single projection namespace. Only this owner may use its directory;
/// do not mix it with arbitrary JournalWriter payloads.
pub struct ProjectionJournal {
    writer: JournalWriter,
    state: State,
}

impl ProjectionJournal {
    pub fn create(
        path: &Path,
        program: &[u8],
        domain: &str,
        limit: u64,
    ) -> Result<Self, WriterError> {
        Ok(Self {
            writer: JournalWriter::create(path, program, domain, limit)?,
            state: State::default(),
        })
    }

    /// Rebuild privately, including a possible pending redo. Only return the
    /// projection once the exact transaction has been synced through Clean.
    pub fn open(path: &Path, program: &[u8], domain: &str) -> Result<Self, WriterError> {
        let path = std::path::absolute(path)?;
        let mut state = State::default();
        let mut pending = None;
        let mut writer = JournalWriter::open_with_checkpoint(&path, program, domain, |event| {
            match event {
                Replay::Checkpoint {
                    payload,
                    last_lsn,
                    tx_sequence,
                    ..
                } => {
                    state = codec::restore(payload, &path, program, domain, last_lsn, tx_sequence)
                        .map_err(io::Error::other)?;
                }
                Replay::Record(r) if r.phase == DurabilityPhase::DurablePrepared => {
                    if Sha256::digest(&r.payload)[..] != r.plan_digest {
                        return Err(io::Error::other(InvalidProjection));
                    }
                    let changes = codec::decode_redo(&r.payload).map_err(io::Error::other)?;
                    let graph = state.validate(&changes).map_err(io::Error::other)?;
                    state.apply(&changes, graph);
                    pending = Some((r.tx_sequence, r.transaction_id.clone(), r.plan_digest));
                }
                Replay::Record(r) if r.phase == DurabilityPhase::Clean => pending = None,
                _ => {}
            }
            Ok(())
        })?;
        if let Some((seq, id, digest)) = pending {
            writer.finish(seq, &id, digest)?;
        }
        if let Some(pack) = &state.pack {
            pack.reclaim(&path)?;
        }
        Ok(Self { writer, state })
    }

    fn readable(&self) -> Result<&State, WriterError> {
        if self.writer.poisoned {
            return Err(WriterError::Poisoned);
        }
        if self.writer.pending().is_some() {
            return Err(WriterError::Pending);
        }
        Ok(&self.state)
    }
    pub fn graph(&self) -> Result<&LogGraphIndex, WriterError> {
        Ok(&self.readable()?.graph)
    }
    pub fn blocks(&self) -> Result<&DurableIndexState, WriterError> {
        Ok(&self.readable()?.blocks)
    }
    pub fn rows(&self, table: Table) -> Result<&DurableIndexState, WriterError> {
        Ok(self.readable()?.table(table))
    }
    pub fn last_lsn(&self) -> u64 {
        self.writer.last_lsn()
    }

    /// Apply one self-contained transaction. Authorization, complete fact
    /// selection, and retention policy are the caller's responsibility.
    pub fn commit(
        &mut self,
        seq: u64,
        id: &str,
        kind: DurabilityOperationKind,
        changes: &[Change<'_>],
    ) -> Result<JournalReceipt, WriterError> {
        self.commit_with_redo(seq, id, kind, changes)
            .map(|(receipt, _)| receipt)
    }

    fn commit_with_redo(
        &mut self,
        seq: u64,
        id: &str,
        kind: DurabilityOperationKind,
        changes: &[Change<'_>],
    ) -> Result<(JournalReceipt, Vec<u8>), WriterError> {
        self.readable()?;
        if let Some(pack) = &self.state.pack {
            if let Err(e) = pack.verify(&self.writer.path) {
                self.writer.poisoned = true;
                return Err(e);
            }
        }
        let redo = codec::redo(changes)?;
        let graph = self.state.validate(changes)?;
        let digest = Sha256::digest(&redo).into();
        self.writer.prepare(seq, id, kind, digest, &redo)?;
        self.state.apply(changes, graph);
        Ok((self.writer.finish(seq, id, digest)?, redo))
    }

    /// Synchronously install the current state and return its encoded size.
    pub fn rotate(&mut self) -> Result<usize, WriterError> {
        if self.state.pack.is_some() {
            return self.rotate_packed();
        }
        let token = self.writer.checkpoint_token()?;
        let (program, domain) = self.writer.namespace();
        let data = codec::snapshot(&self.state, program, domain, &token, false)?;
        self.writer.rotate(&token, &data)?;
        Ok(data.len())
    }

    /// Opt in to an immutable block pack. Future rotations stay packed.
    /// Returns checkpoint payload bytes, excluding newly packed blocks.
    pub fn rotate_packed(&mut self) -> Result<usize, WriterError> {
        self.rotate_packed_with(|_| Ok(()))
    }

    pub(super) fn rotate_packed_with(
        &mut self,
        step: impl FnMut(&'static str) -> io::Result<()>,
    ) -> Result<usize, WriterError> {
        let token = self.writer.checkpoint_token()?;
        let (program, domain) = self.writer.namespace();
        let data = codec::snapshot(&self.state, program, domain, &token, true)?;
        self.writer.rotate_staged(
            &token,
            &data,
            |dir, step| pack::Pack::stage(&mut self.state.pack, dir, &self.state.blocks, step),
            step,
        )?;
        Ok(data.len())
    }
}
