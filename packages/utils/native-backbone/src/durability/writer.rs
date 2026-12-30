//! Experimental bounded, no-trim storage for a private Unix directory.
//!
//! The caller owns the redo payload and all hidden projection work. A prepare
//! receipt is NOT a commit. A full segment refuses new work until an explicit
//! checkpoint covers the complete committed state.
use super::*;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

mod checkpoint;
pub mod projection;
use checkpoint::Base;
pub use checkpoint::{CheckpointToken, Replay, MAX_CHECKPOINT_BYTES};

#[cfg(test)]
mod crash;
#[cfg(test)]
mod tests;

const JOURNAL: &str = "journal";
const META: &str = "segment";
const NEXT: &str = "segment.next";
const OWNER: &str = "native-segment";
/// Hard upper bound on journal frames per slot, excluding its checkpoint.
pub const MAX_SEGMENT_BYTES: u64 = 256 * 1024 * 1024;
const TAIL: [DurabilityPhase; 4] = [
    DurabilityPhase::NativeApplied,
    DurabilityPhase::Published,
    DurabilityPhase::Committed,
    DurabilityPhase::Clean,
];

#[derive(Debug)]
pub enum WriterError {
    Io(io::Error),
    Journal(DurabilityJournalError),
    Busy,
    InvalidSegment,
    InvalidProjection,
    StaleCheckpoint,
    Full,
    Pending,
    WrongTransaction,
    /// The write may have reached disk. Drop this writer and reopen.
    OutcomeUnknown(io::Error),
    Poisoned,
}
impl From<io::Error> for WriterError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}
impl From<DurabilityJournalError> for WriterError {
    fn from(e: DurabilityJournalError) -> Self {
        Self::Journal(e)
    }
}
impl fmt::Display for WriterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "native journal: {self:?}")
    }
}
impl std::error::Error for WriterError {}

/// Physical proof of a synced prefix, not a replication or ownership decision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalReceipt {
    pub program_id: Vec<u8>,
    pub domain_id: String,
    pub writer_epoch: u64,
    pub tx_sequence: u64,
    pub transaction_id: String,
    pub plan_digest: [u8; 32],
    pub phase: DurabilityPhase,
    pub last_lsn: u64,
    /// Physical offsets are only comparable within the same generation.
    pub generation: u64,
    pub end_offset: u64,
}

pub struct JournalWriter {
    directory: Lease,
    path: PathBuf,
    file: File,
    base: Base,
    limit: u64,
    validator: TransactionValidator,
    pending: Option<String>,
    last_lsn: u64,
    end: u64,
    poisoned: bool,
}
struct Lease {
    dir: File,
    pid: u32,
    marker: Arc<()>,
}

impl Lease {
    fn acquire(path: &Path) -> Result<Self, WriterError> {
        let dir = File::open(path)?;
        dir.try_lock().map_err(|e| match e {
            std::fs::TryLockError::WouldBlock => WriterError::Busy,
            std::fs::TryLockError::Error(e) => WriterError::Io(e),
        })?;
        Ok(Self {
            dir,
            pid: std::process::id(),
            marker: Arc::new(()),
        })
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        // A concurrent spawn may still hold our open file description until
        // exec. Release explicitly, but never unlock a parent's lease.
        if self.pid == std::process::id() {
            let _ = self.dir.unlock();
        }
    }
}

fn context(
    program: &[u8],
    domain: &str,
    epoch: u64,
) -> Result<DurabilityJournalValidationContext, WriterError> {
    let cx = DurabilityJournalValidationContext {
        checkpoint_lsn: 0,
        checkpoint_tx_sequence_highwater: 0,
        expected_program_id: program.to_vec(),
        expected_writer_domain_id: domain.into(),
        checkpoint_writer_epoch: 0,
        checkpoint_writer_owner_id: None,
        current_writer_epoch: epoch,
        current_writer_owner_id: OWNER.into(),
        retained_transactions: Vec::new(),
    };
    validate_context(&cx)?;
    Ok(cx)
}

// The hash binds even an empty segment to its program and domain.
fn metadata(program: &[u8], domain: &str, limit: u64, epoch: u64) -> [u8; 48] {
    let mut m = [0; 48];
    m[..8].copy_from_slice(&limit.to_le_bytes());
    m[8..16].copy_from_slice(&epoch.to_le_bytes());
    let mut h = Sha256::new();
    h.update(b"peerbit/segment/v1");
    h.update(&m[..16]);
    h.update((program.len() as u64).to_le_bytes());
    h.update(program);
    h.update(domain.as_bytes());
    m[16..].copy_from_slice(&h.finalize());
    m
}

fn publish(
    dir: &Path,
    handle: &File,
    bytes: &[u8],
    mut step: impl FnMut(&'static str) -> io::Result<()>,
) -> io::Result<()> {
    let target = dir.join(NEXT);
    // A failed previous open may have left an uninstalled temporary file.
    match fs::remove_file(&target) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut tmp = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&target)?;
    tmp.write_all(bytes)?;
    tmp.sync_all()?;
    step("before-rename")?;
    fs::rename(target, dir.join(META))?;
    step("after-rename")?;
    handle.sync_all()?;
    step("published")
}

impl JournalWriter {
    /// Create a new, dedicated namespace. The parent must already exist.
    pub fn create(
        path: &Path,
        program: &[u8],
        domain: &str,
        limit: u64,
    ) -> Result<Self, WriterError> {
        if limit == 0 || limit > MAX_SEGMENT_BYTES {
            return Err(WriterError::InvalidSegment);
        }
        let cx = context(program, domain, 1)?;
        let path = std::path::absolute(path)?;
        fs::DirBuilder::new().mode(0o700).create(&path)?;
        let directory = Lease::acquire(&path)?;
        File::open(path.parent().ok_or(WriterError::InvalidSegment)?)?.sync_all()?;
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create_new(true)
            .mode(0o600)
            .open(path.join(JOURNAL))?;
        file.sync_all()?;
        publish(
            &path,
            &directory.dir,
            &metadata(program, domain, limit, 1),
            |_| Ok(()),
        )?;
        Ok(Self {
            directory,
            path,
            file,
            base: Base::default(),
            limit,
            validator: TransactionValidator::new(&cx)?,
            pending: None,
            last_lsn: 0,
            end: 0,
            poisoned: false,
        })
    }

    /// Exclusively recover. Feed records to a **hidden** sink only: discard all
    /// effects on error. A pending transaction must be rolled forward by the caller.
    pub fn open(
        path: &Path,
        program: &[u8],
        domain: &str,
        mut visit: impl FnMut(&DurabilityJournalRecord) -> io::Result<()>,
    ) -> Result<Self, WriterError> {
        Self::open_with_checkpoint(path, program, domain, |event| match event {
            Replay::Record(r) => visit(r),
            Replay::Checkpoint { .. } => Err(io::Error::other("checkpoint-aware replay required")),
        })
    }

    /// Validate and restore a snapshot, then stream committed and pending
    /// suffix records into the caller's hidden state. Discard on any error.
    pub fn open_with_checkpoint(
        path: &Path,
        program: &[u8],
        domain: &str,
        mut visit: impl FnMut(Replay<'_>) -> io::Result<()>,
    ) -> Result<Self, WriterError> {
        let path = std::path::absolute(path)?;
        let directory = Lease::acquire(&path)?;
        let (base, limit, epoch) = Base::read(&path, program, domain)?;
        let mut cx = context(program, domain, epoch)?;
        let next = epoch.checked_add(1).ok_or(WriterError::InvalidSegment)?;
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .open(path.join(base.journal()))?;
        base.restore(&mut file, &mut cx, &mut visit)?;
        let mut w = Self {
            directory,
            path,
            file,
            limit,
            validator: TransactionValidator::new(&cx)?,
            pending: None,
            last_lsn: base.lsn,
            end: base.length,
            base,
            poisoned: false,
        };
        drop(cx);
        w.recover(|r| visit(Replay::Record(r)))?;
        publish(
            &w.path,
            &w.directory.dir,
            &w.base.manifest(program, domain, limit, next),
            |_| Ok(()),
        )?;
        w.validator.current_writer_epoch = next;
        Ok(w)
    }

    fn recover(
        &mut self,
        mut visit: impl FnMut(&DurabilityJournalRecord) -> io::Result<()>,
    ) -> Result<(), WriterError> {
        let size = self.file.metadata()?.len();
        if size < self.base.length || size > self.base.length + self.limit {
            return Err(WriterError::InvalidSegment);
        }
        while self.end < size {
            let remaining = (size - self.end) as usize;
            let mut header = [0; HEADER_LENGTH];
            let offset = self.end as usize;
            if remaining < HEADER_LENGTH {
                self.file.read_exact(&mut header[..remaining])?;
                validate_incomplete_header_prefix(&header[..remaining], offset)?;
                break;
            }
            self.file.read_exact(&mut header)?;
            let (len, _) = frame_lengths(&header, offset)?;
            if self.end + len as u64 > self.base.length + self.limit {
                return Err(WriterError::InvalidSegment);
            }
            if len > remaining {
                break;
            }
            let mut frame = vec![0; len];
            frame[..HEADER_LENGTH].copy_from_slice(&header);
            self.file.read_exact(&mut frame[HEADER_LENGTH..])?;
            let r = decode_frame(&frame, offset, self.last_lsn, &mut self.validator)?;
            // Older epochs must also use this format's fixed-width owner.
            if r.writer_owner_id != OWNER {
                return Err(WriterError::InvalidSegment);
            }
            // This version supports only serial transactions with empty no-trim markers.
            match r.phase {
                DurabilityPhase::DurablePrepared if self.pending.is_none() => {
                    self.check_id(&r.transaction_id, r.tx_sequence)?;
                    self.ensure_room(&r, len)?;
                    self.pending = Some(r.transaction_id.clone())
                }
                phase
                    if self.pending.as_ref() == Some(&r.transaction_id)
                        && TAIL.contains(&phase)
                        && r.payload.is_empty() =>
                {
                    if phase == DurabilityPhase::Clean {
                        self.pending = None
                    }
                }
                _ => return Err(WriterError::InvalidSegment),
            }
            self.last_lsn = r.record_lsn;
            self.end += len as u64;
            visit(&r)?;
        }
        self.check_file(size)?;
        if self.end != size {
            self.file.set_len(self.end)?
        }
        // A prior sync may have failed even if its entire frame is readable.
        self.file.sync_all()?;
        Ok(())
    }

    fn check_file(&self, size: u64) -> Result<(), WriterError> {
        if self.directory.pid != std::process::id() {
            return Err(WriterError::Busy);
        }
        let held = self.file.metadata()?;
        let current = fs::symlink_metadata(self.path.join(self.base.journal()))?;
        if !held.is_file()
            || held.nlink() != 1
            || held.len() != size
            || (held.dev(), held.ino()) != (current.dev(), current.ino())
        {
            return Err(WriterError::InvalidSegment);
        }
        Ok(())
    }

    fn ensure_room(&self, r: &DurabilityJournalRecord, len: usize) -> Result<(), WriterError> {
        // All markers have the same encoded size, including after an epoch change.
        let required = len + TAIL.len() * (len - r.payload.len());
        if self.end + required as u64 > self.base.length + self.limit
            || r.record_lsn.checked_add(TAIL.len() as u64).is_none()
        {
            return Err(WriterError::Full);
        }
        Ok(())
    }

    pub fn last_lsn(&self) -> u64 {
        self.last_lsn
    }
    pub fn pending(&self) -> Option<&str> {
        self.pending.as_deref()
    }

    fn record(
        &self,
        seq: u64,
        id: &str,
        kind: DurabilityOperationKind,
        digest: [u8; 32],
    ) -> DurabilityJournalRecord {
        DurabilityJournalRecord {
            record_lsn: self.last_lsn + 1,
            tx_sequence: seq,
            transaction_id: id.into(),
            phase: DurabilityPhase::DurablePrepared,
            plan_digest: digest,
            operation_kind: kind,
            writer_epoch: self.validator.current_writer_epoch,
            writer_owner_id: OWNER.into(),
            program_id: self.validator.program_id.clone().unwrap(),
            writer_domain_id: self.validator.writer_domain_id.clone().unwrap(),
            payload: Vec::new(),
        }
    }

    /// Sync one immutable redo payload. The caller must validate all embedded
    /// block references and the plan digest before calling this method.
    pub fn prepare(
        &mut self,
        seq: u64,
        id: &str,
        kind: DurabilityOperationKind,
        digest: [u8; 32],
        payload: &[u8],
    ) -> Result<JournalReceipt, WriterError> {
        if self.poisoned {
            return Err(WriterError::Poisoned);
        }
        if self.pending.is_some() {
            return Err(WriterError::Pending);
        }
        if self.last_lsn.checked_add(5).is_none()
            || payload.len() > MAX_JOURNAL_BODY_LENGTH
            || payload.len() as u64 > self.limit + self.base.length - self.end
        {
            return Err(WriterError::Full);
        }
        if id.len() > MAX_TRANSACTION_ID_LENGTH {
            return Err(DurabilityJournalError::TransactionIdTooLong(id.len()).into());
        }
        self.check_id(id, seq)?;
        let mut r = self.record(seq, id, kind, digest);
        r.payload = payload.to_vec();
        let bytes = encode_journal_frame(&r)?;
        self.ensure_room(&r, bytes.len())?;
        self.validator.validate(&r, self.end as usize)?;
        let receipt = self.persist(&bytes, &r)?;
        self.pending = Some(r.transaction_id);
        Ok(receipt)
    }

    /// Only after hidden native apply AND publication have succeeded, including
    /// during roll-forward. Complete just the missing portion of the decision.
    pub fn finish(
        &mut self,
        seq: u64,
        id: &str,
        digest: [u8; 32],
    ) -> Result<JournalReceipt, WriterError> {
        if self.poisoned {
            return Err(WriterError::Poisoned);
        }
        if self.pending() != Some(id) {
            return Err(WriterError::WrongTransaction);
        }
        let tx = &self.validator.by_id[id];
        if tx.tx_sequence != seq || tx.plan_digest != digest {
            return Err(WriterError::WrongTransaction);
        }
        let mut r = self.record(seq, id, tx.operation_kind, digest);
        let mut bytes = Vec::new();
        let start = TAIL
            .iter()
            .position(|p| valid_transition(tx.phase, *p))
            .ok_or(WriterError::InvalidSegment)?;
        for (i, phase) in TAIL[start..].iter().enumerate() {
            r.phase = *phase;
            r.record_lsn = self.last_lsn + i as u64 + 1;
            bytes.extend(encode_journal_frame(&r)?);
        }
        let receipt = self.persist(&bytes, &r)?;
        self.validator.by_id.get_mut(id).unwrap().phase = DurabilityPhase::Clean;
        self.pending = None;
        Ok(receipt)
    }

    fn persist(
        &mut self,
        bytes: &[u8],
        r: &DurabilityJournalRecord,
    ) -> Result<JournalReceipt, WriterError> {
        self.persist_with(bytes, r, |file, data| {
            file.write_all(data)?;
            file.sync_all()
        })
    }

    fn persist_with(
        &mut self,
        bytes: &[u8],
        r: &DurabilityJournalRecord,
        write_and_sync: impl FnOnce(&mut File, &[u8]) -> io::Result<()>,
    ) -> Result<JournalReceipt, WriterError> {
        // No later operation may use the tentative validator on uncertain outcome.
        self.poisoned = true;
        if self.end + bytes.len() as u64 > self.base.length + self.limit {
            return Err(WriterError::Full);
        }
        self.check_file(self.end)?;
        write_and_sync(&mut self.file, bytes).map_err(WriterError::OutcomeUnknown)?;
        self.end += bytes.len() as u64;
        self.last_lsn = r.record_lsn;
        self.poisoned = false;
        Ok(JournalReceipt {
            program_id: r.program_id.clone(),
            domain_id: r.writer_domain_id.clone(),
            writer_epoch: r.writer_epoch,
            tx_sequence: r.tx_sequence,
            transaction_id: r.transaction_id.clone(),
            plan_digest: r.plan_digest,
            phase: r.phase,
            last_lsn: self.last_lsn,
            generation: self.base.generation,
            end_offset: self.end,
        })
    }
}
