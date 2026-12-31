//! The manifest is the only authority. A slot contains a checksummed snapshot
//! prefix and its own ordinary journal frames. Never select a slot by age.
use super::*;

pub const MAX_CHECKPOINT_BYTES: u64 = 256 * 1024 * 1024;
const MAGIC: &[u8; 8] = b"PBROT01\0";
const MANIFEST_LEN: usize = 128;

/// The checkpoint, if any, always precedes the journal suffix.
pub enum Replay<'a> {
    Checkpoint {
        generation: u64,
        last_lsn: u64,
        tx_sequence: u64,
        payload: &'a [u8],
    },
    Record(&'a DurabilityJournalRecord),
}

/// Captured before snapshotting the caller's hidden state. Not a commit receipt.
#[derive(Clone, Debug)]
pub struct CheckpointToken {
    lease: Arc<()>,
    last_lsn: u64,
    highwater: u64,
}
impl CheckpointToken {
    pub fn last_lsn(&self) -> u64 {
        self.last_lsn
    }
    pub fn tx_sequence(&self) -> u64 {
        self.highwater
    }
}

#[derive(Default, Debug, PartialEq, Eq, Clone)]
pub(super) struct Base {
    pub(super) generation: u64,
    pub(super) length: u64,
    epoch: u64,
    pub(super) lsn: u64,
    highwater: u64,
    digest: [u8; 32],
}

impl Base {
    pub(super) fn journal(&self) -> &'static str {
        if self.generation.is_multiple_of(2) {
            JOURNAL
        } else {
            "journal.b"
        }
    }
    pub(super) fn manifest(&self, program: &[u8], domain: &str, limit: u64, epoch: u64) -> Vec<u8> {
        let namespace = metadata(program, domain, limit, epoch);
        if self.generation == 0 {
            return namespace.to_vec();
        }
        let mut b = Vec::with_capacity(MANIFEST_LEN);
        b.extend(MAGIC);
        for n in [
            limit,
            epoch,
            self.generation,
            self.length,
            self.epoch,
            self.lsn,
            self.highwater,
        ] {
            b.extend(n.to_le_bytes())
        }
        b.extend(self.digest);
        let mut h = Sha256::new();
        h.update(namespace);
        h.update(&b);
        b.extend(h.finalize());
        b
    }

    pub(super) fn read(
        dir: &Path,
        program: &[u8],
        domain: &str,
    ) -> Result<(Self, u64, u64), WriterError> {
        let mut f = File::open(dir.join(META))?;
        let len = f.metadata()?.len();
        if len != 48 && len != MANIFEST_LEN as u64 {
            return Err(WriterError::InvalidSegment);
        }
        let mut m = vec![0; len as usize];
        f.read_exact(&mut m)?;
        let at = |i: usize| u64::from_le_bytes(m[i..i + 8].try_into().unwrap());
        let (base, limit, epoch) = if len == 48 {
            (Self::default(), at(0), at(8))
        } else {
            let base = Self {
                generation: at(24),
                length: at(32),
                epoch: at(40),
                lsn: at(48),
                highwater: at(56),
                digest: m[64..96].try_into().unwrap(),
            };
            if base.generation == 0
                || base.length > MAX_CHECKPOINT_BYTES
                || base.length <= 20
                || base.epoch == 0
                || base.epoch > at(16)
                || base.lsn == 0
                || base.highwater == 0
            {
                return Err(WriterError::InvalidSegment);
            }
            (base, at(8), at(16))
        };
        if limit == 0
            || limit > MAX_SEGMENT_BYTES
            || m != base.manifest(program, domain, limit, epoch)
        {
            return Err(WriterError::InvalidSegment);
        }
        Ok((base, limit, epoch))
    }

    pub(super) fn restore(
        &self,
        file: &mut File,
        cx: &mut DurabilityJournalValidationContext,
        visit: &mut impl FnMut(Replay<'_>) -> io::Result<()>,
    ) -> Result<(), WriterError> {
        if self.generation == 0 {
            return Ok(());
        }
        let mut b = vec![0; self.length as usize];
        file.read_exact(&mut b)?;
        if Sha256::digest(&b)[..] != self.digest
            || &b[..8] != MAGIC
            || b[8..16] != self.generation.to_le_bytes()
        {
            return Err(WriterError::InvalidSegment);
        }
        cx.checkpoint_lsn = self.lsn;
        cx.checkpoint_tx_sequence_highwater = self.highwater;
        cx.checkpoint_writer_epoch = self.epoch;
        cx.checkpoint_writer_owner_id = Some(OWNER.into());
        let mut offset = 16;
        let count = read_u32(&b, &mut offset, "retained count")?;
        for _ in 0..count {
            let seq = read_u64(&b, &mut offset, "retained sequence")?;
            let len = read_u16(&b, &mut offset, "retained id length")? as usize;
            let id = std::str::from_utf8(take(&b, &mut offset, len, "retained id")?)
                .map_err(|_| WriterError::InvalidSegment)?;
            let kind =
                DurabilityOperationKind::try_from(read_u8(&b, &mut offset, "retained kind")?)?;
            let digest = take(&b, &mut offset, 32, "retained digest")?
                .try_into()
                .unwrap();
            cx.retained_transactions
                .push(DurabilityCheckpointTransactionState {
                    tx_sequence: seq,
                    transaction_id: id.into(),
                    operation_kind: kind,
                    plan_digest: digest,
                    phase: DurabilityPhase::Clean,
                });
        }
        if offset == b.len() {
            return Err(WriterError::InvalidSegment);
        }
        visit(Replay::Checkpoint {
            generation: self.generation,
            last_lsn: self.lsn,
            tx_sequence: self.highwater,
            payload: &b[offset..],
        })?;
        Ok(())
    }
}

// A canonical numeric prefix can never be reused after the sequence
// high-water advances. All other opaque IDs must retain their exact fence.
fn prefix(id: &str) -> Option<u64> {
    let (s, _) = id.split_once(':')?;
    if s.starts_with('+') || (s.len() > 1 && s.starts_with('0')) {
        return None;
    }
    s.parse().ok()
}

impl JournalWriter {
    pub(super) fn check_id(&self, id: &str, seq: u64) -> Result<(), WriterError> {
        if self.base.generation != 0 && prefix(id).is_some_and(|p| p != seq) {
            return Err(WriterError::WrongTransaction);
        }
        Ok(())
    }
    pub(super) fn namespace(&self) -> (&[u8], &str) {
        (
            self.validator.program_id.as_deref().unwrap(),
            self.validator.writer_domain_id.as_deref().unwrap(),
        )
    }

    /// Capture the exact clean watermark before preparing a canonical snapshot.
    pub fn checkpoint_token(&self) -> Result<CheckpointToken, WriterError> {
        if self.poisoned {
            return Err(WriterError::Poisoned);
        }
        if self.pending.is_some() {
            return Err(WriterError::Pending);
        }
        if self.last_lsn == self.base.lsn {
            return Err(WriterError::StaleCheckpoint);
        }
        Ok(CheckpointToken {
            lease: Arc::clone(&self.directory.marker),
            last_lsn: self.last_lsn,
            highwater: self.validator.last_new_tx_sequence.unwrap(),
        })
    }

    /// The caller attests that payload is a complete, verified state snapshot
    /// including all results, references and private blocks needed through token.
    /// It must not depend on either reusable slot. No implicit rotation or pruning.
    pub fn rotate(&mut self, token: &CheckpointToken, payload: &[u8]) -> Result<(), WriterError> {
        self.rotate_with(token, payload, |_| Ok(()))
    }

    pub(super) fn rotate_with(
        &mut self,
        token: &CheckpointToken,
        payload: &[u8],
        step: impl FnMut(&'static str) -> io::Result<()>,
    ) -> Result<(), WriterError> {
        self.rotate_staged(token, payload, |_, _| Ok(()), step)
    }

    pub(super) fn rotate_staged(
        &mut self,
        token: &CheckpointToken,
        payload: &[u8],
        stage: impl FnOnce(
            &Path,
            &mut dyn FnMut(&'static str) -> io::Result<()>,
        ) -> Result<(), WriterError>,
        mut step: impl FnMut(&'static str) -> io::Result<()>,
    ) -> Result<(), WriterError> {
        let current = self.checkpoint_token()?;
        if !Arc::ptr_eq(&token.lease, &current.lease)
            || token.last_lsn != current.last_lsn
            || token.highwater != current.highwater
        {
            return Err(WriterError::StaleCheckpoint);
        }
        if payload.is_empty() {
            return Err(WriterError::InvalidSegment);
        }
        let epoch = self.validator.current_writer_epoch;
        let generation = self
            .base
            .generation
            .checked_add(1)
            .ok_or(WriterError::Full)?;
        let mut header = Vec::new();
        header.extend(MAGIC);
        header.extend(generation.to_le_bytes());
        header.extend(0u32.to_le_bytes());
        let mut count = 0u32;
        for (id, tx) in &self.validator.by_id {
            if prefix(id) == Some(tx.tx_sequence) {
                continue;
            }
            if header.len() + id.len() + 43 > MAX_CHECKPOINT_BYTES as usize {
                return Err(WriterError::Full);
            }
            header.extend(tx.tx_sequence.to_le_bytes());
            header.extend((id.len() as u16).to_le_bytes());
            header.extend(id.as_bytes());
            header.push(tx.operation_kind as u8);
            header.extend(tx.plan_digest);
            count += 1;
        }
        header[16..20].copy_from_slice(&count.to_le_bytes());
        if payload.len() > MAX_CHECKPOINT_BYTES as usize - header.len() {
            return Err(WriterError::Full);
        }
        let mut hash = Sha256::new();
        hash.update(&header);
        hash.update(payload);
        let base = Base {
            generation,
            epoch,
            lsn: token.last_lsn,
            highwater: token.highwater,
            length: (header.len() + payload.len()) as u64,
            digest: hash.finalize().into(),
        };
        // Fence the old descriptor from the first disk check through the
        // manifest's directory barrier. Only a fresh open resolves errors.
        self.poisoned = true;
        let (program, domain) = self.namespace();
        let manifest = base.manifest(program, domain, self.limit, epoch);
        self.check_file(self.end)?;
        if Base::read(&self.path, program, domain)? != (self.base.clone(), self.limit, epoch) {
            return Err(WriterError::StaleCheckpoint);
        }

        // Stage any referenced immutable data under the checked lease. The
        // directory barrier below covers both it and the new journal slot.
        stage(&self.path, &mut step)?;
        let target = self.path.join(base.journal());
        match fs::remove_file(&target) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
        let mut slot = OpenOptions::new()
            .create_new(true)
            .read(true)
            .append(true)
            .mode(0o600)
            .open(target)?;
        slot.write_all(&header)?;
        slot.write_all(payload)?;
        slot.sync_all()?;
        self.directory.dir.sync_all()?;
        step("slot-synced")?;
        publish(&self.path, &self.directory.dir, &manifest, step)
            .map_err(WriterError::OutcomeUnknown)?;
        self.validator
            .by_id
            .retain(|id, tx| prefix(id) != Some(tx.tx_sequence));
        self.validator
            .id_by_sequence
            .retain(|seq, id| prefix(id) != Some(*seq));
        self.file = slot;
        self.end = base.length;
        self.base = base;
        self.poisoned = false;
        Ok(())
    }
}
