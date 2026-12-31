//! No trim: every selected generation references a superset of every older
//! generation. Only an unpublished tail can ever be reclaimed.
use super::*;

const FILE: &str = "blocks.pack";
// The native projection is still memory-resident. Bound materialization on open.
pub(super) const MAX_BYTES: u64 = 512 * 1024 * 1024;

pub(super) struct Pack {
    file: File,
    end: u64,
    count: usize,
}

impl Pack {
    fn check(&self, dir: &Path) -> Result<u64, WriterError> {
        let held = self.file.metadata()?;
        let current = fs::symlink_metadata(dir.join(FILE))?;
        if !held.is_file()
            || held.nlink() != 1
            || (held.dev(), held.ino()) != (current.dev(), current.ino())
            || held.len() < self.end
        {
            return Err(InvalidProjection);
        }
        Ok(held.len())
    }

    pub(super) fn verify(&self, dir: &Path) -> Result<(), WriterError> {
        if self.check(dir)? != self.end {
            return Err(InvalidProjection);
        }
        Ok(())
    }

    pub(super) fn open(dir: &Path) -> Result<Self, WriterError> {
        let path = dir.join(FILE);
        let meta = fs::symlink_metadata(&path)?;
        if !meta.is_file() || meta.nlink() != 1 {
            return Err(InvalidProjection);
        }
        let file = OpenOptions::new().read(true).append(true).open(path)?;
        let pack = Self {
            file,
            end: 0,
            count: 0,
        };
        pack.check(dir)?;
        Ok(pack)
    }

    // Only used after the manifest and the complete suffix have been
    // validated, re-published and directory-synced under the exclusive lease.
    pub(super) fn reclaim(&self, dir: &Path) -> Result<(), WriterError> {
        if self.check(dir)? > self.end {
            self.file.set_len(self.end)?;
            self.file.sync_all()?;
        }
        Ok(())
    }

    pub(super) fn read(&mut self, len: usize) -> Result<Vec<u8>, WriterError> {
        if len == 0 || len > MAX_JOURNAL_BODY_LENGTH || self.end + len as u64 > MAX_BYTES {
            return Err(InvalidProjection);
        }
        let mut bytes = vec![0; len];
        self.file.read_exact(&mut bytes)?;
        self.end += len as u64;
        self.count += 1;
        Ok(bytes)
    }

    // No packed generation is selected yet. An interrupted conversion can
    // leave a prefix (including a partial last block). Never truncate an
    // unrelated file that happened to use the reserved name.
    fn resume(dir: &Path, blocks: &DurableIndexState) -> Result<Self, WriterError> {
        let mut pack = Self::open(dir)?;
        let mut remaining = pack.check(dir)?;
        let mut buf = [0; 8192];
        for bytes in blocks.entries().values() {
            if remaining == 0 {
                break;
            }
            let n = remaining.min(bytes.len() as u64) as usize;
            for expected in bytes[..n].chunks(buf.len()) {
                let part = &mut buf[..expected.len()];
                pack.file.read_exact(part)?;
                if part != expected {
                    return Err(InvalidProjection);
                }
            }
            remaining -= n as u64;
            if n == bytes.len() {
                pack.end += n as u64;
                pack.count += 1;
            }
        }
        if remaining != 0 {
            return Err(InvalidProjection);
        }
        pack.reclaim(dir)?;
        Ok(pack)
    }

    pub(super) fn stage(
        slot: &mut Option<Self>,
        dir: &Path,
        blocks: &DurableIndexState,
        step: &mut dyn FnMut(&'static str) -> io::Result<()>,
    ) -> Result<(), WriterError> {
        let initial = slot.is_none();
        if initial {
            // The currently selected generation is inline. Only explicit
            // conversion may reuse the reserved name after a failed attempt.
            let pack = match OpenOptions::new()
                .create_new(true)
                .read(true)
                .append(true)
                .mode(0o600)
                .open(dir.join(FILE))
            {
                Ok(file) => Self {
                    file,
                    end: 0,
                    count: 0,
                },
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Self::resume(dir, blocks)?,
                Err(e) => return Err(e.into()),
            };
            *slot = Some(pack);
        }
        let pack = slot.as_mut().unwrap();
        pack.verify(dir)?;
        if pack.count > blocks.entries().len() {
            return Err(InvalidProjection);
        }
        if !initial && pack.count == blocks.entries().len() {
            return Ok(());
        }
        // The entire projection is fenced on error, so these tentative
        // counters cannot be used to retry an uncertain publication.
        for bytes in blocks.entries().values().skip(pack.count) {
            pack.file.write_all(bytes)?;
            pack.end += bytes.len() as u64;
            pack.count += 1;
        }
        step("pack-written")?;
        pack.file.sync_all()?;
        step("pack-synced")?;
        pack.verify(dir)
    }
}
