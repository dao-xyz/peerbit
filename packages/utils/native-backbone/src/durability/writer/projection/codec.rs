//! Both payloads are covered by the enclosing journal/manifest checksum.
//! Redo is an ordered delta. A snapshot contains only puts, grouped by table
//! in insertion order, with exactly one value per key.
use super::*;

const REDO: &[u8; 8] = b"PBDEL01\0";
const SNAPSHOT: &[u8; 8] = b"PBPRJ01\0";
const PACKED: &[u8; 8] = b"PBPRJ02\0";
const END: u8 = 0xff;
const MAX_CHANGES: usize = 65_536;
const DELETE: u8 = 0x80;

fn append(out: &mut Vec<u8>, limit: usize, change: Change<'_>) -> Result<(), WriterError> {
    let (tag, k, v) = match change {
        Change::Block(k, v) => (0, k, Some(v)),
        Change::Put(t, k, v) => (t as u8, k, Some(v)),
        Change::Delete(t, k) => (DELETE | t as u8, k, None),
    };
    if k.is_empty() {
        return Err(InvalidProjection);
    }
    let remaining = limit.saturating_sub(out.len());
    if k.len() > remaining
        || v.is_some_and(|b| b.len() > remaining)
        || 5 + k.len() + v.map_or(0, |b| 4 + b.len()) > remaining
    {
        return Err(WriterError::Full);
    }
    out.push(tag);
    field(out, k.as_bytes());
    if let Some(b) = v {
        field(out, b);
    }
    Ok(())
}

fn field(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend((bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

pub(super) fn redo(changes: &[Change<'_>]) -> Result<Vec<u8>, WriterError> {
    if changes.is_empty() {
        return Err(InvalidProjection);
    }
    if changes.len() > MAX_CHANGES {
        return Err(WriterError::Full);
    }
    let mut out = REDO.to_vec();
    for &change in changes {
        append(&mut out, MAX_JOURNAL_BODY_LENGTH - 1, change)?;
    }
    out.push(END);
    Ok(out)
}

fn header(program: &[u8], domain: &str, lsn: u64, sequence: u64, packed: bool) -> Vec<u8> {
    let mut out = if packed { PACKED } else { SNAPSHOT }.to_vec();
    field(&mut out, program);
    field(&mut out, domain.as_bytes());
    out.extend(lsn.to_le_bytes());
    out.extend(sequence.to_le_bytes());
    out
}

pub(super) fn snapshot(
    state: &State,
    program: &[u8],
    domain: &str,
    token: &CheckpointToken,
    packed: bool,
) -> Result<Vec<u8>, WriterError> {
    let mut out = header(
        program,
        domain,
        token.last_lsn(),
        token.tx_sequence(),
        packed,
    );
    const LIMIT: usize = MAX_CHECKPOINT_BYTES as usize - 1;
    let mut end = 0u64;
    for (cid, bytes) in state.blocks.entries() {
        if packed {
            end += bytes.len() as u64;
            if bytes.len() > MAX_JOURNAL_BODY_LENGTH || end > pack::MAX_BYTES {
                return Err(WriterError::Full);
            }
            // Same ordered block tag. A length replaces the value; the
            // offset is the sum of all preceding lengths, never caller input.
            append(
                &mut out,
                LIMIT,
                Change::Block(cid, &(bytes.len() as u32).to_le_bytes()),
            )?;
        } else {
            append(&mut out, LIMIT, Change::Block(cid, bytes))?;
        }
    }
    for t in TABLES {
        for (k, v) in state.table(t).entries() {
            append(&mut out, LIMIT, Change::Put(t, k, v))?;
        }
    }
    out.push(END);
    Ok(out)
}

fn bytes<'a>(input: &'a [u8], i: &mut usize) -> Result<&'a [u8], WriterError> {
    let n = read_u32(input, i, "field size")? as usize;
    Ok(take(input, i, n, "field")?)
}

fn next<'a>(input: &'a [u8], i: &mut usize) -> Result<Option<Change<'a>>, WriterError> {
    let tag = read_u8(input, i, "projection tag")?;
    if tag == END && *i == input.len() {
        return Ok(None);
    }
    let k = std::str::from_utf8(bytes(input, i)?).map_err(|_| InvalidProjection)?;
    if k.is_empty() {
        return Err(InvalidProjection);
    }
    if tag == 0 {
        return Ok(Some(Change::Block(k, bytes(input, i)?)));
    }
    let t = TABLES
        .into_iter()
        .find(|t| *t as u8 == tag & !DELETE)
        .ok_or(InvalidProjection)?;
    Ok(Some(if tag & DELETE == 0 {
        Change::Put(t, k, bytes(input, i)?)
    } else {
        Change::Delete(t, k)
    }))
}

pub(super) fn decode_redo(input: &[u8]) -> Result<Vec<Change<'_>>, WriterError> {
    let mut i = REDO.len();
    if !input.starts_with(REDO) {
        return Err(InvalidProjection);
    }
    let mut changes = Vec::new();
    while let Some(c) = next(input, &mut i)? {
        if changes.len() == MAX_CHANGES {
            return Err(InvalidProjection);
        }
        changes.push(c);
    }
    if changes.is_empty() {
        return Err(InvalidProjection);
    }
    Ok(changes)
}

pub(super) fn restore(
    input: &[u8],
    path: &Path,
    program: &[u8],
    domain: &str,
    lsn: u64,
    sequence: u64,
) -> Result<State, WriterError> {
    let packed = input.starts_with(PACKED);
    let expected = header(program, domain, lsn, sequence, packed);
    if !input.starts_with(&expected) {
        return Err(InvalidProjection);
    }
    let mut i = expected.len();
    let mut state = State::default();
    if packed {
        state.pack = Some(pack::Pack::open(path)?);
    }
    let mut last = 0;
    while let Some(c) = next(input, &mut i)? {
        let block;
        let c = if let (Some(pack), Change::Block(cid, reference)) = (&mut state.pack, c) {
            let len =
                u32::from_le_bytes(reference.try_into().map_err(|_| InvalidProjection)?) as usize;
            block = pack.read(len)?;
            Change::Block(cid, &block)
        } else {
            c
        };
        match c {
            Change::Block(..) if last == 0 => {}
            Change::Put(t, k, _)
                if t as u8 >= last && !state.table(t).entries().contains_key(k) =>
            {
                last = t as u8
            }
            _ => return Err(InvalidProjection),
        }
        let one = std::slice::from_ref(&c);
        let graph = state.validate(one)?;
        state.apply(one, graph);
    }
    Ok(state)
}
