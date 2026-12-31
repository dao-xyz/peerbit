# @peerbit/native-backbone

Experimental native owner for Peerbit write transactions.

This package is intentionally internal-facing while the native write path is being
fused. It owns the native lower-log graph, native log block store, and shared-log
resident coordinate state in one Rust object so higher layers can move toward a
single `JS -> native -> compact facts` transaction boundary.

## Coordinate and document-fact WAL persistence

Native shared-log coordinates, document values, and document signer facts can be
persisted through write-through or buffered WALs. Write-through flushes every
append and is the strictest persistence mode. Buffered WALs batch bytes and flush
on their pending-byte threshold, explicit flush, checkpoint, or close, which is
the high-throughput mode for strict native document writes.

Use `createBufferedNativeBackboneCoordinatePersistence(store)` with OPFS, memory,
or custom stores, and `createBufferedNativeBackboneNodeCoordinatePersistence(dir)`
for the Node adapter. Persistence flush and replay are enabled by default;
checkpoint compaction is not.

The built-in Node adapter supports explicit crash-safe checkpointing when its
filesystem implementation provides atomic replacement. Opt in by setting
`compactMaxJournalBytes` or `compactMaxJournalRecords` on
`NativeBackboneNodeCoordinatePersistence` or
`createBufferedNativeBackboneNodeCoordinatePersistence`:

```ts
const persistence = createBufferedNativeBackboneNodeCoordinatePersistence(
	programDirectory,
	{ compactMaxJournalBytes: 64 * 1024 * 1024 },
);
```

Crossing either configured threshold durably publishes one versioned, checksummed
checkpoint for all three fact sets, switches between fixed A/B WAL generations,
and records an atomic replay high-water mark before covered WAL data is retired.
Checkpointing is serialized with flushes, so recovery chooses a fully published
generation instead of combining partially replaced snapshots.

Memory and OPFS persistence, along with custom stores that do not implement the
atomic replacement, removal, and durability capabilities, continue to reject
these threshold options. They retain ordinary WAL flush and replay behavior.
There is intentionally no automatic checkpoint threshold, including for the
Node helpers.

The checkpoint bounds only the coordinate, document-value, and document-signer
WALs. The entry-block WAL has a separate owner and remains out of scope, so this
feature does not by itself bound every file in a program directory.

Existing directories using the legacy snapshots and WALs open without a manual
migration. Their first checkpoint becomes forward-only once its staged generation
and downgrade sentinel are durable. If publication is interrupted after that
boundary, current recovery validates and promotes the staged generation; before
the boundary, the complete legacy WAL remains authoritative. The sentinel makes a
pre-checkpoint package fail closed rather than replay stale legacy files. Rolling
back therefore requires restoring a pre-migration copy of the directory. This is
an opt-in, forward-only internal persistence-format migration. It removes no
public API and does not alter the peer-to-peer wire format; it does add observable
Node checkpoint capabilities and downgrade behavior.

These fact WALs support clean stop/restart. They are not the recovery authority
for a crash-atomic append across blocks, graph state, heads, coordinates,
documents, and signer facts.

## Local durability transaction primitives

The package also exposes the first, intentionally unwired building blocks for
the proposed local crash-safe transaction protocol. This is an on-disk recovery
format for one program directory; it is not a peer-to-peer wire protocol.

- a versioned, checksummed native journal codec that distinguishes a
  structurally incomplete final frame from complete corruption;
- transaction-private block staging and typed strict-barrier receipts;
- immutable checkpoint generations with an A/B manifest switch; and
- a Node directory lease backed by an OS-held LevelDB lock and a persistent
  fencing epoch.

These APIs do not change current append or open behavior. The Node filesystem
adapter owns its official Rust codec and crash-released directory lease, and is
the first supported strict physical backend on filesystems that support file and
directory sync. Its first open creates a synced genesis only in an otherwise
empty program directory; a nonempty legacy directory fails with
`NativeDurabilityMigrationRequiredError` and is never adopted implicitly.

Phase one retains this separate durability-transaction journal and pins genesis
as its scan base while newer A/B checkpoints prove staging coverage. Compaction
of that journal is deliberately deferred until a later phase can switch its
generation and scan base together; the coordinate/document-fact checkpointing
described above does not alter it. Memory storage is a non-crash-safe reference
adapter, and OPFS remains unsupported until its lifetime lease and
worker-termination barriers have a dedicated conformance gate.

## Experimental native Rust journal

On Unix hosts (Rust 1.89+), enable the `native-journal` Cargo feature for
`durability::writer::JournalWriter`. This is a separate, opt-in
storage primitive, not a change to the Node adapter, Wasm, or live ACKs.
It does not interpret opaque payloads or implement projections, pruning,
or replication.

1. `create` takes a **new** private directory, a program ID, a unique
   writer-domain ID and a byte limit (up to 256 MiB). Use a local filesystem
   with exclusive advisory locks, atomic rename, and file and directory
   sync. The directory and files must not be modified by any other party.
   Never reuse a legacy directory. An interrupted creation without a valid
   manifest fails closed.
2. `prepare` takes a strictly increasing transaction sequence, unique ID,
   operation kind, plan digest and a verified, self-contained redo payload.
   The entire frame body must fit the codec's 64 MiB limit. One synced
   prepare is **not** a commit. Apply the hidden native and host projections
   before calling `finish` with that exact sequence, ID and digest. Only
   no-trim plans are supported. The writer reserves space for the decision
   up front and syncs through `Clean` before returning a finish receipt.
   A full segment refuses new work until explicit rotation.
3. On startup or an uncertain write, drop the writer and `open_with_checkpoint` with
   the same namespace. Replay into private, disposable state. Verify payloads
   and their digests; reject invalid data in the callback. Discard that state
   on **any** error. Only a structurally incomplete final frame is truncated.
   A valid unfinished prepare blocks new work: reapply it idempotently and
   call `finish` to complete missing markers. Do not retry under a fresh ID
   or publish partial state. Receipts are local to the directory and are not
   proofs of current replica ownership.

Open takes the directory lock, streams one frame at a time, re-syncs the
accepted prefix, and persists a new writer epoch. Append checks file
identity and length without rereading prior frames. This does not detect
external same-length rewrites during a lease or rollback to an older valid
directory. Tests cover process crashes, not hardware power loss.

### Explicit checkpoint and rotation

After new work reaches `Clean`, take `writer.checkpoint_token()?` **before**
snapshotting. Build and verify a nonempty, self-contained snapshot through
the token's LSN and transaction sequence. Include native and host state,
ownership, reference and cleanup ledgers, retained results, and any private
bytes still needed. Do not reference either reusable journal file. The
writer checks integrity and freshness, **not** semantic completeness.
Call `writer.rotate(&token, &snapshot)?`. A pending transaction, intervening
append, previous rotation, different writer or reopen invalidates the token.

The inactive slot (`journal` or `journal.b`) gets a checksummed checkpoint
prefix, then a fresh journal suffix. Rotation syncs the slot and directory,
syncs a replacement manifest, renames it over `segment`, and syncs the
directory again. Only the manifest selects a generation. Never fall back
to the older slot on corruption. After a disk error, drop and reopen.
Offsets in receipts are generation-local; LSNs and sequences do not reset.

`open_with_checkpoint` delivers `Replay::Checkpoint` once if present, then
`Replay::Record` for the suffix. Validate both in the hidden sink. Original
unrotated directories still work with `open`; it rejects rotated directories.
No automatic conversion or deletion of application data occurs.

Each of the two slots allows up to 256 MiB for the checkpoint (including
identity metadata) plus the configured journal limit. Recovery loads one
checkpoint into memory. Prefer IDs of the form `<sequence>:<nonce>`: after
the first rotation a canonical decimal u64 prefix before a colon must match
the sequence, so the high-water mark prevents reuse without retaining every
ID. Other IDs require exact, permanent fences. If those or the snapshot
outgrow the cap, rotation returns `Full` without replacing the active slot.

### Compact native projections

`durability::writer::projection::ProjectionJournal` owns one separate
directory and its hidden state. Use `create` once, `commit` with an ordered
slice of `Change` values, `rotate` explicitly after clean work, and `open` to
recover. Do not mix with other journal payloads. There is no migration,
automatic rotation, host I/O, block pruning, or change to live replication.

- `Block(cid, bytes)` admits each signed EntryV0 once, parents first. Commit
  and replay check the CID and signature and rebuild the graph in insertion
  order. The default snapshot keeps the signed bytes, not a second graph or the
  historical transactions that wrote them.
- `Put(table, key, bytes)` and `Delete(table, key)` update ordered native
  indexes. Keys are nonempty; at most 65,536 changes per transaction.
  Coordinate rows must decode and match their key. Signer rows must use
  the native signer encoding. Document, host, reference and retained-result
  values are opaque. Read current values through `rows(table)?.entries()`;
  operation counters are transient, not recovery watermarks.
- The caller must authorize and supply **all** durable effects as changes,
  including ownership, references, tombstones, cleanup and results where
  required. Signer framing does not authorize a document operation. Use
  this only for self-contained, no-trim writes, not external projections
  that need a separate publication barrier.
- On open, the writer verifies the snapshot namespace and watermarks,
  restores current rows, applies the suffix privately and finishes any
  valid interrupted prepare before exposing state. Drop and reopen after
  uncertain I/O. A checkpoint must fit the existing in-memory and on-disk
  limits above. Overwrites compact; live blocks and retained facts still
  consume space. `Full` is possible even immediately after rotation if the
  next transaction exceeds the configured suffix capacity.

#### Optional packed checkpoints

Call `rotate_packed()?` after a clean transaction to switch explicitly
from inline snapshots (`PBPRJ01`) to `PBPRJ02`. Future `rotate()` calls
stay packed, including after reopen. Older readers cannot use this format.
There is no automatic conversion or downgrade. Keep the whole directory
together and private; never edit or share its reserved `blocks.pack` file.

The checkpoint stores ordered CIDs and lengths plus current rows. Signed
bytes stay in the normal self-contained redo until covered by a checkpoint.
Rotation appends only newly covered bytes to the pack and syncs it before
publishing the slot. After conversion, row-only rotations skip pack writes
and sync. The returned size counts checkpoint payload only, not pack growth.

The selected generation owns an immutable prefix. Open revalidates every
covered block and parent edge, replays the suffix and completes pending work
before truncating any unpublished tail. Missing or damaged referenced data
fails closed. Before the first packed switch, an interrupted attempt can
leave one unreferenced pack; inline recovery ignores it. Explicit retry
requires an exact prefix of the verified blocks. External modification
during a lease is unsupported; bytes are not rehashed on every commit.

This is still an in-memory, no-trim projection. Budget for **512 MiB** of
packed blocks, the checkpoint limit above and a separate journal suffix.
The cap applies at rotation, not admission: additional signed writes can
remain recoverable in the suffix but make future rotations return `Full`.
Do not use this for unbounded history.

#### Manual comparison

Run the manual native comparison from this package on a local filesystem:

```sh
cargo test --locked --release --features native-journal --lib \
  durability::writer::projection::bench::sustained_writes -- \
  --ignored --exact --nocapture --test-threads=1
```

Each policy writes the same eight keys in turn (384 durable transactions
of 4 or 64 KiB, three interleaved orders). Compare `plain` (no switch),
`history` (test-only full redo snapshots), and `compact` (current rows).
The latter two rotate every 16 writes and leave a final 16-write suffix.
Elapsed time includes all 23 rotations, encoding and sync. The benchmark
checks recovered state after each run and reports reopen time separately.
`disk` sums final logical file lengths; `total_payload` sums checkpoint
payload bytes. This is a local storage comparison, not P2P throughput.
