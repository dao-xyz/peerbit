import { deserialize, serialize } from "@dao-xyz/borsh";
import { Entry, EntryType, calculateRawCidV1Batch } from "@peerbit/log";
import { EntryWithRefs, ExchangeHeadsMessage } from "../exchange-heads.js";

// Only complete batches: sending a suffix can trigger repeated recursive
// lookups for its missing base. Larger batches keep the existing head path.
export const MAX_APPEND_PREDECESSORS = 256;
export const MAX_APPEND_PREDECESSOR_BYTES = 256 * 1024;

export type AppendChain = {
	readonly hashes: readonly string[];
	readonly headHash: string;
	readonly gid: string;
};

// Snapshot before onChange can mutate entries. Never retain the caller's batch
// in a background store read or a slow transport.
export const captureAppendChain = <T>(
	added: { entry: Entry<T> }[],
): AppendChain | undefined => {
	if (added.length < 2 || added.length > MAX_APPEND_PREDECESSORS + 1) return;
	try {
		const head = added[added.length - 1]!.entry;
		const hashes: string[] = [];
		let budget = MAX_APPEND_PREDECESSOR_BYTES;
		for (const { entry } of added) {
			const size = entry.size;
			if (!Number.isSafeInteger(size) || size <= 0 || size > budget) return;
			budget -= size;
			hashes.push(entry.hash);
		}
		return { hashes, headHash: head.hash, gid: head.meta.gid };
	} catch {
		// Metadata or exact size unavailable.
		return;
	}
};

// Resolve the entire signed chain from local bytes, including the canonical
// planning head. The last entry stays on the ordinary delivery/repair path.
export const prepareAppendPredecessors = async <T>(
	{ hashes, gid }: AppendChain,
	blocks: (Uint8Array | undefined)[],
	current: () => boolean,
): Promise<
	{ head: Entry<T>; message: ExchangeHeadsMessage<T> } | undefined
> => {
	if (!current() || blocks.length !== hashes.length) return;
	const owned: Uint8Array[] = [];
	let bytes = 0;
	for (const block of blocks) {
		if (!block || (bytes += block.byteLength) > MAX_APPEND_PREDECESSOR_BYTES)
			return;
		owned.push(Uint8Array.from(block));
	}
	const cids = await calculateRawCidV1Batch(owned);
	if (!current()) return;
	const heads: EntryWithRefs<T>[] = [];
	let head: Entry<T> | undefined;
	for (const [i, block] of owned.entries()) {
		const hash = hashes[i]!;
		if (cids[i] !== hash) return;
		const entry = deserialize(block, Entry) as Entry<T>;
		entry.hash = hash;
		entry.size = block.byteLength;
		const meta = entry.meta;
		if (
			!entry.publicKeys.length ||
			meta.gid !== gid ||
			meta.type !== EntryType.APPEND ||
			(i > 0 && (meta.next.length !== 1 || meta.next[0] !== hashes[i - 1]))
		)
			return;
		if (i < owned.length - 1)
			heads.push(new EntryWithRefs({ entry, gidRefrences: [] }));
		else head = entry;
	}
	const message = new ExchangeHeadsMessage({ heads });
	// Stored entries omit their hashes. Check the actual message, including
	// wrappers, before allowing it onto the wire.
	return head && serialize(message).length <= MAX_APPEND_PREDECESSOR_BYTES
		? { head, message }
		: undefined;
};
