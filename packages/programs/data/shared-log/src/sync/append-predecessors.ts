import { deserialize, serialize } from "@dao-xyz/borsh";
import { Entry, EntryType, calculateRawCidV1Batch } from "@peerbit/log";
import {
	EntryWithRefs,
	ExchangeHeadsMessage,
	RawEntryWithRefs,
	RawExchangeHeadsMessage,
} from "../exchange-heads.js";

// Bound each contiguous window independently of the size of the append.
export const MAX_APPEND_PREDECESSORS = 256;
export const MAX_APPEND_PREDECESSOR_BYTES = 256 * 1024;

export type AppendChain = {
	readonly hashes: readonly string[];
	readonly headHash: string;
	readonly gid: string;
};

// Resolve the entire signed chain from local bytes, including the canonical
// planning head. The last entry stays on the ordinary delivery/repair path.
export const prepareAppendPredecessors = async <T>(
	{ hashes, gid }: AppendChain,
	blocks: (Uint8Array | undefined)[],
	current: () => boolean,
	raw = false,
	tipHash = hashes.at(-1)!,
): Promise<
	| {
			head: Entry<T>;
			message: ExchangeHeadsMessage<T>;
			rawMessage?: RawExchangeHeadsMessage;
			boundary: Entry<T>;
	  }
	| undefined
> => {
	// If not the last frame, also check the actual tip for leader planning.
	const separateTip = tipHash !== hashes.at(-1);
	if (
		!current() ||
		hashes.length < 2 ||
		hashes.length > MAX_APPEND_PREDECESSORS + 1 ||
		blocks.length !== hashes.length + Number(separateTip)
	)
		return;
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
	let boundary: Entry<T> | undefined;
	for (const [i, block] of owned.entries()) {
		const hash = hashes[i] ?? tipHash;
		if (cids[i] !== hash) return;
		const entry = deserialize(block, Entry) as Entry<T>;
		entry.hash = hash;
		entry.size = block.byteLength;
		const meta = entry.meta;
		if (
			!entry.publicKeys.length ||
			meta.gid !== gid ||
			meta.type !== EntryType.APPEND ||
			(i > 0 &&
				i < hashes.length &&
				(meta.next.length !== 1 || meta.next[0] !== hashes[i - 1]))
		)
			return;
		if (i < hashes.length - 1)
			heads.push(new EntryWithRefs({ entry, gidRefrences: [] }));
		if (i === hashes.length - 1) boundary = entry;
		if (i === owned.length - 1) head = entry;
	}
	const message = new ExchangeHeadsMessage({ heads });
	// Stored entries omit their hashes. Check the actual message, including
	// wrappers, before allowing it onto the wire.
	const rawMessage = raw
		? new RawExchangeHeadsMessage({
				heads: heads.map(
					({ entry }, i) =>
						new RawEntryWithRefs({
							hash: entry.hash,
							bytes: owned[i]!,
							gidRefrences: [],
						}),
				),
			})
		: undefined;
	return head &&
		boundary &&
		serialize(rawMessage ?? message).length <= MAX_APPEND_PREDECESSOR_BYTES
		? { head, message, rawMessage, boundary }
		: undefined;
};
