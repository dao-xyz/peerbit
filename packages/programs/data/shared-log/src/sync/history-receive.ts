import { Entry, calculateRawCidV1Batch } from "@peerbit/log";
import { compare } from "uint8arrays";
import {
	ExchangeHeadsMessage,
	MAX_PLAIN_ROOT_PAIR_BYTES,
	RawExchangeHeadsMessage,
	getExchangeHeadHash,
} from "../exchange-heads.js";
import type { PeerSession } from "../peer-session.js";
import {
	MAX_APPEND_PREDECESSORS,
	MAX_APPEND_PREDECESSOR_BYTES,
} from "./append-predecessors.js";
import {
	MAX_BYTES as MAX_GROUP_BYTES,
	MAX_ROOTS,
	MAX_ROOT_BYTES,
} from "./persisted-root-transfers.js";

// An advisory bit of the existing reserved field. Peers that don't implement
// pacing still see ordinary exchange-heads entries and the authoritative tip.
export const HISTORY_FRAME = 2;
const MAX_FRAMES = 8;
const MAX_WAITERS = 16;
const WAIT_MS = 850;

// Unlike raw heads, a plain decoded entry doesn't have its storage block
// attached. Reconstruct the exact block and verify every CID before letting
// the normal lower join use its existing batch path. Signature and program
// checks are still performed by that path.
export async function preparePlainHistory<T>(
	heads: ExchangeHeadsMessage<T>["heads"],
	canGroup?: (blocks: readonly Uint8Array[]) => Promise<boolean>,
	frame?: "pairs" | "singletons",
) {
	if (heads.length < 2 || heads.length > MAX_APPEND_PREDECESSORS) return;
	if (frame === "singletons" && (!canGroup || heads.length > MAX_ROOTS)) return;
	const maxBytes =
		frame === "singletons"
			? MAX_GROUP_BYTES
			: frame === "pairs" && canGroup && heads.length === 4
				? MAX_PLAIN_ROOT_PAIR_BYTES
				: MAX_APPEND_PREDECESSOR_BYTES;
	const blocks: Uint8Array[] = [];
	const hashes: string[] = [];
	let size = 0;
	for (const { entry } of heads) {
		if (Entry.hasPreparedBlock(entry)) return;
		const hash = entry.hash;
		hashes.push(hash);
		try {
			entry.hash = undefined!;
			const block = entry.getStorageBytes();
			if (frame === "singletons" && block.length > MAX_ROOT_BYTES) return;
			if ((size += block.length) > maxBytes) return;
			blocks.push(block);
		} finally {
			entry.hash = hash;
		}
	}
	const cids = await calculateRawCidV1Batch(blocks);
	for (const [i, hash] of hashes.entries()) {
		if (cids[i] !== hash || heads[i]!.entry.hash !== hash)
			throw new Error("History entry hash did not match bytes");
	}
	// Eligibility is not admission. Leave scalar candidates completely
	// unprepared, and never expose the actual commit buffers to a hook.
	if (canGroup) {
		// Buffer.slice() is a view, so copy explicitly even on Node.
		if (!(await canGroup(blocks.map((block) => Uint8Array.from(block)))))
			return;
		for (const [i, { entry }] of heads.entries()) {
			const hash = entry.hash;
			try {
				entry.hash = undefined!;
				const current =
					hash === hashes[i] ? entry.getStorageBytes() : undefined;
				const expected = blocks[i]!;
				if (
					!current ||
					current.byteLength !== expected.byteLength ||
					compare(current, expected) !== 0
				)
					throw new Error("Independent root changed during preparation");
			} finally {
				entry.hash = hash;
			}
		}
	}
	for (const [i, { entry }] of heads.entries()) {
		const hash = hashes[i]!;
		try {
			entry.hash = undefined!;
			Entry.prepareMultihashBytes(entry, blocks[i]!, hash);
		} finally {
			entry.hash = hash;
		}
	}
	return true;
}

type Frame = {
	session: PeerSession;
	transport: bigint;
	hashes: Set<string>;
	waiters: Set<() => void>;
};

// Never part of admission. Only defer a later join for data already in flight;
// on timeout, cancellation, or a full table, rely on the usual lower-log join.
export class HistoryReceives {
	private readonly frames = new Set<Frame>();
	private waiting = 0;

	begin(
		message: ExchangeHeadsMessage<any> | RawExchangeHeadsMessage,
		session: PeerSession,
		transport: bigint,
	) {
		if (
			!(message.reserved[0] & HISTORY_FRAME) ||
			this.frames.size >= MAX_FRAMES ||
			!message.heads.length ||
			message.heads.length > MAX_APPEND_PREDECESSORS
		)
			return;
		const hashes =
			message instanceof RawExchangeHeadsMessage
				? message.heads.map((head) => head.hash)
				: message.heads.map(getExchangeHeadHash);
		if (hashes.some((h) => !h || h.length > 128)) return;
		const frame: Frame = {
			session,
			transport,
			hashes: new Set(hashes),
			waiters: new Set(),
		};
		this.frames.add(frame);
		const finish = () => {
			if (!this.frames.delete(frame)) return;
			clearTimeout(timer);
			for (const wake of frame.waiters) wake();
		};
		const timer = setTimeout(finish, WAIT_MS);
		return finish;
	}

	waitForParent(
		session: PeerSession,
		transport: bigint,
		parent: () => string | undefined,
		signal: AbortSignal,
	) {
		if (this.waiting >= MAX_WAITERS || signal.aborted || this.frames.size === 0)
			return;
		let hash: string | undefined;
		for (const frame of this.frames) {
			if (frame.session !== session || frame.transport !== transport) continue;
			// A co-located ordinary message can have encrypted metadata that
			// isn't readable until normal initialization and decryption.
			try {
				hash ??= parent();
			} catch {
				return;
			}
			if (!hash) return;
			if (!frame.hashes.has(hash)) continue;
			this.waiting++;
			return new Promise<void>((resolve) => {
				const wake = () => {
					if (!frame.waiters.delete(wake)) return;
					this.waiting--;
					signal.removeEventListener("abort", wake);
					resolve();
				};
				frame.waiters.add(wake);
				signal.addEventListener("abort", wake, { once: true });
			});
		}
	}
}
