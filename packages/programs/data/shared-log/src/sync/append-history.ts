import { type Entry, EntryType } from "@peerbit/log";
import pDefer from "p-defer";
import type { PeerSession } from "../peer-session.js";
import {
	type AppendChain,
	MAX_APPEND_PREDECESSORS,
	MAX_APPEND_PREDECESSOR_BYTES,
} from "./append-predecessors.js";

// This is the coalesced append's coordinate-delete vector. Its final N hashes
// are the original chain (minus the tip), captured before onChange. The vector
// is owned by appendMany, never by a detached store read or publish.
export type AppendHistory = {
	readonly superseded: string[];
	readonly start: number;
	readonly headHash: string;
	readonly gid: string;
	readonly window: number;
};

export function captureAppendHistory<T>(
	added: { entry: Entry<T> }[],
): AppendHistory | undefined {
	if (added.length < 2) return;
	try {
		const tip = added[added.length - 1]!.entry;
		const gid = tip.meta.gid;
		const superseded = [...added[0]!.entry.meta.next];
		const start = superseded.length;
		let largest = 0;
		for (let i = 0; i < added.length; i++) {
			const entry = added[i]!.entry;
			const { meta, size, hash } = entry;
			if (
				meta.gid !== gid ||
				meta.type !== EntryType.APPEND ||
				(i > 0 &&
					(meta.next.length !== 1 || meta.next[0] !== superseded.at(-1))) ||
				!Number.isSafeInteger(size) ||
				size <= 0
			)
				return;
			// Allow for the encoded hash and both plain and raw wrappers. The
			// exact serialized length is independently checked before publishing.
			largest = Math.max(largest, size + hash.length + 24);
			if (i + 1 < added.length) superseded.push(hash);
		}
		const window = Math.min(
			MAX_APPEND_PREDECESSORS,
			Math.floor((MAX_APPEND_PREDECESSOR_BYTES - 16) / largest) - 2,
		);
		if (window < 1) return;
		return { superseded, start, headHash: tip.hash, gid, window };
	} catch {
		return;
	}
}

// Use one lookahead block to validate the link into the next window. Never
// send this block as part of the window, including on the last (tip) frame.
export function historyWindow(
	history: AppendHistory,
	offset: number,
): AppendChain {
	const { superseded, headHash, gid, window } = history;
	const end = Math.min(superseded.length, offset + window);
	const hashes = superseded.slice(offset, end);
	hashes.push(superseded[end] ?? headHash);
	return { hashes, headHash: hashes.at(-1)!, gid };
}

export type HistoryRecipient = {
	peer: string;
	capabilitySession: bigint;
	peerSession: PeerSession;
	receiveEpoch: object | null;
};

// One slot per log. ConfirmEntries is a flow-control signal only, never
// evidence of persistence. A split or duplicate confirmation cannot grant
// credit for entries not present in the message.
export class HistoryWindowCredit {
	private readonly pending = new Map<
		string,
		{ session: bigint; hashes: Set<string> }
	>();
	private readonly ready = pDefer<void>();

	expect(recipients: HistoryRecipient[], hashes: readonly string[]) {
		for (const { peer, capabilitySession } of recipients) {
			this.pending.set(peer, {
				session: capabilitySession,
				hashes: new Set(hashes),
			});
		}
		return this.ready.promise;
	}

	confirm(peer: string, session: bigint, hashes: readonly string[]) {
		const target = this.pending.get(peer);
		if (!target || target.session !== session) return;
		for (const hash of hashes) target.hashes.delete(hash);
		if (!target.hashes.size) {
			this.pending.delete(peer);
			if (!this.pending.size) this.ready.resolve();
		}
	}

	cancel() {
		this.pending.clear();
		this.ready.resolve();
	}
}
