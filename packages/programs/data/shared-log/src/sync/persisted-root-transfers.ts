import { Entry } from "@peerbit/log";
import type { PeerSession } from "../peer-session.js";

// Advisory: never substitutes for the receiver's own independence proof.
export const GROUPED_ROOT_FRAME = 8;
// Four separate sends are not a pair of pairs. Never reuse GROUPED_ROOT_FRAME.
export const PLAIN_SINGLETON_FRAME = 16;
export const MAX_ROOTS = 48;
export const MAX_BYTES = 96 * 1024;
export const MAX_ROOT_BYTES = 16 * 1024;

export async function checkPreparedRoots<T>(
	entries: readonly Entry<T>[],
	canGroup: (blocks: readonly Uint8Array[]) => Promise<boolean>,
) {
	if (entries.length < 2 || entries.length > MAX_ROOTS) return false;
	const blocks: Uint8Array[] = [];
	let bytes = 0;
	for (const entry of entries) {
		const block = Entry.getPreparedStorageBytes(entry);
		if (
			!block ||
			block.byteLength > MAX_ROOT_BYTES ||
			(bytes += block.byteLength) > MAX_BYTES
		)
			return false;
		blocks.push(Uint8Array.from(block));
	}
	return canGroup(blocks);
}

export type RootTransferLane = {
	peer: string;
	plainSingletons?: boolean;
	peerSession: PeerSession;
	receiveEpoch: object | null;
	capabilitySession: bigint;
	ownershipRevision: number;
	priority?: number;
};

type Member = {
	hash: string;
	signal: AbortSignal;
	current: () => boolean;
	resolve: (sent: boolean) => void;
	reject: (error: unknown) => void;
};

type Batch = {
	lane: RootTransferLane;
	bytes: number;
	members: Member[];
	cancel: () => void;
};

// Scope this queue to a single log. It combines only the initial data send:
// each caller still owns its operation slot, admission callbacks and receipt.
export class PersistedRootTransfers {
	private readonly pending = new Map<string, Batch>();

	constructor(
		private readonly send: (
			lane: RootTransferLane,
			hashes: string[],
			signal: AbortSignal,
			current: () => boolean,
		) => Promise<boolean>,
	) {}

	push(
		lane: RootTransferLane,
		hash: string,
		bytes: number,
		signal: AbortSignal,
		current: () => boolean,
	): Promise<boolean> {
		if (signal.aborted || !current()) return Promise.resolve(false);
		let group = this.pending.get(lane.peer);
		if (
			group &&
			(group.lane.peerSession !== lane.peerSession ||
				group.lane.plainSingletons !== lane.plainSingletons ||
				group.lane.receiveEpoch !== lane.receiveEpoch ||
				group.lane.capabilitySession !== lane.capabilitySession ||
				group.lane.ownershipRevision !== lane.ownershipRevision ||
				group.lane.priority !== lane.priority ||
				group.bytes + bytes > MAX_BYTES ||
				group.members.some((item) => item.hash === hash))
		) {
			void this.flush(group);
			group = undefined;
		}
		if (!group) {
			const batch: Batch = { lane, bytes: 0, members: [], cancel: () => {} };
			this.pending.set(lane.peer, batch);
			const dispatch = () => void this.flush(batch);
			if (typeof setImmediate === "function") {
				const timer = setImmediate(dispatch);
				batch.cancel = () => clearImmediate(timer);
			} else {
				const timer = setTimeout(dispatch, 0);
				batch.cancel = () => clearTimeout(timer);
			}
			group = batch;
		}
		const batch = group;
		return new Promise((resolve, reject) => {
			batch.members.push({ hash, signal, current, resolve, reject });
			batch.bytes += bytes;
			if (batch.members.length >= MAX_ROOTS || batch.bytes >= MAX_BYTES)
				void this.flush(batch);
		});
	}

	private async flush(batch: Batch) {
		const { lane, members } = batch;
		if (this.pending.get(lane.peer) !== batch) return;
		this.pending.delete(lane.peer);
		batch.cancel();
		// Finish rotating the lane before invoking any transport callbacks.
		await Promise.resolve();
		try {
			const active = members.filter((item) => {
				if (!item.signal.aborted && item.current()) return true;
				item.resolve(false);
				return false;
			});
			if (!active.length) return;
			// One winner or attempt timeout must not cancel another write.
			// Keep the last operation slot until the physical send settles.
			const controller = new AbortController();
			let remaining = active.length;
			const listeners = active.map((item) => {
				const cancel = () => {
					if (--remaining === 0) controller.abort();
					else item.resolve(false);
				};
				item.signal.addEventListener("abort", cancel, { once: true });
				return cancel;
			});
			try {
				const live = (item: Member) => !item.signal.aborted && item.current();
				const sent = await this.send(
					lane,
					active.map((item) => item.hash),
					controller.signal,
					() => active.some(live),
				);
				for (const item of active) item.resolve(sent && live(item));
			} finally {
				active.forEach((item, index) =>
					item.signal.removeEventListener("abort", listeners[index]!),
				);
			}
		} catch (error) {
			for (const item of members) item.reject(error);
		}
	}
}
