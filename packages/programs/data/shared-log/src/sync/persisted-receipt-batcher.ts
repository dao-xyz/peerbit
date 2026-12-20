import type { PeerSession } from "../peer-session.js";

type ReceiptLane = {
	peer: string;
	peerSession: PeerSession;
	capabilitySession: bigint;
	receiveEpoch: object | null;
	ownershipRevision: number;
	priority?: number;
	attemptLimit: number;
};

type ReceiptProbe = ReceiptLane & {
	hash: string;
	signal: AbortSignal;
	isCurrent: () => boolean;
	timeout: () => number;
	onRequest: (timeout: number) => void;
};

type Waiter = ReceiptProbe & {
	resolve: (confirmed: ReadonlySet<string> | undefined) => void;
	reject: (error: unknown) => void;
	abort: () => void;
};

type Batch = {
	lane: ReceiptLane;
	waiters: Set<Waiter>;
	controller: AbortController;
	timer: ReturnType<typeof setTimeout>;
};

// Only the correlated query is shared. Each settlement still owns its
// transfers, deadline, repair decisions and final leader/quorum checks.
export class PersistedReceiptBatcher {
	private readonly pending = new WeakMap<
		PeerSession,
		Map<number | undefined, Batch>
	>();

	constructor(
		private readonly limit: number,
		private readonly admit: (
			lane: ReceiptLane,
			count: number,
			signal: AbortSignal,
		) => Promise<void>,
		private readonly send: (
			lane: ReceiptLane,
			hashes: string[],
			timeout: number,
			signal: AbortSignal,
			isCurrent: () => boolean,
		) => Promise<ReadonlySet<string> | undefined>,
	) {}

	query(probe: ReceiptProbe) {
		return new Promise<ReadonlySet<string> | undefined>((resolve, reject) => {
			if (probe.signal.aborted) return reject(probe.signal.reason);
			const batch = this.getBatch(probe);
			const waiter: Waiter = {
				...probe,
				resolve,
				reject,
				abort: () => {
					batch.waiters.delete(waiter);
					reject(probe.signal.reason);
					if (batch.waiters.size === 0) {
						this.detach(batch);
						batch.controller.abort();
					}
				},
			};
			batch.waiters.add(waiter);
			probe.signal.addEventListener("abort", waiter.abort, { once: true });
			if (batch.waiters.size === this.limit) void this.flush(batch);
		});
	}

	private getBatch({
		peer,
		peerSession,
		capabilitySession,
		receiveEpoch,
		ownershipRevision,
		priority,
		attemptLimit,
	}: ReceiptLane) {
		let lanes = this.pending.get(peerSession);
		if (!lanes) this.pending.set(peerSession, (lanes = new Map()));
		const pending = lanes.get(priority);
		if (
			pending &&
			pending.lane.peer === peer &&
			pending.lane.capabilitySession === capabilitySession &&
			pending.lane.receiveEpoch === receiveEpoch &&
			pending.lane.ownershipRevision === ownershipRevision &&
			pending.lane.attemptLimit === attemptLimit
		)
			return pending;
		const batch: Batch = {
			lane: {
				peer,
				peerSession,
				capabilitySession,
				receiveEpoch,
				ownershipRevision,
				priority,
				attemptLimit,
			},
			waiters: new Set(),
			controller: new AbortController(),
			// A single turn also gathers transfers admitted by separate IO callbacks.
			timer: setTimeout(() => void this.flush(batch), 0),
		};
		lanes.set(priority, batch);
		return batch;
	}

	private detach(batch: Batch) {
		clearTimeout(batch.timer);
		const { peerSession, priority } = batch.lane;
		const lanes = this.pending.get(peerSession);
		if (lanes?.get(priority) === batch) lanes.delete(priority);
	}

	private async flush(batch: Batch) {
		this.detach(batch);
		const {
			waiters,
			controller: { signal },
		} = batch;
		try {
			// Freeze membership before reserving egress. Admission may wait;
			// departures can shrink the request but no new hash can join it.
			const queued = [...waiters].filter((w) => w.isCurrent());
			if (queued.length) {
				const count = new Set(queued.map((w) => w.hash)).size;
				await this.admit(batch.lane, count, signal);
			}
			const current = queued.filter((w) => waiters.has(w) && w.isCurrent());
			const sent = new Set(current);
			let confirmed: ReadonlySet<string> | undefined;
			if (current.length) {
				const hashes = [...new Set(current.map((w) => w.hash))];
				const timeout = Math.max(...current.map((w) => w.timeout()));
				const isCurrent = () =>
					!signal.aborted && current.some((w) => w.isCurrent());
				const pending = this.send(
					batch.lane,
					hashes,
					timeout,
					signal,
					isCurrent,
				);
				for (const w of current) w.onRequest(timeout);
				confirmed = await pending;
			}
			for (const w of waiters)
				w.resolve(sent.has(w) && w.isCurrent() ? confirmed : undefined);
		} catch (error) {
			for (const w of waiters) w.reject(error);
		} finally {
			for (const w of waiters) w.signal.removeEventListener("abort", w.abort);
			waiters.clear();
		}
	}
}
