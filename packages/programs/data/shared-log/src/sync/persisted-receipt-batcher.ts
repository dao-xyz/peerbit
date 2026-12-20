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
	replanAt: number;
	batch?: Batch;
};

type Batch = {
	waiters: Set<Waiter>;
	controller: AbortController;
};

type SessionQueue = {
	capabilitySession: bigint;
	receiveEpoch: object | null;
	pending: Set<Waiter>;
	active: number;
	timer?: ReturnType<typeof setTimeout>;
};

// Only the correlated query is shared. Each settlement still owns its
// transfers, deadline, repair decisions and final leader/quorum checks.
export class PersistedReceiptBatcher {
	private readonly sessions = new WeakMap<PeerSession, SessionQueue>();

	constructor(
		private readonly limit: number,
		private readonly concurrency: number,
		private readonly recheckMs: number,
		private readonly maxQueueMs: number,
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
			onPhysicalSettlement: (settled: Promise<void>) => void,
		) => Promise<ReadonlySet<string> | undefined>,
	) {}

	query(probe: ReceiptProbe) {
		return new Promise<ReadonlySet<string> | undefined>((resolve, reject) => {
			if (probe.signal.aborted) return reject(probe.signal.reason);
			const queue = this.getQueue(probe);
			// At most one additional wave waits here. Overflow replans with
			// the caller's existing retry delay and deadline, without a send.
			if (queue.pending.size >= this.limit * this.concurrency)
				return resolve(undefined);
			const waiter: Waiter = {
				...probe,
				replanAt: Date.now() + this.maxQueueMs,
				resolve,
				reject,
				abort: () => {
					reject(probe.signal.reason);
					const batch = waiter.batch;
					if (batch) {
						batch.waiters.delete(waiter);
						if (!batch.waiters.size) batch.controller.abort();
					} else {
						queue.pending.delete(waiter);
						if (!queue.pending.size) {
							clearTimeout(queue.timer);
							queue.timer = undefined;
						}
					}
				},
			};
			queue.pending.add(waiter);
			probe.signal.addEventListener("abort", waiter.abort, { once: true });
			this.schedule(queue);
		});
	}

	private getQueue({
		peerSession,
		capabilitySession,
		receiveEpoch,
	}: ReceiptLane) {
		const queue = this.sessions.get(peerSession);
		if (
			queue &&
			queue.capabilitySession === capabilitySession &&
			queue.receiveEpoch === receiveEpoch
		)
			return queue;
		const next: SessionQueue = {
			capabilitySession,
			receiveEpoch,
			pending: new Set(),
			active: 0,
		};
		this.sessions.set(peerSession, next);
		return next;
	}

	// The receiver's slots are shared across priorities. Keep the backlog
	// open to joins across IO turns until a slot is actually available.
	private schedule(queue: SessionQueue) {
		if (queue.timer !== undefined || !queue.pending.size) return;
		const saturated = queue.active >= this.concurrency;
		queue.timer = setTimeout(
			() => {
				queue.timer = undefined;
				// A stalled publish can outlive a session or ownership change.
				// Replan stale callers and periodically look for newly ready peers
				// without releasing either physical slot or extending any deadline.
				if (saturated) {
					const now = Date.now();
					for (const w of queue.pending) {
						if (now < w.replanAt && w.isCurrent()) continue;
						queue.pending.delete(w);
						w.signal.removeEventListener("abort", w.abort);
						w.resolve(undefined);
					}
				}
				while (queue.active < this.concurrency && queue.pending.size) {
					const first = queue.pending.values().next().value!;
					const batch: Batch = {
						waiters: new Set(),
						controller: new AbortController(),
					};
					for (const w of queue.pending) {
						if (
							w.peer !== first.peer ||
							!Object.is(w.priority, first.priority) ||
							w.ownershipRevision !== first.ownershipRevision ||
							w.attemptLimit !== first.attemptLimit
						)
							continue;
						queue.pending.delete(w);
						w.batch = batch;
						batch.waiters.add(w);
						if (batch.waiters.size === this.limit) break;
					}
					queue.active++;
					void this.flush(first, batch).finally(() => {
						queue.active--;
						clearTimeout(queue.timer);
						queue.timer = undefined;
						this.schedule(queue);
					});
				}
				this.schedule(queue);
			},
			saturated ? this.recheckMs : 0,
		);
	}

	private async flush(lane: ReceiptLane, batch: Batch) {
		let physical: Promise<void> | undefined;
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
				await this.admit(lane, count, signal);
			}
			const current = queued.filter((w) => waiters.has(w) && w.isCurrent());
			const sent = new Set(current);
			let confirmed: ReadonlySet<string> | undefined;
			if (current.length) {
				const hashes = [...new Set(current.map((w) => w.hash))];
				const timeout = Math.max(...current.map((w) => w.timeout()));
				const isCurrent = () =>
					!signal.aborted &&
					current.some((w) => waiters.has(w) && w.isCurrent());
				const pending = this.send(
					lane,
					hashes,
					timeout,
					signal,
					isCurrent,
					(settled) => {
						physical = settled;
					},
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
			// A publish can outlive the logical result. Return each result
			// promptly, but hold the slot until that local work settles.
			await physical;
		}
	}
}
